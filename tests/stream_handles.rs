//! Stream behavior that belongs to Rust: what happens when a future or a handle is dropped,
//! that the types can cross threads, how long closing takes, and that a callback that panics
//! does not leave a stream hanging.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::json;
use support::server::{dead_url, Reply};
use support::ws::{next_message, WsServer, WAIT};
use therundown::stream::{
    Channel, MultiplexedStream, Stream, StreamMessage, StreamState, Subscription, SubscriptionParams,
};
use therundown::Error;

const PRICE: &str = r#"{"meta":{"type":"market_price","version":"v2","timestamp":1765045800},"data":{"event_id":"e1","market_id":1}}"#;

fn assert_send<T: Send>(_: &T) {}
fn assert_send_sync<T: Send + Sync>() {}

/// Waits until a stream is in a state. It panics when that takes too long.
async fn wait_for_state(state: impl Fn() -> StreamState, want: StreamState) {
    let deadline = Instant::now() + WAIT;
    while state() != want {
        assert!(
            Instant::now() < deadline,
            "the stream is {}, want {want}",
            state()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[test]
fn stream_types_are_send_and_sync() {
    assert_send_sync::<Stream>();
    assert_send_sync::<MultiplexedStream>();
    assert_send_sync::<Subscription>();
    assert_send_sync::<SubscriptionParams>();
    assert_send_sync::<StreamMessage>();
    assert_send_sync::<Error>();
    assert_send_sync::<therundown::Client>();
}

/// A future that is not `Send` cannot be given to `tokio::spawn`. Nothing else in the tests
/// would notice, because a test runs its future on one thread.
#[tokio::test]
async fn stream_futures_are_send() {
    let server = WsServer::start().await;
    let client = server.client();

    let connect = client.stream().markets().connect();
    assert_send(&connect);
    let stream = connect.await.unwrap();
    assert_send(&stream.next());
    assert_send(&stream.close());

    let connect = client.stream().v1().connect();
    assert_send(&connect);
    drop(connect);

    let connect = client.stream().multiplexed().connect();
    assert_send(&connect);
    let multiplexed = connect.await.unwrap();
    assert_send(&multiplexed.subscribe(Channel::Markets, SubscriptionParams::new()));
    assert_send(&multiplexed.subscribe_with_id("a", Channel::Markets, SubscriptionParams::new()));
    assert_send(&multiplexed.next());
    assert_send(&multiplexed.close());

    // The whole life of a stream on a spawned task.
    let spawned = tokio::spawn(async move {
        let stream = client.stream().markets().connect().await?;
        stream.close().await;
        Ok::<_, Error>(stream.next().await.is_none())
    });
    assert!(spawned.await.unwrap().unwrap());
}

#[tokio::test]
async fn close_from_another_task_ends_a_waiting_next() {
    let server = WsServer::start().await;
    let stream = Arc::new(server.client().stream().markets().connect().await.unwrap());
    let mut connection = server.next().await;

    let reader = tokio::spawn({
        let stream = stream.clone();
        async move { stream.next().await }
    });
    // Let the reader start to wait.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let started = Instant::now();
    stream.close().await;
    let took = started.elapsed();
    let read = tokio::time::timeout(WAIT, reader)
        .await
        .expect("next returned")
        .unwrap();
    assert!(read.is_none(), "next gave {read:?}, want the end of the stream");
    assert!(took < Duration::from_secs(2), "close took {took:?}");
    assert_eq!(connection.close_status().await, Some(1000));
    assert_eq!(stream.state(), StreamState::Closed);

    // Closing again does nothing, and the stream stays over.
    stream.close().await;
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn messages_waiting_at_close_are_dropped() {
    let server = WsServer::start().await;
    let stream = server.client().stream().markets().connect().await.unwrap();
    let connection = server.next().await;
    for _ in 0..3 {
        connection.send(PRICE);
    }
    // One message is read. The others are waiting, or on their way, when the stream is closed.
    assert!(matches!(
        next_message(&stream).await,
        StreamMessage::MarketPrice(_)
    ));
    stream.close().await;
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn dropping_a_stream_closes_the_connection() {
    let server = WsServer::start().await;
    let stream = server.client().stream().markets().connect().await.unwrap();
    let mut connection = server.next().await;
    drop(stream);
    assert_eq!(connection.close_status().await, Some(1000));
    server.expect_no_connection().await;
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn dropping_a_multiplexed_stream_closes_the_connection() {
    let server = WsServer::start().await;
    let stream = server.client().stream().multiplexed().connect().await.unwrap();
    let mut connection = server.next().await;
    drop(stream);
    assert_eq!(connection.close_status().await, Some(1000));
}

#[tokio::test]
async fn dropping_connect_while_it_dials_hangs_up() {
    let server = WsServer::start().await;
    server.delay_accept(Duration::from_millis(300));
    let client = server.client();

    // The caller gives up before the server has answered.
    let connect = client.stream().markets().connect();
    assert!(tokio::time::timeout(Duration::from_millis(50), connect)
        .await
        .is_err());

    // The server answers after its delay and finds that the client has gone.
    let mut connection = server.next().await;
    assert_eq!(connection.close_status().await, None);
    // Nothing tries again.
    server.expect_no_connection().await;
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn dropping_a_subscribe_takes_the_subscription_back() {
    let server = WsServer::start().await;
    let stream = server.client().stream().multiplexed().connect().await.unwrap();
    let mut connection = server.next().await;

    // The server does not answer, and the caller gives up.
    let subscribe = stream.subscribe(Channel::Markets, SubscriptionParams::new().sport_ids([4]));
    assert!(tokio::time::timeout(Duration::from_millis(100), subscribe)
        .await
        .is_err());

    let sent = connection.expect().await;
    assert_eq!(
        sent,
        json!({ "action": "subscribe", "id": "markets-1", "channel": "markets", "params": { "sport_ids": [4] } })
    );
    assert_eq!(
        connection.expect().await,
        json!({ "action": "unsubscribe", "id": "markets-1" })
    );
    assert!(stream.subscription_ids().is_empty());

    // A late answer changes nothing.
    connection.send(r#"{"type":"subscribed","id":"markets-1","sequence":1}"#);
    assert!(matches!(
        next_message(&stream).await,
        StreamMessage::Subscribed(_)
    ));
    assert!(stream.subscription_ids().is_empty());
    connection.expect_nothing().await;
}

#[tokio::test]
async fn dropping_an_answered_subscribe_before_it_is_read_takes_it_back() {
    let server = WsServer::start().await;
    let stream = server.client().stream().multiplexed().connect().await.unwrap();
    let mut connection = server.next().await;

    let mut subscribe = Box::pin(stream.subscribe(Channel::Scores, SubscriptionParams::new()));
    // Poll once, so the subscribe is sent, then leave the future alone.
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut subscribe)
        .await
        .is_err());
    assert_eq!(connection.expect().await["id"], "scores-1");
    connection.send(r#"{"type":"subscribed","id":"scores-1","sequence":1}"#);
    // The answer has reached the stream, but the caller never looks at it.
    assert!(matches!(
        next_message(&stream).await,
        StreamMessage::Subscribed(_)
    ));
    assert_eq!(stream.subscription_ids(), ["scores-1"]);
    drop(subscribe);

    // The caller never got a handle, so the subscription must not stay behind.
    assert_eq!(
        connection.expect().await,
        json!({ "action": "unsubscribe", "id": "scores-1" })
    );
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn subscribing_while_reconnecting_sends_each_subscribe_once() {
    let server = WsServer::start().await;
    let delay = Duration::from_millis(800);
    let stream = server
        .client()
        .stream()
        .multiplexed()
        .reconnect_initial_delay(delay)
        .reconnect_max_delay(delay)
        .connect()
        .await
        .unwrap();
    let stream = Arc::new(stream);
    let mut first = server.next().await;

    // One subscription made while connected.
    let made = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe_with_id("a", Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    assert_eq!(first.expect().await["id"], "a");
    first.send(r#"{"type":"subscribed","id":"a","sequence":1}"#);
    made.await.unwrap().unwrap();

    // The connection is lost, and a second subscription is made before the next one opens.
    first.drop_connection();
    wait_for_state(|| stream.state(), StreamState::Reconnecting).await;
    let pending = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe_with_id("b", Channel::Scores, SubscriptionParams::new())
                .await
        }
    });

    // The new connection gets one subscribe for each, in the order they were made.
    let mut second = server.next().await;
    let ids = [second.expect().await, second.expect().await].map(|frame| {
        assert_eq!(frame["action"], "subscribe");
        frame["id"].as_str().unwrap().to_string()
    });
    assert_eq!(ids, ["a", "b"]);
    second.expect_nothing().await;

    second.send(r#"{"type":"subscribed","id":"a","sequence":1}"#);
    second.send(r#"{"type":"subscribed","id":"b","sequence":2}"#);
    let subscription = pending.await.unwrap().unwrap();
    assert_eq!(
        (subscription.id(), subscription.channel()),
        ("b", Channel::Scores)
    );
    assert_eq!(stream.subscription_ids(), ["a", "b"]);
    assert_eq!(stream.state(), StreamState::Open);
}

#[tokio::test]
async fn the_futures_stream_yields_what_next_yields() {
    let server = WsServer::start().await;
    let mut stream = server.client().stream().markets().connect().await.unwrap();
    let connection = server.next().await;
    connection.send(PRICE);
    connection.send(PRICE);
    connection.close(1008, "account_suspended:do_not_reconnect");

    for _ in 0..2 {
        let item = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
            .await
            .expect("an item");
        assert!(
            matches!(item, Some(Ok(StreamMessage::MarketPrice(_)))),
            "{item:?}"
        );
    }
    // The error that ended the stream comes once, after the messages, and then the end.
    let item = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
        .await
        .expect("an item");
    let Some(Err(Error::StreamEnded(ended))) = &item else {
        panic!("{item:?}")
    };
    assert_eq!(
        (ended.code, ended.reason.as_str()),
        (1008, "account_suspended:do_not_reconnect")
    );
    for _ in 0..2 {
        assert!(StreamExt::next(&mut stream).await.is_none());
    }
    assert!(stream.next().await.is_none());
    assert_eq!(stream.state(), StreamState::Closed);
}

#[tokio::test]
async fn the_futures_stream_ends_after_close() {
    let server = WsServer::start().await;
    let mut stream = server.client().stream().multiplexed().connect().await.unwrap();
    let connection = server.next().await;
    connection.send(PRICE);
    let item = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
        .await
        .expect("an item");
    assert!(
        matches!(item, Some(Ok(StreamMessage::MarketPrice(_)))),
        "{item:?}"
    );
    connection.send(PRICE);
    stream.close().await;
    assert!(StreamExt::next(&mut stream).await.is_none());
}

/// Some servers and proxies answer a close frame and then keep the TCP connection open. The
/// handshake is over when the answer arrives, so closing must not wait for more.
#[tokio::test]
async fn close_does_not_wait_for_a_server_that_keeps_the_connection_open() {
    let server = WsServer::start().await;
    server.hold_after_close(true);
    let stream = server.client().stream().markets().connect().await.unwrap();
    let mut connection = server.next().await;

    let started = Instant::now();
    stream.close().await;
    let took = started.elapsed();
    assert!(took < Duration::from_secs(2), "close took {took:?}");
    assert_eq!(connection.close_status().await, Some(1000));
    // The client ends the connection itself.
    connection.hung_up().await;
}

#[tokio::test]
async fn a_requested_reconnect_does_not_wait_for_a_server_that_keeps_the_connection_open() {
    let server = WsServer::start().await;
    server.hold_after_close(true);
    let stream = server.client().stream().markets().connect().await.unwrap();
    let mut first = server.next().await;

    let started = Instant::now();
    first.close(1001, "max_lifetime:reconnect_normally");
    // The server asked for this reconnect, so it starts within a quarter of a second.
    let _second = server.next().await;
    let took = started.elapsed();
    assert!(took < Duration::from_millis(900), "the reconnect took {took:?}");
    // The client answered the close frame and ended the first connection itself.
    assert_eq!(first.close_status().await, Some(1001));
    first.hung_up().await;
    wait_for_state(|| stream.state(), StreamState::Open).await;
}

#[tokio::test]
async fn a_callback_that_panics_ends_the_stream() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .markets()
        .on_close(|_| panic!("a deliberate panic in a test callback"))
        .connect()
        .await
        .unwrap();
    let mut connection = server.next().await;
    connection.send(PRICE);
    assert!(matches!(
        next_message(&stream).await,
        StreamMessage::MarketPrice(_)
    ));

    // Losing the connection runs the callback, which panics on the stream's own task.
    connection.drop_connection();
    let item = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("next returned");
    let Some(Err(err)) = &item else { panic!("{item:?}") };
    assert_eq!(
        err.to_string(),
        "therundown: the stream stopped because its background task panicked"
    );
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(stream.next().await.is_none());
    assert_eq!(connection.close_status().await, None);
    // Nothing reconnects.
    server.expect_no_connection().await;
}

#[tokio::test]
async fn a_callback_that_panics_fails_the_waiting_subscribes() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .multiplexed()
        .on_close(|_| panic!("a deliberate panic in a test callback"))
        .connect()
        .await
        .unwrap();
    let stream = Arc::new(stream);
    let mut connection = server.next().await;
    let waiting = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    assert_eq!(connection.expect().await["action"], "subscribe");

    connection.drop_connection();
    let err = tokio::time::timeout(WAIT, waiting)
        .await
        .expect("subscribe returned")
        .unwrap()
        .unwrap_err();
    let Error::StreamAction(action) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(
        action.message,
        "the stream ended: the stream stopped because its background task panicked"
    );
    // A subscribe after the end fails at once.
    let err = stream
        .subscribe(Channel::Scores, SubscriptionParams::new())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::StreamClosed), "{err:?}");
}

/// With the key in the query string, the address of the stream holds the key. It must stay out
/// of every error, also in its percent-encoded form.
#[tokio::test]
async fn a_key_sent_in_the_query_stays_out_of_stream_errors() {
    let key = "ab+c/d=e f";
    let encoded = "ab%2Bc%2Fd%3De%20f";

    // A refusal that echoes the request, as the error page of a proxy can.
    let server = WsServer::start().await;
    server.refuse(|_, seen| {
        let body = json!({ "message": format!("forbidden: {}", seen.target()) }).to_string();
        Some(Reply::json(403, body).header("X-Echo", seen.target()))
    });
    let client = server.builder().api_key(key).query_auth(true).build().unwrap();
    let err = client
        .stream()
        .markets()
        .sport_ids([4])
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(403));

    let request = server.request(0);
    assert_eq!(request.raw_query, format!("sport_ids=4&key={encoded}"));
    assert_eq!(request.header("x-therundown-key"), None);

    let api = err.as_api().expect("an API error");
    let texts = [
        err.to_string(),
        format!("{err:?}"),
        api.message.clone(),
        String::from_utf8_lossy(api.response.body()).into_owned(),
        api.response.header("x-echo").unwrap_or_default().to_string(),
    ];
    for text in &texts {
        assert!(
            !text.contains(key) && !text.contains(encoded),
            "the key is in {text:?}"
        );
    }
    assert_eq!(
        api.message,
        "forbidden: /api/v2/ws/markets?sport_ids=4&key=[redacted]"
    );
    assert_eq!(api.path, "/api/v2/ws/markets");

    // A connection that cannot be made at all.
    let client = therundown::Client::builder()
        .api_key(key)
        .query_auth(true)
        .base_url(dead_url().await)
        .build()
        .unwrap();
    let err = client
        .stream()
        .multiplexed()
        .reconnect(false)
        .connect()
        .await
        .unwrap_err();
    assert!(err.is_connection(), "{err:?}");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(
            !text.contains(key) && !text.contains(encoded),
            "the key is in {text:?}"
        );
    }
}
