//! Stream behavior that belongs to Rust: what happens when a future or a handle is dropped,
//! that the types can cross threads, how long closing takes, and that a callback that panics
//! does not leave a stream hanging.

mod support;

use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use serde_json::json;
use support::server::{dead_url, Reply, KEY_HEADER};
use support::ws::{error, message, WsServer};
use support::{until, within};
use therundown::stream::{
    Channel, MultiplexedStream, Stream, StreamMessage, StreamState, Subscription, SubscriptionParams,
};
use therundown::{Client, Error};
use tokio::time::sleep;

const USAGE: &str = r#"{"meta":{"type":"usage"},"data":{"used":1}}"#;

/// This compiles only while every type and future of a stream can cross threads. A future that
/// cannot is of no use to `tokio::spawn`, and no other test would notice.
#[test]
fn streams_can_cross_threads() {
    fn send_and_sync<T: Send + Sync>() {}
    send_and_sync::<(Client, Stream, MultiplexedStream, Subscription)>();
    send_and_sync::<(SubscriptionParams, StreamMessage, Error)>();

    fn send(_: impl Send) {}
    send(async {
        let client = Client::new().unwrap();
        client.stream().v1().connect().await.unwrap();
        let stream = client.stream().markets().connect().await.unwrap();
        stream.next().await;
        stream.close().await;
        let stream = client.stream().multiplexed().connect().await.unwrap();
        let params = SubscriptionParams::new;
        stream.subscribe(Channel::Markets, params()).await.unwrap();
        stream
            .subscribe_with_id("a", Channel::Markets, params())
            .await
            .unwrap();
        stream.next().await;
        stream.close().await;
    });
}

#[tokio::test]
async fn close_ends_a_waiting_next() {
    let server = WsServer::start().await;
    let stream = server.client().stream().markets().connect().await.unwrap();
    let (next, ()) = within(async {
        tokio::join!(stream.next(), async {
            sleep(Duration::from_millis(50)).await;
            stream.close().await;
        })
    })
    .await;
    assert!(next.is_none(), "{next:?}");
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
        connection.send(USAGE);
    }
    // The others are waiting, or on their way, when the stream is closed.
    message(stream.next()).await;
    stream.close().await;
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn dropping_a_stream_closes_the_connection() {
    let server = WsServer::start().await;
    drop(server.client().stream().markets().connect().await.unwrap());
    assert_eq!(server.next().await.close_status().await, Some(1000));
    drop(server.client().stream().multiplexed().connect().await.unwrap());
    assert_eq!(server.next().await.close_status().await, Some(1000));
    server.expect_no_connection().await;
}

#[tokio::test]
async fn dropping_connect_while_it_dials_hangs_up() {
    let server = WsServer::start().await;
    server.delay_accept(Duration::from_millis(300));
    // The caller gives up after the request was sent and before the server has answered it.
    tokio::select! {
        _ = server.client().stream().markets().connect() => panic!("the stream opened"),
        () = until(|| server.request_count() == 1) => {}
    }
    assert_eq!(server.next().await.close_status().await, None);
    server.expect_no_connection().await;
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn dropping_a_subscribe_takes_the_subscription_back() {
    let server = WsServer::start().await;
    let stream = server.client().stream().multiplexed().connect().await.unwrap();
    let mut connection = server.next().await;

    // The answer is still to come, or has come and is not read yet.
    for (id, answered) in [("markets-1", false), ("markets-2", true)] {
        let params = SubscriptionParams::new();
        let mut subscribe = Box::pin(stream.subscribe(Channel::Markets, params));
        assert!((&mut subscribe).now_or_never().is_none());
        assert_eq!(connection.expect().await["id"], id);
        if answered {
            connection.send(json!({ "type": "subscribed", "id": id }).to_string());
            message(stream.next()).await;
        }
        assert_eq!(stream.subscription_ids(), [id]);
        drop(subscribe);
        let unsubscribe = json!({ "action": "unsubscribe", "id": id });
        assert_eq!(connection.expect().await, unsubscribe);
        assert!(stream.subscription_ids().is_empty());
    }
}

#[tokio::test]
async fn the_futures_stream_yields_what_next_yields() {
    let server = WsServer::start().await;
    let mut stream = server.client().stream().markets().connect().await.unwrap();
    let connection = server.next().await;
    connection.send(USAGE);
    connection.send(USAGE);
    connection.close(1008, "account_suspended:do_not_reconnect");
    message(StreamExt::next(&mut stream)).await;
    message(StreamExt::next(&mut stream)).await;
    // The error that ended the stream comes once, after the messages, and then the end.
    let err = error(StreamExt::next(&mut stream)).await;
    assert!(matches!(err, Error::StreamEnded(_)), "{err:?}");
    assert!(StreamExt::next(&mut stream).await.is_none());

    // After a close it is over at once.
    let mut stream = server.client().stream().multiplexed().connect().await.unwrap();
    let connection = server.next().await;
    connection.send(USAGE);
    message(StreamExt::next(&mut stream)).await;
    connection.send(USAGE);
    stream.close().await;
    assert!(StreamExt::next(&mut stream).await.is_none());
}

/// Some servers and proxies answer a close frame and then keep the TCP connection open. The
/// handshake is over when the answer arrives, so neither side's close waits for more.
#[tokio::test]
async fn a_server_that_keeps_the_connection_open() {
    let server = WsServer::start().await;
    server.hold_after_close();
    let stream = server.client().stream().markets().connect().await.unwrap();
    let mut first = server.next().await;
    let started = Instant::now();
    first.close(1001, "max_lifetime:reconnect_normally");
    let mut second = server.next().await;
    assert_eq!(first.close_status().await, Some(1001));
    first.hung_up().await;

    second.send(USAGE);
    message(stream.next()).await;
    stream.close().await;
    assert_eq!(second.close_status().await, Some(1000));
    second.hung_up().await;
    // Waiting for the server would take five seconds.
    assert!(started.elapsed() < Duration::from_secs(4));
}

#[tokio::test]
async fn a_callback_that_panics_ends_the_stream() {
    let server = WsServer::start().await;
    let request = server.client().stream().multiplexed();
    let request = request.on_close(|_| panic!("a deliberate panic in a test callback"));
    let stream = request.connect().await.unwrap();
    let mut connection = server.next().await;
    connection.send(USAGE);
    message(stream.next()).await;

    // Losing the connection runs the callback, which panics on the stream's own task. A waiting
    // subscribe fails with the same reason as the stream.
    let subscribe = || stream.subscribe(Channel::Markets, SubscriptionParams::new());
    let (subscribed, ()) = tokio::join!(within(subscribe()), async {
        connection.expect().await;
        connection.drop_connection();
    });
    let reason = "the stream stopped because its background task panicked";
    assert_eq!(
        subscribed.unwrap_err().to_string(),
        format!("therundown: stream subscribe failed for subscription markets-1: the stream ended: {reason}")
    );
    let err = error(stream.next()).await;
    assert_eq!(err.to_string(), format!("therundown: {reason}"));
    assert!(stream.next().await.is_none());
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(matches!(subscribe().await, Err(Error::StreamClosed)));
    server.expect_no_connection().await;
}

/// With the key in the query string, the address of the stream holds the key. It must stay out
/// of every error, also in its percent-encoded form.
#[tokio::test]
async fn a_key_sent_in_the_query_stays_out_of_stream_errors() {
    let key = "ab+c/d=e f";
    let encoded = "ab%2Bc%2Fd%3De%20f";
    let clean = |text: &str| assert!(!text.contains(key) && !text.contains(encoded), "{text}");

    // A refusal that echoes the request, as the error page of a proxy can.
    let server = WsServer::start().await;
    server.refuse(|_, seen| {
        let body = json!({ "message": format!("forbidden: {}", seen.target()) }).to_string();
        Some(Reply::json(403, body).header("X-Echo", seen.target()))
    });
    let client = server.builder().api_key(key).query_auth(true);
    let client = client.query("extra", "1").build().unwrap();
    let request = client.stream().markets().sport_ids([4]);
    let err = request.connect().await.unwrap_err();
    let sent = server.request(0);
    assert_eq!(sent.raw_query, format!("sport_ids=4&extra=1&key={encoded}"));
    assert_eq!(sent.header(KEY_HEADER), None);
    clean(&format!("{err} {err:?}"));
    let api = err.as_api().unwrap();
    clean(&String::from_utf8_lossy(api.response.body()));
    let target = "/api/v2/ws/markets?sport_ids=4&extra=1&key=[redacted]";
    assert_eq!(api.response.header("x-echo"), Some(target));
    assert_eq!(api.message, format!("forbidden: {target}"));

    // A connection that cannot be made at all still says why.
    let (url, _port) = dead_url();
    let client = support::builder(&url).api_key(key).query_auth(true);
    let request = client.build().unwrap().stream().multiplexed().reconnect(false);
    let err = request.connect().await.unwrap_err();
    assert!(err.is_connection());
    clean(&format!("{err} {err:?}"));
    let text = err.to_string();
    let cause = text
        .strip_prefix("therundown: could not open the stream: ")
        .unwrap();
    assert!(cause.contains("refused"), "{text}");
}
