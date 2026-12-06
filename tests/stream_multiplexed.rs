//! Multiplexed WebSocket stream tests: subscriptions, wire parameters, refusals, timeouts,
//! cancellation, unsubscribing, snapshots, resyncs, reconnects, plays resume, gap detection,
//! last_delta_id, captured frames, and concurrent use.
//! Ported from the Go SDK's `stream_multiplexed_test.go`.

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use support::server::Reply;
use support::ws::{expect_no_message, frame, next_error, next_message, WsConn, WsServer, WAIT};
use support::TEST_KEY;
use therundown::stream::{
    Channel, MultiplexedStream, MultiplexedStreamRequest, StreamCloseInfo, StreamGap, StreamMessage,
    StreamState, Subscription, SubscriptionParams,
};
use therundown::{Error, ParticipantType};
use tokio::sync::mpsc;

// ---- helpers ----

fn fast_reconnect(req: MultiplexedStreamRequest) -> MultiplexedStreamRequest {
    req.reconnect_initial_delay(Duration::from_millis(20))
        .reconnect_max_delay(Duration::from_millis(40))
}

async fn open_mux() -> (WsServer, MultiplexedStream, WsConn) {
    open_mux_with(|req| req).await
}

async fn open_mux_with(
    configure: impl FnOnce(MultiplexedStreamRequest) -> MultiplexedStreamRequest,
) -> (WsServer, MultiplexedStream, WsConn) {
    let server = WsServer::start().await;
    let stream = configure(server.client().stream().multiplexed())
        .connect()
        .await
        .unwrap();
    let conn = server.next().await;
    (server, stream, conn)
}

async fn subscribe_ok(
    stream: &MultiplexedStream,
    conn: &mut WsConn,
    id: Option<&str>,
    channel: Channel,
    params: SubscriptionParams,
) -> (Subscription, Value) {
    let sub_fut = async {
        match id {
            None => stream.subscribe(channel, params).await,
            Some(id) => stream.subscribe_with_id(id, channel, params).await,
        }
    };
    let server_fut = async {
        let action = conn.expect().await;
        assert_eq!(action["action"], "subscribe", "the client sent {action}");
        let sent = action["id"].as_str().expect("subscribe id");
        conn.send(json!({ "type": "subscribed", "id": sent, "sequence": 1 }).to_string());
        action
    };
    let (res, action) = tokio::join!(sub_fut, server_fut);
    (res.expect("subscribe succeeds"), action)
}

async fn read_messages(stream: &MultiplexedStream, n: usize) -> Vec<StreamMessage> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(next_message(stream).await);
    }
    out
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_for_state(stream: &MultiplexedStream, want: StreamState) {
    let deadline = Instant::now() + WAIT;
    while stream.state() != want {
        assert!(
            Instant::now() < deadline,
            "the stream is {}, want {want}",
            stream.state()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn delta_frame(id: &str, sub_sequence: i64, message_type: &str, data: Value) -> String {
    json!({
        "type": "delta",
        "id": id,
        "sequence": sub_sequence + 100,
        "sub_sequence": sub_sequence,
        "data": {
            "meta": {
                "type": message_type,
                "version": "v2",
                "timestamp": 1796580000
            },
            "data": data
        }
    })
    .to_string()
}

fn price_delta(id: &str, sub_sequence: i64) -> String {
    delta_frame(
        id,
        sub_sequence,
        "market_price",
        json!({ "event_id": "e1", "price": "-110" }),
    )
}

fn play_delta(id: &str, sub_sequence: i64, event: &str, sequence: i64) -> String {
    delta_frame(
        id,
        sub_sequence,
        "play",
        json!({ "event_id": event, "sequence": sequence, "play_id": sequence + 1000 }),
    )
}

fn plays_params() -> SubscriptionParams {
    SubscriptionParams::new()
        .event_ids(["e1", "e2"])
        .snapshot(true)
        .limit(50)
        .after_sequence(3)
}

// ---- 1. the request ----

#[tokio::test]
async fn request_url_headers_query_auth_and_usage_interval() {
    let cases = [
        ("no query by default", None, false, ""),
        (
            "usage every 30 seconds",
            Some(Duration::from_secs(30)),
            false,
            "usage_frames=30",
        ),
        ("usage off", Some(Duration::from_secs(0)), false, "usage_frames=0"),
        ("query auth without usage", None, true, "key=test-key-123"),
        (
            "query auth with usage",
            Some(Duration::from_secs(30)),
            true,
            "usage_frames=30&key=test-key-123",
        ),
    ];

    for (name, usage_interval, query_auth, want_query) in cases {
        let server = WsServer::start().await;
        let client = server.builder().query_auth(query_auth).build().expect("client");
        let mut req = client.stream().multiplexed();
        if let Some(interval) = usage_interval {
            req = req.usage_interval(interval);
        }
        let stream = req.connect().await.expect("connect");
        let _conn = server.next().await;

        let request = server.request(0);
        assert_eq!(request.path, "/api/v2/ws", "{name}");
        assert_eq!(request.raw_query, want_query, "{name}");
        if query_auth {
            assert_eq!(request.header("X-TheRundown-Key"), None, "{name}");
        } else {
            assert_eq!(request.header("X-TheRundown-Key"), Some(TEST_KEY), "{name}");
        }
        assert_eq!(stream.state(), StreamState::Open, "{name}");
        stream.close().await;
    }
}

// ---- 2. Subscribe ----

#[tokio::test]
async fn subscribe_sends_the_action_and_returns_on_subscribed() {
    let (_server, stream, mut conn) = open_mux().await;

    for (i, params) in [SubscriptionParams::new(), SubscriptionParams::default()]
        .into_iter()
        .enumerate()
    {
        let want_id = format!("markets-{}", i + 1);
        let (sub, action) = subscribe_ok(&stream, &mut conn, None, Channel::Markets, params).await;
        assert_eq!(
            action,
            json!({
                "action": "subscribe",
                "id": want_id,
                "channel": "markets",
                "params": {}
            })
        );
        assert_eq!(sub.id(), want_id);
        assert_eq!(sub.channel(), Channel::Markets);

        // The same frame also reaches the reader.
        let StreamMessage::Subscribed(subscribed) = next_message(&stream).await else {
            panic!("expected Subscribed frame for {want_id}");
        };
        assert_eq!(subscribed.id, want_id);
        assert_eq!(subscribed.sequence, 1);
    }
}

#[tokio::test]
async fn subscribe_blocks_until_the_server_answers() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);

    let mut handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut handle)
            .await
            .is_err(),
        "subscribe returned before the server answered"
    );

    conn.send(r#"{"type":"subscribed","id":"markets-1","sequence":1}"#);
    let sub = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap()
        .expect("subscribe succeeded");
    assert_eq!(sub.id(), "markets-1");
}

// ---- 3. the wire form of every parameter ----

#[tokio::test]
async fn subscription_params_wire_form() {
    let (_server, stream, mut conn) = open_mux().await;

    let cases: Vec<(&str, SubscriptionParams, Value)> = vec![
        (
            "every field",
            SubscriptionParams::new()
                .sport_ids([4, 2])
                .event_ids(["a", "b"])
                .market_ids([1, 2])
                .affiliate_ids([19, 23])
                .main_line(true)
                .include_live(false)
                .exclude_liquidity_only(true)
                .exclude_alternates_affiliate_ids([19])
                .snapshot(true)
                .date("2026-12-06")
                .offset(-300)
                .participant_ids([5, 6])
                .participant_type(ParticipantType::Team)
                .hide_no_markets(true)
                .event_status(["STATUS_SCHEDULED", "STATUS_IN_PROGRESS"])
                .exclude_status(["STATUS_FINAL"])
                .limit(50)
                .before_sequence(90)
                .after_sequence(10)
                .resume_plays([("a", 3)]),
            json!({
                "sport_ids": [4, 2],
                "event_ids": ["a", "b"],
                "market_ids": [1, 2],
                "affiliate_ids": [19, 23],
                "main_line": true,
                "include_live": false,
                "exclude_liquidity_only": true,
                "exclude_alternates_affiliate_ids": [19],
                "snapshot": true,
                "date": "2026-12-06",
                "offset": "-300",
                "participant_ids": [5, 6],
                "participant_type": "TYPE_TEAM",
                "hide_no_markets": true,
                "event_status": "STATUS_SCHEDULED,STATUS_IN_PROGRESS",
                "exclude_status": "STATUS_FINAL",
                "limit": 50,
                "before_sequence": 90,
                "after_sequence": 10,
                "resume": { "plays": { "a": 3 } }
            }),
        ),
        (
            "lists are JSON arrays",
            SubscriptionParams::new()
                .sport_ids([4])
                .event_ids(["x"])
                .market_ids([1])
                .affiliate_ids([19])
                .participant_ids([7])
                .exclude_alternates_affiliate_ids([3]),
            json!({
                "sport_ids": [4],
                "event_ids": ["x"],
                "market_ids": [1],
                "affiliate_ids": [19],
                "participant_ids": [7],
                "exclude_alternates_affiliate_ids": [3]
            }),
        ),
        (
            "a negative offset is a string",
            SubscriptionParams::new().offset(-300),
            json!({ "offset": "-300" }),
        ),
        (
            "a zero offset is still sent",
            SubscriptionParams::new().offset(0),
            json!({ "offset": "0" }),
        ),
        (
            "a positive offset is a string",
            SubscriptionParams::new().offset(120),
            json!({ "offset": "120" }),
        ),
        (
            "statuses are joined with commas",
            SubscriptionParams::new()
                .event_status(["A", "B", "C"])
                .exclude_status(["D", "E"]),
            json!({ "event_status": "A,B,C", "exclude_status": "D,E" }),
        ),
        (
            "one status is a plain string",
            SubscriptionParams::new().event_status(["A"]),
            json!({ "event_status": "A" }),
        ),
        (
            "no statuses are left out",
            SubscriptionParams::new()
                .event_status::<&str>([])
                .exclude_status::<&str>([]),
            json!({}),
        ),
        (
            "participant type is its string",
            SubscriptionParams::new().participant_type(ParticipantType::Player),
            json!({ "participant_type": "TYPE_PLAYER" }),
        ),
        (
            "include_live false is sent",
            SubscriptionParams::new().include_live(false),
            json!({ "include_live": false }),
        ),
        (
            "include_live true is sent",
            SubscriptionParams::new().include_live(true),
            json!({ "include_live": true }),
        ),
        (
            "include_live unset is left out",
            SubscriptionParams::new(),
            json!({}),
        ),
        (
            "false switches are left out",
            SubscriptionParams::new()
                .main_line(false)
                .exclude_liquidity_only(false)
                .snapshot(false)
                .hide_no_markets(false),
            json!({}),
        ),
        (
            "true switches are sent",
            SubscriptionParams::new()
                .main_line(true)
                .exclude_liquidity_only(true)
                .snapshot(true)
                .hide_no_markets(true),
            json!({
                "main_line": true,
                "exclude_liquidity_only": true,
                "snapshot": true,
                "hide_no_markets": true
            }),
        ),
        (
            "play sequences",
            SubscriptionParams::new()
                .limit(50)
                .before_sequence(9)
                .after_sequence(3),
            json!({ "limit": 50, "before_sequence": 9, "after_sequence": 3 }),
        ),
        (
            "resume plays",
            SubscriptionParams::new().resume_plays([("e1", 12), ("e2", 0)]),
            json!({ "resume": { "plays": { "e1": 12, "e2": 0 } } }),
        ),
    ];

    for (name, params, want_params) in cases {
        let (_, action) = subscribe_ok(&stream, &mut conn, None, Channel::Markets, params).await;
        assert_eq!(action["action"], "subscribe", "{name}");
        assert_eq!(action["channel"], "markets", "{name}");
        assert_eq!(action["params"], want_params, "{name}");
    }
}

// ---- 4. ids ----

#[tokio::test]
async fn made_up_ids_share_one_counter() {
    let (_server, stream, mut conn) = open_mux().await;
    let want = ["markets-1", "plays-2", "scores-3"];
    let channels = [Channel::Markets, Channel::Plays, Channel::Scores];

    for (channel, want_id) in channels.into_iter().zip(want) {
        let (sub, _) = subscribe_ok(&stream, &mut conn, None, channel, SubscriptionParams::new()).await;
        assert_eq!(sub.id(), want_id);
        assert_eq!(sub.channel(), channel);
    }
    assert_eq!(stream.subscription_ids(), want);
}

#[tokio::test]
async fn made_up_id_skips_a_taken_id() {
    let (_server, stream, mut conn) = open_mux().await;

    let (named, _) = subscribe_ok(
        &stream,
        &mut conn,
        Some("markets-2"),
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    assert_eq!(named.id(), "markets-2");

    let (first, _) = subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    let (second, _) = subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    assert_eq!(first.id(), "markets-1");
    assert_eq!(second.id(), "markets-3");

    // Ids are listed in the order the subscriptions were made.
    assert_eq!(stream.subscription_ids(), ["markets-2", "markets-1", "markets-3"]);

    first.unsubscribe();
    assert_eq!(stream.subscription_ids(), ["markets-2", "markets-3"]);
}

#[tokio::test]
async fn subscribe_with_id_validation_and_duplicates() {
    let (_server, stream, mut conn) = open_mux().await;

    let (sub, action) = subscribe_ok(
        &stream,
        &mut conn,
        Some("mine"),
        Channel::Scores,
        SubscriptionParams::new().date("2026-12-06"),
    )
    .await;
    assert_eq!(sub.id(), "mine");
    assert_eq!(sub.channel(), Channel::Scores);
    assert_eq!(
        action,
        json!({
            "action": "subscribe",
            "id": "mine",
            "channel": "scores",
            "params": { "date": "2026-12-06" }
        })
    );

    // An empty id fails with InvalidArgument and sends nothing.
    let err = stream
        .subscribe_with_id("", Channel::Markets, SubscriptionParams::new())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    conn.expect_nothing().await;

    // An id that already exists fails with StreamAction duplicate_id.
    let err = stream
        .subscribe_with_id("mine", Channel::Markets, SubscriptionParams::new())
        .await
        .unwrap_err();
    let Error::StreamAction(action_err) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action_err.code.as_deref(), Some("duplicate_id"));
    assert_eq!(action_err.subscription_id.as_deref(), Some("mine"));
    assert_eq!(
        action_err.message,
        r#"a subscription with id "mine" already exists"#
    );
    conn.expect_nothing().await;
    assert_eq!(stream.subscription_ids(), ["mine"]);
}

// ---- 5. refusal ----

#[tokio::test]
async fn subscribe_refused_by_the_server() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;
    conn.send(r#"{"type":"error","id":"markets-1","code":"forbidden","message":"plan lacks channel"}"#);

    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap()
        .unwrap_err();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(action.code.as_deref(), Some("forbidden"));
    assert_eq!(action.message, "plan lacks channel");
    assert!(stream.subscription_ids().is_empty());

    // The reader still sees the error frame.
    let StreamMessage::Error(err_frame) = next_message(&*stream).await else {
        panic!("expected StreamMessage::Error");
    };
    assert_eq!(err_frame.id.as_deref(), Some("markets-1"));
    assert_eq!(err_frame.code, "forbidden");
    assert_eq!(err_frame.message, "plan lacks channel");
}

#[tokio::test]
async fn refusal_without_a_message_still_fails_the_subscribe() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;
    conn.send(r#"{"type":"error","id":"markets-1","code":"subscription_limit"}"#);

    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap()
        .unwrap_err();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.code.as_deref(), Some("subscription_limit"));
    assert!(!action.message.is_empty());
}

#[tokio::test]
async fn error_frames_do_not_remove_established_subscriptions() {
    let (_server, stream, mut conn) = open_mux().await;
    subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    read_messages(&stream, 1).await;

    // An error for an established subscription.
    conn.send(r#"{"type":"error","id":"markets-1","code":"buffer_overflow","message":"too slow"}"#);
    let StreamMessage::Error(err_frame) = next_message(&stream).await else {
        panic!("expected Error frame");
    };
    assert_eq!(err_frame.id.as_deref(), Some("markets-1"));
    assert_eq!(err_frame.code, "buffer_overflow");
    assert_eq!(stream.subscription_ids(), ["markets-1"]);

    // An error with no id.
    conn.send(frame("error_unknown_action"));
    let StreamMessage::Error(err_frame) = next_message(&stream).await else {
        panic!("expected Error frame");
    };
    assert_eq!(err_frame.id, None);
    assert_eq!(err_frame.code, "unknown_action");
    assert_eq!(stream.subscription_ids(), ["markets-1"]);

    // An error for an unknown id.
    conn.send(r#"{"type":"error","id":"ghost","code":"not_found","message":"no such subscription"}"#);
    let StreamMessage::Error(err_frame) = next_message(&stream).await else {
        panic!("expected Error frame");
    };
    assert_eq!(err_frame.id.as_deref(), Some("ghost"));
    assert_eq!(stream.subscription_ids(), ["markets-1"]);
}

// ---- 6. no answer ----

#[tokio::test]
async fn subscribe_times_out() {
    let (_server, stream, mut conn) =
        open_mux_with(|req| req.subscribe_timeout(Duration::from_millis(50))).await;
    let stream = Arc::new(stream);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    assert_eq!(conn.expect().await["action"], "subscribe");

    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap_err_or_panic();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(action.code, None);
    assert_eq!(
        action.message,
        "the server did not answer the subscribe within 50ms"
    );

    // The server may have taken the subscribe, so the client takes it back.
    assert_eq!(
        conn.expect().await,
        json!({ "action": "unsubscribe", "id": "markets-1" })
    );
    assert!(stream.subscription_ids().is_empty());
}

trait ExpectErrExt<T, E> {
    fn unwrap_err_or_panic(self) -> E;
}

impl<T, E: std::fmt::Debug> ExpectErrExt<T, E>
    for std::result::Result<std::result::Result<T, E>, tokio::task::JoinError>
{
    fn unwrap_err_or_panic(self) -> E {
        match self.expect("task joined") {
            Ok(_) => panic!("expected Err, got Ok"),
            Err(err) => err,
        }
    }
}

#[tokio::test]
async fn cancelled_subscribe_takes_the_subscription_back() {
    let (_server, stream, mut conn) = open_mux().await;

    let subscribe = stream.subscribe(Channel::Markets, SubscriptionParams::new());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), subscribe)
            .await
            .is_err(),
        "subscribe completed without server answer"
    );

    assert_eq!(conn.expect().await["action"], "subscribe");
    assert_eq!(
        conn.expect().await,
        json!({ "action": "unsubscribe", "id": "markets-1" })
    );
    assert!(stream.subscription_ids().is_empty());
}

// ---- 7. Unsubscribe ----

#[tokio::test]
async fn unsubscribe_removes_subscription_and_ignores_unknown() {
    let (_server, stream, mut conn) = open_mux().await;
    subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Scores,
        SubscriptionParams::new(),
    )
    .await;

    stream.unsubscribe("markets-1");
    assert_eq!(
        conn.expect().await,
        json!({ "action": "unsubscribe", "id": "markets-1" })
    );
    assert_eq!(stream.subscription_ids(), ["scores-2"]);

    // An id that is not subscribed sends nothing, and neither does a second unsubscribe.
    stream.unsubscribe("markets-1");
    stream.unsubscribe("never-existed");
    conn.expect_nothing().await;
}

#[tokio::test]
async fn subscription_handle_unsubscribe() {
    let (_server, stream, mut conn) = open_mux().await;
    let (sub, _) = subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Plays,
        SubscriptionParams::new(),
    )
    .await;

    sub.unsubscribe();
    assert_eq!(
        conn.expect().await,
        json!({ "action": "unsubscribe", "id": "plays-1" })
    );
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn unsubscribe_cancels_a_waiting_subscribe() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;
    stream.unsubscribe("markets-1");

    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap_err_or_panic();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(action.message, "the subscription was cancelled");
    assert_eq!(
        conn.expect().await,
        json!({ "action": "unsubscribe", "id": "markets-1" })
    );
    assert!(stream.subscription_ids().is_empty());

    // A late answer from the server for the dropped subscription changes nothing.
    conn.send(r#"{"type":"subscribed","id":"markets-1","sequence":1}"#);
    assert!(matches!(
        next_message(&*stream).await,
        StreamMessage::Subscribed(_)
    ));
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn server_unsubscribed_frame() {
    // Removes an established subscription for good.
    {
        let (server, stream, mut conn1) = open_mux_with(fast_reconnect).await;
        subscribe_ok(
            &stream,
            &mut conn1,
            None,
            Channel::Markets,
            SubscriptionParams::new(),
        )
        .await;
        subscribe_ok(
            &stream,
            &mut conn1,
            None,
            Channel::Scores,
            SubscriptionParams::new(),
        )
        .await;

        conn1.send(r#"{"type":"unsubscribed","id":"markets-1","message":"subscription removed"}"#);
        let messages = read_messages(&stream, 3).await;
        let StreamMessage::Unsubscribed(unsub) = &messages[2] else {
            panic!("third message = {:?}, want Unsubscribed", messages[2]);
        };
        assert_eq!(unsub.id, "markets-1");
        assert_eq!(stream.subscription_ids(), ["scores-2"]);

        // After a reconnect only the remaining subscription is made again.
        conn1.drop_connection();
        let mut conn2 = server.next().await;
        let action = conn2.expect().await;
        assert_eq!(action["id"], "scores-2");
        assert_eq!(action["action"], "subscribe");
        conn2.expect_nothing().await;
    }

    // Fails a waiting subscribe with the server's note.
    {
        let (_server, stream, mut conn) = open_mux().await;
        let stream = Arc::new(stream);
        let handle = tokio::spawn({
            let stream = stream.clone();
            async move { stream.subscribe(Channel::Plays, SubscriptionParams::new()).await }
        });
        let _ = conn.expect().await;
        conn.send(r#"{"type":"unsubscribed","id":"plays-1","message":"subscription removed: initial snapshot failed"}"#);

        let err = tokio::time::timeout(WAIT, handle)
            .await
            .expect("subscribe returned")
            .unwrap_err_or_panic();
        let Error::StreamAction(action) = &err else {
            panic!("got {err:?}, want StreamAction");
        };
        assert_eq!(action.subscription_id.as_deref(), Some("plays-1"));
        assert_eq!(action.message, "subscription removed: initial snapshot failed");
        assert!(stream.subscription_ids().is_empty());
    }
}

// ---- 8. Snapshot, Resync, RequestUsage ----

#[tokio::test]
async fn snapshot_and_resync() {
    let (_server, stream, mut conn) = open_mux().await;
    let (sub, _) = subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;

    let params = SubscriptionParams::new()
        .snapshot(true)
        .date("2026-12-06")
        .offset(-300)
        .event_status(["A", "B"]);
    let want_params = json!({
        "snapshot": true,
        "date": "2026-12-06",
        "offset": "-300",
        "event_status": "A,B"
    });

    enum Target<'a> {
        StreamSnapshot(&'a MultiplexedStream),
        StreamResync(&'a MultiplexedStream),
        SubSnapshot(&'a Subscription),
        SubResync(&'a Subscription),
    }

    let calls = [
        (
            "MultiplexedStream::snapshot",
            "snapshot",
            Target::StreamSnapshot(&stream),
        ),
        (
            "MultiplexedStream::resync",
            "resync",
            Target::StreamResync(&stream),
        ),
        ("Subscription::snapshot", "snapshot", Target::SubSnapshot(&sub)),
        ("Subscription::resync", "resync", Target::SubResync(&sub)),
    ];

    for (name, action_name, target) in calls {
        match target {
            Target::StreamSnapshot(s) => s.snapshot("markets-1").unwrap(),
            Target::StreamResync(s) => s.resync("markets-1").unwrap(),
            Target::SubSnapshot(s) => s.snapshot().unwrap(),
            Target::SubResync(s) => s.resync().unwrap(),
        }
        let sent = conn.expect().await;
        assert_eq!(
            sent,
            json!({ "action": action_name, "id": "markets-1" }),
            "{name} without params"
        );
        assert!(sent.get("params").is_none(), "{name} without params sent params");

        match target {
            Target::StreamSnapshot(s) => s.snapshot_with("markets-1", &params).unwrap(),
            Target::StreamResync(s) => s.resync_with("markets-1", &params).unwrap(),
            Target::SubSnapshot(s) => s.snapshot_with(&params).unwrap(),
            Target::SubResync(s) => s.resync_with(&params).unwrap(),
        }
        let sent = conn.expect().await;
        assert_eq!(
            sent,
            json!({ "action": action_name, "id": "markets-1", "params": want_params }),
            "{name} with params"
        );
    }

    // An unknown id.
    let unknown_calls = [
        ("snapshot", stream.snapshot("ghost")),
        ("snapshot_with", stream.snapshot_with("ghost", &params)),
        ("resync", stream.resync("ghost")),
        ("resync_with", stream.resync_with("ghost", &params)),
    ];
    for (name, res) in unknown_calls {
        let err = res.unwrap_err();
        let Error::StreamAction(action) = &err else {
            panic!("{name}: got {err:?}, want StreamAction");
        };
        assert_eq!(action.code.as_deref(), Some("not_found"), "{name}");
        assert_eq!(action.subscription_id.as_deref(), Some("ghost"), "{name}");
    }
    conn.expect_nothing().await;
}

#[tokio::test]
async fn request_usage_sends_usage_action() {
    let (_server, stream, mut conn) = open_mux().await;
    stream.request_usage().unwrap();
    assert_eq!(conn.expect().await, json!({ "action": "usage" }));
}

// ---- 9. reconnect ----

#[tokio::test]
async fn reconnect_subscribes_again_in_order() {
    let (open_tx, mut opens) = mpsc::unbounded_channel();
    let (server, stream, mut conn1) = open_mux_with(|req| {
        fast_reconnect(req).on_open(move |reconnected| {
            let _ = open_tx.send(reconnected);
        })
    })
    .await;

    let first_open = tokio::time::timeout(WAIT, opens.recv())
        .await
        .expect("first open")
        .unwrap();
    assert!(!first_open, "the first open reported reconnected");

    let (_, first) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Markets,
        SubscriptionParams::new().sport_ids([4]).main_line(true),
    )
    .await;
    let (_, second) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Scores,
        SubscriptionParams::new().date("2026-12-06").offset(-300),
    )
    .await;
    let (_, third) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Futures,
        SubscriptionParams::new(),
    )
    .await;

    conn1.drop_connection();
    let mut conn2 = server.next().await;
    let second_open = tokio::time::timeout(WAIT, opens.recv())
        .await
        .expect("second open")
        .unwrap();
    assert!(second_open, "the second open did not report reconnected");

    for (i, want) in [first, second, third].into_iter().enumerate() {
        assert_eq!(conn2.expect().await, want, "subscribe {} after reconnect", i + 1);
    }
    // Each subscription is made again exactly once.
    conn2.expect_nothing().await;
    assert_eq!(stream.subscription_ids(), ["markets-1", "scores-2", "futures-3"]);
}

// ---- 10. plays resume ----

#[tokio::test]
async fn plays_resume_after_a_reconnect() {
    let (server, stream, mut conn1) = open_mux_with(fast_reconnect).await;
    let (sub, first) = subscribe_ok(&stream, &mut conn1, None, Channel::Plays, plays_params()).await;
    assert_eq!(
        first["params"],
        json!({ "event_ids": ["e1", "e2"], "snapshot": true, "limit": 50, "after_sequence": 3 })
    );

    // A lower sequence arriving later (13 after 15) does not lower a position.
    for (i, (event, sequence)) in [("e1", 12), ("e2", 7), ("e1", 15), ("e1", 13)]
        .into_iter()
        .enumerate()
    {
        conn1.send(play_delta(sub.id(), (i + 1) as i64, event, sequence));
    }
    read_messages(&stream, 5).await; // subscribed + 4 deltas

    conn1.drop_connection();
    let mut conn2 = server.next().await;
    let second = conn2.expect().await;
    assert_eq!(second["action"], "subscribe");
    assert_eq!(second["id"], "plays-1");
    assert_eq!(second["channel"], "plays");
    // event_ids and limit stay; snapshot, before_sequence and after_sequence are gone.
    assert_eq!(
        second["params"],
        json!({
            "event_ids": ["e1", "e2"],
            "limit": 50,
            "resume": { "plays": { "e1": 15, "e2": 7 } }
        })
    );

    // Positions move on with the next reconnect.
    conn2.send(r#"{"type":"subscribed","id":"plays-1","sequence":1}"#);
    conn2.send(play_delta(sub.id(), 1, "e1", 20));
    read_messages(&stream, 2).await;
    conn2.drop_connection();

    let mut conn3 = server.next().await;
    let third = conn3.expect().await;
    assert_eq!(
        third["params"],
        json!({
            "event_ids": ["e1", "e2"],
            "limit": 50,
            "resume": { "plays": { "e1": 20, "e2": 7 } }
        })
    );
    conn3.expect_nothing().await;
}

#[tokio::test]
async fn plays_without_a_position_for_every_event_subscribe_as_before() {
    let (server, stream, mut conn1) = open_mux_with(fast_reconnect).await;
    let (sub, first) = subscribe_ok(&stream, &mut conn1, None, Channel::Plays, plays_params()).await;

    // Only e1 has had a play.
    conn1.send(play_delta(sub.id(), 1, "e1", 12));
    read_messages(&stream, 2).await;
    conn1.drop_connection();

    let mut conn2 = server.next().await;
    assert_eq!(conn2.expect().await, first);
    assert!(first["params"].get("resume").is_none());
}

#[tokio::test]
async fn resume_complete_raises_positions_but_never_lowers_them() {
    let (server, stream, mut conn1) = open_mux_with(fast_reconnect).await;
    let (sub, _) = subscribe_ok(&stream, &mut conn1, None, Channel::Plays, plays_params()).await;
    conn1.send(play_delta(sub.id(), 1, "e1", 12));
    // e1 is lower than the position we hold; e2 had no position at all.
    conn1.send(r#"{"type":"resume_complete","id":"plays-1","sequence":9,"cursors":{"e1":5,"e2":9}}"#);
    read_messages(&stream, 3).await;
    conn1.drop_connection();

    let mut conn2 = server.next().await;
    let got = conn2.expect().await;
    assert_eq!(
        got["params"],
        json!({
            "event_ids": ["e1", "e2"],
            "limit": 50,
            "resume": { "plays": { "e1": 12, "e2": 9 } }
        })
    );

    // A higher cursor raises a position.
    conn2.send(r#"{"type":"subscribed","id":"plays-1","sequence":1}"#);
    conn2.send(r#"{"type":"resume_complete","id":"plays-1","sequence":10,"cursors":{"e1":30}}"#);
    read_messages(&stream, 2).await;
    conn2.drop_connection();

    let mut conn3 = server.next().await;
    let got = conn3.expect().await;
    assert_eq!(
        got["params"],
        json!({
            "event_ids": ["e1", "e2"],
            "limit": 50,
            "resume": { "plays": { "e1": 30, "e2": 9 } }
        })
    );
}

#[tokio::test]
async fn only_the_plays_channel_resumes() {
    let (server, stream, mut conn1) = open_mux_with(fast_reconnect).await;
    let (live, live_first) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Live,
        SubscriptionParams::new().event_ids(["e1"]).snapshot(true),
    )
    .await;
    let (plays, plays_first) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Plays,
        SubscriptionParams::new().sport_ids([4]),
    )
    .await;

    conn1.send(play_delta(live.id(), 1, "e1", 12));
    conn1.send(play_delta(plays.id(), 1, "e1", 12));
    read_messages(&stream, 4).await;
    conn1.drop_connection();

    let mut conn2 = server.next().await;
    // The live subscription has the plays but is not on the plays channel. The plays
    // subscription has no event ids to resume.
    assert_eq!(conn2.expect().await, live_first);
    assert_eq!(conn2.expect().await, plays_first);
    conn2.expect_nothing().await;
}

// ---- 11. gaps ----

#[tokio::test]
async fn gap_detection() {
    type GapCase<'a> = (&'a str, &'a [i64], &'a [(&'a str, i64, i64)]);
    let cases: &[GapCase<'_>] = &[
        ("1, 2, 4 misses one", &[1, 2, 4], &[("markets-1", 3, 4)]),
        ("a gap is reported once", &[1, 2, 4, 5, 6], &[("markets-1", 3, 4)]),
        (
            "two gaps",
            &[1, 3, 6],
            &[("markets-1", 2, 3), ("markets-1", 4, 6)],
        ),
        ("a first delta may start anywhere", &[7, 8, 9], &[]),
        ("no gap in a clean run", &[1, 2, 3, 4], &[]),
    ];

    for &(name, seqs, want) in cases {
        let (gap_tx, mut gap_rx) = mpsc::unbounded_channel::<StreamGap>();
        let (_server, stream, mut conn) = open_mux_with(|req| {
            req.on_gap(move |gap| {
                let _ = gap_tx.send(gap);
            })
        })
        .await;

        let (sub, _) = subscribe_ok(
            &stream,
            &mut conn,
            None,
            Channel::Markets,
            SubscriptionParams::new(),
        )
        .await;
        read_messages(&stream, 1).await;

        for &n in seqs {
            conn.send(price_delta(sub.id(), n));
            assert!(
                matches!(next_message(&stream).await, StreamMessage::MarketPriceDelta(_)),
                "{name}: delta {n} did not arrive as MarketPriceDelta"
            );
        }

        // The callback ran before each delta was delivered, so every gap is in by now.
        let mut got = Vec::new();
        while let Ok(gap) = gap_rx.try_recv() {
            got.push((gap.id, gap.expected, gap.received));
        }
        let want_owned: Vec<(String, i64, i64)> = want
            .iter()
            .map(|(id, exp, rec)| ((*id).to_string(), *exp, *rec))
            .collect();
        assert_eq!(got, want_owned, "{name}");
    }
}

#[tokio::test]
async fn gap_count_restarts_after_a_reconnect() {
    let (gap_tx, mut gap_rx) = mpsc::unbounded_channel::<StreamGap>();
    let (server, stream, mut conn1) = open_mux_with(|req| {
        fast_reconnect(req).on_gap(move |gap| {
            let _ = gap_tx.send(gap);
        })
    })
    .await;

    let (sub, _) = subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    read_messages(&stream, 1).await;

    for n in 1..=5 {
        conn1.send(price_delta(sub.id(), n));
        next_message(&stream).await;
    }
    assert!(gap_rx.try_recv().is_err(), "unexpected gaps before reconnect");

    conn1.drop_connection();
    let mut conn2 = server.next().await;
    let _ = conn2.expect().await;
    conn2.send(r#"{"type":"subscribed","id":"markets-1","sequence":1}"#);

    // A new connection numbers its deltas from 1 again: that is not a gap.
    conn2.send(price_delta(sub.id(), 1));
    conn2.send(price_delta(sub.id(), 2));
    read_messages(&stream, 3).await;
    assert!(gap_rx.try_recv().is_err(), "gap reported on restart at 1");

    // The count is live again after the restart.
    conn2.send(price_delta(sub.id(), 4));
    next_message(&stream).await;
    let gap = gap_rx.try_recv().expect("expected gap after restart");
    assert_eq!((gap.id.as_str(), gap.expected, gap.received), ("markets-1", 3, 4));
}

#[tokio::test]
async fn resync_from_inside_the_gap_callback() {
    let slot: Arc<OnceLock<Arc<MultiplexedStream>>> = Arc::new(OnceLock::new());
    let (resync_tx, mut resync_rx) = mpsc::unbounded_channel();
    let slot_cb = slot.clone();

    let (_server, stream, mut conn) = open_mux_with(|req| {
        req.on_gap(move |gap| {
            let res = slot_cb.get().expect("stream stored").resync(&gap.id);
            let _ = resync_tx.send(res);
        })
    })
    .await;
    let stream = Arc::new(stream);
    let _ = slot.set(stream.clone());

    let (sub, _) = subscribe_ok(
        &stream,
        &mut conn,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    conn.send(price_delta(sub.id(), 1));
    conn.send(price_delta(sub.id(), 3));

    let resync_res = tokio::time::timeout(WAIT, resync_rx.recv())
        .await
        .expect("resync from callback")
        .unwrap();
    assert!(resync_res.is_ok(), "resync from callback = {resync_res:?}");
    assert_eq!(
        conn.expect().await,
        json!({ "action": "resync", "id": "markets-1" })
    );
    // The stream keeps delivering, so the callback did not deadlock it.
    read_messages(&stream, 3).await;
}

// ---- 12. LastDeltaID ----

#[tokio::test]
async fn last_delta_id_tracks_latest_non_empty_position() {
    let (_server, stream, conn) = open_mux().await;
    assert_eq!(stream.last_delta_id(), None);

    let steps = [
        (
            "a snapshot_complete",
            r#"{"type":"snapshot_complete","id":"markets-1","sequence":3,"channel":"markets","delta_last_id":"100","message":"snapshot complete"}"#.to_string(),
            Some("100"),
        ),
        (
            "a frame without one",
            r#"{"type":"snapshot_complete","id":"markets-1","sequence":4,"channel":"markets"}"#.to_string(),
            Some("100"),
        ),
        (
            "a delta",
            r#"{"type":"delta","id":"markets-1","sequence":5,"sub_sequence":1,"delta_last_id":"250","data":{"meta":{"type":"market_price"},"data":{}}}"#.to_string(),
            Some("250"),
        ),
        (
            "a delta without one",
            price_delta("markets-1", 2),
            Some("250"),
        ),
        (
            "an empty one",
            r#"{"type":"snapshot_complete","id":"markets-1","sequence":6,"delta_last_id":""}"#.to_string(),
            Some("250"),
        ),
        ("a snapshot", frame("snapshot_events"), Some("8568710665")),
    ];

    for (name, raw_frame, want) in steps {
        conn.send(raw_frame);
        next_message(&stream).await;
        assert_eq!(stream.last_delta_id().as_deref(), want, "after {name}");
    }
}

// ---- 13 and 14. while the stream reconnects ----

#[tokio::test]
async fn subscribe_while_reconnecting() {
    let (close_tx, mut close_rx) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let (server, stream, conn1) = open_mux_with(|req| {
        fast_reconnect(req).on_close(move |info| {
            let _ = close_tx.send(info);
        })
    })
    .await;
    let stream = Arc::new(stream);

    // Hold the second connection request briefly as a 503, then accept the third.
    let refused_once = Arc::new(AtomicBool::new(false));
    server.refuse(move |n, _| {
        if n == 2 && !refused_once.swap(true, Ordering::SeqCst) {
            Some(Reply::status(503).after(Duration::from_millis(250)))
        } else {
            None
        }
    });

    conn1.drop_connection();
    let _ = tokio::time::timeout(WAIT, close_rx.recv())
        .await
        .expect("close callback")
        .unwrap();
    server.wait_for_requests(2).await;
    assert_eq!(stream.state(), StreamState::Reconnecting);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new().sport_ids([4]))
                .await
        }
    });
    wait_for("subscribe to be registered", || {
        stream.subscription_ids().len() == 1
    })
    .await;

    let mut conn2 = server.next().await;
    assert_eq!(
        conn2.expect().await,
        json!({
            "action": "subscribe",
            "id": "markets-1",
            "channel": "markets",
            "params": { "sport_ids": [4] }
        })
    );
    // It is sent once, not again by the reconnect logic.
    conn2.expect_nothing().await;
    conn2.send(r#"{"type":"subscribed","id":"markets-1","sequence":1}"#);

    let sub = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap()
        .expect("subscribe succeeded");
    assert_eq!(sub.id(), "markets-1");
    assert_eq!(server.request_count(), 3);
}

#[tokio::test]
async fn actions_while_reconnecting() {
    let (close_tx, mut close_rx) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let delay = Duration::from_millis(400);
    let (server, stream, mut conn1) = open_mux_with(|req| {
        req.reconnect_initial_delay(delay)
            .reconnect_max_delay(delay)
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
    })
    .await;

    subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Markets,
        SubscriptionParams::new(),
    )
    .await;
    subscribe_ok(
        &stream,
        &mut conn1,
        None,
        Channel::Scores,
        SubscriptionParams::new(),
    )
    .await;

    conn1.drop_connection();
    let _ = tokio::time::timeout(WAIT, close_rx.recv())
        .await
        .expect("close callback")
        .unwrap();
    wait_for_state(&stream, StreamState::Reconnecting).await;

    for (name, res) in [
        ("snapshot", stream.snapshot("markets-1")),
        (
            "resync_with",
            stream.resync_with("markets-1", &SubscriptionParams::new().snapshot(true)),
        ),
    ] {
        let err = res.unwrap_err();
        let Error::StreamAction(action) = &err else {
            panic!("{name}: got {err:?}, want StreamAction");
        };
        assert_eq!(action.subscription_id.as_deref(), Some("markets-1"), "{name}");
        assert_eq!(action.message, "the stream is not connected", "{name}");
    }

    let err = stream.request_usage().unwrap_err();
    let Error::StreamAction(action) = &err else {
        panic!("request_usage: got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id, None);
    assert_eq!(action.message, "the stream is not connected");

    // An unknown id is still reported as such.
    let err = stream.snapshot("ghost").unwrap_err();
    let Error::StreamAction(action) = &err else {
        panic!("snapshot ghost: got {err:?}, want StreamAction");
    };
    assert_eq!(action.code.as_deref(), Some("not_found"));

    // Unsubscribe works offline: it only forgets, so the next connection does not subscribe.
    stream.unsubscribe("scores-2");

    let mut conn2 = server.next().await;
    let got = conn2.expect().await;
    assert_eq!(got["id"], "markets-1");
    assert_eq!(got["action"], "subscribe");
    conn2.expect_nothing().await;
}

// ---- 15. endings ----

#[tokio::test]
async fn close_while_subscribe_waits() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);
    assert_eq!(stream.state(), StreamState::Open);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;

    stream.close().await;
    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap_err_or_panic();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(action.message, "the stream was closed");

    assert_eq!(conn.close_status().await, Some(1000));
    assert_eq!(stream.state(), StreamState::Closed);

    assert!(matches!(
        stream
            .subscribe(Channel::Markets, SubscriptionParams::new())
            .await,
        Err(Error::StreamClosed)
    ));
    assert!(matches!(
        stream
            .subscribe_with_id("x", Channel::Markets, SubscriptionParams::new())
            .await,
        Err(Error::StreamClosed)
    ));
    assert!(stream.next().await.is_none());
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn stream_ends_while_subscribe_waits() {
    let (_server, stream, mut conn) = open_mux_with(fast_reconnect).await;
    let stream = Arc::new(stream);

    let handle = tokio::spawn({
        let stream = stream.clone();
        async move {
            stream
                .subscribe(Channel::Markets, SubscriptionParams::new())
                .await
        }
    });
    let _ = conn.expect().await;
    conn.close(1008, "quota_exceeded:do_not_reconnect_until_reset");

    let err = tokio::time::timeout(WAIT, handle)
        .await
        .expect("subscribe returned")
        .unwrap_err_or_panic();
    let Error::StreamAction(action) = &err else {
        panic!("got {err:?}, want StreamAction");
    };
    assert_eq!(action.subscription_id.as_deref(), Some("markets-1"));
    assert_eq!(
        action.message,
        "the stream ended: the stream closed with code 1008 (quota_exceeded:do_not_reconnect_until_reset) and will not reconnect"
    );

    // The reader yields the StreamEnded error.
    let (end_err, _) = next_error(&*stream).await;
    let Error::StreamEnded(ended) = &end_err else {
        panic!("next_error = {end_err:?}, want StreamEnded");
    };
    assert_eq!(ended.code, 1008);
    assert_eq!(ended.reason, "quota_exceeded:do_not_reconnect_until_reset");

    // A later subscribe fails with StreamClosed.
    assert!(matches!(
        stream
            .subscribe(Channel::Markets, SubscriptionParams::new())
            .await,
        Err(Error::StreamClosed)
    ));
    assert_eq!(stream.state(), StreamState::Closed);
}

// ---- 16. a full typed flow from captured frames ----

#[tokio::test]
async fn typed_flow_from_captured_frames() {
    let (_server, stream, conn) = open_mux().await;
    let names = [
        "subscribed",
        "snapshot_events",
        "snapshot_plays_1",
        "snapshot_futures",
        "snapshot_complete",
        "delta_market_price_main_line",
        "delta_score_with_transition",
        "delta_play_football",
        "delta_game_stats",
        "resync_ack",
        "resume_complete",
        "snapshot_error",
        "usage",
        "error_unknown_action",
    ];
    for name in names {
        conn.send(frame(name));
    }
    let messages = read_messages(&stream, names.len()).await;

    for (i, name) in names.iter().enumerate() {
        assert_eq!(messages[i].raw(), frame(name), "{name}: raw mismatch");
    }

    let StreamMessage::Subscribed(f) = &messages[0] else {
        panic!("0: {:?}", messages[0]);
    };
    assert_eq!(f.id, "plays-1");
    assert_eq!(f.message.as_deref(), Some("subscribed to plays"));
    assert_eq!(f.sequence, 1);

    let StreamMessage::EventsSnapshot(f) = &messages[1] else {
        panic!("1: {:?}", messages[1]);
    };
    assert_eq!(f.id, "scores-1");
    assert_eq!(f.channel, "scores");
    assert_eq!(f.delta_last_id.as_deref(), Some("8568710665"));
    assert_eq!(f.data.events.len(), 2);
    assert_eq!(f.sequence, 8);
    assert_eq!(f.scope.get("date"), Some(&json!("2026-12-06")));
    assert_eq!(
        f.data.events[0].event_id.as_deref(),
        Some("cb4897fb4aa56f220358d1af214f1fec")
    );

    let StreamMessage::PlaysSnapshot(f) = &messages[2] else {
        panic!("2: {:?}", messages[2]);
    };
    assert_eq!(f.id, "plays-1");
    assert_eq!(f.channel, "plays");
    assert_eq!(
        f.data.event_id.as_deref(),
        Some("cb4897fb4aa56f220358d1af214f1fec")
    );
    assert_eq!(f.data.plays.len(), 4);
    let cursor = f.cursor.expect("plays cursor");
    assert_eq!(
        (cursor.count, cursor.oldest_sequence, cursor.newest_sequence),
        (5, 937, 941)
    );

    let StreamMessage::FuturesSnapshot(f) = &messages[3] else {
        panic!("3: {:?}", messages[3]);
    };
    assert_eq!(f.id, "futures-1");
    assert_eq!(f.channel, "futures");
    assert_eq!(f.data.events.len(), 2);
    assert_eq!(
        f.data.events[0].event_id.as_deref(),
        Some("c2350a6f0a576fe0eb0bc905738ebbc9")
    );

    let StreamMessage::SnapshotComplete(f) = &messages[4] else {
        panic!("4: {:?}", messages[4]);
    };
    assert_eq!(f.id, "plays-1");
    assert_eq!(f.channel, "plays");
    assert_eq!(f.delta_last_id.as_deref(), Some("8568710041"));
    assert_eq!(f.message.as_deref(), Some("snapshot complete"));
    assert_eq!(f.sequence, 3);

    let StreamMessage::MarketPriceDelta(f) = &messages[5] else {
        panic!("5: {:?}", messages[5]);
    };
    assert_eq!(f.id, "markets-nfl");
    assert_eq!(f.sub_sequence, 1);
    assert_eq!(f.sequence, 4);
    assert_eq!(f.delta_last_id.as_deref(), Some("8569554933"));
    assert_eq!(f.meta.type_, "market_price");
    assert_eq!(f.meta.version.as_deref(), Some("v2"));
    assert_eq!(f.meta.timestamp, Some(1796579775));
    assert_eq!(f.data.price.as_deref(), Some("+300"));
    assert_eq!(
        f.data.event_id.as_deref(),
        Some("a98eb4957ee1709e9edc53edda0540cf")
    );

    let StreamMessage::ScoreDelta(f) = &messages[6] else {
        panic!("6: {:?}", messages[6]);
    };
    assert_eq!(f.id, "live-nfl");
    assert_eq!(f.sub_sequence, 149);
    assert_eq!(f.meta.type_, "score");
    assert_eq!(f.data.event_status.as_deref(), Some("STATUS_IN_PROGRESS"));
    assert_eq!(
        f.data.event_id.as_deref(),
        Some("a98eb4957ee1709e9edc53edda0540cf")
    );
    assert!(f.data.transition.is_some(), "score delta lost its transition");

    let StreamMessage::PlayDelta(f) = &messages[7] else {
        panic!("7: {:?}", messages[7]);
    };
    assert_eq!(f.id, "live-nfl");
    assert_eq!(f.sub_sequence, 8);
    assert_eq!(f.meta.type_, "play");
    assert_eq!(f.data.sequence, Some(2));
    assert_eq!(
        f.data.event_id.as_deref(),
        Some("4085771b5f3b7ada0609054fc017a3c3")
    );

    let StreamMessage::GameStatsDelta(f) = &messages[8] else {
        panic!("8: {:?}", messages[8]);
    };
    assert_eq!(f.id, "stats-nfl");
    assert_eq!(f.sub_sequence, 17);
    assert_eq!(f.meta.type_, "game_stats");
    assert_eq!(
        f.data.event_id.as_deref(),
        Some("196dbdff95bc0c8df21d3cfb8c4f5ce8")
    );
    assert_eq!(f.data.sport_id, Some(2));
    assert_eq!(f.data.complete, Some(false));

    let StreamMessage::ResyncAck(f) = &messages[9] else {
        panic!("9: {:?}", messages[9]);
    };
    assert_eq!(f.id, "scores-1");
    assert_eq!(f.sequence, 29);
    assert!(f.message.as_deref().is_some_and(|m| !m.is_empty()));

    let StreamMessage::ResumeComplete(f) = &messages[10] else {
        panic!("10: {:?}", messages[10]);
    };
    assert_eq!(f.id, "plays-2");
    assert_eq!(f.sequence, 39);
    assert_eq!(f.cursors.get("cb4897fb4aa56f220358d1af214f1fec"), Some(&941));

    let StreamMessage::SnapshotError(f) = &messages[11] else {
        panic!("11: {:?}", messages[11]);
    };
    assert_eq!(f.id, "plays-3");
    assert_eq!(f.code, "missing_snapshot_params");
    assert_eq!(f.sequence, 46);
    assert!(!f.message.is_empty());

    let StreamMessage::Usage(f) = &messages[12] else {
        panic!("12: {:?}", messages[12]);
    };
    assert_eq!(f.data.used, Some(12500));
    assert_eq!(f.data.remaining, Some(987500));
    assert_eq!(f.data.limit, Some(1000000));
    assert_eq!(f.data.period.as_deref(), Some("monthly"));
    assert_eq!(f.data.connection_datapoints, Some(25));
    assert_eq!(f.meta.type_, "usage");

    let StreamMessage::Error(f) = &messages[13] else {
        panic!("13: {:?}", messages[13]);
    };
    assert_eq!(f.id, None);
    assert_eq!(f.code, "unknown_action");
    assert_eq!(f.message, "unknown action: bogus");

    // The deltas moved the delta position along, and the last frame to carry one set it.
    assert_eq!(stream.last_delta_id().as_deref(), Some("8570724505"));
    expect_no_message(&stream).await;
}

// ---- 17. concurrency ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_use_across_tasks() {
    let (_server, stream, mut conn) = open_mux().await;
    let stream = Arc::new(stream);

    // The server answers every subscribe, follows it with deltas, and confirms every unsubscribe.
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let server_task = tokio::spawn(async move {
        loop {
            let action = tokio::select! {
                biased;
                _ = stop_rx.changed() => break,
                action = conn.expect() => action,
            };
            let kind = action["action"].as_str().unwrap_or("");
            let id = action["id"].as_str().unwrap_or("");
            match kind {
                "subscribe" => {
                    conn.send(json!({ "type": "subscribed", "id": id, "sequence": 1 }).to_string());
                    for n in 1..=3 {
                        conn.send(price_delta(id, n));
                    }
                }
                "unsubscribe" => {
                    conn.send(
                        json!({
                            "type": "unsubscribed",
                            "id": id,
                            "message": "subscription removed"
                        })
                        .to_string(),
                    );
                }
                _ => {}
            }
        }
    });

    let reader_task = tokio::spawn({
        let stream = stream.clone();
        async move {
            while let Some(item) = stream.next().await {
                item.expect("stream message ok");
            }
        }
    });

    let mut workers = Vec::new();
    for _ in 0..8 {
        let stream = stream.clone();
        workers.push(tokio::spawn(async move {
            for i in 0..10 {
                let sub = stream
                    .subscribe(Channel::Markets, SubscriptionParams::new().sport_ids([4]))
                    .await
                    .expect("subscribe succeeds");
                let _ = stream.snapshot(sub.id());
                let _ = stream.resync(sub.id());
                let _ = stream.request_usage();
                let _ = stream.last_delta_id();
                let _ = stream.subscription_ids();
                stream.unsubscribe("nobody");
                if i % 2 == 0 {
                    sub.unsubscribe();
                } else {
                    stream.unsubscribe(sub.id());
                }
            }
        }));
    }
    for worker in workers {
        tokio::time::timeout(WAIT, worker)
            .await
            .expect("worker finished")
            .unwrap();
    }

    // Close lands while more subscribes are in flight.
    let mut late = Vec::new();
    for _ in 0..4 {
        let stream = stream.clone();
        late.push(tokio::spawn(async move {
            loop {
                if stream
                    .subscribe(Channel::Scores, SubscriptionParams::new())
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(10)).await;

    let _ = stop_tx.send(true);
    tokio::time::timeout(WAIT, server_task)
        .await
        .expect("server task finished")
        .unwrap();

    tokio::time::timeout(WAIT, stream.close())
        .await
        .expect("close finished");

    for task in late {
        tokio::time::timeout(WAIT, task)
            .await
            .expect("late subscriber finished")
            .unwrap();
    }
    tokio::time::timeout(WAIT, reader_task)
        .await
        .expect("reader finished")
        .unwrap();
}
