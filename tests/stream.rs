//! The life of a stream, against a local WebSocket server: what it sends to connect, which
//! messages it delivers, and when it reconnects or ends.
//!
//! `src/stream/connection.rs` decides what follows each kind of close, and its own tests cover
//! that. These check that the decision gets the right facts and is carried out.

mod support;

use std::time::{Duration, Instant};

use futures_util::FutureExt;
use support::server::{Reply, KEY_HEADER};
use support::ws::{error, message, WsConn, WsServer};
use support::{invalid, within, TEST_KEY};
use therundown::stream::{MarketsStreamRequest, Stream, StreamCloseInfo, StreamMessage, StreamState};
use therundown::{Error, RateLimitType, VERSION};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tokio::time::sleep;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Every call of `on_close`, with the time it was made.
type Closes = UnboundedReceiver<(StreamCloseInfo, Instant)>;

/// Opens a markets stream that reconnects fast.
async fn open(
    server: &WsServer,
    configure: impl FnOnce(MarketsStreamRequest) -> MarketsStreamRequest,
) -> (Stream, WsConn, Closes) {
    let (sender, closes) = unbounded_channel();
    let request = server
        .client()
        .stream()
        .markets()
        .reconnect_initial_delay(ms(20))
        .reconnect_max_delay(ms(40))
        .on_close(move |info| drop(sender.send((info, Instant::now()))));
    let stream = configure(request).connect().await.unwrap();
    (stream, server.next().await, closes)
}

/// A usage message with a number to tell it by.
fn usage(number: i64) -> String {
    format!(r#"{{"meta":{{"type":"usage"}},"data":{{"used":{number}}}}}"#)
}

/// The number of the next message.
async fn number(stream: &Stream) -> i64 {
    match message(stream.next()).await {
        StreamMessage::Usage(usage) => usage.data.used.unwrap(),
        other => panic!("{other:?}"),
    }
}

const HEARTBEAT: &str = r#"{"meta":{"type":"heartbeat"},"data":{"now":"2026-12-06T17:46:29Z"}}"#;

#[tokio::test]
async fn a_stream_delivers_messages_until_it_is_closed() {
    let server = WsServer::start().await;
    let (stream, mut connection, mut closes) = open(&server, |request| request.buffer(1 << 24)).await;
    assert_eq!(stream.state(), StreamState::Open);

    // A `next` that is dropped while it waits takes no message with it.
    assert!(stream.next().now_or_never().is_none());
    // Heartbeats are hidden unless they are asked for.
    connection.send(HEARTBEAT);
    for n in 1..=3 {
        connection.send(usage(n));
    }
    assert_eq!(number(&stream).await, 1);
    // Two readers share the messages.
    assert_eq!(tokio::join!(number(&stream), number(&stream)), (2, 3));

    stream.close().await;
    // The close handshake is done by now, so there is nothing to wait for.
    assert_eq!(connection.close_status().now_or_never(), Some(Some(1000)));
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(
        closes.try_recv().is_err(),
        "on_close ran for the caller's own close"
    );
}

#[tokio::test]
async fn what_each_stream_sends_to_connect() {
    let server = WsServer::start().await;
    let client = server
        .builder()
        .query("extra", "a b")
        .header("X-Custom", "1")
        // The key has its own setting, and the rest belong to the WebSocket handshake.
        .header(KEY_HEADER, "intruder")
        .header("Host", "intruder")
        .header("Connection", "close")
        .header("Upgrade", "h2c")
        .header("Sec-WebSocket-Version", "99")
        .header("Sec-WebSocket-Key", "intruder")
        .build()
        .unwrap();
    let streams = client.stream();

    let markets = streams
        .markets()
        .sport_ids([9])
        .sport_ids([2, 4])
        .event_ids(["abc", "def"])
        .market_ids([1, 2, 3])
        .affiliate_ids([19, 23])
        .main_line(true)
        .include_live(false)
        .exclude_liquidity_only(true)
        .exclude_alternates_affiliate_ids([19])
        .usage_interval(Duration::from_secs(30));
    markets.connect().await.unwrap();
    let v1 = streams
        .v1()
        .affiliate_ids([0, 19])
        .sport_ids([2])
        .event_ids(["abc"])
        .date("2026-12-06")
        .v2_prices(false);
    v1.connect().await.unwrap();
    let multiplexed = streams.multiplexed().usage_interval(Duration::ZERO);
    multiplexed.connect().await.unwrap();
    // Nothing is sent for a setting that is left alone, emptied or set to its default.
    let markets = streams.markets().main_line(true).main_line(false);
    let markets = markets.exclude_liquidity_only(false).sport_ids([2]).sport_ids([]);
    markets.connect().await.unwrap();
    let v1 = streams.v1().v2_prices(false).v2_prices(true).date("");
    v1.connect().await.unwrap();
    streams.multiplexed().connect().await.unwrap();

    let agent = format!("therundown-rust/{VERSION}");
    for (n, (path, query)) in [
        (
            "/api/v2/ws/markets",
            "sport_ids=2%2C4&event_ids=abc%2Cdef&market_ids=1%2C2%2C3&affiliate_ids=19%2C23&main_line=true&include_live=false&exclude_liquidity_only=true&exclude_alternates_affiliate_ids=19&usage_frames=30&extra=a%20b",
        ),
        (
            "/api/v1/ws",
            "affiliate_ids=0%2C19&sport_ids=2&event_ids=abc&date=2026-12-06&v2_prices=0&extra=a%20b",
        ),
        ("/api/v2/ws", "usage_frames=0&extra=a%20b"),
        ("/api/v2/ws/markets", "extra=a%20b"),
        ("/api/v1/ws", "extra=a%20b"),
        ("/api/v2/ws", "extra=a%20b"),
    ]
    .into_iter()
    .enumerate()
    {
        let request = server.request(n);
        assert_eq!((request.path.as_str(), request.raw_query.as_str()), (path, query));
        for (name, value) in [
            ("x-custom", "1"),
            (KEY_HEADER, TEST_KEY),
            ("user-agent", &agent),
            ("host", server.url.trim_start_matches("http://")),
            ("connection", "Upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
        ] {
            assert_eq!(request.header_values(name), [value], "{name}");
        }
        assert_ne!(request.header("sec-websocket-key"), Some("intruder"));
    }
}

#[tokio::test]
async fn settings_that_are_not_valid() {
    let server = WsServer::start().await;
    let client = server.client();
    let markets = || client.stream().markets();
    let delay = "the reconnect delay must be positive";
    let buffer = "the stream buffer must be from 1 to 16777216 messages";
    for (request, problem) in [
        (markets().reconnect_initial_delay(Duration::ZERO), delay),
        (markets().reconnect_max_delay(Duration::ZERO), delay),
        (
            markets().reconnect_max_attempts(0),
            "the reconnect attempts must be at least 1",
        ),
        (
            markets().connect_timeout(Duration::ZERO),
            "the connect timeout must be positive",
        ),
        (markets().buffer(0), buffer),
        (markets().buffer((1 << 24) + 1), buffer),
        (
            markets().usage_interval(ms(1500)),
            "the usage interval must be a whole number of seconds, or zero for off",
        ),
        // The first problem is the one that is reported.
        (markets().buffer(0).reconnect_max_attempts(0), buffer),
    ] {
        assert_eq!(invalid(request.connect().await), problem);
    }
    let request = client.stream().multiplexed().subscribe_timeout(Duration::ZERO);
    assert_eq!(
        invalid(request.connect().await),
        "the subscribe timeout must be positive"
    );
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn a_refused_first_connection() {
    let server = WsServer::start().await;
    server.refuse(|_, _| {
        let body =
            r#"{"message":"a higher plan is needed","required_tier":"ultra","upgrade_url":"/pricing"}"#;
        Some(Reply::json(403, body).header("CF-Ray", "ray-123"))
    });
    let err = server.client().stream().markets().connect().await.unwrap_err();
    let api = err.as_api().unwrap();
    assert_eq!(
        (api.status, api.method.as_str(), api.path.as_str()),
        (403, "GET", "/api/v2/ws/markets")
    );
    assert_eq!(api.message, "a higher plan is needed");
    assert_eq!(api.required_tier.as_deref(), Some("ultra"));
    assert_eq!(api.upgrade_url.as_deref(), Some("https://therundown.io/pricing"));
    assert_eq!(api.request_id.as_deref(), Some("ray-123"));
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn the_first_connection_gets_five_attempts() {
    let server = WsServer::start().await;
    server.refuse(|attempt, _| (attempt != 3).then(|| Reply::status(503)));
    open(&server, |request| request).await;
    assert_eq!(server.request_count(), 3);

    let request = server.client().stream().markets();
    let err = request
        .reconnect_initial_delay(ms(5))
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(server.request_count(), 3 + 5);
}

#[tokio::test]
async fn a_first_connection_that_takes_too_long() {
    let server = WsServer::start().await;
    server.delay_accept(Duration::from_secs(60));
    let request = server.client().stream().markets();
    let request = request.reconnect_initial_delay(ms(5)).reconnect_max_attempts(2);
    let err = request.connect_timeout(ms(50)).connect().await.unwrap_err();
    assert!(err.is_timeout());
    assert_eq!(
        err.to_string(),
        "therundown: could not open the stream after 2 attempts: the stream did not connect within 50ms. \
         Check the API key and that the plan includes WebSocket access."
    );
}

#[tokio::test]
async fn a_reconnect_the_server_asks_for_is_immediate() {
    let server = WsServer::start().await;
    let (sender, mut opens) = unbounded_channel();
    let (stream, first, mut closes) = open(&server, |request| {
        // Any other reconnect would come too late for this test.
        let minute = Duration::from_secs(60);
        let request = request
            .reconnect_initial_delay(minute)
            .reconnect_max_delay(minute);
        request.on_open(move |again| sender.send(again).unwrap())
    })
    .await;
    first.send(usage(1));
    first.close(1001, "max_lifetime:reconnect_normally");
    let second = server.next().await;
    second.send(usage(2));

    assert_eq!([number(&stream).await, number(&stream).await], [1, 2]);
    assert_eq!(stream.state(), StreamState::Open);
    assert_eq!((opens.try_recv(), opens.try_recv()), (Ok(false), Ok(true)));
    let (info, _) = closes.try_recv().unwrap();
    assert_eq!((info.code, info.will_reconnect), (1001, true));
    assert_eq!(info.reason, "max_lifetime:reconnect_normally");
    assert!(info.retry_in <= ms(250), "{info:?}");
}

#[tokio::test]
async fn the_wait_doubles_until_a_connection_lasts() {
    let server = WsServer::start().await;
    let stable = Duration::from_secs(1);
    let (_stream, mut connection, mut closes) =
        open(&server, |request| request.reconnect_stable_after(stable)).await;
    for (lost, nominal) in [20, 40, 40, 20].into_iter().enumerate() {
        if lost == 3 {
            sleep(stable + ms(100)).await;
        }
        connection.drop_connection();
        let (info, closed_at) = within(closes.recv()).await.unwrap();
        assert_eq!(
            (info.code, info.reason.as_str(), info.will_reconnect),
            (1006, "", true)
        );
        // The wait varies by up to a quarter.
        let (shortest, longest) = (ms(nominal).mul_f64(0.75), ms(nominal).mul_f64(1.25));
        assert!(
            (shortest..=longest).contains(&info.retry_in),
            "loss {lost}: {info:?}"
        );
        connection = server.next().await;
        assert!(server.request(lost + 1).at - closed_at >= info.retry_in);
    }
}

#[tokio::test]
async fn closes_that_end_the_stream() {
    type Case = (
        fn(MarketsStreamRequest) -> MarketsStreamRequest,
        fn(&WsConn),
        (u16, &'static str),
        &'static str,
    );
    let cases: [Case; 3] = [
        (
            |request| request,
            |connection| connection.close(1008, "quota_exceeded:do_not_reconnect_until_reset"),
            (1008, "quota_exceeded:do_not_reconnect_until_reset"),
            " (quota_exceeded:do_not_reconnect_until_reset) and will not reconnect",
        ),
        (
            |request| request.reconnect(false),
            |connection| connection.close(1001, "server_draining"),
            (1001, "server_draining"),
            " (server_draining) and will not reconnect",
        ),
        (
            |request| request.reconnect_max_attempts(1),
            WsConn::drop_connection,
            (1006, ""),
            " and could not be restored in 1 attempt: ",
        ),
    ];
    for (configure, end, (code, reason), text) in cases {
        let server = WsServer::start().await;
        let (stream, connection, mut closes) = open(&server, configure).await;
        connection.send(usage(1));
        end(&connection);

        // What arrived before the close comes first, then the error, once.
        assert_eq!(number(&stream).await, 1);
        let err = error(stream.next()).await;
        let Error::StreamEnded(ended) = &err else {
            panic!("{err:?}")
        };
        assert_eq!((ended.code, ended.reason.as_str()), (code, reason));
        let start = format!("therundown: the stream closed with code {code}{text}");
        assert!(err.to_string().starts_with(&start), "{err}");
        assert!(stream.next().await.is_none());
        assert_eq!(stream.state(), StreamState::Closed);

        let (info, _) = closes.try_recv().unwrap();
        assert_eq!((info.code, info.reason.as_str()), (code, reason));
        assert_eq!((info.will_reconnect, info.retry_in), (false, Duration::ZERO));
        assert!(closes.try_recv().is_err(), "on_close ran twice");
        assert_eq!(server.request_count(), 1);
    }
}

#[tokio::test]
async fn a_silent_connection_is_replaced() {
    let server = WsServer::start().await;
    let (stream, first, mut closes) = open(&server, |request| {
        request.heartbeats(true).heartbeat_timeout(ms(1000))
    })
    .await;
    // Heartbeats keep the connection for longer than the limit.
    for _ in 0..12 {
        sleep(ms(100)).await;
        first.send(HEARTBEAT);
        assert_eq!(message(stream.next()).await.message_type(), "heartbeat");
    }
    assert!(closes.try_recv().is_err());

    let (info, _) = within(closes.recv()).await.unwrap();
    assert_eq!(
        (info.code, info.reason.as_str(), info.will_reconnect),
        (1006, "heartbeat_timeout", true)
    );
    server.next().await.send(usage(1));
    assert_eq!(number(&stream).await, 1);

    // Zero turns the check off.
    let (_stream, _connection, mut closes) =
        open(&server, |request| request.heartbeat_timeout(Duration::ZERO)).await;
    sleep(ms(100)).await;
    assert!(closes.try_recv().is_err());
}

#[tokio::test]
async fn too_many_unread_messages_end_the_stream() {
    let server = WsServer::start().await;
    let (stream, mut connection, _closes) = open(&server, |request| request.buffer(2)).await;
    for n in 1..=3 {
        connection.send(usage(n));
    }
    assert_eq!(connection.close_status().await, None);
    assert_eq!([number(&stream).await, number(&stream).await], [1, 2]);
    assert!(matches!(
        error(stream.next()).await,
        Error::StreamBufferOverflow(2)
    ));
    assert!(stream.next().await.is_none());
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn a_rate_limit_on_a_reconnect() {
    let server = WsServer::start().await;
    // Too many connections at once is a state that passes. A spent daily limit is not.
    server.refuse(|attempt, _| match attempt {
        1 | 4 => None,
        2 | 3 => Some(Reply::json(429, r#"{"error":"connection limit reached"}"#)),
        _ => Some(Reply::json(429, r#"{"error":"daily limit reached"}"#)),
    });
    let (stream, first, _closes) = open(&server, |request| request).await;
    first.drop_connection();
    server.next().await.drop_connection();
    let err = error(stream.next()).await;
    assert_eq!(err.as_api().unwrap().limit_type, Some(RateLimitType::Daily));
    assert_eq!(server.request_count(), 5);
}
