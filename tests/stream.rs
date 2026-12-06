//! End-to-end tests for the WebSocket streams, ported from the Go SDK's
//! `stream_test.go` and `stream_more_test.go`.
//!
//! Every test runs against a local WebSocket server and uses explicit short reconnect delays
//! where reconnection is exercised. Deterministic arithmetic for backoff and jitter is
//! unit-tested in `src/stream/connection.rs`; this file verifies the end-to-end stream
//! behavior through the public API.

mod support;

use std::collections::HashMap;
use std::error::Error as StdError;
use std::ffi::OsString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use support::server::{dead_url, read_request, Reply};
use support::ws::{frame, next_error, next_message, WsServer, WAIT};
use support::TEST_KEY;
use therundown::stream::{StreamCloseInfo, StreamMessage, StreamState};
use therundown::{Client, Error, RateLimitType, VERSION};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const PRIMARY_KEY_ENV: &str = "THERUNDOWN_API_KEY";
const FALLBACK_KEY_ENV: &str = "RUNDOWN_KEY";
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct EnvGuard {
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl EnvGuard {
    fn clear() -> EnvGuard {
        let saved = [PRIMARY_KEY_ENV, FALLBACK_KEY_ENV]
            .iter()
            .map(|name| (*name, std::env::var_os(name)))
            .collect();
        std::env::remove_var(PRIMARY_KEY_ENV);
        std::env::remove_var(FALLBACK_KEY_ENV);
        EnvGuard { saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, value) in &self.saved {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

async fn recv_within<T>(rx: &mut mpsc::UnboundedReceiver<T>, what: &str) -> T {
    match tokio::time::timeout(WAIT, rx.recv()).await {
        Ok(Some(value)) => value,
        Ok(None) => panic!("channel closed while waiting for {what}"),
        Err(_) => panic!("timed out waiting for {what}"),
    }
}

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

fn fast_markets(client: &Client) -> therundown::stream::MarketsStreamRequest {
    client
        .stream()
        .markets()
        .reconnect_initial_delay(Duration::from_millis(15))
        .reconnect_max_delay(Duration::from_millis(40))
}

fn assert_between(what: &str, got: Duration, low: Duration, high: Duration) {
    assert!(
        got + Duration::from_millis(1) >= low,
        "{what}: {got:?} is shorter than {low:?}"
    );
    assert!(got <= high, "{what}: {got:?} is longer than {high:?}");
}

// ---------------------------------------------------------------------------------------
// Markets stream lifecycle, query parameters, auth, and options
// ---------------------------------------------------------------------------------------

// Go: TestMarketsStreamOpensReadsAndCloses
#[tokio::test]
async fn markets_stream_opens_reads_and_closes() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .markets()
        .sport_ids([2, 4])
        .event_ids(["abc", "def"])
        .market_ids([1, 2, 3])
        .affiliate_ids([19, 23])
        .main_line(true)
        .include_live(false)
        .exclude_liquidity_only(true)
        .exclude_alternates_affiliate_ids([19])
        .usage_interval(Duration::from_secs(30))
        .connect()
        .await
        .unwrap();

    assert_eq!(stream.state(), StreamState::Open);
    let mut conn = server.next().await;

    let request = server.request(0);
    assert_eq!(request.path, "/api/v2/ws/markets");
    let want_query = "sport_ids=2%2C4&event_ids=abc%2Cdef&market_ids=1%2C2%2C3&affiliate_ids=19%2C23&main_line=true&include_live=false&exclude_liquidity_only=true&exclude_alternates_affiliate_ids=19&usage_frames=30";
    assert_eq!(request.raw_query, want_query);
    assert_eq!(request.header("x-therundown-key"), Some(TEST_KEY));
    assert_eq!(
        request.header("user-agent"),
        Some(format!("therundown-rust/{VERSION}").as_str())
    );

    let main_line_frame = frame("markets_price_main_line");
    conn.send(main_line_frame.clone());
    conn.send(frame("markets_heartbeat"));
    conn.send(frame("markets_usage"));

    let first = next_message(&stream).await;
    let StreamMessage::MarketPrice(price) = &first else {
        panic!("first message is not a price message: {first:?}");
    };
    assert_eq!(first.message_type(), "market_price");
    assert_eq!(price.meta.type_, "market_price");
    assert_eq!(price.meta.version.as_deref(), Some("v2"));
    assert_eq!(price.meta.timestamp, Some(1796580492));
    assert_eq!(price.data.price.as_deref(), Some("+111"));
    assert_eq!(price.data.line.as_deref(), Some("Cincinnati Bengals"));
    assert_eq!(price.data.affiliate_id, Some(31));
    assert_eq!(price.data.is_main_line, Some(true));
    assert_eq!(price.raw(), main_line_frame);

    // Heartbeats are hidden by default, so the usage message is next.
    let second = next_message(&stream).await;
    let StreamMessage::Usage(usage) = &second else {
        panic!("second message is not a usage message: {second:?}");
    };
    assert_eq!(usage.data.remaining, Some(987500));
    assert_eq!(usage.data.period.as_deref(), Some("monthly"));

    let started = Instant::now();
    stream.close().await;
    let took = started.elapsed();
    assert!(took < Duration::from_secs(2), "close took {took:?}");
    assert_eq!(conn.close_status().await, Some(1000));
    assert!(stream.next().await.is_none());
    assert_eq!(stream.state(), StreamState::Closed);

    // Closing a second time is safe.
    stream.close().await;
}

// Go: TestStreamQueryAuthPutsTheKeyLastAndSendsNoHeader
#[tokio::test]
async fn query_auth_puts_the_key_last_and_sends_no_header() {
    let server = WsServer::start().await;
    let client = server.builder().query_auth(true).build().unwrap();
    let stream = client.stream().markets().sport_ids([4]).connect().await.unwrap();

    let request = server.request(0);
    assert_eq!(request.raw_query, format!("sport_ids=4&key={TEST_KEY}"));
    assert_eq!(request.header("x-therundown-key"), None);

    stream.close().await;
}

// Go: TestStreamNeedsAKeyAndValidOptions
#[tokio::test]
async fn stream_needs_a_key_and_valid_options() {
    let server = WsServer::start().await;

    {
        let _lock = ENV_LOCK.lock().await;
        let _guard = EnvGuard::clear();
        let keyless = Client::builder()
            .base_url(&server.url)
            .max_retries(0)
            .build()
            .unwrap();

        let err = keyless.stream().markets().connect().await.unwrap_err();
        assert!(matches!(err, Error::MissingApiKey), "markets: {err:?}");

        let err = keyless.stream().v1().connect().await.unwrap_err();
        assert!(matches!(err, Error::MissingApiKey), "v1: {err:?}");

        let err = keyless.stream().multiplexed().connect().await.unwrap_err();
        assert!(matches!(err, Error::MissingApiKey), "multiplexed: {err:?}");
    }

    let client = server.client();
    let over_max_buffer = (1usize << 24) + 1;

    let cases = [
        (
            "zero reconnect initial delay",
            client
                .stream()
                .markets()
                .reconnect_initial_delay(Duration::ZERO)
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "zero reconnect max delay",
            client
                .stream()
                .markets()
                .reconnect_max_delay(Duration::ZERO)
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "zero reconnect attempts",
            client
                .stream()
                .markets()
                .reconnect_max_attempts(0)
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "zero connect timeout",
            client
                .stream()
                .markets()
                .connect_timeout(Duration::ZERO)
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "zero buffer",
            client.stream().markets().buffer(0).connect().await.unwrap_err(),
        ),
        (
            "buffer above max",
            client
                .stream()
                .markets()
                .buffer(over_max_buffer)
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "fractional usage interval",
            client
                .stream()
                .markets()
                .usage_interval(Duration::from_millis(1500))
                .connect()
                .await
                .unwrap_err(),
        ),
        (
            "zero subscribe timeout",
            client
                .stream()
                .multiplexed()
                .subscribe_timeout(Duration::ZERO)
                .connect()
                .await
                .unwrap_err(),
        ),
    ];

    for (name, err) in cases {
        assert!(
            matches!(err, Error::InvalidArgument(_)),
            "{name}: got {err:?}, want Error::InvalidArgument"
        );
    }

    // A zero heartbeat timeout is valid in Rust and disables the silence check.
    let stream = client
        .stream()
        .markets()
        .heartbeat_timeout(Duration::ZERO)
        .connect()
        .await
        .unwrap();
    stream.close().await;
    assert_eq!(server.request_count(), 1);
}

// ---------------------------------------------------------------------------------------
// Refusals, connection failures, key redaction, and connect timeouts
// ---------------------------------------------------------------------------------------

// Go: TestStreamRefusedByTheAPI
#[tokio::test]
async fn stream_refused_by_the_api() {
    struct Case {
        name: &'static str,
        status: u16,
        body: &'static str,
        requests: usize,
        check: fn(&Error),
    }

    let cases = [
        Case {
            name: "401 ends the stream at once",
            status: 401,
            body: r#"{"error":"invalid api key"}"#,
            requests: 1,
            check: |err| assert!(err.is_authentication(), "{err:?}"),
        },
        Case {
            name: "403 ends the stream at once",
            status: 403,
            body: r#"{"message":"WebSocket access requires a higher plan","required_tier":"ultra","upgrade_url":"/pricing"}"#,
            requests: 1,
            check: |err| assert!(err.is_permission_denied(), "{err:?}"),
        },
        Case {
            name: "a first 429 ends the stream at once",
            status: 429,
            body: r#"{"error":"connection limit reached"}"#,
            requests: 1,
            check: |err| assert!(err.is_rate_limit(), "{err:?}"),
        },
        Case {
            name: "503 is tried five times",
            status: 503,
            body: r#"{"error":"unavailable"}"#,
            requests: 5,
            check: |err| assert!(err.is_server(), "{err:?}"),
        },
    ];

    for case in cases {
        let server = WsServer::start().await;
        let status = case.status;
        let body = case.body;
        server.refuse(move |_, _| Some(Reply::json(status, body).header("CF-Ray", "ray-123")));

        let err = fast_markets(&server.client()).connect().await.unwrap_err();
        (case.check)(&err);
        let api = err.as_api().unwrap_or_else(|| panic!("{}: {err:?}", case.name));
        assert_eq!(api.status, case.status, "{}", case.name);
        assert_eq!(api.request_id.as_deref(), Some("ray-123"), "{}", case.name);
        assert_eq!(api.path, "/api/v2/ws/markets", "{}", case.name);
        assert_eq!(api.method, "GET", "{}", case.name);
        if case.status == 403 {
            assert_eq!(api.required_tier.as_deref(), Some("ultra"));
            assert_eq!(api.upgrade_url.as_deref(), Some("https://therundown.io/pricing"));
            assert_eq!(api.message, "WebSocket access requires a higher plan");
        }
        assert_eq!(server.request_count(), case.requests, "{}", case.name);
    }
}

#[tokio::test]
async fn transient_refusals_retry_before_opening() {
    for status in [408u16, 500, 502, 503, 504] {
        let server = WsServer::start().await;
        server.refuse(move |attempt, _| {
            if attempt <= 2 {
                Some(Reply::json(status, r#"{"error":"try again"}"#))
            } else {
                None
            }
        });
        let stream = fast_markets(&server.client())
            .connect()
            .await
            .unwrap_or_else(|err| panic!("status {status} should have recovered: {err:?}"));
        assert_eq!(stream.state(), StreamState::Open);
        assert_eq!(server.request_count(), 3, "status {status}");
        stream.close().await;
    }
}

// Go: TestStreamRetriesARefusalThatAsksToWait
#[tokio::test]
async fn retries_a_refusal_that_asks_to_wait() {
    let server = WsServer::start().await;
    server.refuse(|attempt, _| {
        if attempt <= 2 {
            Some(Reply::status(503).header("Retry-After", "0"))
        } else {
            None
        }
    });
    let stream = fast_markets(&server.client()).connect().await.unwrap();
    assert_eq!(server.request_count(), 3);
    stream.close().await;
}

#[tokio::test]
async fn honors_positive_retry_after_on_refusal() {
    let server = WsServer::start().await;
    server.refuse(|attempt, _| {
        if attempt == 1 {
            Some(Reply::status(503).header("Retry-After", "1"))
        } else {
            None
        }
    });
    let started = Instant::now();
    let stream = server
        .client()
        .stream()
        .markets()
        .reconnect_initial_delay(Duration::from_millis(10))
        .reconnect_max_delay(Duration::from_millis(20))
        .connect()
        .await
        .unwrap();
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(950),
        "Retry-After: 1 was not honored, connected in {took:?}"
    );
    assert!(took < Duration::from_secs(3), "took {took:?}");
    assert_eq!(server.request_count(), 2);
    stream.close().await;
}

// Go: TestStreamGivesUpOnALongRetryAfter
#[tokio::test]
async fn gives_up_on_a_long_retry_after() {
    for retry_after in ["121", "3600"] {
        let server = WsServer::start().await;
        server.refuse(move |_, _| Some(Reply::status(503).header("Retry-After", retry_after)));
        let err = fast_markets(&server.client()).connect().await.unwrap_err();
        assert!(err.is_server(), "Retry-After {retry_after}: {err:?}");
        assert_eq!(err.status(), Some(503));
        assert_eq!(server.request_count(), 1, "Retry-After {retry_after}");
    }
}

// Go: TestStreamThatCannotConnect
#[tokio::test]
async fn stream_that_cannot_connect() {
    let url = dead_url().await;
    let client = Client::builder()
        .api_key(TEST_KEY)
        .base_url(url)
        .query_auth(true)
        .max_retries(0)
        .build()
        .unwrap();

    let err = fast_markets(&client).connect().await.unwrap_err();
    assert!(err.is_connection(), "{err:?}");
    let text = err.to_string();
    assert!(
        text.contains("could not open the stream after 5 attempts"),
        "message = {text:?}"
    );
    assert!(text.contains("Check the API key"), "message = {text:?}");
    assert!(!text.contains(TEST_KEY), "key leaked in {text:?}");
    assert!(
        !format!("{err:?}").contains(TEST_KEY),
        "key leaked in Debug output"
    );
    if let Some(source) = err.source() {
        assert!(!source.to_string().contains(TEST_KEY));
    }
}

// Go: TestStreamRefusalDoesNotLeakTheKey
#[tokio::test]
async fn refusal_does_not_leak_the_key() {
    let server = WsServer::start().await;
    server.refuse(|_, seen| {
        let body = format!(r#"{{"message":"bad request to {}"}}"#, seen.target());
        Some(Reply::json(401, body).header("Location", format!("http://example.invalid{}", seen.target())))
    });
    let client = server.builder().query_auth(true).build().unwrap();
    let err = client.stream().markets().connect().await.unwrap_err();
    let api = err.as_api().expect("an API error");
    let body_text = String::from_utf8_lossy(api.response.body()).into_owned();
    let location = api.response.header("location").unwrap_or_default().to_string();

    for text in [
        err.to_string(),
        format!("{err:?}"),
        api.message.clone(),
        body_text,
        location,
    ] {
        assert!(!text.contains(TEST_KEY), "the key leaked in {text:?}");
    }
    assert!(
        api.message.contains("key=[redacted]"),
        "message = {:?}, want the key replaced",
        api.message
    );
}

// Go: TestStreamOpenIsBoundedByTheContext
#[tokio::test]
async fn connect_cancellation_and_post_open_independence() {
    // Canceling (dropping) the connect future while the server is slow stops the attempt.
    let server = WsServer::start().await;
    server.delay_accept(Duration::from_millis(300));
    let client = server.client();
    let started = Instant::now();
    let timed_out = tokio::time::timeout(Duration::from_millis(50), fast_markets(&client).connect()).await;
    assert!(timed_out.is_err());
    assert!(started.elapsed() < Duration::from_secs(2));
    let mut conn = server.next().await;
    assert_eq!(conn.close_status().await, None);
    server.expect_no_connection().await;
    assert_eq!(server.request_count(), 1);

    // Dropping a timeout wrapper after connect finishes leaves the stream open and usable.
    let server = WsServer::start().await;
    let stream = tokio::time::timeout(
        Duration::from_secs(2),
        server.client().stream().markets().connect(),
    )
    .await
    .expect("connect finished")
    .unwrap();
    let conn = server.next().await;
    conn.send(frame("markets_usage"));
    assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));
    stream.close().await;
}

// Go: TestStreamConnectTimeout
#[tokio::test]
async fn stream_connect_timeout() {
    let server = WsServer::start().await;
    server.delay_accept(Duration::from_millis(250));
    let err = fast_markets(&server.client())
        .connect_timeout(Duration::from_millis(30))
        .reconnect_max_attempts(2)
        .connect()
        .await
        .unwrap_err();
    assert!(err.is_timeout(), "{err:?}");
    assert!(
        err.to_string()
            .contains("after 2 attempts: the stream did not connect within 30ms"),
        "error = {}",
        err
    );
}

// ---------------------------------------------------------------------------------------
// Cancel safety of next()
// ---------------------------------------------------------------------------------------

// Go: TestNextHonorsItsContextAndTheStreamStaysUsable
#[tokio::test]
async fn canceled_next_keeps_the_stream_usable_and_loses_no_message() {
    let server = WsServer::start().await;
    let stream = server.client().stream().markets().connect().await.unwrap();
    let conn = server.next().await;

    // A waiting next() dropped by timeout leaves the stream ready for the next message.
    assert!(tokio::time::timeout(Duration::from_millis(30), stream.next())
        .await
        .is_err());
    conn.send(frame("markets_usage"));
    assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));

    // Dropping a waiting next() future via select! loses no queued or arriving message.
    conn.send(r#"{"meta":{"type":"usage"},"data":{"used":11}}"#);
    conn.send(r#"{"meta":{"type":"usage"},"data":{"used":22}}"#);
    tokio::time::sleep(Duration::from_millis(30)).await;

    let mut seen = Vec::new();
    for _ in 0..4 {
        tokio::select! {
            biased;
            _ = std::future::ready(()) => {
                // Dropped `stream.next()` before polling; nothing in the buffer may be lost.
            }
            item = stream.next() => {
                if let Some(Ok(StreamMessage::Usage(u))) = item {
                    seen.push(u.data.used.unwrap());
                }
            }
        }
    }
    while seen.len() < 2 {
        let StreamMessage::Usage(u) = next_message(&stream).await else {
            panic!("expected usage");
        };
        seen.push(u.data.used.unwrap());
    }
    assert_eq!(seen, vec![11, 22]);

    // Now race an actively polled next() against a short timer when no message is waiting,
    // then deliver one more frame and verify nothing was dropped.
    let mut waited_out = Box::pin(stream.next());
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut waited_out)
        .await
        .is_err());
    drop(waited_out);

    conn.send(r#"{"meta":{"type":"usage"},"data":{"used":33}}"#);
    let StreamMessage::Usage(u) = next_message(&stream).await else {
        panic!("expected usage");
    };
    seen.push(u.data.used.unwrap());
    assert_eq!(seen, vec![11, 22, 33]);
    stream.close().await;
}

// ---------------------------------------------------------------------------------------
// Reconnection, server close reasons, max attempts, heartbeats, and buffer overflow
// ---------------------------------------------------------------------------------------

// Go: TestStreamReconnectsAfterAClose
#[tokio::test]
async fn stream_reconnects_after_a_close() {
    let server = WsServer::start().await;
    let (open_tx, mut opens) = mpsc::unbounded_channel::<bool>();
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();

    let stream = fast_markets(&server.client())
        .on_open(move |reconnected| {
            let _ = open_tx.send(reconnected);
        })
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    let first = server.next().await;
    assert!(!recv_within(&mut opens, "first open").await);
    first.send(frame("markets_price_main_line"));
    first.close(1001, "max_lifetime:reconnect_normally");

    let info = recv_within(&mut closes, "close callback").await;
    assert_eq!(info.code, 1001);
    assert_eq!(info.reason, "max_lifetime:reconnect_normally");
    assert!(info.will_reconnect);
    assert!(info.retry_in <= Duration::from_millis(250), "{info:?}");

    let second = server.next().await;
    assert!(recv_within(&mut opens, "second open").await);
    second.send(frame("markets_price_alternate"));

    let StreamMessage::MarketPrice(first_msg) = next_message(&stream).await else {
        panic!("expected first price");
    };
    assert_eq!(first_msg.data.price.as_deref(), Some("+111"));

    let StreamMessage::MarketPrice(second_msg) = next_message(&stream).await else {
        panic!("expected second price");
    };
    assert_eq!(second_msg.data.price.as_deref(), Some("239"));

    assert_eq!(stream.state(), StreamState::Open);
    assert_eq!(server.request_count(), 2);
    stream.close().await;
}

// Go: TestStreamReconnectsAfterADroppedConnection
#[tokio::test]
async fn stream_reconnects_after_a_dropped_connection() {
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = fast_markets(&server.client())
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    server.next().await.drop_connection();
    let info = recv_within(&mut closes, "close callback").await;
    assert_eq!(info.code, 1006);
    assert!(info.will_reconnect);

    server.next().await.send(frame("markets_usage"));
    assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));
    stream.close().await;
}

// Go: TestStreamEndsWhenTheServerSaysNotToReconnect
#[tokio::test]
async fn stream_ends_when_the_server_says_not_to_reconnect() {
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = fast_markets(&server.client())
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    let conn = server.next().await;
    conn.send(frame("markets_price_main_line"));
    conn.close(1008, "quota_exceeded:do_not_reconnect_until_reset");

    let (err, before) = next_error(&stream).await;
    let Error::StreamEnded(ended) = &err else {
        panic!("got {err:?}, want Error::StreamEnded");
    };
    assert_eq!(ended.code, 1008);
    assert_eq!(ended.reason, "quota_exceeded:do_not_reconnect_until_reset");
    assert_eq!(
        err.to_string(),
        "therundown: the stream closed with code 1008 (quota_exceeded:do_not_reconnect_until_reset) and will not reconnect"
    );
    assert_eq!(
        before.len(),
        1,
        "want the 1 message that arrived before the close"
    );

    let info = recv_within(&mut closes, "close callback").await;
    assert!(!info.will_reconnect);
    assert_eq!(info.retry_in, Duration::ZERO);
    assert_eq!(info.code, 1008);

    // Rust returns the ending error once, then None forever.
    assert!(stream.next().await.is_none());
    assert_eq!(stream.state(), StreamState::Closed);
    assert_eq!(server.request_count(), 1);
}

// Go: TestStreamWithoutReconnectEndsOnTheFirstClose
#[tokio::test]
async fn stream_without_reconnect_ends_on_the_first_close() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .markets()
        .reconnect(false)
        .connect()
        .await
        .unwrap();
    server.next().await.close(1001, "server_draining");

    let (err, _) = next_error(&stream).await;
    let Error::StreamEnded(ended) = &err else {
        panic!("got {err:?}, want Error::StreamEnded");
    };
    assert_eq!(ended.code, 1001);
    assert_eq!(ended.reason, "server_draining");
    assert_eq!(server.request_count(), 1);
    assert_eq!(stream.state(), StreamState::Closed);
}

// Go: TestStreamGivesUpAfterMaxAttempts
#[tokio::test]
async fn stream_gives_up_after_max_attempts() {
    let server = WsServer::start().await;
    server.refuse(|attempt, _| {
        if attempt == 1 {
            None
        } else {
            Some(Reply::status(502))
        }
    });
    let stream = server
        .client()
        .stream()
        .markets()
        .reconnect_initial_delay(Duration::from_millis(5))
        .reconnect_max_delay(Duration::from_millis(10))
        .reconnect_max_attempts(3)
        .connect()
        .await
        .unwrap();

    server.next().await.drop_connection();
    let (err, _) = next_error(&stream).await;
    // The first close counts as attempt 1, then two 502 refusals: three in a row.
    assert!(err.is_server(), "got {err:?}, want 502");
    assert_eq!(err.status(), Some(502));
    assert_eq!(server.request_count(), 3);
}

// Go: TestStreamDropsASilentConnection
#[tokio::test]
async fn stream_drops_a_silent_connection() {
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = fast_markets(&server.client())
        .heartbeat_timeout(Duration::from_millis(80))
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    let _first = server.next().await;
    let info = recv_within(&mut closes, "close callback").await;
    assert_eq!(info.code, 1006);
    assert_eq!(info.reason, "heartbeat_timeout");
    assert!(info.will_reconnect);

    server.next().await.send(frame("markets_usage"));
    assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));
    stream.close().await;
}

// Go: TestStreamHeartbeatsKeepAConnectionAliveAndCanBeDelivered
#[tokio::test]
async fn heartbeats_keep_connection_alive_and_can_be_delivered() {
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = fast_markets(&server.client())
        .heartbeat_timeout(Duration::from_millis(240))
        .heartbeats(true)
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    let conn = server.next().await;
    for i in 0..6 {
        tokio::time::sleep(Duration::from_millis(70)).await;
        conn.send(frame("markets_heartbeat"));
        let msg = next_message(&stream).await;
        assert_eq!(msg.message_type(), "heartbeat");
        let StreamMessage::Heartbeat(beat) = msg else {
            panic!("message {i} is not a heartbeat");
        };
        assert_eq!(beat.meta.type_, "heartbeat");
        assert_eq!(beat.data.now.as_deref(), Some("2026-12-06T17:46:29Z"));
    }
    assert!(
        closes.try_recv().is_err(),
        "connection was closed even though heartbeats arrived"
    );
    stream.close().await;
}

// Go: TestStreamBufferOverflowEndsTheStream
#[tokio::test]
async fn buffer_overflow_ends_the_stream() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .markets()
        .buffer(2)
        .connect()
        .await
        .unwrap();
    let conn = server.next().await;

    // The third message overflows a buffer of two and ends the stream.
    for _ in 0..3 {
        conn.send(frame("markets_usage"));
    }
    wait_for_state(|| stream.state(), StreamState::Closed).await;

    let (err, before) = next_error(&stream).await;
    assert!(
        matches!(err, Error::StreamBufferOverflow(2)),
        "got {err:?}, want StreamBufferOverflow(2)"
    );
    assert!(
        err.to_string().contains("more than 2 messages"),
        "message = {}",
        err
    );
    assert_eq!(before.len(), 2);
    assert!(stream.next().await.is_none());
}

// ---------------------------------------------------------------------------------------
// futures_util::Stream iteration and close while reading
// ---------------------------------------------------------------------------------------

// Go: TestMessagesIterator
#[tokio::test]
async fn futures_stream_iteration_behavior() {
    // 1. Ends quietly after close().
    {
        let server = WsServer::start().await;
        let mut stream = server.client().stream().markets().connect().await.unwrap();
        let conn = server.next().await;
        conn.send(frame("markets_usage"));
        conn.send(frame("markets_price_main_line"));

        let mut seen = 0;
        while let Some(item) = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
            .await
            .expect("item arrived")
        {
            item.expect("no error before close");
            seen += 1;
            if seen == 2 {
                stream.close().await;
            }
        }
        assert_eq!(seen, 2);
    }

    // 2. Yields the error that ended the stream once, then ends.
    {
        let server = WsServer::start().await;
        let mut stream = server
            .client()
            .stream()
            .markets()
            .reconnect(false)
            .connect()
            .await
            .unwrap();
        let conn = server.next().await;
        conn.send(frame("markets_usage"));
        conn.close(1001, "bye");

        let mut messages = 0;
        let mut failures = Vec::new();
        while let Some(item) = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
            .await
            .expect("item arrived")
        {
            match item {
                Ok(_) => messages += 1,
                Err(err) => failures.push(err),
            }
        }
        assert_eq!(messages, 1);
        assert_eq!(failures.len(), 1);
        assert!(matches!(failures[0], Error::StreamEnded(ref e) if e.code == 1001 && e.reason == "bye"));
    }

    // 3. Timing out StreamExt::next leaves the stream open and usable.
    {
        let server = WsServer::start().await;
        let mut stream = server.client().stream().markets().connect().await.unwrap();
        let conn = server.next().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), StreamExt::next(&mut stream))
                .await
                .is_err()
        );
        assert_eq!(stream.state(), StreamState::Open);
        conn.send(frame("markets_usage"));
        let item = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
            .await
            .expect("item arrived")
            .expect("some")
            .unwrap();
        assert!(matches!(item, StreamMessage::Usage(_)));
        stream.close().await;
    }

    // 4. Stopping iteration early does not close the stream.
    {
        let server = WsServer::start().await;
        let mut stream = server.client().stream().markets().connect().await.unwrap();
        let conn = server.next().await;
        conn.send(frame("markets_usage"));
        conn.send(frame("markets_usage"));
        let mut count = 0;
        while let Some(item) = tokio::time::timeout(WAIT, StreamExt::next(&mut stream))
            .await
            .expect("item arrived")
        {
            item.unwrap();
            count += 1;
            if count == 1 {
                break;
            }
        }
        assert_eq!(stream.state(), StreamState::Open);
        assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));
        stream.close().await;
    }
}

// Go: TestCloseWhileAReaderWaits
#[tokio::test]
async fn close_while_a_reader_waits() {
    let server = WsServer::start().await;
    let stream = Arc::new(server.client().stream().markets().connect().await.unwrap());
    let mut conn = server.next().await;

    let reader = tokio::spawn({
        let stream = stream.clone();
        async move { stream.next().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    stream.close().await;

    let result = tokio::time::timeout(WAIT, reader)
        .await
        .expect("waiting next returned")
        .unwrap();
    assert!(result.is_none());
    assert_eq!(conn.close_status().await, Some(1000));
    assert_eq!(stream.state(), StreamState::Closed);
}

// ---------------------------------------------------------------------------------------
// V1 stream
// ---------------------------------------------------------------------------------------

// Go: TestV1Stream
#[tokio::test]
async fn v1_stream_query_params_and_messages() {
    let server = WsServer::start().await;
    let stream = server
        .client()
        .stream()
        .v1()
        .affiliate_ids([0, 19])
        .sport_ids([2])
        .event_ids(["abc"])
        .date("2026-12-06")
        .v2_prices(false)
        .connect()
        .await
        .unwrap();

    let conn = server.next().await;
    let request = server.request(0);
    assert_eq!(request.path, "/api/v1/ws");
    assert_eq!(
        request.raw_query,
        "affiliate_ids=0%2C19&sport_ids=2&event_ids=abc&date=2026-12-06&v2_prices=0"
    );

    conn.send(frame("v1_moneyline"));
    conn.send(frame("v1_total_first_half_live"));
    conn.send(frame("v1_score_soccer"));
    conn.send(frame("v1_market_price"));

    let msg1 = next_message(&stream).await;
    assert_eq!(msg1.message_type(), "moneyline");
    let StreamMessage::V1Line(line) = msg1 else {
        panic!("expected V1Line");
    };
    assert_eq!(line.meta.type_, "moneyline");
    assert_eq!(
        line.data
            .moneyline_away
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("-107")
    );
    assert_eq!(line.data.line_id, Some(19695058));

    let msg2 = next_message(&stream).await;
    assert_eq!(msg2.message_type(), "total_first_half_live");
    let StreamMessage::V1Line(total) = msg2 else {
        panic!("expected V1Line total");
    };
    assert_eq!(total.data.total_over, Some(17.0));

    let msg3 = next_message(&stream).await;
    let StreamMessage::Score(score) = msg3 else {
        panic!("expected Score");
    };
    assert_eq!(score.data.score_home, Some(2));
    assert_eq!(score.data.event_status.as_deref(), Some("STATUS_SECOND_HALF"));

    let msg4 = next_message(&stream).await;
    let StreamMessage::MarketPrice(price) = msg4 else {
        panic!("expected MarketPrice");
    };
    assert_eq!(price.data.price.as_deref(), Some("+160"));
    assert_eq!(price.data.price_delta, Some(4.0));

    stream.close().await;
}

// ---------------------------------------------------------------------------------------
// End-to-end backoff, healthy reset, and server-requested immediate reconnect
// ---------------------------------------------------------------------------------------

async fn collect_drop_retry_ins(
    count: usize,
    initial_delay: Duration,
    max_delay: Duration,
    stable_after: Duration,
    hold_open: Duration,
) -> Vec<Duration> {
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = server
        .client()
        .stream()
        .markets()
        .reconnect_initial_delay(initial_delay)
        .reconnect_max_delay(max_delay)
        .reconnect_stable_after(stable_after)
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let conn = server.next().await;
        if !hold_open.is_zero() {
            tokio::time::sleep(hold_open).await;
        }
        conn.drop_connection();
        let info = recv_within(&mut closes, &format!("close callback {i}")).await;
        assert!(info.will_reconnect, "close {i}: {info:?}");
        assert_eq!(info.code, 1006, "close {i}: {info:?}");
        out.push(info.retry_in);
    }
    stream.close().await;
    out
}

// Go: TestStreamBackoffDoublesUpToTheMaximum and TestStreamBackoffJitterRange
#[tokio::test]
async fn backoff_doubles_up_to_maximum_with_jitter() {
    let initial = Duration::from_millis(20);
    let max = Duration::from_millis(80);
    let retry_ins = collect_drop_retry_ins(4, initial, max, Duration::from_secs(10), Duration::ZERO).await;

    // Backoff nominals: 20ms, 40ms, 80ms, 80ms, each jittered in [0.75, 1.25].
    let nominals = [
        Duration::from_millis(20),
        Duration::from_millis(40),
        Duration::from_millis(80),
        Duration::from_millis(80),
    ];
    for (i, (got, nominal)) in retry_ins.iter().zip(nominals).enumerate() {
        assert_between(
            &format!("retry_in[{i}]"),
            *got,
            nominal.mul_f64(0.75),
            nominal.mul_f64(1.25),
        );
    }
}

// Go: TestStreamBackoffStartsAgainAfterAHealthyConnection
#[tokio::test]
async fn backoff_resets_after_a_healthy_connection() {
    // With stable_after = 0 every connection counts as healthy and restarts at initial_delay.
    let initial = Duration::from_millis(20);
    let max = Duration::from_millis(80);
    let retry_ins = collect_drop_retry_ins(4, initial, max, Duration::ZERO, Duration::ZERO).await;
    for (i, got) in retry_ins.iter().enumerate() {
        assert_between(
            &format!("zero stable_after retry_in[{i}]"),
            *got,
            initial.mul_f64(0.75),
            initial.mul_f64(1.25),
        );
    }

    // With a non-zero stable_after: two quick drops double, then a healthy connection resets.
    let server = WsServer::start().await;
    let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
    let stream = server
        .client()
        .stream()
        .markets()
        .reconnect_initial_delay(Duration::from_millis(20))
        .reconnect_max_delay(Duration::from_millis(80))
        .reconnect_stable_after(Duration::from_millis(45))
        .on_close(move |info| {
            let _ = close_tx.send(info);
        })
        .connect()
        .await
        .unwrap();

    // 1st drop (unhealthy): ~20ms
    server.next().await.drop_connection();
    let d1 = recv_within(&mut closes, "drop 1").await.retry_in;
    assert_between("drop 1", d1, Duration::from_millis(15), Duration::from_millis(25));

    // 2nd drop (unhealthy): ~40ms
    server.next().await.drop_connection();
    let d2 = recv_within(&mut closes, "drop 2").await.retry_in;
    assert_between("drop 2", d2, Duration::from_millis(30), Duration::from_millis(50));

    // 3rd connection stays open past stable_after, so its loss resets back to ~20ms.
    let third = server.next().await;
    tokio::time::sleep(Duration::from_millis(65)).await;
    third.drop_connection();
    let d3 = recv_within(&mut closes, "drop 3").await.retry_in;
    assert_between("drop 3", d3, Duration::from_millis(15), Duration::from_millis(25));

    stream.close().await;
}

// Go: TestStreamReconnectsAtOnceWhenTheServerAsksToComeBack
#[tokio::test]
async fn stream_reconnects_at_once_when_server_asks_to_come_back() {
    for (reason, immediate) in [
        ("max_lifetime:reconnect_normally", true),
        ("server_draining", true),
        ("server_draining:deploy", true),
        ("idle", false),
    ] {
        let server = WsServer::start().await;
        let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
        let stream = server
            .client()
            .stream()
            .markets()
            .reconnect_initial_delay(Duration::from_secs(10))
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
            .connect()
            .await
            .unwrap();

        server.next().await.close(1001, reason);
        let info = recv_within(&mut closes, &format!("close {reason}")).await;
        assert!(info.will_reconnect, "{reason}: {info:?}");
        assert_eq!(info.reason, reason);
        if immediate {
            assert!(
                info.retry_in < Duration::from_millis(250),
                "{reason}: retry_in = {:?}",
                info.retry_in
            );
            // The replacement connection arrives immediately rather than waiting 10s.
            let _replacement = server.next().await;
        } else {
            assert!(
                info.retry_in >= Duration::from_millis(7500),
                "{reason}: retry_in = {:?}, expected backoff >= 7.5s",
                info.retry_in
            );
        }
        stream.close().await;
    }
}

// ---------------------------------------------------------------------------------------
// Refusals after the stream was open
// ---------------------------------------------------------------------------------------

// Go: TestStreamRetriesARefusalAfterItWasOpen
#[tokio::test]
async fn retries_a_refusal_after_it_was_open() {
    for status in [429u16, 408] {
        let server = WsServer::start().await;
        let (open_tx, mut opens) = mpsc::unbounded_channel::<bool>();
        let stream = fast_markets(&server.client())
            .on_open(move |reconnected| {
                let _ = open_tx.send(reconnected);
            })
            .connect()
            .await
            .unwrap();

        let first = server.next().await;
        assert!(!recv_within(&mut opens, "first open").await);

        server.refuse(move |attempt, _| {
            if attempt <= 3 {
                Some(Reply::json(status, r#"{"error":"connection limit reached"}"#))
            } else {
                None
            }
        });
        first.drop_connection();

        let second = server.next().await;
        assert!(recv_within(&mut opens, "second open").await);
        assert_eq!(server.request_count(), 4, "status {status}");

        second.send(frame("markets_usage"));
        assert!(matches!(next_message(&stream).await, StreamMessage::Usage(_)));
        assert_eq!(stream.state(), StreamState::Open);
        stream.close().await;
    }
}

// Go: TestStreamEndsOnADailyLimitEvenAfterItWasOpen
#[tokio::test]
async fn ends_on_a_daily_or_monthly_limit_even_after_open() {
    for (body, want_limit) in [
        (r#"{"error":"daily limit reached"}"#, RateLimitType::Daily),
        (r#"{"error":"monthly limit reached"}"#, RateLimitType::Monthly),
    ] {
        let server = WsServer::start().await;
        let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
        let stream = fast_markets(&server.client())
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
            .connect()
            .await
            .unwrap();

        let first = server.next().await;
        server.refuse(move |_, _| Some(Reply::json(429, body)));
        first.drop_connection();

        let (err, _) = next_error(&stream).await;
        assert!(err.is_rate_limit(), "{body}: {err:?}");
        let api = err.as_api().unwrap();
        assert_eq!(api.status, 429);
        assert_eq!(api.limit_type, Some(want_limit));
        assert_eq!(server.request_count(), 2, "no retry for {want_limit}");
        assert_eq!(stream.state(), StreamState::Closed);

        let first_close = recv_within(&mut closes, "first close").await;
        assert!(first_close.will_reconnect);
        let second_close = recv_within(&mut closes, "refusal close").await;
        assert!(!second_close.will_reconnect);
        assert!(stream.next().await.is_none());
    }
}

// ---------------------------------------------------------------------------------------
// Concurrent readers
// ---------------------------------------------------------------------------------------

// Go: TestStreamNextFromSeveralGoroutinesDeliversEveryFrameOnce
#[tokio::test]
async fn next_from_several_tasks_delivers_every_frame_once() {
    const TOTAL: usize = 200;
    let server = WsServer::start().await;
    let stream = Arc::new(server.client().stream().markets().connect().await.unwrap());
    let conn = server.next().await;

    let (tx, mut rx) = mpsc::unbounded_channel::<i64>();
    let mut readers = Vec::new();
    for _ in 0..4 {
        let stream = stream.clone();
        let tx = tx.clone();
        readers.push(tokio::spawn(async move {
            while let Some(item) = stream.next().await {
                let StreamMessage::Usage(usage) = item.expect("no stream error") else {
                    panic!("expected usage message");
                };
                tx.send(usage.data.used.unwrap()).unwrap();
            }
        }));
    }
    drop(tx);

    for i in 0..TOTAL {
        conn.send(format!(
            r#"{{"meta":{{"type":"usage"}},"data":{{"used":{i},"remaining":1,"limit":2,"period":"monthly"}}}}"#
        ));
    }

    let mut seen: HashMap<i64, usize> = HashMap::new();
    for _ in 0..TOTAL {
        let value = recv_within(&mut rx, "usage frame").await;
        *seen.entry(value).or_insert(0) += 1;
    }

    stream.close().await;
    for reader in readers {
        tokio::time::timeout(WAIT, reader)
            .await
            .expect("reader finished")
            .unwrap();
    }
    while let Ok(extra) = rx.try_recv() {
        *seen.entry(extra).or_insert(0) += 1;
    }

    assert_eq!(seen.len(), TOTAL);
    for i in 0..TOTAL as i64 {
        assert_eq!(
            seen.get(&i).copied(),
            Some(1),
            "frame {i} delivered wrong number of times"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Ignored frames (non-JSON, non-object JSON, and binary frames)
// ---------------------------------------------------------------------------------------

// Go: TestStreamIgnoresFramesThatAreNotJSONObjects
#[tokio::test]
async fn ignores_frames_that_are_not_json_objects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());

    let server_task = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let req = read_request(&mut tcp, &mut buf).await.unwrap();
        let key = req.header("sec-websocket-key").unwrap_or_default();
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
            derive_accept_key(key.as_bytes())
        );
        tcp.write_all(response.as_bytes()).await.unwrap();

        let mut ws = WebSocketStream::from_raw_socket(tcp, Role::Server, None).await;
        for invalid in ["not json", "[1,2]", r#"{"broken"#, r#""text""#, "42", ""] {
            ws.send(Message::text(invalid)).await.unwrap();
        }
        // A binary message is ignored even when its bytes are a valid frame.
        ws.send(Message::binary(
            br#"{"meta":{"type":"usage"},"data":{"used":999}}"#.as_slice(),
        ))
        .await
        .unwrap();
        ws.send(Message::text(r#"{"meta":{"type":"usage"},"data":{"used":1}}"#))
            .await
            .unwrap();
        ws.send(Message::text(r#"{"meta":{"type":"usage"},"data":{"used":2}}"#))
            .await
            .unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if msg.is_close() {
                let _ = ws.flush().await;
                break;
            }
        }
    });

    let client = Client::builder()
        .api_key(TEST_KEY)
        .base_url(url)
        .max_retries(0)
        .build()
        .unwrap();
    let stream = client.stream().markets().connect().await.unwrap();

    for want in [1i64, 2] {
        let StreamMessage::Usage(usage) = next_message(&stream).await else {
            panic!("expected usage message {want}");
        };
        assert_eq!(usage.data.used, Some(want));
    }
    assert_eq!(stream.state(), StreamState::Open);
    stream.close().await;
    tokio::time::timeout(WAIT, server_task)
        .await
        .expect("server task ended")
        .unwrap();
}

// ---------------------------------------------------------------------------------------
// Client headers, reserved headers, and query parameters
// ---------------------------------------------------------------------------------------

// Go: TestStreamUsesClientHeadersAndQuery
#[tokio::test]
async fn stream_uses_client_headers_and_query() {
    // 1. Custom headers pass through; reserved handshake headers and key header are protected.
    {
        let server = WsServer::start().await;
        let client = server
            .builder()
            .header("X-Custom", "1")
            .header("x-therundown-key", "intruder")
            .header("Host", "evil.example")
            .header("Connection", "close")
            .header("Upgrade", "h2c")
            .header("Sec-WebSocket-Key", "intruder-ws-key")
            .header("Sec-WebSocket-Version", "99")
            .build()
            .unwrap();
        let stream = client.stream().markets().connect().await.unwrap();
        let request = server.request(0);

        assert_eq!(request.header("x-custom"), Some("1"));
        let key_headers: Vec<&str> = request
            .headers
            .iter()
            .filter(|(name, _)| name == "x-therundown-key")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(key_headers, vec![TEST_KEY]);
        assert_ne!(request.header("host"), Some("evil.example"));
        assert_eq!(
            request.header("upgrade").map(str::to_ascii_lowercase).as_deref(),
            Some("websocket")
        );
        assert_ne!(request.header("sec-websocket-key"), Some("intruder-ws-key"));
        assert_eq!(request.header("sec-websocket-version"), Some("13"));
        stream.close().await;
    }

    // 2. Query parameters go after the stream's own parameters and before the key.
    {
        let server = WsServer::start().await;
        let client = server
            .builder()
            .query_auth(true)
            .query("extra", "1")
            .query("more", "a b")
            .build()
            .unwrap();
        let stream = client
            .stream()
            .markets()
            .sport_ids([4])
            .usage_interval(Duration::from_secs(30))
            .connect()
            .await
            .unwrap();
        let want = format!("sport_ids=4&usage_frames=30&extra=1&more=a%20b&key={TEST_KEY}");
        assert_eq!(server.request(0).raw_query, want);
        stream.close().await;
    }

    // 3. Query parameters with header auth.
    {
        let server = WsServer::start().await;
        let client = server.builder().query("extra", "1").build().unwrap();
        let stream = client.stream().markets().sport_ids([4]).connect().await.unwrap();
        assert_eq!(server.request(0).raw_query, "sport_ids=4&extra=1");
        stream.close().await;
    }

    // 4. Multiplexed and V1 streams receive client headers and query too.
    {
        let server = WsServer::start().await;
        let client = server
            .builder()
            .header("X-Custom", "1")
            .query("extra", "1")
            .build()
            .unwrap();
        let mux = client.stream().multiplexed().connect().await.unwrap();
        let v1 = client.stream().v1().connect().await.unwrap();
        for i in 0..2 {
            let request = server.request(i);
            assert_eq!(request.header("x-custom"), Some("1"), "request {i}");
            assert!(
                request.query().contains(&("extra".to_string(), "1".to_string())),
                "request {i}: {}",
                request.raw_query
            );
        }
        mux.close().await;
        v1.close().await;
    }
}

// ---------------------------------------------------------------------------------------
// on_close callback behavior
// ---------------------------------------------------------------------------------------

// Go: TestOnStreamCloseWhenTheStreamEndsForGood
#[tokio::test]
async fn on_close_when_the_stream_ends_for_good() {
    // 1. Server says not to reconnect.
    {
        let server = WsServer::start().await;
        let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
        let stream = fast_markets(&server.client())
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
            .connect()
            .await
            .unwrap();

        server
            .next()
            .await
            .close(1008, "account_suspended:do_not_reconnect");
        let info = recv_within(&mut closes, "close callback").await;
        assert!(!info.will_reconnect);
        assert_eq!(info.retry_in, Duration::ZERO);
        assert_eq!(info.code, 1008);
        assert_eq!(info.reason, "account_suspended:do_not_reconnect");
        wait_for_state(|| stream.state(), StreamState::Closed).await;
        assert!(closes.try_recv().is_err(), "on_close was called again");
    }

    // 2. Reconnecting is off.
    {
        let server = WsServer::start().await;
        let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
        let stream = server
            .client()
            .stream()
            .markets()
            .reconnect(false)
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
            .connect()
            .await
            .unwrap();

        server.next().await.close(1001, "bye");
        let info = recv_within(&mut closes, "close callback").await;
        assert!(!info.will_reconnect);
        assert_eq!(info.retry_in, Duration::ZERO);
        assert_eq!(info.code, 1001);
        assert_eq!(info.reason, "bye");
        wait_for_state(|| stream.state(), StreamState::Closed).await;
    }

    // 3. Too many attempts in a row.
    {
        let server = WsServer::start().await;
        let (close_tx, mut closes) = mpsc::unbounded_channel::<StreamCloseInfo>();
        let stream = server
            .client()
            .stream()
            .markets()
            .reconnect_initial_delay(Duration::from_millis(5))
            .reconnect_max_delay(Duration::from_millis(5))
            .reconnect_max_attempts(1)
            .on_close(move |info| {
                let _ = close_tx.send(info);
            })
            .connect()
            .await
            .unwrap();

        server.next().await.drop_connection();
        let info = recv_within(&mut closes, "close callback").await;
        assert!(!info.will_reconnect);
        assert_eq!(info.retry_in, Duration::ZERO);
        assert_eq!(info.code, 1006);

        let (err, _) = next_error(&stream).await;
        assert!(matches!(err, Error::StreamEnded(ref e) if e.code == 1006));
    }
}

// Go: TestOnStreamCloseIsNotCalledForAPlainClose
#[tokio::test]
async fn on_close_is_not_called_for_a_plain_close() {
    let server = WsServer::start().await;
    let called = Arc::new(AtomicBool::new(false));
    let stream = fast_markets(&server.client())
        .on_close({
            let called = called.clone();
            move |_| {
                called.store(true, Ordering::SeqCst);
            }
        })
        .connect()
        .await
        .unwrap();

    let mut conn = server.next().await;
    stream.close().await;
    assert_eq!(conn.close_status().await, Some(1000));
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(
        !called.load(Ordering::SeqCst),
        "on_close was called for a user close()"
    );
}
