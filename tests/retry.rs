//! Retries, waits and timeouts of real calls. The waits are short but real, so each check
//! leaves room for a slow machine. `src/transport.rs` tests the exact arithmetic.

mod support;

use std::time::Duration;

use support::server::{Reply, TestServer, SPORTS_BODY};
use support::{builder, pass, until};
use therundown::models::{ParlayBookRequest, SportsResponse};
use therundown::{ClientBuilder, Response, Result};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

const LONG: Duration = Duration::from_secs(20);

fn ok() -> Reply {
    Reply::json(200, SPORTS_BODY)
}

/// Calls the server with a client that has the given settings.
async fn call(settings: ClientBuilder) -> Result<Response<SportsResponse>> {
    settings.build().unwrap().sports().list().send().await
}

/// Checks the waits between the requests a server saw against their shortest and longest, in
/// milliseconds.
#[track_caller]
fn assert_waits(server: &TestServer, want: &[(u64, u64)]) {
    let seen = server.seen();
    let waits: Vec<_> = seen.windows(2).map(|pair| pair[1].at - pair[0].at).collect();
    let all = waits.len() == want.len()
        && waits
            .iter()
            .zip(want)
            .all(|(wait, (low, high))| (ms(*low)..ms(high + 500)).contains(wait));
    assert!(all, "the waits {waits:?} are not {want:?}");
}

#[tokio::test]
async fn by_default_two_retries_wait_half_a_second_and_one_second() {
    let server = TestServer::scripted([
        Reply::status(503),
        Reply::status(502),
        Reply::json(500, r#"{"message":"third"}"#),
    ])
    .await;
    let client = therundown::Client::builder().api_key("k").base_url(&server.url);
    let err = call(client).await.unwrap_err();
    assert_waits(&server, &[(375, 625), (750, 1250)]);
    // The last error is the one returned.
    let api = err.as_api().unwrap();
    assert_eq!((api.message.as_str(), api.response.retries()), ("third", 2));
}

#[tokio::test]
async fn a_wait_never_passes_the_longest_one_set() {
    let server = TestServer::always(Reply::status(503)).await;
    let client = builder(&server.url).max_retries(2);
    let client = client.retry_initial_delay(LONG).retry_max_delay(ms(40));
    call(client).await.unwrap_err();
    assert_waits(&server, &[(30, 50), (30, 50)]);
}

#[tokio::test]
async fn a_retry_waits_as_long_as_the_api_asks() {
    for (seconds, low, high) in [("0", 0, 250), ("1", 1000, 1250)] {
        let limited = Reply::status(429).header("Retry-After", seconds);
        let server = TestServer::scripted([limited, ok()]).await;
        let client = builder(&server.url).max_retries(1).retry_initial_delay(LONG);
        assert_eq!(call(client).await.unwrap().meta.retries(), 1);
        assert_waits(&server, &[(low, high)]);
    }
}

#[tokio::test]
async fn the_longest_retry_after_waited_for_is_a_minute_unless_it_is_set() {
    let limited = |seconds| Reply::status(429).header("Retry-After", seconds);
    let server = TestServer::always(limited("60")).await;
    let waiting = tokio::spawn(call(builder(&server.url).max_retries(1)));
    until(|| server.count() == 1).await;
    tokio::time::sleep(ms(200)).await;
    assert!(!waiting.is_finished());
    assert_eq!(server.count(), 1);

    let server = TestServer::always(limited("61")).await;
    call(builder(&server.url).max_retries(1)).await.unwrap_err();
    assert_eq!(server.count(), 1);

    let server = TestServer::always(limited("2")).await;
    let client = builder(&server.url).max_retries(1);
    call(client.max_retry_after(ms(1999))).await.unwrap_err();
    assert_eq!(server.count(), 1);
}

#[tokio::test]
async fn a_dropped_connection_is_tried_again() {
    let server = TestServer::scripted([Reply::hang_up(), ok()]).await;
    let client = builder(&server.url).max_retries(1).retry_initial_delay(ms(1));
    assert_eq!(call(client).await.unwrap().meta.retries(), 1);
}

#[tokio::test]
async fn a_post_is_sent_again_with_its_body() {
    let server = TestServer::scripted([Reply::status(503), Reply::json(200, "{}")]).await;
    let client = builder(&server.url).max_retries(1).retry_initial_delay(ms(1));
    let body: ParlayBookRequest =
        serde_json::from_str(r#"{"legs":[{"event_id":"e1","market_id":1}]}"#).unwrap();
    let client = client.build().unwrap();
    client.odds().parlay_book(body).send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for request in seen {
        assert_eq!(request.method, "POST");
        assert_eq!(request.body, br#"{"legs":[{"event_id":"e1","market_id":1}]}"#);
    }
}

#[tokio::test]
async fn an_answer_that_takes_too_long_is_a_timeout_and_is_tried_again() {
    let silent = ok().after(LONG * 9);
    let stalled = ok().header("Content-Length", "1000");
    for reply in [silent, stalled] {
        let server = TestServer::always(reply).await;
        let client = builder(&server.url).timeout(LONG).max_retries(1);
        let waiting = tokio::spawn(call(client.retry_initial_delay(ms(1))));
        for requests in 1..=2 {
            until(|| server.count() == requests).await;
            pass(LONG).await;
        }
        let err = waiting.await.unwrap().unwrap_err();
        assert!(err.is_timeout(), "{err:?}");
        assert_eq!(err.to_string(), "therundown: the request timed out after 20s");
        assert_eq!(server.count(), 2);
    }
}
