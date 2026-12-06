//! Retries, timeouts, decoding and response headers, ported from the Go SDK's `retry_test.go`
//! and `transport_test.go`.
//!
//! The Go tests inject a fake sleep and a fake random source. The Rust library has no such
//! hook, so these tests use short real delays, the number of requests the server saw, the
//! retry count on the response and time bounds. The exact backoff arithmetic is unit-tested in
//! `src/transport.rs`.

mod support;

use std::error::Error as StdError;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use support::server::{dead_url, Reply, TestServer};
use support::TEST_KEY;
use therundown::models::ParlayBookRequest;
use therundown::{Client, ClientBuilder, Error};

const SPORTS: &str = r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}]}"#;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn ok() -> Reply {
    Reply::json(200, SPORTS)
}

fn ok_with(body: &str) -> Reply {
    Reply::json(200, body)
}

fn failure(status: u16, body: &str) -> Reply {
    Reply::json(status, body)
}

fn builder(url: &str) -> ClientBuilder {
    Client::builder().api_key(TEST_KEY).base_url(url)
}

/// A client with `retries` retries and short delays.
fn fast(url: &str, retries: u32) -> Client {
    builder(url)
        .max_retries(retries)
        .retry_initial_delay(ms(5))
        .retry_max_delay(ms(20))
        .build()
        .unwrap()
}

/// A server where entry N answers request N and the last entry answers every later request.
async fn scripted(replies: Vec<Reply>) -> TestServer {
    assert!(!replies.is_empty());
    TestServer::start(move |_, number| replies[(number - 1).min(replies.len() - 1)].clone()).await
}

/// Like `scripted`, and it also records when each request arrived.
async fn timed(replies: Vec<Reply>) -> (TestServer, Arc<Mutex<Vec<Instant>>>) {
    let times = Arc::new(Mutex::new(Vec::new()));
    let log = times.clone();
    let server = TestServer::start(move |_, number| {
        log.lock().unwrap().push(Instant::now());
        replies[(number - 1).min(replies.len() - 1)].clone()
    })
    .await;
    (server, times)
}

/// The waits between the attempts the server saw.
fn gaps(times: &Arc<Mutex<Vec<Instant>>>) -> Vec<Duration> {
    let times = times.lock().unwrap();
    times
        .windows(2)
        .map(|pair| pair[1].duration_since(pair[0]))
        .collect()
}

/// Checks that a measured wait is at least `low` and at most `high`.
#[track_caller]
fn assert_between(what: &str, got: Duration, low: Duration, high: Duration) {
    assert!(got + ms(1) >= low, "{what}: {got:?} is shorter than {low:?}");
    assert!(got <= high, "{what}: {got:?} is longer than {high:?}");
}

/// Slack added to the upper bound of a time check, so a loaded machine does not fail a test.
const SLACK: Duration = Duration::from_millis(300);

/// The range the library documents for a backoff wait: 0.75 to 1.25 of the nominal delay.
#[track_caller]
fn assert_backoff_gap(what: &str, got: Duration, nominal: Duration) {
    assert_between(what, got, nominal.mul_f64(0.75), nominal.mul_f64(1.25) + SLACK);
}

#[track_caller]
fn retries_of_error(err: &Error) -> u32 {
    err.as_api().expect("an API error").response.retries()
}

// ---------------------------------------------------------------------------------------
// Go: TestDefaultRetries
// ---------------------------------------------------------------------------------------

// Go: TestDefaultRetries (two retries by default: three requests in all)
#[tokio::test]
async fn two_retries_by_default_make_three_requests() {
    let server = TestServer::always(failure(503, r#"{"message":"down"}"#)).await;
    let client = builder(&server.url)
        .retry_initial_delay(ms(5))
        .retry_max_delay(ms(20))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    assert_eq!(server.count(), 3, "server saw the wrong number of requests");
    assert_eq!(err.status(), Some(503), "{err}");
    assert_eq!(retries_of_error(&err), 2);
    // Two waits happened: each at least 0.75 of its nominal delay (5 ms, then 10 ms).
    assert!(started.elapsed() + ms(1) >= ms(5).mul_f64(0.75) + ms(10).mul_f64(0.75));
}

// Go: TestDefaultRetries (the default waits are 500 ms and 1 s)
#[tokio::test]
async fn default_retry_waits_are_half_a_second_then_one_second() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url).build().unwrap();
    let err = client.sports().list().send().await.unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(server.count(), 3);
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 2);
    assert_backoff_gap("first wait", gaps[0], ms(500));
    assert_backoff_gap("second wait", gaps[1], ms(1000));
}

// Go: TestDefaultRetries (503 then 200 succeeds and counts one retry)
#[tokio::test]
async fn a_503_then_a_200_succeeds_and_counts_one_retry() {
    let server = scripted(vec![failure(503, "{}"), ok()]).await;
    let client = fast(&server.url, 2);
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    assert_eq!(response.meta.status(), 200);
    assert_eq!(response.data.sports.len(), 1);
    assert_eq!(server.count(), 2);
}

// Go: TestDefaultRetries (a first-try success has Retries 0 and never sleeps)
#[tokio::test]
async fn a_first_try_success_has_no_retries_and_never_waits() {
    let server = scripted(vec![ok()]).await;
    // A long delay would show up as a slow call if the client waited at all.
    let client = builder(&server.url)
        .retry_initial_delay(Duration::from_secs(5))
        .build()
        .unwrap();
    let started = Instant::now();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 0);
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(server.count(), 1);
}

// ---------------------------------------------------------------------------------------
// Go: TestRetriedAndNotRetriedStatuses
// ---------------------------------------------------------------------------------------

// Go: TestRetriedAndNotRetriedStatuses (retried)
#[tokio::test]
async fn retried_statuses_are_tried_again() {
    for status in [408u16, 500, 502, 503, 504] {
        let server = TestServer::always(failure(status, "{}")).await;
        let client = fast(&server.url, 3);
        let err = client.sports().list().send().await.unwrap_err();
        assert_eq!(
            server.count(),
            4,
            "{status}: the server saw the wrong number of requests"
        );
        assert_eq!(err.status(), Some(status), "{status}: {err}");
        assert_eq!(retries_of_error(&err), 3, "{status}");
    }
}

// Go: TestRetriedAndNotRetriedStatuses (not retried)
#[tokio::test]
async fn other_statuses_are_not_retried() {
    for status in [400u16, 401, 402, 403, 404, 409, 418, 422, 501, 505] {
        let server = TestServer::always(failure(status, "{}")).await;
        // A long delay: a retry would make the call slow, and the count would be above 1.
        let client = builder(&server.url)
            .max_retries(3)
            .retry_initial_delay(Duration::from_secs(5))
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client.sports().list().send().await.unwrap_err();
        assert_eq!(err.status(), Some(status), "{status}: {err}");
        assert_eq!(server.count(), 1, "{status}: the request was repeated");
        assert_eq!(retries_of_error(&err), 0, "{status}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{status}: the call waited"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Go: TestRateLimitRetries
// ---------------------------------------------------------------------------------------

// Go: TestRateLimitRetries (Retry-After of 1 s waits between 1 s and 1.25 s)
#[tokio::test]
async fn retry_after_of_one_second_waits_one_second_plus_jitter() {
    let (server, times) = timed(vec![
        failure(429, r#"{"error":"Rate limit exceeded"}"#).header("Retry-After", "1"),
        ok(),
    ])
    .await;
    // The backoff delays are tiny, so a wait near one second can only come from Retry-After.
    let client = fast(&server.url, 2);
    client.sports().list().send().await.unwrap();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 1);
    assert_between("wait", gaps[0], Duration::from_secs(1), ms(1250) + SLACK);
}

// Go: TestRateLimitRetries (the jitter spans 0 to 250 ms on top of Retry-After)
//
// The Go test fixes the random source. Here the jitter cannot be fixed, so several runs show
// that every wait lies in the documented range from 1 s to 1.25 s.
#[tokio::test]
async fn retry_after_jitter_stays_within_a_quarter_second() {
    let mut waits = Vec::new();
    for _ in 0..3 {
        let (server, times) = timed(vec![failure(429, "{}").header("Retry-After", "1"), ok()]).await;
        fast(&server.url, 1).sports().list().send().await.unwrap();
        waits.extend(gaps(&times));
    }
    assert_eq!(waits.len(), 3);
    for wait in waits {
        assert_between("wait", wait, Duration::from_secs(1), ms(1250) + SLACK);
    }
}

// Go: TestRateLimitRetries (a fractional Retry-After)
#[tokio::test]
async fn a_fractional_retry_after_is_honoured() {
    let (server, times) = timed(vec![failure(429, "{}").header("Retry-After", "0.5"), ok()]).await;
    fast(&server.url, 1).sports().list().send().await.unwrap();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 1);
    assert_between("wait", gaps[0], ms(500), ms(750) + SLACK);
}

// Go: TestRateLimitRetries (Retry-After is also honoured on a 503)
//
// The Go test uses 3 s. One second is used here to keep the test short.
#[tokio::test]
async fn retry_after_is_also_honoured_on_a_503() {
    let (server, times) = timed(vec![failure(503, "{}").header("Retry-After", "1"), ok()]).await;
    let response = fast(&server.url, 1).sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 1);
    assert_between("wait", gaps[0], Duration::from_secs(1), ms(1250) + SLACK);
}

// Go: TestRateLimitRetries (a Retry-After of 0 is retried at once, plus the jitter)
#[tokio::test]
async fn a_retry_after_of_zero_retries_without_a_long_wait() {
    let (server, times) = timed(vec![failure(429, "{}").header("Retry-After", "0"), ok()]).await;
    // A long backoff delay would be used if the header were ignored.
    let client = builder(&server.url)
        .max_retries(1)
        .retry_initial_delay(Duration::from_secs(5))
        .build()
        .unwrap();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    let gaps = gaps(&times);
    assert_between("wait", gaps[0], Duration::ZERO, ms(250) + SLACK);
}

// Go: TestRateLimitRetries (a 429 without Retry-After uses the backoff)
#[tokio::test]
async fn a_429_without_retry_after_uses_the_backoff() {
    let (server, times) = timed(vec![failure(429, r#"{"error":"Rate limit exceeded"}"#), ok()]).await;
    let client = builder(&server.url)
        .max_retries(2)
        .retry_initial_delay(ms(40))
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 1);
    assert_backoff_gap("wait", gaps[0], ms(40));
}

// Go: TestRateLimitRetries (a 429 of unknown type is retried)
#[tokio::test]
async fn a_429_of_unknown_type_is_retried() {
    let server = scripted(vec![failure(429, "{}"), ok()]).await;
    let response = fast(&server.url, 2).sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    assert_eq!(server.count(), 2);
}

// Go: TestRateLimitRetries (the six replies that are not retried)
#[tokio::test]
async fn rate_limits_that_cannot_clear_soon_are_not_retried() {
    let cases: Vec<(&str, Reply)> = vec![
        (
            "a daily data point limit",
            failure(429, r#"{"error":"Daily data point limit reached"}"#).header("Retry-After", "1"),
        ),
        (
            "a monthly data point limit",
            failure(429, r#"{"error":"Monthly limit reached"}"#).header("Retry-After", "1"),
        ),
        (
            "a weekly limit",
            failure(429, r#"{"message":"weekly limit reached"}"#),
        ),
        ("period daily with no text", failure(429, r#"{"period":"daily"}"#)),
        (
            "a Retry-After above the maximum",
            failure(429, r#"{"error":"Rate limit exceeded"}"#).header("Retry-After", "61"),
        ),
        (
            "a Retry-After a day long",
            failure(429, "{}").header("Retry-After", "86400"),
        ),
    ];
    for (name, reply) in cases {
        let server = scripted(vec![reply, ok()]).await;
        let client = builder(&server.url)
            .max_retries(2)
            .retry_initial_delay(Duration::from_secs(5))
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client.sports().list().send().await.unwrap_err();
        assert!(err.is_rate_limit(), "{name}: {err}");
        assert_eq!(server.count(), 1, "{name}: the request was repeated");
        assert_eq!(retries_of_error(&err), 0, "{name}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{name}: the call waited"
        );
    }
}

// Go: TestRateLimitRetries (a Retry-After equal to the maximum is retried, a longer one is not)
//
// The Go test sets a 2 s maximum and tries 2, 2.5 and 3. The same shape is used here with a
// 1 s maximum, to keep the test short.
#[tokio::test]
async fn a_retry_after_equal_to_the_maximum_is_retried_and_a_longer_one_is_not() {
    for (header, retried) in [("1", true), ("1.5", false), ("2", false)] {
        let server = scripted(vec![failure(429, "{}").header("Retry-After", header), ok()]).await;
        let client = builder(&server.url)
            .max_retries(2)
            .retry_initial_delay(ms(5))
            .max_retry_after(Duration::from_secs(1))
            .build()
            .unwrap();
        let result = client.sports().list().send().await;
        if retried {
            let response = result
                .unwrap_or_else(|err| panic!("Retry-After {header}: {err}, want a retry that succeeds"));
            assert_eq!(response.meta.retries(), 1, "Retry-After {header}");
            assert_eq!(server.count(), 2, "Retry-After {header}");
        } else {
            let err = result.unwrap_err();
            assert!(err.is_rate_limit(), "Retry-After {header}: {err}, want the 429");
            assert_eq!(server.count(), 1, "Retry-After {header}");
        }
    }
}

// Go: TestRateLimitRetries (a Retry-After of 60 s, the default maximum, is retried)
//
// A real test cannot wait 60 s. A call that is still waiting after half a second, with one
// request seen, was retried. A Retry-After of 61 s is returned at once (see the test above).
#[tokio::test]
async fn a_retry_after_of_sixty_seconds_is_waited_for() {
    let server = scripted(vec![failure(429, "{}").header("Retry-After", "60"), ok()]).await;
    let client = builder(&server.url).build().unwrap();
    let outcome = tokio::time::timeout(ms(600), client.sports().list().send()).await;
    assert!(
        outcome.is_err(),
        "the call returned instead of waiting: {outcome:?}"
    );
    assert_eq!(server.count(), 1);
}

// Go: TestRateLimitRetries (a longer Retry-After on a 503 is not retried either)
#[tokio::test]
async fn a_long_retry_after_on_a_503_is_not_retried() {
    let server = scripted(vec![failure(503, "{}").header("Retry-After", "120"), ok()]).await;
    let client = builder(&server.url).build().unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_server(), "{err}");
    assert_eq!(server.count(), 1);
    assert!(started.elapsed() < Duration::from_secs(2));
}

// ---------------------------------------------------------------------------------------
// Go: TestBackoffSequence
// ---------------------------------------------------------------------------------------

// Go: TestBackoffSequence (the waits double: 500 ms, 1, 2, 4, 8 and 8 s)
//
// Scaled down to a 40 ms initial delay. Each gap between the attempts the server saw must lie
// in the documented jitter range of its nominal delay, and the ranges of neighbouring delays
// do not overlap, so the gaps grow by doubling.
#[tokio::test]
async fn the_waits_double_with_each_retry() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url)
        .max_retries(4)
        .retry_initial_delay(ms(40))
        .retry_max_delay(Duration::from_secs(10))
        .build()
        .unwrap();
    let err = client.sports().list().send().await.unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert_eq!(server.count(), 5);
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 4);
    for (index, nominal) in [40u64, 80, 160, 320].into_iter().enumerate() {
        assert_backoff_gap(&format!("wait {}", index + 1), gaps[index], ms(nominal));
    }
}

// Go: TestBackoffSequence (the cap holds, with the jitter at its extremes)
//
// The waits grow to the cap and stay there. A capped wait is the cap times a jitter factor, so
// it never goes above 1.25 times `retry_max_delay`.
#[tokio::test]
async fn the_waits_stop_growing_at_the_maximum_delay() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url)
        .max_retries(6)
        .retry_initial_delay(ms(40))
        .retry_max_delay(ms(100))
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap_err();
    assert_eq!(server.count(), 7);
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 6);
    for (index, nominal) in [40u64, 80, 100, 100, 100, 100].into_iter().enumerate() {
        assert_backoff_gap(&format!("wait {}", index + 1), gaps[index], ms(nominal));
    }
}

// Go: TestBackoffSequence (WithRetry changes the base and the cap)
//
// The Go test sets 100 ms and 300 ms and expects 100, 200, 300, 300. Scaled to 40 ms and 100 ms,
// the nominal delays are 40, 80, 100, 100.
#[tokio::test]
async fn the_builder_changes_the_base_and_the_cap() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url)
        .max_retries(4)
        .retry_initial_delay(ms(40))
        .retry_max_delay(ms(100))
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap_err();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 4);
    for (index, nominal) in [40u64, 80, 100, 100].into_iter().enumerate() {
        assert_backoff_gap(&format!("wait {}", index + 1), gaps[index], ms(nominal));
    }
}

// Go: TestBackoffSequence (a zero RetryConfig field keeps its default)
//
// There is no zero value in Rust: a setting that is never called keeps its default. Setting
// only the maximum delay leaves the initial delay at 500 ms. The waits are 500 ms and then
// 1 s, which is the cap here.
#[tokio::test]
async fn setting_only_the_maximum_delay_keeps_the_default_initial_delay() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url)
        .max_retries(2)
        .retry_max_delay(Duration::from_secs(1))
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap_err();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 2);
    assert_backoff_gap("first wait", gaps[0], ms(500));
    assert_backoff_gap("second wait", gaps[1], ms(1000));
}

// Go: TestBackoffSequence (a zero RetryConfig field keeps its default)
//
// In Go a zero field means "keep the default". The Rust builder takes a `Duration`, and a zero
// delay is rejected when the client is built. This test records that behaviour.
#[tokio::test]
async fn a_zero_retry_delay_is_rejected_when_the_client_is_built() {
    let zero_initial = builder("http://127.0.0.1:1")
        .retry_initial_delay(Duration::ZERO)
        .build();
    assert!(matches!(zero_initial, Err(Error::InvalidArgument(_))));
    let zero_max = builder("http://127.0.0.1:1")
        .retry_max_delay(Duration::ZERO)
        .build();
    assert!(matches!(zero_max, Err(Error::InvalidArgument(_))));
}

// Go: TestBackoffSequence (WithRetry in two steps keeps both changes)
//
// The builder has one setter for each value. Setting the two in separate calls keeps both: the
// initial delay is 40 ms and the cap is 60 ms, so the waits are 40, 60 and 60.
#[tokio::test]
async fn setting_the_initial_delay_and_the_maximum_in_two_calls_keeps_both() {
    let (server, times) = timed(vec![failure(503, "{}")]).await;
    let client = builder(&server.url)
        .max_retries(3)
        .retry_initial_delay(ms(40))
        .retry_max_delay(ms(60))
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap_err();
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 3);
    for (index, nominal) in [40u64, 60, 60].into_iter().enumerate() {
        assert_backoff_gap(&format!("wait {}", index + 1), gaps[index], ms(nominal));
    }
}

// ---------------------------------------------------------------------------------------
// Go: TestRetryLimits
// ---------------------------------------------------------------------------------------

// Go: TestRetryLimits (WithMaxRetries(0) sends one request and never waits)
#[tokio::test]
async fn zero_retries_send_one_request_and_never_wait() {
    let server = TestServer::always(failure(503, "{}")).await;
    let client = builder(&server.url)
        .max_retries(0)
        .retry_initial_delay(Duration::from_secs(5))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_server(), "{err}");
    assert_eq!(server.count(), 1);
    assert_eq!(retries_of_error(&err), 0);
    assert!(started.elapsed() < Duration::from_secs(2));
}

// Go: TestRetryLimits (WithMaxRetries(10) allows eleven requests)
#[tokio::test]
async fn ten_retries_allow_eleven_requests() {
    let server = TestServer::always(failure(503, "{}")).await;
    let client = builder(&server.url)
        .max_retries(10)
        .retry_initial_delay(ms(1))
        .retry_max_delay(ms(2))
        .build()
        .unwrap();
    let err = client.sports().list().send().await.unwrap_err();
    assert_eq!(server.count(), 11);
    assert_eq!(retries_of_error(&err), 10);
}

// Go: TestRetryLimits (after the last retry the last error comes back with its response)
#[tokio::test]
async fn after_the_last_retry_the_last_error_comes_back_with_its_response() {
    let server = scripted(vec![
        failure(503, r#"{"message":"first"}"#).header("X-Request-Id", "r1"),
        failure(502, r#"{"message":"second"}"#).header("X-Request-Id", "r2"),
        failure(500, r#"{"message":"third"}"#).header("X-Request-Id", "r3"),
    ])
    .await;
    let err = fast(&server.url, 2).sports().list().send().await.unwrap_err();
    let api = err.as_api().expect("an API error");
    assert_eq!(api.status, 500);
    assert_eq!(api.message, "third");
    assert_eq!(api.request_id.as_deref(), Some("r3"));
    assert_eq!(api.response.status(), 500);
    assert_eq!(api.response.retries(), 2);
    assert_eq!(api.response.request_id(), Some("r3"));
    assert_eq!(err.request_id(), Some("r3"));
    assert_eq!(api.response.body(), br#"{"message":"third"}"#);
}

// Go: TestRetryLimits (a different failure on each attempt, then success)
#[tokio::test]
async fn a_different_failure_on_each_attempt_then_success() {
    let (server, times) = timed(vec![
        failure(500, "{}"),
        failure(429, "{}").header("Retry-After", "1"),
        ok(),
    ])
    .await;
    let client = builder(&server.url)
        .max_retries(2)
        .retry_initial_delay(ms(40))
        .build()
        .unwrap();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 2);
    let gaps = gaps(&times);
    assert_eq!(gaps.len(), 2);
    assert_backoff_gap("wait after the 500", gaps[0], ms(40));
    assert_between(
        "wait after the 429",
        gaps[1],
        Duration::from_secs(1),
        ms(1250) + SLACK,
    );
}

// ---------------------------------------------------------------------------------------
// Go: TestConnectionErrorsAreRetried
// ---------------------------------------------------------------------------------------

// Go: TestConnectionErrorsAreRetried (a refused connection is retried and ends as a ConnectionError)
#[tokio::test]
async fn a_refused_connection_is_retried_and_ends_as_a_connection_error() {
    let url = dead_url().await;
    let client = builder(&url)
        .max_retries(2)
        .retry_initial_delay(ms(40))
        .retry_max_delay(Duration::from_secs(10))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    match &err {
        Error::Connection(conn) => assert!(!conn.timeout, "timeout is true for a refused connection"),
        other => panic!("{other:?}, want a connection error"),
    }
    assert!(err.is_connection());
    assert!(!err.is_timeout());
    assert!(
        err.to_string().starts_with("therundown: could not reach the API"),
        "{err}"
    );
    assert!(err.as_api().is_none());
    // Two waits (40 ms and 80 ms nominal) happened, so the call took at least 0.75 of both.
    let elapsed = started.elapsed();
    assert!(
        elapsed + ms(1) >= ms(40).mul_f64(0.75) + ms(80).mul_f64(0.75),
        "took only {elapsed:?}"
    );
}

// Go: TestConnectionErrorsAreRetried (a dropped connection is a ConnectionError and is retried)
#[tokio::test]
async fn a_dropped_connection_is_a_connection_error_and_is_retried() {
    let server = TestServer::always(Reply::hang_up()).await;
    let err = fast(&server.url, 1).sports().list().send().await.unwrap_err();
    assert!(err.is_connection(), "{err:?}");
    assert!(!err.is_timeout());
    assert_eq!(server.count(), 2, "the dropped request was not tried again");
}

// Go: TestConnectionErrorsAreRetried (a dropped connection followed by an answer succeeds)
#[tokio::test]
async fn a_call_succeeds_after_a_dropped_connection() {
    let server = scripted(vec![Reply::hang_up(), ok()]).await;
    let response = fast(&server.url, 1).sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    assert_eq!(server.count(), 2);
}

// Go: TestConnectionErrorsAreRetried (a connection error is not retried with WithMaxRetries(0))
#[tokio::test]
async fn a_connection_error_is_not_retried_with_zero_retries() {
    let url = dead_url().await;
    // With a retry the call would wait at least 7.5 s.
    let client = builder(&url)
        .max_retries(0)
        .retry_initial_delay(Duration::from_secs(10))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_connection(), "{err:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

// ---------------------------------------------------------------------------------------
// Go: TestPostIsRetried
// ---------------------------------------------------------------------------------------

// Go: TestPostIsRetried
#[tokio::test]
async fn a_post_is_retried_with_the_same_body() {
    let server = scripted(vec![failure(503, "{}"), ok_with("{}")]).await;
    let body: ParlayBookRequest = serde_json::from_value(serde_json::json!({
        "legs": [
            {"event_id": "e1", "market_id": 1},
            {"event_id": "e2", "market_id": 2},
        ]
    }))
    .unwrap();
    let response = fast(&server.url, 2)
        .odds()
        .parlay_book(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.meta.retries(), 1);
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for (index, request) in seen.iter().enumerate() {
        assert_eq!(request.method, "POST", "request {}", index + 1);
        assert_eq!(
            request.header("content-type"),
            Some("application/json"),
            "request {}",
            index + 1
        );
    }
    assert!(!seen[0].body.is_empty());
    assert_eq!(seen[0].body, seen[1].body, "the retried request body differs");
}

// ---------------------------------------------------------------------------------------
// Go: TestContextCancelledDuringRetryWait, TestRealSleepStopsWhenContextIsDone
// ---------------------------------------------------------------------------------------

// Go: TestContextCancelledDuringRetryWait
//
// Cancelling in Rust means dropping the future. A task that is aborted during the retry wait
// must not send the retry afterwards.
#[tokio::test]
async fn a_call_cancelled_during_the_retry_wait_sends_no_retry() {
    let server = scripted(vec![failure(503, "{}").header("Retry-After", "1"), ok()]).await;
    let client = builder(&server.url).build().unwrap();
    let task = tokio::spawn(async move { client.sports().list().send().await });
    // The first answer arrives within milliseconds, so the task is in its one second wait now.
    tokio::time::sleep(ms(300)).await;
    assert_eq!(server.count(), 1);
    task.abort();
    let joined = task.await;
    assert!(joined.unwrap_err().is_cancelled());
    // The wait would have ended after one second. No retry may arrive after that.
    tokio::time::sleep(ms(1500)).await;
    assert_eq!(server.count(), 1, "a retry was sent after the call was cancelled");
}

// Go: TestRealSleepStopsWhenContextIsDone
//
// The retry wait is a real sleep. When the caller gives up, the wait ends at once: the call is
// dropped when the limit passes, long before the 30 s the server asked for.
#[tokio::test]
async fn the_retry_wait_stops_when_the_caller_gives_up() {
    let server = scripted(vec![failure(503, "{}").header("Retry-After", "30"), ok()]).await;
    let client = builder(&server.url)
        .max_retry_after(Duration::from_secs(120))
        .build()
        .unwrap();
    let started = Instant::now();
    let outcome = tokio::time::timeout(ms(400), client.sports().list().send()).await;
    assert!(
        outcome.is_err(),
        "the call finished before the limit: {outcome:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the call did not stop at once"
    );
    assert_eq!(server.count(), 1);
}

// Go: TestRealSleepStopsWhenContextIsDone (a short wait ends normally)
#[tokio::test]
async fn a_short_wait_ends_normally() {
    let server = scripted(vec![failure(503, "{}").header("Retry-After", "0"), ok()]).await;
    let client = builder(&server.url).build().unwrap();
    let response = tokio::time::timeout(Duration::from_secs(10), client.sports().list().send())
        .await
        .expect("the call finished")
        .unwrap();
    assert_eq!(response.meta.retries(), 1);
}

// ---------------------------------------------------------------------------------------
// Go: TestUnexpectedResponseIsNotRetried
// ---------------------------------------------------------------------------------------

// Go: TestUnexpectedResponseIsNotRetried
#[tokio::test]
async fn an_unexpected_response_is_not_retried() {
    for (name, body) in [
        ("invalid JSON", "{not json"),
        ("empty body", ""),
        ("wrong type", r#""a string""#),
    ] {
        let server = scripted(vec![ok_with(body), ok()]).await;
        let client = builder(&server.url)
            .max_retries(2)
            .retry_initial_delay(Duration::from_secs(5))
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client.sports().list().send().await.unwrap_err();
        assert!(matches!(err, Error::UnexpectedResponse(_)), "{name}: {err:?}");
        assert_eq!(server.count(), 1, "{name}: the request was repeated");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{name}: the call waited"
        );
    }
}

// ---------------------------------------------------------------------------------------
// Go: TestTimeout
// ---------------------------------------------------------------------------------------

/// A server that sends the status line and headers of a 200 answer with a body of 1000 bytes,
/// sends a few bytes of it, and then stalls.
struct StalledBody {
    url: String,
    hits: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for StalledBody {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn stalled_body_server() -> StalledBody {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let counter = counter.clone();
            tokio::spawn(async move {
                let mut buffer: Vec<u8> = Vec::new();
                while !buffer.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0u8; 4096];
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buffer.extend_from_slice(&chunk[..n]),
                    }
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let head =
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{";
                if stream.write_all(head.as_bytes()).await.is_err() || stream.flush().await.is_err() {
                    return;
                }
                std::future::pending::<()>().await;
            });
        }
    });
    StalledBody { url, hits, task }
}

// Go: TestTimeout (a server that never answers gives a timed-out ConnectionError)
#[tokio::test]
async fn a_server_that_never_answers_gives_a_timeout_error() {
    let server = TestServer::always(ok().after(Duration::from_secs(60))).await;
    let client = builder(&server.url)
        .timeout(ms(100))
        .max_retries(0)
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "the call took {:?}",
        started.elapsed()
    );
    match &err {
        Error::Connection(conn) => assert!(conn.timeout, "timeout is false"),
        other => panic!("{other:?}, want a connection error"),
    }
    assert!(err.is_timeout());
    assert!(err.is_connection());
    assert_eq!(err.to_string(), "therundown: the request timed out after 100ms");
}

// Go: TestTimeout (a server that stalls while sending the body is a timeout too)
#[tokio::test]
async fn a_server_that_stalls_while_sending_the_body_is_a_timeout_too() {
    let server = stalled_body_server().await;
    let client = builder(&server.url)
        .timeout(ms(100))
        .max_retries(0)
        .build()
        .unwrap();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_timeout(), "{err:?}, want a timed-out connection error");
    assert_eq!(err.to_string(), "therundown: the request timed out after 100ms");
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
}

// Go: TestTimeout (each attempt gets the full timeout and a timeout is retried)
#[tokio::test]
async fn each_attempt_gets_the_full_timeout_and_a_timeout_is_retried() {
    let server = scripted(vec![ok().after(Duration::from_secs(60)), ok()]).await;
    let client = builder(&server.url)
        .timeout(ms(150))
        .max_retries(1)
        .retry_initial_delay(ms(5))
        .retry_max_delay(ms(20))
        .build()
        .unwrap();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    assert_eq!(server.count(), 2);
}

// Go: TestTimeout (a timeout with retries ends as a timeout after every attempt)
#[tokio::test]
async fn a_timeout_with_retries_ends_as_a_timeout_after_every_attempt() {
    let server = TestServer::always(ok().after(Duration::from_secs(60))).await;
    let client = builder(&server.url)
        .timeout(ms(50))
        .max_retries(2)
        .retry_initial_delay(ms(5))
        .retry_max_delay(ms(20))
        .build()
        .unwrap();
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_timeout(), "{err:?}");
    assert_eq!(server.count(), 3);
}

// Go: TestTimeout (a call within the timeout is not affected)
#[tokio::test]
async fn a_call_within_the_timeout_is_not_affected() {
    let server = TestServer::always(ok().after(ms(30))).await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(5))
        .max_retries(0)
        .build()
        .unwrap();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.data.sports.len(), 1);
}

// Go: TestTimeout (the per-call timeout replaces the client's)
#[tokio::test]
async fn the_per_call_timeout_replaces_the_clients() {
    let server = TestServer::always(ok().after(Duration::from_secs(60))).await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(30))
        .max_retries(0)
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client.sports().list().timeout(ms(100)).send().await.unwrap_err();
    assert!(err.is_timeout(), "{err:?}");
    assert_eq!(err.to_string(), "therundown: the request timed out after 100ms");
    assert!(started.elapsed() < Duration::from_secs(5));
}

// ---------------------------------------------------------------------------------------
// Go: TestCallerContext
// ---------------------------------------------------------------------------------------

// Go: TestCallerContext (an already cancelled context returns context.Canceled and sends nothing)
//
// A Rust future does nothing until it is polled, so a call that is dropped before it is awaited
// sends nothing.
#[tokio::test]
async fn a_call_dropped_before_it_is_awaited_sends_nothing() {
    let server = scripted(vec![ok()]).await;
    let client = fast(&server.url, 2);
    let call = client.sports().list().send();
    drop(call);
    tokio::time::sleep(ms(100)).await;
    assert_eq!(server.count(), 0);
}

// Go: TestCallerContext (cancelling while the request is in flight returns context.Canceled)
//
// The cancelled call is not retried: the future is gone, so nothing more is sent.
#[tokio::test]
async fn cancelling_while_the_request_is_in_flight_stops_the_call() {
    let arrived = Arc::new(tokio::sync::Notify::new());
    let signal = arrived.clone();
    let server = TestServer::start(move |_, _| {
        signal.notify_one();
        ok().after(Duration::from_secs(60))
    })
    .await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let started = Instant::now();
    let outcome = tokio::select! {
        result = client.sports().list().send() => Some(result),
        _ = arrived.notified() => None,
    };
    assert!(outcome.is_none(), "the call finished: {outcome:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    // The default retries are 2. A cancelled call must not use them.
    tokio::time::sleep(ms(700)).await;
    assert_eq!(server.count(), 1, "a cancelled call was retried");
}

// Go: TestCallerContext (the caller's own deadline passing returns the deadline error, not a timeout error)
//
// The nearest Rust thing is `tokio::time::timeout` around the call: the caller's limit ends the
// call with `Elapsed`, not with the library's timeout error, and nothing is retried.
#[tokio::test]
async fn the_callers_own_limit_passing_is_not_a_library_timeout() {
    let server = TestServer::always(ok().after(Duration::from_secs(60))).await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let outcome = tokio::time::timeout(ms(80), client.sports().list().send()).await;
    assert!(outcome.is_err(), "the call finished: {outcome:?}");
    tokio::time::sleep(ms(700)).await;
    assert_eq!(server.count(), 1, "the call was retried");
}

// Go: TestCallerContext (a deadline that passes while a body is being read)
#[tokio::test]
async fn the_callers_limit_passing_while_the_body_is_read_ends_the_call() {
    let server = stalled_body_server().await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let started = Instant::now();
    let outcome = tokio::time::timeout(ms(150), client.sports().list().send()).await;
    assert!(outcome.is_err(), "the call finished: {outcome:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------------------
// Go: TestDecoding
// ---------------------------------------------------------------------------------------

/// The unexpected-response error of a failed call.
#[track_caller]
fn unexpected(err: Error) -> Box<therundown::UnexpectedResponseError> {
    match err {
        Error::UnexpectedResponse(inner) => inner,
        other => panic!("{other:?}, want an unexpected-response error"),
    }
}

// Go: TestDecoding (an empty body on 200 is an UnexpectedResponseError)
#[tokio::test]
async fn an_empty_body_on_200_is_an_unexpected_response() {
    for body in ["", "   ", "\n\t \r\n"] {
        let server = TestServer::always(ok_with(body)).await;
        let err = fast(&server.url, 0).sports().list().send().await.unwrap_err();
        assert!(
            err.to_string().contains("empty body"),
            "body {body:?}: message {err}"
        );
        assert!(
            err.source().is_none(),
            "body {body:?}: an empty body has no cause, got {:?}",
            err.source()
        );
        let inner = unexpected(err);
        assert_eq!(inner.status, 200, "body {body:?}");
        assert_eq!(inner.response.status(), 200, "body {body:?}");
        assert_eq!(inner.response.body(), body.as_bytes(), "body {body:?}");
    }
}

// Go: TestDecoding (a 204 with no content is an empty body)
#[tokio::test]
async fn a_204_with_no_content_is_an_empty_body() {
    let server = TestServer::always(Reply::status(204)).await;
    let err = fast(&server.url, 0).sports().list().send().await.unwrap_err();
    assert!(err.to_string().contains("empty body"), "{err}");
    let inner = unexpected(err);
    assert_eq!(inner.status, 204);
    assert_eq!(inner.response.status(), 204);
}

// Go: TestDecoding (invalid JSON says the body is not JSON)
#[tokio::test]
async fn invalid_json_says_the_body_is_not_json() {
    for body in ["<html>oops</html>", r#"{"sports":"#, "plain text", "{'a':1}"] {
        let server = TestServer::always(ok_with(body)).await;
        let err = fast(&server.url, 0).sports().list().send().await.unwrap_err();
        assert!(
            err.to_string().contains("not JSON"),
            "body {body:?}: message {err}"
        );
        // The JSON syntax error is the cause (Go: errors.As to *json.SyntaxError).
        let cause = err
            .source()
            .and_then(|source| source.downcast_ref::<serde_json::Error>());
        let cause = cause.unwrap_or_else(|| panic!("body {body:?}: the JSON error is not the cause"));
        assert!(
            matches!(
                cause.classify(),
                serde_json::error::Category::Syntax | serde_json::error::Category::Eof
            ),
            "body {body:?}: {cause:?}"
        );
        let inner = unexpected(err);
        assert_eq!(inner.status, 200, "body {body:?}");
        assert_eq!(inner.response.body(), body.as_bytes(), "body {body:?}");
    }
}

// Go: TestDecoding (a wrong type says the package cannot read the body, and unwraps to the json error)
#[tokio::test]
async fn a_wrong_type_says_the_crate_cannot_read_the_body() {
    let server = TestServer::always(ok_with(r#""just a string""#)).await;
    let err = fast(&server.url, 0).sports().list().send().await.unwrap_err();
    assert!(err.to_string().contains("cannot read"), "message {err}");
    assert!(
        !err.to_string().contains("not JSON"),
        "a valid JSON value of the wrong type was called not JSON: {err}"
    );
    let cause = err
        .source()
        .and_then(|source| source.downcast_ref::<serde_json::Error>());
    let cause = cause.expect("the JSON error is the cause");
    assert_eq!(cause.classify(), serde_json::error::Category::Data);
    let inner = unexpected(err);
    assert_eq!(inner.status, 200);
    assert_eq!(inner.response.status(), 200);
}

// Go: TestDecoding (a wrong type inside the object)
#[tokio::test]
async fn a_wrong_type_inside_the_object_is_an_unexpected_response() {
    let server = TestServer::always(ok_with(r#"{"sports":"not a list"}"#)).await;
    let err = fast(&server.url, 0).sports().list().send().await.unwrap_err();
    assert!(err.to_string().contains("cannot read"), "message {err}");
    let cause = err
        .source()
        .and_then(|source| source.downcast_ref::<serde_json::Error>());
    let cause = cause.expect("the JSON error is the cause");
    assert_eq!(cause.classify(), serde_json::error::Category::Data);
    unexpected(err);
}

// Go: TestDecoding (unknown fields are ignored)
#[tokio::test]
async fn unknown_fields_are_ignored() {
    let server = TestServer::always(ok_with(
        r#"{"sports":[{"sport_id":4,"sport_name":"NBA","brand_new":{"x":[1,2]}}],"another":"field"}"#,
    ))
    .await;
    let response = fast(&server.url, 0).sports().list().send().await.unwrap();
    assert_eq!(response.data.sports[0].sport_name.as_deref(), Some("NBA"));
    assert_eq!(response.meta.status(), 200);
}

// Go: TestDecoding (a JSON null decodes to an empty result)
#[tokio::test]
async fn a_json_null_decodes_to_an_empty_result() {
    let server = TestServer::always(ok_with("null")).await;
    let response = fast(&server.url, 0)
        .sports()
        .list()
        .send()
        .await
        .unwrap_or_else(|err| {
            panic!("a null body should decode to an empty result: {err}");
        });
    assert!(response.data.sports.is_empty());
}

// Go: TestDecoding (an object response that is a list of objects)
#[tokio::test]
async fn a_response_that_is_a_list_of_objects() {
    let server = TestServer::always(ok_with(r#"[{"event_id":"e1"}]"#)).await;
    let response = fast(&server.url, 0)
        .markets()
        .for_event("e1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.data.len(), 1);
}

// Go: TestDecoding (a map response)
#[tokio::test]
async fn a_map_response() {
    let server = TestServer::always(ok_with(r#"{"4":{"dates":["2026-12-06"]}}"#)).await;
    let response = fast(&server.url, 0)
        .sports()
        .dates_for_sports([4])
        .send()
        .await
        .unwrap();
    assert_eq!(response.data.len(), 1);
    assert!(response.data.contains_key("4"));
}

// Go: TestDecoding (Response keeps the body bytes exactly)
#[tokio::test]
async fn the_response_keeps_the_body_bytes_exactly() {
    let body = "{ \"sports\" : [ ] }\n";
    let server = TestServer::always(ok_with(body)).await;
    let response = fast(&server.url, 0).sports().list().send().await.unwrap();
    assert_eq!(response.meta.body(), body.as_bytes());
}

// Go: TestDecoding (a large body is read whole)
#[tokio::test]
async fn a_large_body_is_read_whole() {
    let item = r#"{"sport_id":4,"sport_name":"NBA"}"#;
    let body = format!(r#"{{"sports":[{}]}}"#, vec![item; 5000].join(","));
    let server = TestServer::always(ok_with(&body)).await;
    let response = fast(&server.url, 0).sports().list().send().await.unwrap();
    assert_eq!(response.data.sports.len(), 5000);
    assert_eq!(response.meta.body().len(), body.len());
}

// ---------------------------------------------------------------------------------------
// Go: TestResponseHeadersArriveOnSuccessAndFailure
// ---------------------------------------------------------------------------------------

// Go: TestResponseHeadersArriveOnSuccessAndFailure
#[tokio::test]
async fn response_headers_arrive_on_success_and_failure() {
    let server = scripted(vec![
        failure(500, "{}").header("X-Custom", "yes"),
        ok().header("X-Custom", "again"),
    ])
    .await;
    let client = fast(&server.url, 0);
    let err = client.sports().list().send().await.unwrap_err();
    let api = err.as_api().expect("an API error");
    assert_eq!(api.response.header("x-custom"), Some("yes"));
    assert_eq!(
        api.response
            .headers()
            .get("X-Custom")
            .and_then(|v| v.to_str().ok()),
        Some("yes")
    );
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.header("x-custom"), Some("again"));
}
