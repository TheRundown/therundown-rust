//! Client settings, authentication, per-call options, raw requests and use from many tasks.
//! Ported from the Go SDK's `client_test.go`, `do_test.go` and `concurrency_test.go`.
//!
//! Every client here is built with an explicit `.api_key(..)`, so a key in the shell is never
//! picked up. The tests that need a client without a key, or that read the environment
//! variables, are in `tests/env.rs`.

mod support;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use support::server::{Reply, Seen, TestServer};
use support::{client, TEST_KEY};
use therundown::models::ParlayBookRequest;
use therundown::{Client, ClientBuilder, Error, OddsFormat};

const SPORTS_BODY: &str = r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}]}"#;
const KEY_HEADER: &str = "x-therundown-key";

fn builder(url: &str) -> ClientBuilder {
    Client::builder().api_key(TEST_KEY).base_url(url).max_retries(0)
}

async fn sports_server() -> TestServer {
    TestServer::always(Reply::json(200, SPORTS_BODY)).await
}

async fn empty_server() -> TestServer {
    TestServer::always(Reply::json(200, "{}")).await
}

/// Every value of the key header, as the server received it.
fn key_header_values(seen: &Seen) -> Vec<&str> {
    seen.headers
        .iter()
        .filter(|(name, _)| name == KEY_HEADER)
        .map(|(_, value)| value.as_str())
        .collect()
}

fn header_values<'a>(seen: &'a Seen, name: &str) -> Vec<&'a str> {
    seen.headers
        .iter()
        .filter(|(n, _)| n == name)
        .map(|(_, value)| value.as_str())
        .collect()
}

fn query_values(seen: &Seen, name: &str) -> Vec<String> {
    seen.query()
        .into_iter()
        .filter(|(n, _)| n == name)
        .map(|(_, v)| v)
        .collect()
}

fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect()
}

fn is_invalid<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::InvalidArgument(_)))
}

fn describe<T>(result: Result<T, Error>) -> String {
    match result {
        Ok(_) => "Ok".to_string(),
        Err(err) => format!("{err:?}"),
    }
}

fn assert_no_failures(failures: Vec<String>) {
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ---------------------------------------------------------------------------------------
// API keys
// ---------------------------------------------------------------------------------------

// Go: TestAPIKeySources (the rows that do not read the environment)
#[tokio::test]
async fn api_key_from_the_builder_is_sent_in_the_header() {
    let server = sports_server().await;
    let client = builder(&server.url).api_key("opt-key").build().unwrap();
    assert!(client.has_api_key());
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(key_header_values(&seen[0]), vec!["opt-key"]);
}

// Go: TestAPIKeySources ("whitespace around an option key is trimmed")
#[tokio::test]
async fn whitespace_around_a_builder_key_is_trimmed() {
    let server = sports_server().await;
    let client = builder(&server.url)
        .api_key("  \t padded-key \n ")
        .build()
        .unwrap();
    assert!(client.has_api_key());
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(key_header_values(&seen[0]), vec!["padded-key"]);
}

// Go: TestAPIKeySources ("a Latin-1 character is allowed"). The Rust client is stricter on
// purpose: a key is plain ASCII, so any other character is refused with a clear error when the
// client is built, and nothing is sent.
#[tokio::test]
async fn a_character_outside_ascii_in_the_key_is_refused() {
    let server = sports_server().await;
    let err = builder(&server.url)
        .api_key("caf\u{e9}-key")
        .build()
        .expect_err("the key is refused");
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(!err.to_string().contains("caf"), "{err}");
    assert_eq!(server.count(), 0);
}

// Go: TestInvalidAPIKeyFailsTheCallAndSendsNothing (option rows)
#[tokio::test]
async fn an_invalid_key_fails_build_and_sends_nothing() {
    let server = sports_server().await;
    let keys: Vec<(&str, &str)> = vec![
        ("empty", ""),
        ("blank", "  \t "),
        ("control character", "abc\u{1}def"),
        ("line break inside", "abc\ndef"),
        ("DEL", "abc\u{7f}def"),
        ("rune above U+00FF", "abc\u{100}"),
        ("emoji", "key\u{1F600}"),
        ("tab inside the key", "abc\tdef"),
        ("carriage return only", "abc\rdef"),
    ];
    let mut failures = Vec::new();
    for (name, key) in keys {
        match builder(&server.url).api_key(key).build() {
            Err(Error::InvalidArgument(text)) => {
                if !key.trim().is_empty() && text.contains(key) {
                    failures.push(format!("{name}: the error repeats the key: {text}"));
                }
            }
            Err(Error::MissingApiKey) => {
                failures.push(format!("{name}: an invalid key was reported as a missing key"))
            }
            other => failures.push(format!(
                "{name}: want InvalidArgument, got {:?}",
                other.map(|_| ())
            )),
        }
    }
    assert_eq!(server.count(), 0, "the server saw a request");
    assert_no_failures(failures);
}

// ---------------------------------------------------------------------------------------
// Authentication mode
// ---------------------------------------------------------------------------------------

// Go: TestAuthMode ("the default is the X-TheRundown-Key header and no key parameter")
#[tokio::test]
async fn header_auth_is_the_default_and_adds_no_query() {
    let server = empty_server().await;
    let client = client(&server.url);
    client.events().get("evt-1").send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].header("X-TheRundown-Key"), Some(TEST_KEY));
    assert_eq!(seen[0].raw_query, "");
}

// Go: TestAuthMode ("query auth puts key last, after the method's and WithQuery's parameters")
#[tokio::test]
async fn query_auth_puts_the_key_last() {
    let server = empty_server().await;
    let client = builder(&server.url).query_auth(true).build().unwrap();
    client
        .events()
        .get("evt-1")
        .odds_format(OddsFormat::Decimal)
        .market_ids([1, 2])
        .query("zeta", "1")
        .query("alpha", "2")
        .send()
        .await
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].query(),
        pairs(&[
            ("odds_format", "decimal"),
            ("market_ids", "1,2"),
            ("zeta", "1"),
            ("alpha", "2"),
            ("key", TEST_KEY),
        ])
    );
    assert!(
        key_header_values(&seen[0]).is_empty(),
        "a key header was sent with query auth"
    );
}

// Go: TestAuthMode ("a key with special characters round-trips in the query")
#[tokio::test]
async fn a_key_with_special_characters_round_trips_in_the_query() {
    let server = empty_server().await;
    let client = builder(&server.url)
        .query_auth(true)
        .api_key("k+e/y=1&x")
        .build()
        .unwrap();
    client.events().get("evt-1").send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(query_values(&seen[0], "key"), vec!["k+e/y=1&x"]);
    // The raw query holds the key escaped, so "&" and "=" cannot split it.
    assert_eq!(seen[0].raw_query.matches('&').count(), 0, "{}", seen[0].raw_query);
}

// Go: TestQueryOrderWithExtraParameters
#[tokio::test]
async fn query_order_with_extra_parameters() {
    let server = empty_server().await;
    let client = builder(&server.url).query_auth(true).build().unwrap();
    client
        .events()
        .get("e1")
        .odds_format(OddsFormat::Decimal)
        .query("x", "1")
        .send()
        .await
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let names: Vec<String> = seen[0].query().into_iter().map(|(n, _)| n).collect();
    assert_eq!(names, vec!["odds_format", "x", "key"]);
}

// ---------------------------------------------------------------------------------------
// Base URL
// ---------------------------------------------------------------------------------------

// Go: TestBaseURL ("accepted forms")
#[tokio::test]
async fn accepted_base_urls() {
    let server = sports_server().await;
    let cases: Vec<(&str, &str, &str)> = vec![
        ("plain origin", "", "/api/v2/sports"),
        ("a trailing slash is trimmed", "/", "/api/v2/sports"),
        ("a path prefix is kept", "/proxy", "/proxy/api/v2/sports"),
        (
            "a path prefix with a trailing slash",
            "/proxy/",
            "/proxy/api/v2/sports",
        ),
        ("several trailing slashes", "/proxy///", "/proxy/api/v2/sports"),
        ("a deeper prefix", "/a/b", "/a/b/api/v2/sports"),
        (
            "an escaped prefix stays escaped",
            "/a%20b/",
            "/a%20b/api/v2/sports",
        ),
    ];
    let mut failures = Vec::new();
    for (name, suffix, want_path) in cases {
        let before = server.count();
        let client = client(&format!("{}{}", server.url, suffix));
        if let Err(err) = client.sports().list().send().await {
            failures.push(format!("{name}: {err}"));
            continue;
        }
        let seen = server.seen();
        match seen.get(before) {
            Some(request) if request.path == want_path => {}
            Some(request) => failures.push(format!("{name}: path = {:?}, want {want_path:?}", request.path)),
            None => failures.push(format!("{name}: the server saw no request")),
        }
    }
    assert_no_failures(failures);
}

// Go: TestBaseURL ("surrounding whitespace is trimmed")
#[tokio::test]
async fn surrounding_whitespace_in_the_base_url_is_trimmed() {
    let server = sports_server().await;
    let client = client(&format!("  {}/proxy \n", server.url));
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].path, "/proxy/api/v2/sports");
}

// Go: TestBaseURL ("rejected forms", client option)
#[tokio::test]
async fn rejected_base_urls_fail_build() {
    let bad: Vec<(&str, &str)> = vec![
        ("empty", ""),
        ("no host", "http://"),
        ("no scheme", "127.0.0.1:8080"),
        ("a bare word", "example"),
        ("ftp scheme", "ftp://127.0.0.1"),
        ("websocket scheme", "ws://127.0.0.1"),
        ("credentials", "http://user:pass@127.0.0.1"),
        ("a user name only", "http://user@127.0.0.1"),
        ("a query", "http://127.0.0.1/?a=1"),
        ("a fragment", "http://127.0.0.1/#top"),
        ("unparseable", "://nope"),
        ("a control char in host", "http://127.0.0.1\u{0}/"),
    ];
    let mut failures = Vec::new();
    for (name, value) in bad {
        let result = Client::builder().api_key(TEST_KEY).base_url(value).build();
        if !is_invalid(&result) {
            failures.push(format!("{name}: want InvalidArgument, got {}", describe(result)));
        }
    }
    assert_no_failures(failures);
}

// ---------------------------------------------------------------------------------------
// Invalid settings
// ---------------------------------------------------------------------------------------

// Go: TestInvalidOptionsFailTheCallAndSendNothing (client options)
#[tokio::test]
async fn invalid_client_settings_fail_build() {
    type Change = Box<dyn Fn(ClientBuilder) -> ClientBuilder>;
    let rows: Vec<(&str, Change)> = vec![
        ("timeout zero", Box::new(|b| b.timeout(Duration::ZERO))),
        ("max retries 11", Box::new(|b| b.max_retries(11))),
        (
            "retry initial delay zero",
            Box::new(|b| b.retry_initial_delay(Duration::ZERO)),
        ),
        (
            "retry max delay zero",
            Box::new(|b| b.retry_max_delay(Duration::ZERO)),
        ),
        ("header empty name", Box::new(|b| b.header("", "v"))),
        ("header blank name", Box::new(|b| b.header("   ", "v"))),
        (
            "header name with a space",
            Box::new(|b| b.header("bad name", "v")),
        ),
        ("header CR in value", Box::new(|b| b.header("X-A", "a\rb"))),
        ("header LF in value", Box::new(|b| b.header("X-A", "a\nb"))),
        ("header LF in name", Box::new(|b| b.header("X-A\nX-B", "v"))),
        ("query empty name", Box::new(|b| b.query("", "v"))),
    ];
    let server = sports_server().await;
    let mut failures = Vec::new();
    for (name, change) in rows {
        let result = change(builder(&server.url)).build();
        if !is_invalid(&result) {
            failures.push(format!("{name}: want InvalidArgument, got {}", describe(result)));
        }
    }
    assert_eq!(server.count(), 0, "the server saw a request");
    assert_no_failures(failures);
}

// Go: TestInvalidOptionsFailTheCallAndSendNothing (call options leave the client usable)
#[tokio::test]
async fn an_invalid_call_option_fails_the_call_and_sends_nothing() {
    macro_rules! rows {
        ($client:expr, $server:expr, $failures:expr, $( $name:literal => |$r:ident| $e:expr ),+ $(,)?) => {{
            $(
                {
                    let before = $server.count();
                    let $r = $client.sports().list();
                    let result = $e.send().await;
                    if !is_invalid(&result) {
                        $failures.push(format!("{}: want InvalidArgument, got {}", $name, describe(result)));
                    }
                    if $server.count() != before {
                        $failures.push(format!("{}: a request was sent", $name));
                    }
                    // The client is still usable.
                    if let Err(err) = $client.sports().list().send().await {
                        $failures.push(format!("{}: the next call failed: {err}", $name));
                    }
                }
            )+
        }};
    }
    let server = sports_server().await;
    let client = client(&server.url);
    let mut failures = Vec::new();
    rows!(client, server, failures,
        "timeout zero" => |r| r.timeout(Duration::ZERO),
        "max retries 11" => |r| r.max_retries(11),
        "header empty name" => |r| r.header("", "v"),
        "header blank name" => |r| r.header("   ", "v"),
        "header name with a space" => |r| r.header("bad name", "v"),
        "header CR in value" => |r| r.header("X-A", "a\rb"),
        "header LF in value" => |r| r.header("X-A", "a\nb"),
        "header LF in name" => |r| r.header("X-A\nX-B", "v"),
        "query empty name" => |r| r.query("", "v"),
    );
    // Only the good calls reached the server: one after each of the nine rows.
    assert_eq!(server.count(), 9);
    assert_no_failures(failures);
}

// Go: TestInvalidOptionsFailTheCallAndSendNothing ("the first invalid option decides the error")
#[tokio::test]
async fn the_first_invalid_call_option_decides_the_error() {
    let server = sports_server().await;
    let client = client(&server.url);
    let err = client
        .sports()
        .list()
        .timeout(Duration::ZERO)
        .max_retries(99)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(
        err.to_string().contains("timeout"),
        "want the timeout error first: {err}"
    );
    assert_eq!(server.count(), 0);
}

// Go: TestInvalidOptionsFailTheCallAndSendNothing ("boundary values are accepted")
#[tokio::test]
async fn boundary_values_are_accepted() {
    let server = sports_server().await;
    let client = builder(&server.url)
        .max_retries(10)
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    client.sports().list().max_retries(0).send().await.unwrap();
    assert_eq!(server.count(), 1);
}

// ---------------------------------------------------------------------------------------
// Per-call options apply to that call only
// ---------------------------------------------------------------------------------------

// Go: TestPerCallOptionsApplyToThatCallOnly ("WithHeader")
#[tokio::test]
async fn a_call_header_applies_to_that_call_only() {
    let server = sports_server().await;
    let client = client(&server.url);
    client
        .sports()
        .list()
        .header("X-Extra", "one")
        .send()
        .await
        .unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].header("x-extra"), Some("one"));
    assert_eq!(seen[1].header("x-extra"), None);
}

// Go: TestPerCallOptionsApplyToThatCallOnly ("WithHeader on top of a client header keeps the client's")
#[tokio::test]
async fn a_call_header_over_a_client_header_keeps_the_clients_for_other_calls() {
    let server = sports_server().await;
    let client = builder(&server.url).header("X-Client", "c").build().unwrap();
    client
        .sports()
        .list()
        .header("X-Call", "k")
        .header("X-Client", "override")
        .send()
        .await
        .unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].header("x-call"), Some("k"));
    assert_eq!(header_values(&seen[0], "x-client"), vec!["override"]);
    assert_eq!(seen[1].header("x-call"), None);
    assert_eq!(header_values(&seen[1], "x-client"), vec!["c"]);
}

// Go: TestPerCallOptionsApplyToThatCallOnly ("WithQuery")
#[tokio::test]
async fn a_call_query_applies_to_that_call_only() {
    let server = sports_server().await;
    let client = client(&server.url);
    client.sports().list().query("first", "a").send().await.unwrap();
    client.sports().list().query("second", "b").send().await.unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].query(), pairs(&[("first", "a")]));
    assert_eq!(seen[1].query(), pairs(&[("second", "b")]));
    assert_eq!(seen[2].query(), pairs(&[]));
}

// Client-level query parameters go on every call, after method params, before call params, before key.
#[tokio::test]
async fn client_query_parameters_are_sent_on_every_call_in_order() {
    let server = empty_server().await;
    let client = builder(&server.url)
        .query("client_a", "1")
        .query("client_b", "2")
        .query_auth(true)
        .build()
        .unwrap();
    client
        .events()
        .get("evt-1")
        .odds_format(OddsFormat::Decimal)
        .query("call_c", "3")
        .send()
        .await
        .unwrap();
    client.events().get("evt-2").send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0].query(),
        pairs(&[
            ("odds_format", "decimal"),
            ("client_a", "1"),
            ("client_b", "2"),
            ("call_c", "3"),
            ("key", TEST_KEY),
        ])
    );
    assert_eq!(
        seen[1].query(),
        pairs(&[("client_a", "1"), ("client_b", "2"), ("key", TEST_KEY)])
    );
}

// Go: TestPerCallOptionsApplyToThatCallOnly ("WithMaxRetries")
#[tokio::test]
async fn a_call_max_retries_applies_to_that_call_only() {
    let server = TestServer::always(Reply::json(503, "{}")).await;
    let client = builder(&server.url)
        .max_retries(1)
        .retry_initial_delay(Duration::from_millis(5))
        .build()
        .unwrap();
    assert!(client.sports().list().max_retries(0).send().await.is_err());
    assert_eq!(server.count(), 1, "the first call must not retry");
    assert!(client.sports().list().send().await.is_err());
    assert_eq!(
        server.count(),
        3,
        "the second call must use the client's 1 retry (1 + 2)"
    );
}

// Go: TestPerCallOptionsApplyToThatCallOnly ("WithTimeout")
#[tokio::test]
async fn a_call_timeout_applies_to_that_call_only() {
    let server = TestServer::start(|_, number| {
        if number == 1 {
            Reply::json(200, SPORTS_BODY).after(Duration::from_secs(2))
        } else {
            Reply::json(200, SPORTS_BODY).after(Duration::from_millis(250))
        }
    })
    .await;
    let client = builder(&server.url)
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client
        .sports()
        .list()
        .timeout(Duration::from_millis(50))
        .send()
        .await
        .unwrap_err();
    assert!(err.is_timeout(), "want a timeout, got {err:?}");
    assert!(
        started.elapsed() < Duration::from_millis(1800),
        "the short timeout was not applied"
    );
    // The second call is slower than 50 ms, so it would fail if the short timeout had stuck.
    client.sports().list().send().await.unwrap();
}

// ---------------------------------------------------------------------------------------
// Request headers
// ---------------------------------------------------------------------------------------

// Go: TestRequestHeaders ("Accept and User-Agent defaults")
#[tokio::test]
async fn accept_and_user_agent_defaults() {
    let server = sports_server().await;
    client(&server.url).sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].header("accept"), Some("application/json"));
    assert_eq!(
        seen[0].header("user-agent"),
        Some(format!("therundown-rust/{}", therundown::VERSION).as_str())
    );
}

// Go: TestRequestHeaders ("WithHeader replaces User-Agent and Accept")
#[tokio::test]
async fn client_headers_replace_user_agent_and_accept() {
    let server = sports_server().await;
    let client = builder(&server.url)
        .header("User-Agent", "my-app/2")
        .header("accept", "application/vnd.test")
        .build()
        .unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(header_values(&seen[0], "user-agent"), vec!["my-app/2"]);
    assert_eq!(header_values(&seen[0], "accept"), vec!["application/vnd.test"]);
}

// Go: TestRequestHeaders ("WithHeader cannot replace the key")
#[tokio::test]
async fn a_call_header_cannot_replace_the_key() {
    let mut failures = Vec::new();
    for name in ["X-TheRundown-Key", "x-therundown-key", "X-THERUNDOWN-KEY"] {
        let server = sports_server().await;
        let client = client(&server.url);
        client.sports().list().header(name, "other").send().await.unwrap();
        let seen = server.seen();
        let got = key_header_values(&seen[0]);
        if got != vec![TEST_KEY] {
            failures.push(format!("call header {name}: key header values = {got:?}"));
        }
    }
    assert_no_failures(failures);
}

// Go: TestRequestHeaders ("WithHeader cannot replace the key"), as a client setting
#[tokio::test]
async fn a_client_header_cannot_replace_the_key() {
    let mut failures = Vec::new();
    for name in ["X-TheRundown-Key", "x-therundown-key", "X-THERUNDOWN-KEY"] {
        let server = sports_server().await;
        let client = builder(&server.url).header(name, "other").build().unwrap();
        client.sports().list().send().await.unwrap();
        let seen = server.seen();
        let got = key_header_values(&seen[0]);
        if got != vec![TEST_KEY] {
            failures.push(format!("client header {name}: key header values = {got:?}"));
        }
    }
    assert_no_failures(failures);
}

// Go: TestRequestHeaders ("a GET sends no body and no Content-Type")
#[tokio::test]
async fn a_get_sends_no_body_and_no_content_type() {
    let server = sports_server().await;
    client(&server.url).sports().list().send().await.unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].body.is_empty(), "body = {:?}", seen[0].body);
    assert_eq!(seen[0].header("content-type"), None);
    assert_eq!(seen[0].method, "GET");
}

// Go: TestRequestHeaders ("a POST sends a JSON body that WithHeader cannot retype")
#[tokio::test]
async fn a_post_sends_a_json_body_that_a_header_cannot_retype() {
    let server = empty_server().await;
    let client = client(&server.url);
    let body: ParlayBookRequest = serde_json::from_value(json!({
        "legs": [
            {"event_id": "e1", "market_id": 1},
            {"event_id": "e2", "market_id": 2, "period_id": 0}
        ],
        "affiliate_ids": [19, 23],
        "limit": 5
    }))
    .unwrap();
    client
        .odds()
        .parlay_book(body)
        .header("Content-Type", "text/plain")
        .send()
        .await
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(header_values(&seen[0], "content-type"), vec!["application/json"]);
    let sent: Value = serde_json::from_slice(&seen[0].body).expect("the body is JSON");
    let want = json!({
        "legs": [
            {"event_id": "e1", "market_id": 1},
            {"event_id": "e2", "market_id": 2, "period_id": 0}
        ],
        "affiliate_ids": [19, 23],
        "limit": 5
    });
    assert_eq!(sent, want);
    assert_eq!(seen[0].header("x-therundown-key"), Some(TEST_KEY));
}

// ---------------------------------------------------------------------------------------
// Redirects
// ---------------------------------------------------------------------------------------

fn check_redirect(err: &Error, status: u16, target: &TestServer) {
    let api = err
        .as_api()
        .unwrap_or_else(|| panic!("want an API error, got {err:?}"));
    assert_eq!(api.status, status);
    assert_eq!(api.response.status(), status);
    let location = api.response.header("location").unwrap_or("");
    assert!(
        location.starts_with(&target.url),
        "Location = {location:?}, want it to start with {}",
        target.url
    );
    assert_eq!(target.count(), 0, "the redirect target saw a request");
}

// Go: TestRedirectsAreNeverFollowed ("the default HTTP client")
#[tokio::test]
async fn a_redirect_is_not_followed_and_not_retried() {
    let target = sports_server().await;
    let origin =
        TestServer::always(Reply::status(302).header("Location", format!("{}/landing", target.url))).await;
    let client = builder(&origin.url)
        .max_retries(2)
        .retry_initial_delay(Duration::from_millis(5))
        .build()
        .unwrap();
    let err = client.events().get("e1").send().await.unwrap_err();
    check_redirect(&err, 302, &target);
    let message = &err.as_api().unwrap().message;
    assert!(message.contains("redirect"), "message = {message:?}");
    assert_eq!(origin.count(), 1, "a 302 is not retried");
}

// Go: TestRedirectsAreNeverFollowed ("a caller's own HTTP client")
#[tokio::test]
async fn a_redirect_is_not_followed_with_a_callers_http_client() {
    let target = sports_server().await;
    let origin =
        TestServer::always(Reply::status(302).header("Location", format!("{}/landing", target.url))).await;
    // The caller's builder asks to follow redirects. The client must still not.
    let own = reqwest::Client::builder().redirect(reqwest::redirect::Policy::limited(10));
    let client = builder(&origin.url).http_client(own).build().unwrap();
    let err = client.events().get("e1").send().await.unwrap_err();
    check_redirect(&err, 302, &target);
    assert_eq!(origin.count(), 1);
}

// Go: TestRedirectsAreNeverFollowed ("301, 303, 307 and 308 are not followed either")
#[tokio::test]
async fn other_redirect_statuses_are_not_followed() {
    let mut failures = Vec::new();
    for status in [301u16, 303, 307, 308] {
        let target = sports_server().await;
        let origin = TestServer::always(Reply::status(status).header("Location", target.url.clone())).await;
        let client = client(&origin.url);
        match client.events().get("e1").send().await {
            Err(err) if err.status() == Some(status) => {}
            other => failures.push(format!("status {status}: got {}", describe(other))),
        }
        if target.count() != 0 {
            failures.push(format!("status {status}: the target was called"));
        }
    }
    assert_no_failures(failures);
}

// ---------------------------------------------------------------------------------------
// The caller's HTTP client
// ---------------------------------------------------------------------------------------

// Go: TestHTTPClientOption ("the caller's client is used")
#[tokio::test]
async fn the_callers_http_client_settings_are_used_on_every_attempt() {
    let server = TestServer::start(|_, number| {
        if number == 1 {
            Reply::json(503, "{}")
        } else {
            Reply::json(200, SPORTS_BODY)
        }
    })
    .await;
    let mut default_headers = reqwest::header::HeaderMap::new();
    default_headers.insert(
        "x-from-custom-client",
        reqwest::header::HeaderValue::from_static("yes"),
    );
    let own = reqwest::Client::builder().default_headers(default_headers);
    let client = builder(&server.url)
        .http_client(own)
        .max_retries(2)
        .retry_initial_delay(Duration::from_millis(5))
        .build()
        .unwrap();
    let response = client.sports().list().send().await.unwrap();
    assert_eq!(response.meta.retries(), 1);
    let seen = server.seen();
    assert_eq!(seen.len(), 2, "the 503 must be retried once");
    for (index, request) in seen.iter().enumerate() {
        assert_eq!(
            request.header("x-from-custom-client"),
            Some("yes"),
            "attempt {} did not go through the caller's client",
            index + 1
        );
    }
}

// ---------------------------------------------------------------------------------------
// Raw requests (Go's Client.Do)
// ---------------------------------------------------------------------------------------

// Go: TestDoSendsTheRequestAndDecodesTheAnswer
#[tokio::test]
async fn raw_request_sends_the_request_and_decodes_the_answer() {
    let server = sports_server().await;
    let client = client(&server.url);
    let response = client
        .request("get", "/api/v2/sports")
        .query("limit", "5")
        .query("q", "a b&c")
        .send::<Value>()
        .await
        .unwrap();
    assert_eq!(response.data["sports"][0]["sport_id"], 4);
    assert_eq!(response.data["sports"][0]["sport_name"], "NBA");
    assert_eq!(response.meta.status(), 200);
    assert_eq!(response.meta.body(), SPORTS_BODY.as_bytes());

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        (seen[0].method.as_str(), seen[0].path.as_str()),
        ("GET", "/api/v2/sports")
    );
    assert_eq!(seen[0].query(), pairs(&[("limit", "5"), ("q", "a b&c")]));
    assert_eq!(seen[0].header("x-therundown-key"), Some(TEST_KEY));
    assert!(seen[0].body.is_empty());
    assert_eq!(seen[0].header("content-type"), None);
}

// Go: TestDoSendsABodyAsJSON
#[tokio::test]
async fn raw_request_sends_a_body_as_json() {
    let server = TestServer::always(Reply::json(200, r#"{"ok":true}"#)).await;
    let client = client(&server.url);
    let body = json!({"legs": [{"event_id": "e1", "market_id": 1}]});
    let response = client
        .request("POST", "/api/v2/odds/parlay-book")
        .json(&body)
        .send_raw()
        .await
        .unwrap();
    assert_eq!(response.meta.body(), br#"{"ok":true}"#);
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].header("content-type"), Some("application/json"));
    assert_eq!(seen[0].body, br#"{"legs":[{"event_id":"e1","market_id":1}]}"#);
}

// Go: TestDoReturnsAPIErrorsAndRetries
#[tokio::test]
async fn raw_request_returns_api_errors_and_retries() {
    let server = TestServer::start(|_, number| {
        if number == 1 {
            Reply::json(503, r#"{"error":"try again"}"#)
        } else {
            Reply::json(404, r#"{"error":"no such thing"}"#)
        }
    })
    .await;
    let client = builder(&server.url)
        .max_retries(2)
        .retry_initial_delay(Duration::from_millis(5))
        .build()
        .unwrap();
    let err = client
        .request("GET", "/api/v2/nothing")
        .send::<Value>()
        .await
        .unwrap_err();
    assert!(err.is_not_found(), "{err:?}");
    let api = err.as_api().expect("an API error");
    assert_eq!(api.method, "GET");
    assert_eq!(api.path, "/api/v2/nothing");
    assert_eq!(api.message, "no such thing");
    assert_eq!(api.response.status(), 404);
    assert_eq!(api.response.retries(), 1, "the 404 came after one retry");
    assert_eq!(server.count(), 2);
}

// Go: TestDoRejectsABadMethodOrPath
#[tokio::test]
async fn raw_request_rejects_a_bad_method_or_path() {
    let server = sports_server().await;
    let client = client(&server.url);
    let cases: Vec<(&str, &str, &str)> = vec![
        ("empty method", "", "/api/v2/sports"),
        ("blank method", "  ", "/api/v2/sports"),
        ("empty path", "GET", ""),
        ("path without a slash", "GET", "api/v2/sports"),
        ("full URL", "GET", "https://example.com/api/v2/sports"),
        ("query in the path", "GET", "/api/v2/sports?limit=5"),
        ("fragment in the path", "GET", "/api/v2/sports#top"),
        ("a method that is not an HTTP method", "FETCH", "/api/v2/sports"),
    ];
    let mut failures = Vec::new();
    for (name, method, path) in cases {
        let result = client.request(method, path).send::<Value>().await;
        if !is_invalid(&result) {
            failures.push(format!("{name}: want InvalidArgument, got {}", describe(result)));
        }
        let result = client.request(method, path).send_raw().await;
        if !is_invalid(&result) {
            failures.push(format!(
                "{name} (send_raw): want InvalidArgument, got {}",
                describe(result)
            ));
        }
    }
    assert_eq!(server.count(), 0, "requests were sent for invalid calls");
    assert_no_failures(failures);
}

// Go: TestDoAcceptsAnEmptyBodyWhenNothingIsDecoded
#[tokio::test]
async fn raw_request_accepts_an_empty_body_when_nothing_is_decoded() {
    let server = TestServer::always(Reply::status(204)).await;
    let client = client(&server.url);
    let response = client
        .request("DELETE", "/api/v2/things/1")
        .send_raw()
        .await
        .expect("an empty answer with nothing to decode");
    assert_eq!(response.meta.status(), 204);
    assert!(response.meta.body().is_empty());

    // With a target, an empty answer cannot be decoded and says so.
    let err = client
        .request("DELETE", "/api/v2/things/1")
        .send::<Value>()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::UnexpectedResponse(_)), "{err:?}");
}

// ---------------------------------------------------------------------------------------
// One client from many tasks
// ---------------------------------------------------------------------------------------

// Go: TestOneClientFromManyGoroutines
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_client_from_many_tasks() {
    const TASKS: usize = 20;
    const CALLS_EACH: usize = 15;
    let server = TestServer::start(|seen, _| {
        // The answer carries back what the request sent, so a mix-up between calls shows.
        let query = seen.query();
        let value = |name: &str| {
            query
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        let n = value("n");
        let id: i64 = n.parse().unwrap_or(-1);
        let header_n = seen.header("x-n").unwrap_or("");
        if header_n != n {
            return Reply::json(
                400,
                format!(r#"{{"message":"header {header_n} does not match query {n}"}}"#),
            );
        }
        let describe = format!(
            "hdrkey={}|querykey={}|shared={}|client={}",
            seen.header("x-therundown-key").unwrap_or(""),
            value("key"),
            seen.header("x-client").unwrap_or(""),
            value("client")
        );
        Reply::json(
            200,
            format!(r#"{{"sports":[{{"sport_id":{id},"sport_name":"{describe}"}}]}}"#),
        )
    })
    .await;
    let header_client = builder(&server.url).header("X-Client", "shared").build().unwrap();
    let query_client = builder(&server.url)
        .query_auth(true)
        .header("X-Client", "shared")
        .build()
        .unwrap();

    let mut handles = Vec::new();
    for g in 0..TASKS {
        let header_client = header_client.clone();
        let query_client = query_client.clone();
        handles.push(tokio::spawn(async move {
            let mut errors = Vec::new();
            for i in 0..CALLS_EACH {
                let n = (g * 1000 + i) as i64;
                let num = n.to_string();
                let client = if g % 4 == 3 { &query_client } else { &header_client };
                let mut request = client.sports().list().query("client", "1");
                let (mut want_id, mut want_header_key, mut want_query_key) = (-1, TEST_KEY, "");
                if g % 4 >= 1 {
                    request = request.query("n", num.clone()).header("X-N", num.clone());
                    want_id = n;
                }
                if g % 4 == 2 {
                    request = request.max_retries(0).timeout(Duration::from_secs(20));
                }
                if g % 4 == 3 {
                    want_header_key = "";
                    want_query_key = TEST_KEY;
                }
                let response = match request.send().await {
                    Ok(response) => response,
                    Err(err) => {
                        errors.push(format!("task {g} call {i}: {err}"));
                        continue;
                    }
                };
                if response.meta.status() != 200 || response.meta.retries() != 0 {
                    errors.push(format!(
                        "task {g} call {i}: status {}, retries {}",
                        response.meta.status(),
                        response.meta.retries()
                    ));
                }
                let want =
                    format!("hdrkey={want_header_key}|querykey={want_query_key}|shared=shared|client=1");
                let sports = &response.data.sports;
                let ok = sports.len() == 1
                    && sports[0].sport_id == Some(want_id)
                    && sports[0].sport_name.as_deref() == Some(want.as_str());
                if !ok {
                    errors.push(format!(
                        "task {g} call {i}: got {sports:?}, want id {want_id} and {want:?}"
                    ));
                }
            }
            errors
        }));
    }
    let mut errors = Vec::new();
    for handle in handles {
        errors.extend(handle.await.expect("the task did not panic"));
    }
    assert_eq!(server.count(), TASKS * CALLS_EACH);
    assert_no_failures(errors);
}

// Go: TestSharedClientRetriesUnderLoad
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_client_retries_under_load() {
    const TASKS: usize = 20;
    let attempts: Arc<Mutex<HashMap<String, u32>>> = Arc::new(Mutex::new(HashMap::new()));
    let log = attempts.clone();
    let server = TestServer::start(move |seen, _| {
        let id = seen
            .query()
            .into_iter()
            .find(|(n, _)| n == "id")
            .map(|(_, v)| v)
            .unwrap_or_default();
        let attempt = {
            let mut map = log.lock().unwrap();
            let entry = map.entry(id.clone()).or_insert(0);
            *entry += 1;
            *entry
        };
        if attempt == 1 {
            Reply::status(503)
        } else {
            Reply::json(200, format!(r#"{{"sports":[{{"sport_id":{id}}}]}}"#))
        }
    })
    .await;
    let client = builder(&server.url)
        .max_retries(2)
        .retry_initial_delay(Duration::from_millis(5))
        .build()
        .unwrap();
    let mut handles = Vec::new();
    for g in 0..TASKS {
        let client = client.clone();
        handles.push(tokio::spawn(async move {
            match client.sports().list().query("id", g.to_string()).send().await {
                Err(err) => Some(format!("task {g}: {err}")),
                Ok(response) => {
                    let id = response.data.sports.first().and_then(|s| s.sport_id);
                    if response.meta.retries() != 1 || id != Some(g as i64) {
                        Some(format!(
                            "task {g}: retries {}, sport {id:?}",
                            response.meta.retries()
                        ))
                    } else {
                        None
                    }
                }
            }
        }));
    }
    let mut errors = Vec::new();
    for handle in handles {
        errors.extend(handle.await.expect("the task did not panic"));
    }
    assert_eq!(server.count(), TASKS * 2, "every call needs exactly one retry");
    assert_no_failures(errors);
}
