//! The tests that read or change `THERUNDOWN_API_KEY` and `RUNDOWN_KEY`, and the tests that
//! need a client without a key. This is the only test file allowed to touch those variables.
//!
//! The environment belongs to the whole process, and tests run in parallel, so every test
//! takes one shared lock for its whole body, sets both variables itself, and puts back what it
//! found when it ends, also when an assertion fails.
//!
//! Ported from the Go SDK's `client_test.go` (TestAPIKeySources, TestInvalidAPIKeyFailsTheCallAndSendsNothing,
//! TestMissingAPIKey) and `do_test.go` (TestDoWorksWithoutAKey).

mod support;

use std::ffi::OsString;

use support::server::{Reply, Seen, TestServer};
use support::TEST_KEY;
use therundown::{Client, ClientBuilder, Error};

const PRIMARY: &str = "THERUNDOWN_API_KEY";
const FALLBACK: &str = "RUNDOWN_KEY";
const KEY_HEADER: &str = "x-therundown-key";

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Puts both variables back as they were found.
struct EnvGuard {
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl EnvGuard {
    fn new() -> EnvGuard {
        EnvGuard {
            saved: [PRIMARY, FALLBACK]
                .iter()
                .map(|name| (*name, std::env::var_os(name)))
                .collect(),
        }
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

/// What a test holds for its whole body. The fields drop in order: the variables are put back
/// first, then the lock is released.
struct Isolated {
    _env: EnvGuard,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

/// Takes the lock and sets both variables. `None` removes a variable.
async fn isolate(primary: Option<&str>, fallback: Option<&str>) -> Isolated {
    let lock = LOCK.lock().await;
    let env = EnvGuard::new();
    set(PRIMARY, primary);
    set(FALLBACK, fallback);
    Isolated {
        _env: env,
        _lock: lock,
    }
}

fn set(name: &str, value: Option<&str>) {
    match value {
        Some(value) => std::env::set_var(name, value),
        None => std::env::remove_var(name),
    }
}

fn builder(url: &str) -> ClientBuilder {
    Client::builder().base_url(url).max_retries(0)
}

async fn sports_server() -> TestServer {
    TestServer::always(Reply::json(
        200,
        r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}]}"#,
    ))
    .await
}

async fn empty_server() -> TestServer {
    TestServer::always(Reply::json(200, "{}")).await
}

fn key_header_values(seen: &Seen) -> Vec<&str> {
    seen.headers
        .iter()
        .filter(|(name, _)| name == KEY_HEADER)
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

// ---------------------------------------------------------------------------------------
// Key sources
// ---------------------------------------------------------------------------------------

// Go: TestAPIKeySources (the rows that read the environment)
#[tokio::test]
async fn api_key_sources() {
    // (name, THERUNDOWN_API_KEY, RUNDOWN_KEY, explicit key, wanted key)
    let cases: Vec<(&str, &str, &str, Option<&str>, &str)> = vec![
        ("from THERUNDOWN_API_KEY", "env-one", "", None, "env-one"),
        ("from RUNDOWN_KEY", "", "env-two", None, "env-two"),
        (
            "THERUNDOWN_API_KEY comes before RUNDOWN_KEY",
            "env-one",
            "env-two",
            None,
            "env-one",
        ),
        (
            "an explicit key wins over both variables",
            "env-one",
            "env-two",
            Some("opt-key"),
            "opt-key",
        ),
        (
            "whitespace around an environment key is trimmed",
            "  env-one \n",
            "",
            None,
            "env-one",
        ),
        (
            "a blank THERUNDOWN_API_KEY falls through to RUNDOWN_KEY",
            "   ",
            "env-two",
            None,
            "env-two",
        ),
        ("no key anywhere", "", "", None, ""),
    ];
    let server = sports_server().await;
    let mut failures = Vec::new();
    // An empty value is tried both as a variable set to the empty text and as an unset variable.
    for unset_empty in [false, true] {
        for (name, primary, fallback, explicit, want) in &cases {
            let value = |text: &'static str| {
                if text.is_empty() && unset_empty {
                    None
                } else {
                    Some(text)
                }
            };
            let _isolated = isolate(value(primary), value(fallback)).await;
            let mut b = builder(&server.url);
            if let Some(key) = explicit {
                b = b.api_key(*key);
            }
            let label = format!("{name} (empty variables unset: {unset_empty})");
            let client = match b.build() {
                Ok(client) => client,
                Err(err) => {
                    failures.push(format!("{label}: build failed: {err}"));
                    continue;
                }
            };
            if client.has_api_key() != !want.is_empty() {
                failures.push(format!("{label}: has_api_key() = {}", client.has_api_key()));
            }
            let before = server.count();
            if let Err(err) = client.sports().list().send().await {
                failures.push(format!("{label}: the call failed: {err}"));
                continue;
            }
            let seen = server.seen();
            let Some(request) = seen.get(before) else {
                failures.push(format!("{label}: the server saw no request"));
                continue;
            };
            let got = key_header_values(request);
            if want.is_empty() {
                if !got.is_empty() {
                    failures.push(format!("{label}: key header = {got:?}, want none"));
                }
            } else if got != vec![*want] {
                failures.push(format!("{label}: key header = {got:?}, want exactly {want:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestInvalidAPIKeyFailsTheCallAndSendsNothing ("an invalid environment key names the variable")
#[tokio::test]
async fn an_invalid_key_in_the_primary_variable_fails_build_and_names_the_variable() {
    let bad = "bad\u{1}key";
    let _isolated = isolate(Some(bad), Some("good-key")).await;
    let server = sports_server().await;
    let err = builder(&server.url).build().unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let text = err.to_string();
    assert!(
        text.contains(PRIMARY),
        "the error {text:?} does not name the variable"
    );
    assert!(!text.contains(bad), "the error repeats the key: {text:?}");
    assert!(
        !format!("{err:?}").contains(bad),
        "the Debug text repeats the key"
    );
    assert_eq!(server.count(), 0, "a request was sent");
}

// Go: TestInvalidAPIKeyFailsTheCallAndSendsNothing ("an invalid RUNDOWN_KEY is reported when it is the one in use")
#[tokio::test]
async fn an_invalid_key_in_the_fallback_variable_fails_build_and_names_the_variable() {
    let bad = "bad\u{100}key";
    let _isolated = isolate(Some(""), Some(bad)).await;
    let server = sports_server().await;
    let err = builder(&server.url).build().unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    let text = err.to_string();
    assert!(
        text.contains(FALLBACK),
        "the error {text:?} does not name the variable"
    );
    assert!(
        !text.contains(PRIMARY),
        "the error names the variable that is not in use: {text:?}"
    );
    assert!(!text.contains(bad), "the error repeats the key: {text:?}");
    assert!(
        !format!("{err:?}").contains(bad),
        "the Debug text repeats the key"
    );
    assert_eq!(server.count(), 0, "a request was sent");
}

// Go: TestInvalidAPIKeyFailsTheCallAndSendsNothing (an invalid key in the variable, with the other variable unset)
#[tokio::test]
async fn an_invalid_key_in_the_only_variable_fails_build() {
    let bad = "abc\ndef";
    let _isolated = isolate(Some(bad), None).await;
    let err = builder("http://127.0.0.1:1").build().unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(err.to_string().contains(PRIMARY), "{err}");
    assert!(!err.to_string().contains(bad), "{err}");
}

// ---------------------------------------------------------------------------------------
// A client with no key
// ---------------------------------------------------------------------------------------

// Go: TestMissingAPIKey ("a call that needs a key returns ErrMissingAPIKey and sends nothing")
#[tokio::test]
async fn a_call_that_needs_a_key_fails_with_missing_api_key_and_sends_nothing() {
    let _isolated = isolate(None, None).await;
    let server = empty_server().await;
    let client = builder(&server.url)
        .build()
        .expect("a client without a key can be built");
    assert!(!client.has_api_key());
    let err = client.events().get("evt-1").send().await.unwrap_err();
    assert!(matches!(err, Error::MissingApiKey), "{err:?}");
    assert_eq!(server.count(), 0, "the server saw a request");
}

// Go: TestMissingAPIKey (the same, with query auth on)
#[tokio::test]
async fn a_call_that_needs_a_key_fails_with_missing_api_key_with_query_auth_too() {
    let _isolated = isolate(None, None).await;
    let server = empty_server().await;
    let client = builder(&server.url).query_auth(true).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    assert!(matches!(err, Error::MissingApiKey), "{err:?}");
    assert_eq!(server.count(), 0, "the server saw a request");
}

/// The three keyless calls of the Go test: the sports list, the affiliates list and the
/// public odds.
async fn call_keyless(client: &Client, which: &str) -> therundown::Result<()> {
    match which {
        "sports().list" => client.sports().list().send().await.map(|_| ()),
        "reference().affiliates" => client.reference().affiliates().send().await.map(|_| ()),
        "public().odds" => client.public().odds(4).send().await.map(|_| ()),
        other => panic!("unknown call {other}"),
    }
}

const KEYLESS_CALLS: [&str; 3] = ["sports().list", "reference().affiliates", "public().odds"];

// Go: TestMissingAPIKey ("<call> works without a key and sends no key")
#[tokio::test]
async fn keyless_calls_work_without_a_key_and_send_no_key() {
    let _isolated = isolate(None, None).await;
    let mut failures = Vec::new();
    for which in KEYLESS_CALLS {
        let server = empty_server().await;
        let client = builder(&server.url).build().unwrap();
        if let Err(err) = call_keyless(&client, which).await {
            failures.push(format!("{which}: {err}"));
            continue;
        }
        let seen = server.seen();
        if seen.len() != 1 {
            failures.push(format!("{which}: the server saw {} requests, want 1", seen.len()));
            continue;
        }
        if !key_header_values(&seen[0]).is_empty() {
            failures.push(format!(
                "{which}: a key header was sent: {:?}",
                key_header_values(&seen[0])
            ));
        }
        if !query_values(&seen[0], "key").is_empty() {
            failures.push(format!(
                "{which}: a key parameter was sent: {}",
                seen[0].raw_query
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestMissingAPIKey ("<call> works without a key with query auth on")
#[tokio::test]
async fn keyless_calls_work_without_a_key_with_query_auth_on() {
    let _isolated = isolate(None, None).await;
    let mut failures = Vec::new();
    for which in KEYLESS_CALLS {
        let server = empty_server().await;
        let client = builder(&server.url).query_auth(true).build().unwrap();
        if let Err(err) = call_keyless(&client, which).await {
            failures.push(format!("{which}: {err}"));
            continue;
        }
        let seen = server.seen();
        if seen.len() != 1 {
            failures.push(format!("{which}: the server saw {} requests, want 1", seen.len()));
            continue;
        }
        if !query_values(&seen[0], "key").is_empty() || !key_header_values(&seen[0]).is_empty() {
            failures.push(format!(
                "{which}: a key was sent: query {:?} headers {:?}",
                seen[0].raw_query, seen[0].headers
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestMissingAPIKey ("<call> sends the key when there is one")
#[tokio::test]
async fn keyless_calls_send_the_key_when_there_is_one() {
    let _isolated = isolate(None, None).await;
    let mut failures = Vec::new();
    for which in KEYLESS_CALLS {
        let server = empty_server().await;
        let client = builder(&server.url).api_key(TEST_KEY).build().unwrap();
        if let Err(err) = call_keyless(&client, which).await {
            failures.push(format!("{which}: {err}"));
            continue;
        }
        let seen = server.seen();
        if seen.len() != 1 || key_header_values(&seen[0]) != vec![TEST_KEY] {
            failures.push(format!(
                "{which}: want one request with the key header, got {seen:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestMissingAPIKey ("<call> sends the key as a parameter with query auth")
#[tokio::test]
async fn keyless_calls_send_the_key_as_a_parameter_with_query_auth() {
    let _isolated = isolate(None, None).await;
    let mut failures = Vec::new();
    for which in KEYLESS_CALLS {
        let server = empty_server().await;
        let client = builder(&server.url)
            .api_key(TEST_KEY)
            .query_auth(true)
            .build()
            .unwrap();
        if let Err(err) = call_keyless(&client, which).await {
            failures.push(format!("{which}: {err}"));
            continue;
        }
        let seen = server.seen();
        if seen.len() != 1 {
            failures.push(format!("{which}: the server saw {} requests, want 1", seen.len()));
            continue;
        }
        if query_values(&seen[0], "key") != vec![TEST_KEY] {
            failures.push(format!(
                "{which}: key parameter = {:?}",
                query_values(&seen[0], "key")
            ));
        }
        if !key_header_values(&seen[0]).is_empty() {
            failures.push(format!("{which}: a key header was sent with query auth"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestDoWorksWithoutAKey
#[tokio::test]
async fn raw_request_works_without_a_key() {
    let _isolated = isolate(None, None).await;
    let server = sports_server().await;
    let client = builder(&server.url).build().unwrap();
    client
        .request("GET", "/api/v2/sports")
        .send_raw()
        .await
        .expect("a raw request without a key");
    client
        .request("GET", "/api/v2/sports")
        .send::<serde_json::Value>()
        .await
        .expect("a decoded raw request without a key");
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for request in &seen {
        assert!(
            key_header_values(request).is_empty(),
            "a client without a key sent a key header"
        );
        assert!(
            query_values(request, "key").is_empty(),
            "a client without a key sent a key parameter"
        );
    }
}
