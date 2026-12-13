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

use support::server::{empty_server, sports_server, KEY_HEADER};
use support::TEST_KEY;
use therundown::{Client, ClientBuilder, Error};

const PRIMARY: &str = "THERUNDOWN_API_KEY";
const FALLBACK: &str = "RUNDOWN_KEY";

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Drop restores the original variables before the mutex guard is released.
struct EnvGuard {
    saved: [(&'static str, Option<OsString>); 2],
    _lock: tokio::sync::MutexGuard<'static, ()>,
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

async fn isolate(primary: Option<&str>, fallback: Option<&str>) -> EnvGuard {
    let lock = LOCK.lock().await;
    let guard = EnvGuard {
        saved: [PRIMARY, FALLBACK].map(|name| (name, std::env::var_os(name))),
        _lock: lock,
    };
    set(PRIMARY, primary);
    set(FALLBACK, fallback);
    guard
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

#[tokio::test]
async fn api_key_sources() {
    // (name, THERUNDOWN_API_KEY, RUNDOWN_KEY, explicit key, wanted key)
    let cases = [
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
    for (name, primary, fallback, explicit, want) in cases {
        // Try empty variables both as empty strings and as unset. Other rows only run once.
        for unset in [false, true] {
            if unset && !primary.is_empty() && !fallback.is_empty() {
                continue;
            }
            let value = |s: &'static str| (!(unset && s.is_empty())).then_some(s);
            let _isolated = isolate(value(primary), value(fallback)).await;
            let mut b = builder(&server.url);
            if let Some(key) = explicit {
                b = b.api_key(key);
            }
            let client = b.build().expect(name);
            assert_eq!(client.has_api_key(), !want.is_empty(), "{name}");
            let before = server.count();
            client.sports().list().send().await.expect(name);
            let seen = server.seen();
            assert_eq!(seen.len(), before + 1, "{name}");
            let expected = (!want.is_empty()).then_some(want);
            assert_eq!(
                seen[before].header_values(KEY_HEADER),
                expected.as_slice(),
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn invalid_key_names_only_the_selected_variable_and_sends_nothing() {
    let server = sports_server().await;
    for (primary, fallback, selected, other) in [
        ("bad\u{1}key", Some("good-key"), PRIMARY, FALLBACK),
        ("", Some("bad\u{100}key"), FALLBACK, PRIMARY),
        ("abc\ndef", None, PRIMARY, FALLBACK),
    ] {
        let _isolated = isolate(Some(primary), fallback).await;
        let bad = if selected == PRIMARY {
            primary
        } else {
            fallback.unwrap()
        };
        let err = builder(&server.url).build().unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)));
        let text = err.to_string();
        assert!(text.contains(selected));
        assert!(!text.contains(other));
        assert!(!text.contains(bad));
        assert!(!format!("{err:?}").contains(bad));
    }
    assert_eq!(server.count(), 0);
}

#[tokio::test]
async fn missing_key_prevents_a_request_in_both_auth_modes() {
    let _isolated = isolate(None, None).await;
    let server = empty_server().await;
    for query_auth in [false, true] {
        let client = builder(&server.url).query_auth(query_auth).build().unwrap();
        assert!(!client.has_api_key());
        let err = client.events().get("evt-1").send().await.unwrap_err();
        assert!(matches!(err, Error::MissingApiKey));
    }
    assert_eq!(server.count(), 0);
}

#[tokio::test]
async fn keyless_calls_send_only_the_configured_key() {
    let _isolated = isolate(None, None).await;
    for query_auth in [false, true] {
        for key in [None, Some(TEST_KEY)] {
            let server = empty_server().await;
            let mut b = builder(&server.url).query_auth(query_auth);
            if let Some(key) = key {
                b = b.api_key(key);
            }
            let client = b.build().unwrap();
            client.sports().list().send().await.unwrap();
            client.reference().affiliates().send().await.unwrap();
            client.public().odds(4).send().await.unwrap();

            let seen = server.seen();
            assert_eq!(seen.len(), 3);
            let header = key.filter(|_| !query_auth);
            let query = key.filter(|_| query_auth);
            for request in seen {
                assert_eq!(
                    request.header_values(KEY_HEADER),
                    header.as_slice(),
                    "{}",
                    request.path
                );
                assert_eq!(request.query_values("key"), query.as_slice(), "{}", request.path);
            }
        }
    }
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
            request.header_values(KEY_HEADER).is_empty(),
            "a client without a key sent a key header"
        );
        assert!(
            request.query_values("key").is_empty(),
            "a client without a key sent a key parameter"
        );
    }
}
