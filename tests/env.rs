//! The API key from the environment, and clients without a key. No other test file touches
//! `THERUNDOWN_API_KEY` and `RUNDOWN_KEY`.

mod support;

use support::invalid;
use support::server::{sports_server, KEY_HEADER};
use therundown::{Client, Error};
use tokio::sync::{Mutex, MutexGuard};

/// Sets both variables. Tests run in parallel and share one environment, so a test keeps the
/// lock for as long as it builds clients.
async fn environment(primary: Option<&str>, fallback: Option<&str>) -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::const_new(());
    let lock = LOCK.lock().await;
    for (name, value) in [("THERUNDOWN_API_KEY", primary), ("RUNDOWN_KEY", fallback)] {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
    lock
}

#[tokio::test]
async fn the_key_comes_from_the_builder_then_from_the_first_variable_that_holds_one() {
    let server = sports_server().await;
    for (builder, primary, fallback, key) in [
        (Some("own"), Some("one"), Some("two"), "own"),
        (None, Some(" one \n"), Some("two"), "one"),
        (None, Some("  "), Some("two"), "two"),
        (None, None, Some("two"), "two"),
    ] {
        let _environment = environment(primary, fallback).await;
        let mut client = Client::builder().base_url(&server.url);
        if let Some(key) = builder {
            client = client.api_key(key);
        }
        let client = client.build().unwrap();
        assert!(client.has_api_key());
        client.sports().list().send().await.unwrap();
        assert_eq!(server.seen().last().unwrap().header_values(KEY_HEADER), [key]);
    }
}

#[tokio::test]
async fn an_invalid_key_names_its_variable_and_is_not_repeated() {
    for (primary, fallback, problem) in [
        (
            "bad\u{1}key",
            "good",
            "the THERUNDOWN_API_KEY environment variable must not contain control characters",
        ),
        (
            "",
            "bad\u{100}key",
            "the RUNDOWN_KEY environment variable contains characters that cannot be sent in an HTTP header",
        ),
    ] {
        let _environment = environment(Some(primary), Some(fallback)).await;
        assert_eq!(invalid(Client::new()), problem);
    }
}

#[tokio::test]
async fn without_a_key_only_the_calls_that_need_none_are_sent() {
    let _environment = environment(None, Some("")).await;
    let server = sports_server().await;
    for query_auth in [false, true] {
        let client = Client::builder()
            .base_url(&server.url)
            .query_auth(query_auth)
            .build()
            .unwrap();
        assert!(!client.has_api_key());
        let refused = client.events().get("evt-1").send().await;
        assert!(matches!(refused, Err(Error::MissingApiKey)), "{refused:?}");
        let stream = client.stream().markets().connect().await;
        assert!(matches!(stream, Err(Error::MissingApiKey)), "{stream:?}");
        client.sports().list().send().await.unwrap();
        client
            .request("GET", "/api/v2/events/evt-1")
            .send_raw()
            .await
            .unwrap();
    }
    let seen = server.seen();
    assert_eq!(seen.len(), 4);
    for request in seen {
        assert_eq!(
            (request.header(KEY_HEADER), request.raw_query.as_str()),
            (None, "")
        );
    }
}
