//! The API key must never leak: not into an error, a `Debug` text, a header or an error body.
//! The servers here echo the key and the request URL in the places a proxy might, and most
//! clients send the key in the URL.

mod support;

use std::error::Error as _;
use std::time::Duration;

use support::invalid;
use support::server::{dead_url, Reply, Seen, TestServer, KEY_HEADER};
use therundown::{Client, ClientBuilder, Error, ResponseMeta};

/// A plain key, and one that is escaped in a URL.
const KEYS: [&str; 2] = ["test-key-123", "sp+ec/ial=key&x"];

/// Fails when the text holds a key, as it is or escaped.
#[track_caller]
fn assert_clean(text: &str) {
    for key in KEYS.iter().chain(&["sp%2Bec%2Fial%3Dkey%26x"]) {
        assert!(!text.contains(key), "the key {key} is in {text}");
    }
}

/// Checks the text and the fields of an error, and those of every cause.
#[track_caller]
fn assert_clean_error(err: &Error) {
    assert_clean(&format!("{err} {err:?}"));
    let mut cause = err.source();
    while let Some(err) = cause {
        assert_clean(&format!("{err} {err:?}"));
        cause = err.source();
    }
}

/// Checks every header of a response, its body and its `Debug` text.
#[track_caller]
fn assert_clean_response(meta: &ResponseMeta) {
    assert_clean(&format!("{meta:?}"));
    for value in meta.headers().values() {
        assert_clean(&String::from_utf8_lossy(value.as_bytes()));
    }
    assert_clean(&String::from_utf8_lossy(meta.body()));
}

fn builder(url: &str, key: &str) -> ClientBuilder {
    support::builder(url).api_key(key).query_auth(true)
}

/// The error of a call with the key in the URL.
async fn error(server: &TestServer, key: &str) -> Error {
    let client = builder(&server.url, key).build().unwrap();
    client.events().get("evt-1").send().await.unwrap_err()
}

/// The full URL of a request.
fn url(seen: &Seen) -> String {
    format!("http://127.0.0.1{}", seen.target())
}

#[tokio::test]
async fn a_connection_error() {
    for key in KEYS {
        let (url, _port) = dead_url();
        let client = builder(&url, key).build().unwrap();
        let refused = client.events().get("evt-1").send().await.unwrap_err();
        assert!(refused.is_connection());
        assert_clean_error(&refused);

        let server = TestServer::always(Reply::status(200).after(Duration::from_secs(60))).await;
        let client = builder(&server.url, key)
            .timeout(Duration::from_millis(50))
            .build()
            .unwrap();
        let late = client.events().get("evt-1").send().await.unwrap_err();
        assert!(late.is_timeout());
        assert_clean_error(&late);
    }
}

#[tokio::test]
async fn an_error_answer_that_repeats_the_key() {
    let server = TestServer::start(|seen, _| {
        let key = &seen.query_values("key")[0];
        let body = format!(r#"{{"message":"{key} is bad in {} today"}}"#, url(seen));
        Reply::json(401, body)
            .header("X-Debug-Url", url(seen))
            .header("X-Request-Id", key)
            // A character outside ASCII must not stop the key's removal.
            .header("Location", format!("/café?next={}", url(seen)))
    })
    .await;
    for key in KEYS {
        let err = error(&server, key).await;
        assert_clean_error(&err);
        let api = err.as_api().unwrap();
        assert_clean_response(&api.response);
        // The rest of each text is kept.
        let url = "http://127.0.0.1/api/v2/events/evt-1?key=[redacted]";
        assert_eq!(api.message, format!("[redacted] is bad in {url} today"));
        assert_eq!(api.response.header("x-debug-url"), Some(url));
        assert_eq!(
            api.response.headers()["location"].as_bytes(),
            format!("/café?next={url}").as_bytes()
        );
    }
}

#[tokio::test]
async fn an_error_answer_that_repeats_the_key_header() {
    let server =
        TestServer::start(|seen, _| Reply::json(403, format!("key {}", seen.header(KEY_HEADER).unwrap())))
            .await;
    for key in KEYS {
        let client = builder(&server.url, key).query_auth(false).build().unwrap();
        let err = client.events().get("evt-1").send().await.unwrap_err();
        assert_clean_error(&err);
        assert_eq!(err.as_api().unwrap().response.body(), b"key [redacted]");
    }
}

#[tokio::test]
async fn a_200_that_cannot_be_read() {
    // The first is not JSON. The second is, and the text of its decoding error quotes it.
    for quote in ["", "\""] {
        let server = TestServer::start(move |seen, _| {
            Reply::json(200, format!("{quote}{}{quote}", url(seen))).header("X-Debug-Url", url(seen))
        })
        .await;
        for key in KEYS {
            let err = error(&server, key).await;
            assert_clean_error(&err);
            let Error::UnexpectedResponse(unexpected) = err else {
                panic!("{err:?}")
            };
            assert_clean(unexpected.response.header("x-debug-url").unwrap());
            // The body of a 2xx answer is the caller's data and is kept as sent.
            let body = String::from_utf8_lossy(unexpected.response.body());
            assert!(body.contains("/api/v2/events/evt-1?key="), "{body}");
        }
    }
}

#[tokio::test]
async fn a_successful_answer_that_repeats_the_url() {
    let server = TestServer::start(|seen, _| Reply::json(200, "{}").header("X-Debug-Url", url(seen))).await;
    for key in KEYS {
        let client = builder(&server.url, key).build().unwrap();
        let response = client.events().get("evt-1").send().await.unwrap();
        assert_clean_response(&response.meta);
    }
}

#[test]
fn debug_texts() {
    for key in KEYS {
        for query_auth in [false, true] {
            let settings = || Client::builder().api_key(key).query_auth(query_auth);
            let client = settings().build().unwrap();
            assert_clean(&format!("{client:?} {:?}", settings()));
            assert_clean(&format!("{:?}", client.events().get("x").query("a", "b")));
            assert_clean(&format!("{:?}", client.request("GET", "/x").header("a", "b")));
        }
    }
}

#[tokio::test]
async fn refused_settings() {
    for key in KEYS {
        let settings = || builder("http://127.0.0.1:1", key);
        for refused in [
            settings().api_key(format!("{key}\n{key}")),
            settings().api_key(format!("{key}\u{100}")),
            settings().base_url(format!("http://user:{key}@127.0.0.1")),
            settings().base_url(format!("http://127.0.0.1/?key={key}")),
            settings().base_url(format!("{key}://")),
            settings().header("X-A", format!("{key}\n")),
        ] {
            assert_clean(&invalid(refused.build()));
        }
        let call = settings().build().unwrap().events().get("evt-1");
        assert_clean(&invalid(
            call.clone().header("X-A", format!("{key}\n")).send().await,
        ));
        assert_clean(&invalid(call.query("", key).send().await));
    }
}
