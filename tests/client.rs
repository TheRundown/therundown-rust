//! Client settings, authentication, per-call options, raw requests and use from many tasks.
//! The clients without a key are in `tests/env.rs`.

mod support;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Duration;

use futures_util::future::join_all;
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::redirect::Policy;
use serde_json::{json, Value};
use support::server::{sports_server, Reply, TestServer, KEY_HEADER, SPORTS_BODY};
use support::{builder, client, invalid, pass, until, TEST_KEY};
use therundown::resources::SportsListRequest;
use therundown::{Client, ClientBuilder, OddsFormat};

/// A change to a builder or to a request.
type Change<T> = fn(T) -> T;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[test]
fn the_default_settings() {
    assert_eq!(
        format!("{:?}", Client::with_api_key("secret").unwrap()),
        "Client { base_url: \"https://therundown.io\", api_key: Some(\"[redacted]\"), query_auth: false, \
         timeout: 30s, max_retries: 2, .. }"
    );
}

#[test]
fn a_key_that_cannot_be_sent_is_refused_and_not_repeated() {
    for (key, problem) in [
        ("", "must not be empty or blank"),
        ("  \t ", "must not be empty or blank"),
        ("abc\ndef", "must not contain control characters"),
        ("abc\u{7f}def", "must not contain control characters"),
        (
            "caf\u{e9}-key",
            "contains characters that cannot be sent in an HTTP header",
        ),
    ] {
        assert_eq!(
            invalid(Client::with_api_key(key)),
            format!("the API key {problem}")
        );
    }
}

#[tokio::test]
async fn query_auth_sends_the_key_as_the_last_parameter_and_in_no_header() {
    let server = sports_server().await;
    let client = builder(&server.url)
        .api_key(" k +e/y=1&x~\n")
        .query_auth(true)
        .query("client_a", "1")
        .query("client_b", "2")
        .header("X-TheRundown-Key", "other")
        .build()
        .unwrap();
    let call = client.events().get("evt-1").odds_format(OddsFormat::Decimal);
    call.query("call", "3").send().await.unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    let key = "key=k%20%2Be%2Fy%3D1%26x~";
    assert_eq!(
        seen[0].raw_query,
        format!("odds_format=decimal&client_a=1&client_b=2&call=3&{key}")
    );
    assert_eq!(seen[1].raw_query, format!("client_a=1&client_b=2&{key}"));
    assert_eq!(seen[0].header(KEY_HEADER), None);
}

#[tokio::test]
async fn a_base_url_keeps_its_path_and_loses_spaces_and_trailing_slashes() {
    let server = sports_server().await;
    for (end, prefix) in [
        ("", ""),
        ("/ \n", ""),
        ("/proxy", "/proxy"),
        ("/a%20b/c//", "/a%20b/c"),
    ] {
        let client = client(&format!(" {}{end}", server.url));
        client.sports().list().send().await.unwrap();
        assert_eq!(
            server.seen().last().unwrap().path,
            format!("{prefix}/api/v2/sports")
        );
    }
}

#[test]
fn a_base_url_that_cannot_work_is_refused() {
    let no_parts = "must not hold credentials, a query or a fragment";
    for (url, problem) in [
        ("", "must be a valid URL"),
        ("https://", "must be a valid URL"),
        ("therundown.io", "must be a valid URL"),
        ("ws://therundown.io", "must start with https:// or http://"),
        ("https://user@therundown.io", no_parts),
        ("https://:pass@therundown.io", no_parts),
        ("https://therundown.io?a=1", no_parts),
        ("https://therundown.io#top", no_parts),
    ] {
        assert_eq!(invalid(builder(url).build()), format!("the base URL {problem}"));
    }
}

#[test]
fn settings_that_cannot_work_are_refused() {
    let rows: [(Change<ClientBuilder>, &str); 8] = [
        (|b| b.timeout(Duration::ZERO), "the timeout must be positive"),
        (|b| b.max_retries(11), "max retries must be from 0 to 10"),
        (
            |b| b.retry_initial_delay(Duration::ZERO),
            "retry delays must be positive",
        ),
        (
            |b| b.retry_max_delay(Duration::ZERO),
            "retry delays must be positive",
        ),
        (|b| b.header(" ", "v"), "a header name must not be empty"),
        (
            |b| b.header("bad name", "v"),
            "\"bad name\" is not a valid header name",
        ),
        (
            |b| b.header("X-A", "a\nb"),
            "the value of the X-A header holds characters a header cannot carry",
        ),
        (|b| b.query("", "v"), "a query parameter name must not be empty"),
    ];
    for (change, problem) in rows {
        assert_eq!(invalid(change(builder("http://127.0.0.1:1")).build()), problem);
    }
    builder("http://127.0.0.1:1").max_retries(10).build().unwrap();
}

#[tokio::test]
async fn call_options_that_cannot_work_are_refused_and_nothing_is_sent() {
    let server = sports_server().await;
    let client = client(&server.url);
    let rows: [(Change<SportsListRequest>, &str); 4] = [
        (|r| r.timeout(Duration::ZERO), "the timeout must be positive"),
        (|r| r.max_retries(11), "max retries must be from 0 to 10"),
        (
            |r| r.header("X-A", "a\rb"),
            "the value of the X-A header holds characters a header cannot carry",
        ),
        (|r| r.query("", "v"), "a query parameter name must not be empty"),
    ];
    for (change, problem) in rows {
        assert_eq!(invalid(change(client.sports().list()).send().await), problem);
    }
    assert_eq!(server.count(), 0);
    client.sports().list().max_retries(10).send().await.unwrap();
}

#[tokio::test]
async fn a_call_header_replaces_the_clients_for_that_call_and_neither_replaces_the_key() {
    let server = sports_server().await;
    let client = builder(&server.url)
        .header("X-App", "client")
        .header("user-agent", "my-app/2")
        .header("X-TheRundown-Key", "other")
        .build()
        .unwrap();
    let call = client.sports().list();
    call.header("x-app", "call")
        .header("Accept", "text/plain")
        .header("x-therundown-KEY", "other")
        .send()
        .await
        .unwrap();
    client.sports().list().send().await.unwrap();
    let seen = server.seen();
    for (name, first, second) in [
        ("x-app", "call", "client"),
        ("user-agent", "my-app/2", "my-app/2"),
        ("accept", "text/plain", "application/json"),
        (KEY_HEADER, TEST_KEY, TEST_KEY),
    ] {
        assert_eq!(seen[0].header_values(name), [first]);
        assert_eq!(seen[1].header_values(name), [second]);
    }
}

#[tokio::test]
async fn a_calls_own_timeout_and_retries_are_for_that_call_only() {
    let server = TestServer::always(Reply::status(503).after(ms(20_000))).await;
    let client = builder(&server.url)
        .max_retries(1)
        .retry_initial_delay(ms(1))
        .build()
        .unwrap();
    let own = client.sports().list().timeout(ms(10_000)).max_retries(0);
    let own = tokio::spawn(own.send());
    until(|| server.count() == 1).await;
    pass(ms(10_000)).await;
    assert!(own.await.unwrap().unwrap_err().is_timeout());

    // The next call waits for the answer, and is tried again.
    let next = tokio::spawn(client.sports().list().send());
    for requests in 2..=3 {
        until(|| server.count() == requests).await;
        pass(ms(20_000)).await;
    }
    assert!(next.await.unwrap().unwrap_err().is_server());
    assert_eq!(server.count(), 3);
}

#[tokio::test]
async fn a_redirect_is_an_error_and_is_never_followed() {
    let target = sports_server().await;
    for status in [301, 302, 303, 307, 308] {
        let server = TestServer::always(Reply::status(status).header("Location", &target.url)).await;
        // The caller's own HTTP client asks to follow redirects. Its other settings are used.
        let own = reqwest::Client::builder()
            .redirect(Policy::limited(10))
            .default_headers(HeaderMap::from_iter([(
                "x-own".parse().unwrap(),
                HeaderValue::from_static("yes"),
            )]));
        for settings in [builder(&server.url), builder(&server.url).http_client(own)] {
            let client = settings.max_retries(2).build().unwrap();
            let err = client.sports().list().send().await.unwrap_err();
            let api = err.as_api().expect("an API error");
            assert_eq!(api.status, status);
            assert_eq!(
                api.message,
                "the API answered with a redirect, which the client does not follow"
            );
            assert_eq!(api.response.header("location"), Some(target.url.as_str()));
        }
        let seen = server.seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(
            (seen[0].header("x-own"), seen[1].header("x-own")),
            (None, Some("yes"))
        );
    }
    assert_eq!(target.count(), 0);
}

#[tokio::test]
async fn a_raw_request_is_sent_retried_and_decoded_like_any_other_call() {
    let server = TestServer::scripted([Reply::status(503), Reply::json(200, SPORTS_BODY)]).await;
    let client = builder(&server.url)
        .max_retries(1)
        .retry_initial_delay(ms(1))
        .build()
        .unwrap();
    let call = client.request(" get ", "/api/v2/sports").query("q", "a b&c");
    let response = call.send::<Value>().await.unwrap();
    assert_eq!(response.data["sports"][0]["sport_id"], 4);
    assert_eq!(response.meta.retries(), 1);
    let seen = &server.seen()[1];
    assert_eq!(
        (seen.method.as_str(), seen.path.as_str(), seen.raw_query.as_str()),
        ("GET", "/api/v2/sports", "q=a%20b%26c")
    );
    assert_eq!(seen.header(KEY_HEADER), Some(TEST_KEY));
}

#[tokio::test]
async fn a_raw_request_can_send_json_and_take_an_empty_answer() {
    let server = TestServer::always(Reply::status(204)).await;
    let client = client(&server.url);
    let call = client.request("PUT", "/x").json(&json!({"a": [1, "b"]}));
    let response = call
        .header("Content-Type", "text/plain")
        .send_raw()
        .await
        .unwrap();
    assert_eq!(
        (response.meta.status(), response.meta.body()),
        (204, b"".as_slice())
    );
    let seen = server.seen();
    assert_eq!(seen[0].body, br#"{"a":[1,"b"]}"#);
    assert_eq!(seen[0].header_values("content-type"), ["application/json"]);
}

#[tokio::test]
async fn a_raw_request_that_cannot_be_sent_is_refused() {
    let client = client("http://127.0.0.1:1");
    for method in ["", "FETCH"] {
        assert_eq!(
            invalid(client.request(method, "/x").send_raw().await),
            "the HTTP method must be one of GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS"
        );
    }
    for path in ["", "api/v2/sports", "https://therundown.io/x", "/x?a=1", "/x#top"] {
        assert_eq!(
            invalid(client.request("GET", path).send::<Value>().await),
            "the path must start with a slash and hold no query string (pass query parameters with the query \
             method)"
        );
    }
    // JSON has no object whose names are lists.
    let body = HashMap::from([([1], 2)]);
    let problem = invalid(client.request("POST", "/x").json(&body).send_raw().await);
    assert!(
        problem.starts_with("the request body cannot be encoded: "),
        "{problem}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_client_serves_many_tasks_at_once() {
    // The first attempt of every call fails. The answer to the second repeats the id of its
    // request, so a mix-up between calls shows.
    let failed = Mutex::new(HashSet::new());
    let server = TestServer::start(move |seen, _| {
        let id = seen.raw_query.replace("id=", "");
        if failed.lock().unwrap().insert(id.clone()) {
            return Reply::status(503);
        }
        Reply::json(200, format!(r#"{{"sports":[{{"sport_id":{id}}}]}}"#))
    })
    .await;
    let client = builder(&server.url)
        .max_retries(1)
        .retry_initial_delay(ms(5))
        .build()
        .unwrap();
    let calls = (0..50).map(|id| {
        let call = client.sports().list().query("id", id.to_string());
        tokio::spawn(async move {
            let response = call.send().await.unwrap();
            assert_eq!(response.data.sports[0].sport_id, Some(id));
        })
    });
    for call in join_all(calls).await {
        call.unwrap();
    }
    assert_eq!(server.count(), 100);
}

#[test]
fn player_game_stat_response_reads_did_not_play_fields() {
    let dnp: therundown::models::PlayerGameStatResponse = serde_json::from_value(json!({
        "did_not_play": true,
        "dnp_reason": "COACH'S DECISION",
        "stats": []
    }))
    .unwrap();
    assert_eq!(dnp.did_not_play, Some(true));
    assert_eq!(dnp.dnp_reason.as_deref(), Some("COACH'S DECISION"));

    let played: therundown::models::PlayerGameStatResponse = serde_json::from_value(json!({
        "stats": []
    }))
    .unwrap();
    assert_eq!(played.did_not_play, None);
    assert_eq!(played.dnp_reason, None);
}
