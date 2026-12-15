//! An API key must never leak: not into an error, not into `Debug` output, not into a URL
//! the library reports, and not into the headers or the error body kept on an error.
//! Ported from the Go SDK's `leak_test.go`.
//!
//! The tests use query auth, the mode that puts the key in the URL, and servers that echo the
//! URL back in every place a proxy might. Each scenario runs with two keys: a plain key, and
//! one whose URL-escaped form differs. Each scenario and key is its own test, so one failure
//! does not hide the others.
//!
//! Go's TestRedact tests an internal function that already has a table in `src/error.rs`
//! (`redact_cases`), so it is not ported here.

mod support;

use std::error::Error as StdError;
use std::time::{Duration, Instant};

use support::server::{dead_url, Reply, TestServer};
use support::TEST_KEY;
use therundown::{Client, ClientBuilder, Error, ResponseMeta};

/// A plain key.
const PLAIN_KEY: &str = TEST_KEY;
/// A key whose URL-escaped form differs from the key.
const ESCAPED_KEY: &str = "sp+ec/ial=key&x";

// ---------------------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------------------

/// The key as it can appear in text: raw, URL-escaped, and URL-escaped with lower case hex.
fn key_forms(key: &str) -> Vec<String> {
    let mut escaped = String::new();
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            escaped.push(byte as char);
        } else {
            escaped.push_str(&format!("%{byte:02X}"));
        }
    }
    let mut forms = vec![key.to_string()];
    for form in [escaped.clone(), escaped.to_ascii_lowercase()] {
        if !forms.contains(&form) {
            forms.push(form);
        }
    }
    forms
}

/// Records a problem when any form of the key is in the text.
fn check_text(problems: &mut Vec<String>, key: &str, label: &str, text: &str) {
    for form in key_forms(key) {
        if text.contains(&form) {
            problems.push(format!("the key {form:?} appears in {label}: {text}"));
        }
    }
}

fn check_optional(problems: &mut Vec<String>, key: &str, label: &str, text: Option<&str>) {
    if let Some(text) = text {
        check_text(problems, key, label, text);
    }
}

/// Checks every header (names and values) of an error response, and its body when asked.
fn response_problems(key: &str, meta: &ResponseMeta, check_body: bool) -> Vec<String> {
    let mut problems = Vec::new();
    for (name, value) in meta.headers() {
        check_text(
            &mut problems,
            key,
            &format!("the name of header {name}"),
            name.as_str(),
        );
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        check_text(&mut problems, key, &format!("response header {name}"), &value);
    }
    if check_body {
        check_text(
            &mut problems,
            key,
            "the response body",
            &String::from_utf8_lossy(meta.body()),
        );
    }
    // The Debug text holds the body, so it is checked only when the body is.
    if check_body {
        check_text(
            &mut problems,
            key,
            "the Debug text of the response",
            &format!("{meta:?}"),
        );
        check_text(
            &mut problems,
            key,
            "the pretty Debug text of the response",
            &format!("{meta:#?}"),
        );
    }
    problems
}

/// Checks every way an error can print, every error in its source chain, and the fields of an
/// API error.
fn error_problems(key: &str, err: &Error) -> Vec<String> {
    let mut problems = Vec::new();
    check_text(&mut problems, key, "to_string()", &err.to_string());
    check_text(&mut problems, key, "{:?}", &format!("{err:?}"));
    check_text(&mut problems, key, "{:#?}", &format!("{err:#?}"));

    let mut source = StdError::source(err);
    let mut depth = 1;
    while let Some(cause) = source {
        check_text(
            &mut problems,
            key,
            &format!("source {depth} to_string()"),
            &cause.to_string(),
        );
        check_text(
            &mut problems,
            key,
            &format!("source {depth} {{:?}}"),
            &format!("{cause:?}"),
        );
        check_text(
            &mut problems,
            key,
            &format!("source {depth} {{:#?}}"),
            &format!("{cause:#?}"),
        );
        source = cause.source();
        depth += 1;
    }

    if let Some(api) = err.as_api() {
        check_text(&mut problems, key, "ApiError.message", &api.message);
        check_text(&mut problems, key, "ApiError.path", &api.path);
        check_text(&mut problems, key, "ApiError.method", &api.method);
        check_optional(&mut problems, key, "ApiError.code", api.code.as_deref());
        check_optional(
            &mut problems,
            key,
            "ApiError.request_id",
            api.request_id.as_deref(),
        );
        check_optional(
            &mut problems,
            key,
            "ApiError.upgrade_url",
            api.upgrade_url.as_deref(),
        );
        check_optional(&mut problems, key, "ApiError.feature", api.feature.as_deref());
        check_optional(
            &mut problems,
            key,
            "ApiError.required_tier",
            api.required_tier.as_deref(),
        );
        check_optional(
            &mut problems,
            key,
            "ApiError.earliest_available_date",
            api.earliest_available_date.as_deref(),
        );
        check_text(&mut problems, key, "{:?} of the ApiError", &format!("{api:?}"));
        check_text(&mut problems, key, "{:#?} of the ApiError", &format!("{api:#?}"));
        check_text(
            &mut problems,
            key,
            "to_string() of the ApiError",
            &api.to_string(),
        );
    }
    problems
}

/// The response details an error keeps: the error body of an API error, and the response of
/// an answer that could not be decoded.
fn error_meta(err: &Error) -> Option<&ResponseMeta> {
    match err {
        Error::Api(api) => Some(&api.response),
        Error::UnexpectedResponse(unexpected) => Some(&unexpected.response),
        _ => None,
    }
}

/// Fails the test when there are problems. The text names the scenario and the key.
fn finish(name: &str, problems: Vec<String>) {
    assert!(
        problems.is_empty(),
        "{name}: the key leaked:\n{}",
        problems.join("\n")
    );
}

/// Makes one test for each of the two keys.
macro_rules! leak_test {
    ($plain:ident, $escaped:ident, $scenario:ident) => {
        #[tokio::test]
        async fn $plain() {
            finish(stringify!($plain), $scenario(PLAIN_KEY).await);
        }

        #[tokio::test]
        async fn $escaped() {
            finish(stringify!($escaped), $scenario(ESCAPED_KEY).await);
        }
    };
}

fn builder(url: &str, key: &str) -> ClientBuilder {
    Client::builder()
        .api_key(key)
        .base_url(url)
        .query_auth(true)
        .max_retries(0)
        .retry_initial_delay(Duration::from_millis(5))
}

/// What a proxy might echo: the full URL of the request.
fn echo(seen: &support::server::Seen) -> String {
    format!("http://{}{}", seen.header("host").unwrap_or(""), seen.target())
}

// ---------------------------------------------------------------------------------------
// TestKeyNeverLeaks: the eight scenarios
// ---------------------------------------------------------------------------------------

// Go: TestKeyNeverLeaks ("a refused connection")
async fn refused_connection(key: &str) -> Vec<String> {
    let client = builder(&dead_url().await, key).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if !err.is_connection() {
        problems.push(format!("want a connection error, got {err:?}"));
    }
    problems.extend(error_problems(key, &err));
    problems
}
leak_test!(
    a_refused_connection_plain_key,
    a_refused_connection_escaped_key,
    refused_connection
);

// Go: TestKeyNeverLeaks ("a refused connection that is retried")
async fn refused_connection_retried(key: &str) -> Vec<String> {
    let client = builder(&dead_url().await, key).max_retries(2).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if !err.is_connection() {
        problems.push(format!("want a connection error, got {err:?}"));
    }
    problems.extend(error_problems(key, &err));
    problems
}
leak_test!(
    a_retried_refused_connection_plain_key,
    a_retried_refused_connection_escaped_key,
    refused_connection_retried
);

// Go: TestKeyNeverLeaks ("a 401 that echoes the request URL")
async fn unauthorized_echoing_the_url(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| {
        let full = echo(seen);
        let sent_key = seen
            .query()
            .into_iter()
            .find(|(name, _)| name == "key")
            .map(|(_, value)| value)
            .unwrap_or_default();
        Reply::json(
            401,
            format!(r#"{{"message":"invalid key for {full}","error":"the key {sent_key} is unknown"}}"#),
        )
        .header("X-Debug-Url", full.clone())
        .header("X-Debug-Key", format!("the key was {sent_key}"))
    })
    .await;
    let client = builder(&server.url, key).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if !err.is_authentication() {
        problems.push(format!("want a 401, got {err:?}"));
    }
    problems.extend(error_problems(key, &err));
    if let Some(meta) = error_meta(&err) {
        problems.extend(response_problems(key, meta, true));
        let url_header = meta.header("x-debug-url").unwrap_or("");
        if !url_header.contains("/api/v2/events/evt-1") {
            problems.push(format!(
                "X-Debug-Url = {url_header:?}: the rest of the header should survive"
            ));
        }
    } else {
        problems.push("the error keeps no response".to_string());
    }
    match err.as_api() {
        Some(api) if api.message.contains("invalid key for") && api.message.contains("[redacted]") => {}
        Some(api) => problems.push(format!(
            "message = {:?}, want the text kept with the key replaced by [redacted]",
            api.message
        )),
        None => problems.push("want an API error".to_string()),
    }
    problems
}
leak_test!(
    a_401_echoing_the_url_plain_key,
    a_401_echoing_the_url_escaped_key,
    unauthorized_echoing_the_url
);

// Go: TestKeyNeverLeaks ("a 302 whose Location echoes the URL")
async fn redirect_echoing_the_url(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| {
        Reply::status(302).header(
            "Location",
            // A raw non-ASCII byte is legal in a header and must not stop the key's removal.
            format!("https://elsewhere.example.com/login/café?next={}", echo(seen)),
        )
    })
    .await;
    let client = builder(&server.url, key).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if err.status() != Some(302) {
        problems.push(format!("want a 302, got {err:?}"));
    }
    problems.extend(error_problems(key, &err));
    if let Some(meta) = error_meta(&err) {
        problems.extend(response_problems(key, meta, true));
        let location = meta
            .headers()
            .get("location")
            .map(|value| value.as_bytes())
            .unwrap_or_default();
        let location = String::from_utf8_lossy(location);
        if !location.starts_with("https://elsewhere.example.com/login/café?next=") {
            problems.push(format!(
                "Location = {location:?}: the rest of the header should survive"
            ));
        }
    } else {
        problems.push("the error keeps no response".to_string());
    }
    problems
}
leak_test!(
    a_302_echoing_the_url_plain_key,
    a_302_echoing_the_url_escaped_key,
    redirect_echoing_the_url
);

// Go: TestKeyNeverLeaks ("a 200 that is not JSON and echoes the URL")
async fn ok_not_json_echoing_the_url(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| {
        let full = echo(seen);
        Reply::text(200, "text/html", format!("<html>you asked for {full}</html>"))
            .header("X-Debug-Url", full)
    })
    .await;
    let client = builder(&server.url, key).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if !matches!(err, Error::UnexpectedResponse(_)) {
        problems.push(format!("want an unexpected response error, got {err:?}"));
    }
    // The error text must be clean. A 2xx body is the caller's data and is returned as the
    // server sent it, so the body itself is not checked, only the headers.
    problems.extend(error_problems(key, &err));
    match error_meta(&err) {
        Some(meta) => {
            problems.extend(response_problems(key, meta, false));
            // The echo really reached the client: the raw 2xx body still holds the URL.
            if !String::from_utf8_lossy(meta.body()).contains("/api/v2/events/evt-1") {
                problems.push("the raw body was not kept as sent".to_string());
            }
        }
        None => problems.push("the error keeps no response".to_string()),
    }
    problems
}
leak_test!(
    a_200_not_json_plain_key,
    a_200_not_json_escaped_key,
    ok_not_json_echoing_the_url
);

// Go: TestKeyNeverLeaks ("a 200 JSON string where an object is expected")
async fn ok_json_string_echoing_the_url(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| Reply::json(200, format!("\"{}\"", echo(seen)))).await;
    let client = builder(&server.url, key).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if !matches!(err, Error::UnexpectedResponse(_)) {
        problems.push(format!("want an unexpected response error, got {err:?}"));
    }
    problems.extend(error_problems(key, &err));
    problems
}
leak_test!(
    a_200_json_string_plain_key,
    a_200_json_string_escaped_key,
    ok_json_string_echoing_the_url
);

// Go: TestKeyNeverLeaks ("a 500 that echoes the URL, after retries")
async fn server_error_echoing_the_url_after_retries(key: &str) -> Vec<String> {
    let server =
        TestServer::start(|seen, _| Reply::text(500, "text/plain", format!("failed: {}", seen.target())))
            .await;
    let client = builder(&server.url, key).max_retries(2).build().unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if err.status() != Some(500) {
        problems.push(format!("want a 500, got {err:?}"));
    }
    if server.count() != 3 {
        problems.push(format!("the server saw {} requests, want 3", server.count()));
    }
    problems.extend(error_problems(key, &err));
    match error_meta(&err) {
        Some(meta) => problems.extend(response_problems(key, meta, true)),
        None => problems.push("the error keeps no response".to_string()),
    }
    problems
}
leak_test!(
    a_500_after_retries_plain_key,
    a_500_after_retries_escaped_key,
    server_error_echoing_the_url_after_retries
);

// Go: TestKeyNeverLeaks ("header auth: a key echoed in an error body is removed")
async fn header_auth_key_echoed_in_the_error_body(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| {
        let sent = seen.header("x-therundown-key").unwrap_or("");
        Reply::json(403, format!(r#"{{"message":"key {sent} is not allowed"}}"#))
    })
    .await;
    let client = Client::builder()
        .api_key(key)
        .base_url(&server.url)
        .max_retries(0)
        .build()
        .unwrap();
    let err = client.events().get("evt-1").send().await.unwrap_err();
    let mut problems = Vec::new();
    if err.status() != Some(403) {
        problems.push(format!("want a 403, got {err:?}"));
    }
    if server.seen().first().and_then(|s| s.header("x-therundown-key")) != Some(key) {
        problems.push("the test did not send the key in the header".to_string());
    }
    problems.extend(error_problems(key, &err));
    match error_meta(&err) {
        Some(meta) => problems.extend(response_problems(key, meta, true)),
        None => problems.push("the error keeps no response".to_string()),
    }
    problems
}
leak_test!(
    header_auth_echoed_in_the_body_plain_key,
    header_auth_echoed_in_the_body_escaped_key,
    header_auth_key_echoed_in_the_error_body
);

// ---------------------------------------------------------------------------------------
// TestKeyNeverLeaksWithCallerContext: a call cut short
// ---------------------------------------------------------------------------------------

/// A server that takes a few seconds to answer, so a short timeout cuts the call.
async fn slow_server() -> TestServer {
    TestServer::always(Reply::json(200, "{}").after(Duration::from_secs(3))).await
}

// Go: TestKeyNeverLeaksWithCallerContext (the caller gives up: tokio::time::timeout drops the call)
async fn caller_timeout_drops_the_call(key: &str) -> Vec<String> {
    let server = slow_server().await;
    let client = builder(&server.url, key).build().unwrap();
    let started = Instant::now();
    let outcome = tokio::time::timeout(Duration::from_millis(100), client.events().get("evt-1").send()).await;
    let mut problems = Vec::new();
    match outcome {
        Err(elapsed) => {
            check_text(&mut problems, key, "the timeout error", &elapsed.to_string());
            check_text(
                &mut problems,
                key,
                "the timeout error (Debug)",
                &format!("{elapsed:?}"),
            );
        }
        Ok(result) => problems.push(format!(
            "the call finished before the timeout: {:?}",
            result.map(|_| ())
        )),
    }
    if started.elapsed() > Duration::from_millis(2500) {
        problems.push("the call was not cut short".to_string());
    }
    problems
}
leak_test!(
    a_caller_timeout_plain_key,
    a_caller_timeout_escaped_key,
    caller_timeout_drops_the_call
);

// Go: TestKeyNeverLeaksWithCallerContext (a very short per-call timeout)
async fn call_timeout_error(key: &str) -> Vec<String> {
    let server = slow_server().await;
    let client = builder(&server.url, key).build().unwrap();
    let started = Instant::now();
    let err = client
        .events()
        .get("evt-1")
        .timeout(Duration::from_millis(50))
        .send()
        .await
        .unwrap_err();
    let mut problems = Vec::new();
    if !err.is_timeout() {
        problems.push(format!("want a timeout error, got {err:?}"));
    }
    if started.elapsed() > Duration::from_millis(2500) {
        problems.push("the call was not cut short".to_string());
    }
    problems.extend(error_problems(key, &err));
    problems
}
leak_test!(
    a_call_timeout_plain_key,
    a_call_timeout_escaped_key,
    call_timeout_error
);

// Go: TestKeyNeverLeaksWithCallerContext (a short per-call timeout on every attempt of a retried call)
async fn call_timeout_error_after_retries(key: &str) -> Vec<String> {
    let server = slow_server().await;
    let client = builder(&server.url, key).build().unwrap();
    let err = client
        .events()
        .get("evt-1")
        .timeout(Duration::from_millis(50))
        .max_retries(2)
        .send()
        .await
        .unwrap_err();
    let mut problems = Vec::new();
    if !err.is_timeout() {
        problems.push(format!("want a timeout error, got {err:?}"));
    }
    if server.count() != 3 {
        problems.push(format!("the server saw {} requests, want 3", server.count()));
    }
    problems.extend(error_problems(key, &err));
    problems
}
leak_test!(
    a_retried_call_timeout_plain_key,
    a_retried_call_timeout_escaped_key,
    call_timeout_error_after_retries
);

// Go: TestKeyNeverLeaksWithCallerContext (a cancelled call: the task running it is aborted)
async fn aborted_call(key: &str) -> Vec<String> {
    let server = slow_server().await;
    let client = builder(&server.url, key).build().unwrap();
    let handle = tokio::spawn(async move { client.events().get("evt-1").send().await.map(|_| ()) });
    // Wait until the request has reached the server, then cancel the call.
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.count() == 0 && Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    handle.abort();
    let mut problems = Vec::new();
    match handle.await {
        Err(join) if join.is_cancelled() => {
            check_text(&mut problems, key, "the join error", &join.to_string());
            check_text(&mut problems, key, "the join error (Debug)", &format!("{join:?}"));
        }
        other => problems.push(format!("want a cancelled task, got {other:?}")),
    }
    problems
}
leak_test!(
    an_aborted_call_plain_key,
    an_aborted_call_escaped_key,
    aborted_call
);

// ---------------------------------------------------------------------------------------
// Debug output and settings errors
// ---------------------------------------------------------------------------------------

/// Debug text of the client, the builder and the request builders must not hold the key.
async fn debug_output(key: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for query_auth in [false, true] {
        let mode = if query_auth { "query auth" } else { "header auth" };
        let make = || {
            Client::builder()
                .api_key(key)
                .base_url("http://127.0.0.1:1")
                .query_auth(query_auth)
        };
        let client = make().build().unwrap();
        let mut texts: Vec<(String, String)> = Vec::new();
        let mut add = |label: &str, plain: String, pretty: String| {
            texts.push((format!("{label} ({mode}) {{:?}}"), plain));
            texts.push((format!("{label} ({mode}) {{:#?}}"), pretty));
        };
        add("Client", format!("{client:?}"), format!("{client:#?}"));
        let copy = client.clone();
        add("a clone of the Client", format!("{copy:?}"), format!("{copy:#?}"));
        add("ClientBuilder", format!("{:?}", make()), format!("{:#?}", make()));
        let request = client.events().get("x");
        add(
            "client.events().get(\"x\")",
            format!("{request:?}"),
            format!("{request:#?}"),
        );
        let request = client
            .events()
            .get("x")
            .header("X-A", "1")
            .query("a", "b")
            .timeout(Duration::from_secs(1));
        add(
            "a request with call options",
            format!("{request:?}"),
            format!("{request:#?}"),
        );
        let request = client.sports().list();
        add(
            "client.sports().list()",
            format!("{request:?}"),
            format!("{request:#?}"),
        );
        let request = client.request("GET", "/api/v2/sports").query("a", "b");
        add(
            "client.request(..)",
            format!("{request:?}"),
            format!("{request:#?}"),
        );
        for (label, text) in &texts {
            check_text(&mut problems, key, &format!("the Debug text of {label}"), text);
        }
    }
    problems
}
leak_test!(debug_output_plain_key, debug_output_escaped_key, debug_output);

/// A successful response, whose server echoes the URL in a header, must not hold the key in
/// its headers or in its Debug output.
async fn successful_response(key: &str) -> Vec<String> {
    let server = TestServer::start(|seen, _| Reply::json(200, "{}").header("X-Debug-Url", echo(seen))).await;
    let client = builder(&server.url, key).build().unwrap();
    let response = client.events().get("evt-1").send().await.unwrap();
    let mut problems = Vec::new();
    check_text(
        &mut problems,
        key,
        "the Debug text of the response",
        &format!("{response:?}"),
    );
    check_text(
        &mut problems,
        key,
        "the pretty Debug text of the response",
        &format!("{response:#?}"),
    );
    problems.extend(response_problems(key, &response.meta, true));
    if !response
        .meta
        .header("x-debug-url")
        .unwrap_or("")
        .contains("/api/v2/events/evt-1")
    {
        problems.push("the rest of the X-Debug-Url header should survive".to_string());
    }
    problems
}
leak_test!(
    successful_response_plain_key,
    successful_response_escaped_key,
    successful_response
);

/// A setting that is refused must not repeat the key in its error.
async fn refused_settings(key: &str) -> Vec<String> {
    let mut problems = Vec::new();
    let mut check = |label: &str, result: Result<Client, Error>| match result {
        Ok(_) => problems.push(format!("{label}: the setting was accepted")),
        Err(err) => {
            let found = error_problems(key, &err);
            problems.extend(found.into_iter().map(|p| format!("{label}: {p}")));
        }
    };
    check(
        "a key with a line break",
        Client::builder().api_key(format!("{key}\n{key}")).build(),
    );
    check(
        "a key with a non-ASCII character",
        Client::builder().api_key(format!("{key}\u{100}")).build(),
    );
    check(
        "a base URL with credentials",
        Client::builder()
            .api_key(key)
            .base_url(format!("http://user:{key}@127.0.0.1"))
            .build(),
    );
    check(
        "a base URL with the key in the query",
        Client::builder()
            .api_key(key)
            .base_url(format!("http://127.0.0.1/?key={key}"))
            .build(),
    );
    check(
        "a base URL with the key in the fragment",
        Client::builder()
            .api_key(key)
            .base_url(format!("http://127.0.0.1/#{key}"))
            .build(),
    );
    check(
        "a base URL that is not a URL",
        Client::builder()
            .api_key(key)
            .base_url(format!("{key}://"))
            .build(),
    );
    check(
        "a header value with a line break",
        Client::builder()
            .api_key(key)
            .header("X-A", format!("{key}\n"))
            .build(),
    );
    problems
}
leak_test!(
    refused_settings_plain_key,
    refused_settings_escaped_key,
    refused_settings
);

/// A call option that is refused must not repeat the key in its error.
async fn refused_call_options(key: &str) -> Vec<String> {
    let client = builder("http://127.0.0.1:1", key).build().unwrap();
    let mut problems = Vec::new();
    let results = [
        (
            "a header value with a line break",
            client
                .events()
                .get("evt-1")
                .header("X-A", format!("{key}\n"))
                .send()
                .await,
        ),
        (
            "an empty query name",
            client.events().get("evt-1").query("", key).send().await,
        ),
    ];
    for (label, result) in results {
        match result {
            Ok(_) => problems.push(format!("{label}: the option was accepted")),
            Err(err) => {
                if !matches!(err, Error::InvalidArgument(_)) {
                    problems.push(format!("{label}: want InvalidArgument, got {err:?}"));
                }
                problems.extend(
                    error_problems(key, &err)
                        .into_iter()
                        .map(|p| format!("{label}: {p}")),
                );
            }
        }
    }
    problems
}
leak_test!(
    refused_call_options_plain_key,
    refused_call_options_escaped_key,
    refused_call_options
);
