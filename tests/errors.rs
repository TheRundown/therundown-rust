//! Error values and response details, ported from the Go SDK's `errors_test.go` and
//! `response_test.go`.
//!
//! Where Go checks `errors.Is(err, therundown.ErrNotFound)`, Rust checks `err.is_not_found()`,
//! and `errors.As(err, &apiErr)` is `err.as_api()`. The Go response tests build a `Response`
//! by hand. A Rust `ResponseMeta` cannot be built outside the crate, so these tests make a
//! real call against the test server, which answers with the headers under test.

mod support;

use std::error::Error as StdError;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use support::server::{dead_url, Reply, TestServer};
use therundown::{ApiError, Error, OddsFormat, RateLimitType, ResponseMeta};

const SPORTS: &str = r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}]}"#;

fn failure(status: u16, body: &str) -> Reply {
    Reply::json(status, body)
}

/// Makes one call that gets the given reply and returns the error. Retries are off, so the
/// reply is the only request.
async fn error_for(reply: Reply) -> Error {
    let server = TestServer::always(reply).await;
    let client = support::client(&server.url);
    let err = client
        .events()
        .get("evt-1")
        .send()
        .await
        .expect_err("the call should fail");
    assert_eq!(server.count(), 1, "the server saw the wrong number of requests");
    err
}

#[track_caller]
fn api(err: &Error) -> &ApiError {
    err.as_api()
        .unwrap_or_else(|| panic!("{err:?}, want an API error"))
}

// ---------------------------------------------------------------------------------------
// Go: errors_test.go
// ---------------------------------------------------------------------------------------

// Go: TestStatusMapsToErrValue
#[tokio::test]
async fn a_status_maps_to_one_error_kind() {
    type Check = (&'static str, fn(&Error) -> bool);
    let kinds: [Check; 6] = [
        ("bad_request", Error::is_bad_request),
        ("authentication", Error::is_authentication),
        ("permission_denied", Error::is_permission_denied),
        ("not_found", Error::is_not_found),
        ("rate_limit", Error::is_rate_limit),
        ("server", Error::is_server),
    ];
    // The status, and the index of the one kind that must answer yes (None for no kind).
    let cases: [(u16, Option<usize>); 15] = [
        (400, Some(0)),
        (401, Some(1)),
        (403, Some(2)),
        (404, Some(3)),
        (429, Some(4)),
        (500, Some(5)),
        (502, Some(5)),
        (503, Some(5)),
        (599, Some(5)),
        (402, None),
        (409, None),
        (418, None),
        (422, None),
        (302, None),
        (499, None),
    ];
    for (status, want) in cases {
        let err = error_for(failure(status, "{}")).await;
        let inner = api(&err);
        assert_eq!(inner.status, status);
        assert_eq!(inner.response.status(), status);
        assert_eq!(err.status(), Some(status));
        for (index, (name, check)) in kinds.iter().enumerate() {
            assert_eq!(check(&err), want == Some(index), "status {status}: is_{name}");
        }
        assert!(
            !matches!(err, Error::InvalidArgument(_) | Error::MissingApiKey),
            "status {status}"
        );
        assert!(!err.is_connection() && !err.is_timeout(), "status {status}");
    }
}

// Go: TestStatusMapsToErrValue (errors.Is works through wrapping)
//
// The nearest Rust thing is an error boxed into `Box<dyn Error>`, as `?` does in an application:
// the original error can be found again by a downcast.
#[tokio::test]
async fn an_error_is_found_again_after_boxing() {
    let err = error_for(failure(404, "{}")).await;
    let boxed: Box<dyn StdError + Send + Sync> = Box::new(err);
    let found = boxed.downcast_ref::<Error>().expect("the error is still there");
    assert!(found.is_not_found());
    assert!(found.as_api().is_some());
}

// Go: TestAPIErrorFields (errors.As gives method, path, status and the response)
#[tokio::test]
async fn an_api_error_carries_method_path_status_and_response() {
    let server = TestServer::always(
        failure(404, r#"{"message":"no such event","code":"event_not_found"}"#)
            .header("X-Request-Id", "req-9")
            .header("X-Tier", "pro"),
    )
    .await;
    let client = support::client(&server.url);
    let err = client
        .events()
        .get("evt-1")
        .odds_format(OddsFormat::Decimal)
        .send()
        .await
        .unwrap_err();
    let inner = api(&err);
    assert_eq!(inner.method, "GET");
    assert_eq!(inner.path, "/api/v2/events/evt-1");
    assert!(
        !inner.path.contains('?') && !inner.path.contains("odds_format"),
        "path {:?} holds the query string",
        inner.path
    );
    assert_eq!(inner.code.as_deref(), Some("event_not_found"));
    assert_eq!(inner.message, "no such event");
    assert_eq!(inner.request_id.as_deref(), Some("req-9"));
    assert_eq!(inner.status, 404);
    assert_eq!(inner.response.status(), 404);
    assert_eq!(inner.response.tier(), Some("pro"));
    assert_eq!(inner.response.request_id(), Some("req-9"));
    assert_eq!(inner.response.retries(), 0);
    assert_eq!(err.request_id(), Some("req-9"));
    // The query was sent, and it is not in the path of the error.
    assert_eq!(
        server.seen()[0].query(),
        vec![("odds_format".to_string(), "decimal".to_string())]
    );
}

// Go: TestAPIErrorFields (a POST error carries the POST method and no query string in Path)
#[tokio::test]
async fn a_post_error_carries_the_post_method_and_no_query_string() {
    let server = TestServer::always(failure(400, r#"{"error":"bad legs"}"#)).await;
    let client = support::client(&server.url);
    let body =
        serde_json::from_value(serde_json::json!({"legs": [{"event_id": "e", "market_id": 1}]})).unwrap();
    let err = client
        .odds()
        .parlay_book(body)
        .affiliate_ids([1, 2])
        .send()
        .await
        .unwrap_err();
    let inner = api(&err);
    assert_eq!(inner.method, "POST");
    assert_eq!(inner.path, "/api/v2/odds/parlay-book");
    assert_eq!(inner.message, "bad legs");
    assert!(
        server.seen()[0].raw_query.contains("affiliate_ids"),
        "the query was not sent"
    );
}

// Go: TestAPIErrorFields (an escaped path argument shows in Path as sent)
#[tokio::test]
async fn an_escaped_path_argument_shows_in_the_path_as_sent() {
    let server = TestServer::always(failure(404, "{}")).await;
    let client = support::client(&server.url);
    let err = client.events().get("a/b").send().await.unwrap_err();
    assert_eq!(api(&err).path, "/api/v2/events/a%2Fb");
    assert_eq!(server.seen()[0].path, "/api/v2/events/a%2Fb");
}

// Go: TestAPIErrorMessage
#[tokio::test]
async fn the_message_comes_from_the_body_or_the_status() {
    let cases: [(&str, u16, &str, &str); 10] = [
        (
            "message wins over error",
            400,
            r#"{"message":"from message","error":"from error"}"#,
            "from message",
        ),
        (
            "error is used when message is missing",
            400,
            r#"{"error":"from error"}"#,
            "from error",
        ),
        (
            "error is used when message is empty",
            400,
            r#"{"message":"","error":"from error"}"#,
            "from error",
        ),
        (
            "error is used when message is not a string",
            400,
            r#"{"message":42,"error":"from error"}"#,
            "from error",
        ),
        (
            "the status text when the body has neither",
            404,
            "{}",
            "Not Found",
        ),
        (
            "the status text for an empty body",
            500,
            "",
            "Internal Server Error",
        ),
        (
            "the status text for a body that is not an object",
            400,
            r#"["x"]"#,
            "Bad Request",
        ),
        ("HTTP n for a status with no standard text", 599, "", "HTTP 599"),
        (
            "a redirect says it is not followed",
            302,
            "",
            "the API answered with a redirect, which the client does not follow",
        ),
        ("418 has standard text", 418, "{}", "I'm a teapot"),
    ];
    for (name, status, body, want) in cases {
        let err = error_for(failure(status, body)).await;
        assert_eq!(api(&err).message, want, "{name}");
    }
}

// Go: TestAPIErrorRequestID
#[tokio::test]
async fn the_request_id_comes_from_x_request_id_or_cf_ray() {
    type Case<'a> = (&'a str, Vec<(&'a str, &'a str)>, Option<&'a str>);
    let cases: [Case<'_>; 5] = [
        ("X-Request-Id", vec![("X-Request-Id", "req-1")], Some("req-1")),
        (
            "CF-Ray when there is no X-Request-Id",
            vec![("CF-Ray", "ray-1")],
            Some("ray-1"),
        ),
        (
            "X-Request-Id wins over CF-Ray",
            vec![("CF-Ray", "ray-1"), ("X-Request-Id", "req-1")],
            Some("req-1"),
        ),
        ("neither header", vec![], None),
        (
            "an empty X-Request-Id falls to CF-Ray",
            vec![("X-Request-Id", ""), ("CF-Ray", "ray-2")],
            Some("ray-2"),
        ),
    ];
    for (name, headers, want) in cases {
        let mut reply = failure(500, "{}");
        for (header, value) in headers {
            reply = reply.header(header, value);
        }
        let err = error_for(reply).await;
        assert_eq!(api(&err).request_id.as_deref(), want, "{name}");
        assert_eq!(api(&err).response.request_id(), want, "{name}");
        assert_eq!(err.request_id(), want, "{name}");
    }
}

// Go: TestNonJSONErrorBodyIsKept
#[tokio::test]
async fn a_non_json_error_body_is_kept() {
    let html = "<html><body><h1>502 Bad Gateway</h1></body></html>";
    let err = error_for(Reply::text(502, "text/html", html)).await;
    let inner = api(&err);
    assert_eq!(inner.response.body(), html.as_bytes(), "the HTML was not kept");
    assert_eq!(inner.message, "Bad Gateway");
    assert_eq!(inner.code, None);
    assert_eq!(inner.upgrade_url, None);
}

// Go: TestForbiddenFields (all the 403 fields)
#[tokio::test]
async fn all_the_403_fields_are_read() {
    let body = r#"{"message":"Your plan does not include this","code":"tier_required","feature":"futures","required_tier":"ultra","earliest_available_date":"2026-01-02","history_days_limit":30,"upgrade_url":"/pricing"}"#;
    let err = error_for(failure(403, body)).await;
    let inner = api(&err);
    assert_eq!(inner.feature.as_deref(), Some("futures"));
    assert_eq!(inner.required_tier.as_deref(), Some("ultra"));
    assert_eq!(inner.earliest_available_date.as_deref(), Some("2026-01-02"));
    assert_eq!(inner.history_days_limit, Some(30));
    assert_eq!(
        inner.upgrade_url.as_deref(),
        Some("https://therundown.io/pricing")
    );
    assert_eq!(inner.code.as_deref(), Some("tier_required"));
    assert_eq!(inner.message, "Your plan does not include this");
}

// Go: TestForbiddenFields (an absolute upgrade URL is kept)
#[tokio::test]
async fn an_absolute_upgrade_url_is_kept() {
    let err = error_for(failure(
        403,
        r#"{"upgrade_url":"https://billing.example.com/upgrade?plan=ultra"}"#,
    ))
    .await;
    assert_eq!(
        api(&err).upgrade_url.as_deref(),
        Some("https://billing.example.com/upgrade?plan=ultra")
    );
}

// Go: TestForbiddenFields (an upgrade URL on another status is read too)
#[tokio::test]
async fn an_upgrade_url_on_another_status_is_read_too() {
    let err = error_for(failure(402, r#"{"upgrade_url":"/billing"}"#)).await;
    assert_eq!(
        api(&err).upgrade_url.as_deref(),
        Some("https://therundown.io/billing")
    );
}

// Go: TestForbiddenFields (the 403 fields are not read on other statuses)
#[tokio::test]
async fn the_403_fields_are_not_read_on_other_statuses() {
    let err = error_for(failure(
        404,
        r#"{"feature":"futures","required_tier":"ultra","history_days_limit":30}"#,
    ))
    .await;
    let inner = api(&err);
    assert_eq!(inner.feature, None);
    assert_eq!(inner.required_tier, None);
    assert_eq!(inner.history_days_limit, None);
}

// Go: TestForbiddenFields (history_days_limit as a decimal, a string and a huge number)
//
// Go has no "absent" value, so it reads 0 for the rows that give no number. Rust gives None.
#[tokio::test]
async fn history_days_limit_is_read_as_a_number() {
    let cases: [(&str, Option<i64>); 4] = [
        (r#"{"history_days_limit":30.0}"#, Some(30)),
        (r#"{"history_days_limit":"30"}"#, None),
        (
            r#"{"history_days_limit":9007199254740993}"#,
            Some(9007199254740993),
        ),
        (r#"{"history_days_limit":null}"#, None),
    ];
    for (body, want) in cases {
        let err = error_for(failure(403, body)).await;
        assert_eq!(api(&err).history_days_limit, want, "{body}");
    }
}

// Go: TestRateLimitClassification
#[tokio::test]
async fn a_429_is_classified_by_its_text_period_and_retry_after() {
    use RateLimitType::{Daily, Monthly, Rate, Unknown};
    let cases: [(&str, &str, Option<&str>, RateLimitType); 18] = [
        (
            "daily in the error text",
            r#"{"error":"Daily data point limit reached"}"#,
            None,
            Daily,
        ),
        (
            "daily in the message text",
            r#"{"message":"daily limit"}"#,
            None,
            Daily,
        ),
        (
            "daily is matched in any case",
            r#"{"error":"DAILY LIMIT"}"#,
            None,
            Daily,
        ),
        (
            "monthly in the text",
            r#"{"error":"Monthly data point limit reached"}"#,
            None,
            Monthly,
        ),
        (
            "weekly in the text",
            r#"{"error":"weekly quota used"}"#,
            None,
            Monthly,
        ),
        (
            "period daily",
            r#"{"error":"limit","period":"daily"}"#,
            None,
            Daily,
        ),
        (
            "period monthly",
            r#"{"error":"limit","period":"monthly"}"#,
            None,
            Monthly,
        ),
        (
            "period weekly",
            r#"{"error":"limit","period":"weekly"}"#,
            None,
            Monthly,
        ),
        (
            "period is matched in any case",
            r#"{"period":"Daily"}"#,
            None,
            Daily,
        ),
        (
            "rate limit in the text",
            r#"{"error":"Rate limit exceeded"}"#,
            None,
            Rate,
        ),
        (
            "daily beats a short Retry-After",
            r#"{"error":"daily limit"}"#,
            Some("1"),
            Daily,
        ),
        (
            "daily beats the rate limit words",
            r#"{"error":"daily rate limit"}"#,
            None,
            Daily,
        ),
        (
            "Retry-After of 5 s with no other hint is a rate limit",
            "{}",
            Some("5"),
            Rate,
        ),
        ("Retry-After of 1 s with an empty body", "", Some("1"), Rate),
        ("Retry-After of 0 s is a rate limit", "{}", Some("0"), Rate),
        (
            "Retry-After of 6 s with no hint is unknown",
            "{}",
            Some("6"),
            Unknown,
        ),
        ("nothing at all is unknown", "{}", None, Unknown),
        (
            "an unrelated text is unknown",
            r#"{"error":"slow down"}"#,
            None,
            Unknown,
        ),
    ];
    for (name, body, retry_after, want) in cases {
        let mut reply = failure(429, body);
        if let Some(value) = retry_after {
            reply = reply.header("Retry-After", value);
        }
        let err = error_for(reply).await;
        assert!(err.is_rate_limit(), "{name}");
        assert_eq!(api(&err).limit_type, Some(want), "{name}");
    }
}

// Go: TestRateLimitClassification (RetryAfter, Limit and Used)
#[tokio::test]
async fn a_429_reports_retry_after_limit_and_used() {
    let reply =
        failure(429, r#"{"error":"Rate limit exceeded","limit":10,"used":11}"#).header("Retry-After", "2");
    let err = error_for(reply).await;
    let inner = api(&err);
    assert_eq!(inner.retry_after, Some(Duration::from_secs(2)));
    assert_eq!(inner.limit, Some(10));
    assert_eq!(inner.used, Some(11));
}

// Go: TestRateLimitClassification (a fractional Retry-After)
#[tokio::test]
async fn a_429_with_a_fractional_retry_after() {
    let err = error_for(failure(429, "{}").header("Retry-After", "1.5")).await;
    assert_eq!(api(&err).retry_after, Some(Duration::from_millis(1500)));
}

// Go: TestRateLimitClassification (no Retry-After gives 0 and limit figures stay 0)
//
// Go has no "absent" value, so it reads 0. Rust gives None.
#[tokio::test]
async fn a_429_without_retry_after_or_figures_has_none() {
    let err = error_for(failure(429, r#"{"error":"Rate limit exceeded"}"#)).await;
    let inner = api(&err);
    assert_eq!(inner.retry_after, None);
    assert_eq!(inner.limit, None);
    assert_eq!(inner.used, None);
}

// Go: TestRateLimitClassification (limit figures as decimals)
#[tokio::test]
async fn limit_figures_given_as_decimals_are_truncated() {
    let err = error_for(failure(429, r#"{"limit":1000000.0,"used":2.9}"#)).await;
    let inner = api(&err);
    assert_eq!(inner.limit, Some(1_000_000));
    assert_eq!(inner.used, Some(2));
}

// Go: TestRateLimitClassification (the 429 fields are not set on other statuses)
#[tokio::test]
async fn the_429_fields_are_not_set_on_other_statuses() {
    let err =
        error_for(failure(503, r#"{"limit":5,"used":6,"period":"daily"}"#).header("Retry-After", "2")).await;
    let inner = api(&err);
    assert_eq!(inner.limit_type, None);
    assert_eq!(inner.retry_after, None);
    assert_eq!(inner.limit, None);
    assert_eq!(inner.used, None);
}

// Go: TestAPIErrorString (without a request id)
//
// Go builds the error by hand. Rust cannot, so the text is checked on a real call.
#[tokio::test]
async fn the_error_text_without_a_request_id() {
    let server = TestServer::always(failure(403, r#"{"message":"Upgrade required"}"#)).await;
    let client = support::client(&server.url);
    let err = client
        .request("GET", "/api/v2/sports/4/futures")
        .send::<serde_json::Value>()
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "therundown: HTTP 403 from GET /api/v2/sports/4/futures: Upgrade required"
    );
    assert_eq!(api(&err).to_string(), err.to_string());
}

// Go: TestAPIErrorString (with a request id)
#[tokio::test]
async fn the_error_text_with_a_request_id() {
    let server =
        TestServer::always(failure(500, r#"{"message":"boom"}"#).header("X-Request-Id", "abc-123")).await;
    let client = support::client(&server.url);
    let err = client
        .request("POST", "/api/v2/odds/parlay-book")
        .json(&serde_json::json!({"legs": []}))
        .send::<serde_json::Value>()
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "therundown: HTTP 500 from POST /api/v2/odds/parlay-book: boom (request id abc-123)"
    );
}

// Go: TestAPIErrorString (from a real call)
#[tokio::test]
async fn the_error_text_from_a_real_call() {
    let err = error_for(failure(404, r#"{"message":"no such event"}"#).header("CF-Ray", "8a1b2c-IAD")).await;
    assert_eq!(
        err.to_string(),
        "therundown: HTTP 404 from GET /api/v2/events/evt-1: no such event (request id 8a1b2c-IAD)"
    );
}

// Go: TestAPIErrorIs
//
// Go's `Is` maps a status to an error value. The Rust helpers answer the same questions, so the
// rows are checked on real replies.
#[tokio::test]
async fn the_is_helpers_follow_the_status() {
    let err = error_for(failure(404, "{}")).await;
    assert!(err.is_not_found() && !err.is_server() && !err.is_connection() && !err.is_timeout());
    for status in [500u16, 599] {
        assert!(
            error_for(failure(status, "{}")).await.is_server(),
            "{status} must be a server error"
        );
    }
    for status in [600u16, 499] {
        let err = error_for(failure(status, "{}")).await;
        assert!(!err.is_server(), "{status} must not be a server error");
        assert_eq!(err.status(), Some(status));
    }
}

// Go: TestOtherErrorTypes (ConnectionError)
//
// Go builds the error by hand. Rust cannot, so a refused connection gives a real one.
#[tokio::test]
async fn a_connection_error_has_a_text_and_a_cause() {
    let client = support::client(&dead_url().await);
    let err = client.sports().list().send().await.unwrap_err();
    let Error::Connection(conn) = &err else {
        panic!("{err:?}, want a connection error")
    };
    assert!(!conn.timeout);
    let text = err.to_string();
    assert!(text.starts_with("therundown: could not reach the API"), "{text}");
    assert_eq!(conn.to_string(), text);
    // The cause is kept, and it is the same value through the enum and through the struct.
    assert!(conn.source().is_some(), "a connection error has no cause");
    assert!(err.source().is_some(), "the enum hides the cause");
    assert!(!text.contains(support::TEST_KEY));
}

// Go: TestOtherErrorTypes (UnexpectedResponseError)
#[tokio::test]
async fn an_unexpected_response_error_has_a_text_and_a_cause_when_there_is_one() {
    let server = TestServer::always(Reply::json(200, "{not json")).await;
    let err = support::client(&server.url)
        .sports()
        .list()
        .send()
        .await
        .unwrap_err();
    let Error::UnexpectedResponse(inner) = &err else {
        panic!("{err:?}")
    };
    assert_eq!(inner.to_string(), err.to_string());
    assert!(inner.source().is_some(), "the JSON error is the cause");
    assert!(err.source().is_some());
    assert_eq!(inner.status, 200);

    // An empty body has no cause (Go: Unwrap of an error with no cause is nil).
    let server = TestServer::always(Reply::json(200, "")).await;
    let err = support::client(&server.url)
        .sports()
        .list()
        .send()
        .await
        .unwrap_err();
    let Error::UnexpectedResponse(inner) = &err else {
        panic!("{err:?}")
    };
    assert!(inner.source().is_none());
    assert!(err.source().is_none());
}

// Go: TestOtherErrorTypes (the helpers on errors that are not API errors)
#[tokio::test]
async fn the_helpers_are_false_on_errors_that_are_not_api_errors() {
    let server = TestServer::always(Reply::json(200, "{not json")).await;
    let err = support::client(&server.url)
        .sports()
        .list()
        .send()
        .await
        .unwrap_err();
    assert!(err.as_api().is_none() && err.status().is_none());
    assert!(!err.is_bad_request() && !err.is_authentication() && !err.is_permission_denied());
    assert!(!err.is_not_found() && !err.is_rate_limit() && !err.is_server());
    assert!(!err.is_connection() && !err.is_timeout());
    // The request id of an unexpected response comes from its headers.
    let server = TestServer::always(Reply::json(200, "{not json").header("X-Request-Id", "req-5")).await;
    let err = support::client(&server.url)
        .sports()
        .list()
        .send()
        .await
        .unwrap_err();
    assert_eq!(err.request_id(), Some("req-5"));
}

// ---------------------------------------------------------------------------------------
// Go: response_test.go
// ---------------------------------------------------------------------------------------

/// A server that answers each call with the sports list and with headers chosen by the case
/// number the call sends in the `x-case` header. `reply_for` gets the case number.
async fn cased<F>(reply_for: F) -> TestServer
where
    F: Fn(usize) -> Reply + Send + Sync + 'static,
{
    TestServer::start(move |seen, _| {
        let case: usize = seen
            .header("x-case")
            .expect("an x-case header")
            .parse()
            .expect("a number");
        reply_for(case)
    })
    .await
}

/// Sends case `case` and returns the details of the response.
async fn meta_for_case(server: &TestServer, case: usize) -> ResponseMeta {
    let client = support::client(&server.url);
    let response = client
        .sports()
        .list()
        .header("x-case", case.to_string())
        .send()
        .await
        .unwrap();
    response.meta
}

type NumberGetter = fn(&ResponseMeta) -> Option<i64>;
type TextGetter = for<'a> fn(&'a ResponseMeta) -> Option<&'a str>;

// Go: TestResponseNumberHeaders
#[tokio::test]
async fn number_headers_are_read_as_whole_numbers() {
    let methods: [(&str, &str, NumberGetter); 6] = [
        ("data_points", "X-Datapoints", ResponseMeta::data_points),
        (
            "data_points_used",
            "X-Datapoints-Used",
            ResponseMeta::data_points_used,
        ),
        (
            "data_points_remaining",
            "X-Datapoints-Remaining",
            ResponseMeta::data_points_remaining,
        ),
        (
            "data_points_limit",
            "X-Datapoints-Limit",
            ResponseMeta::data_points_limit,
        ),
        ("rate_limit", "X-Rate-Limit", ResponseMeta::rate_limit),
        (
            "data_delay_seconds",
            "X-Data-Delay-Seconds",
            ResponseMeta::data_delay_seconds,
        ),
    ];
    let values: [(&str, &str, Option<i64>); 13] = [
        ("a number", "1234", Some(1234)),
        ("zero is a real value", "0", Some(0)),
        ("a large number", "8343459254", Some(8343459254)),
        ("spaces around are trimmed", "  42 ", Some(42)),
        ("a negative number", "-5", Some(-5)),
        ("trailing letters", "12abc", None),
        ("leading letters", "abc12", None),
        ("empty", "", None),
        ("blank", "   ", None),
        ("a decimal", "1.5", None),
        ("a plus sign", "+5", None),
        ("an exponent", "1e3", None),
        ("two numbers", "1 2", None),
    ];
    // Case N sends value N in all six headers. The case after the last value sends none.
    let server = cased(move |case| {
        let mut reply = Reply::json(200, SPORTS);
        if let Some((_, value, _)) = values.get(case) {
            for (_, header, _) in methods {
                reply = reply.header(header, *value);
            }
        }
        reply
    })
    .await;
    let absent = meta_for_case(&server, values.len()).await;
    for (name, _, get) in methods {
        assert_eq!(get(&absent), None, "{name}: an absent header must give None");
    }
    for (case, (what, value, want)) in values.iter().enumerate() {
        let meta = meta_for_case(&server, case).await;
        for (name, _, get) in methods {
            assert_eq!(get(&meta), *want, "{name}, {what}: header {value:?}");
        }
    }
}

// Go: TestResponseNumberHeaderTooBigForInt64
//
// Go has a suspected bug here: an out-of-range number returned the clamped maximum next to
// ok == false. The expected answer is "no number", like every other malformed value.
#[tokio::test]
async fn a_number_header_too_big_for_i64_is_not_a_number() {
    let server =
        TestServer::always(Reply::json(200, SPORTS).header("X-Datapoints", "99999999999999999999")).await;
    let response = support::client(&server.url).sports().list().send().await.unwrap();
    assert_eq!(response.meta.data_points(), None);
}

// Go: TestResponseTextHeaders
#[tokio::test]
async fn text_headers_are_trimmed() {
    let methods: [(&str, &str, TextGetter); 3] = [
        ("tier", "X-Tier", ResponseMeta::tier),
        (
            "data_points_period",
            "X-Datapoints-Period",
            ResponseMeta::data_points_period,
        ),
        (
            "data_points_reset",
            "X-Datapoints-Reset",
            ResponseMeta::data_points_reset,
        ),
    ];
    // Case 0: a padded value. Case 1: an empty value. Case 2: no header.
    let server = cased(move |case| {
        let mut reply = Reply::json(200, SPORTS);
        for (_, header, _) in methods {
            match case {
                0 => reply = reply.header(header, "  some value "),
                1 => reply = reply.header(header, ""),
                _ => {}
            }
        }
        reply
    })
    .await;
    let padded = meta_for_case(&server, 0).await;
    let empty = meta_for_case(&server, 1).await;
    let absent = meta_for_case(&server, 2).await;
    for (name, _, get) in methods {
        assert_eq!(get(&absent), None, "{name}: absent header");
        assert_eq!(
            get(&padded),
            Some("some value"),
            "{name}: present header must be trimmed"
        );
        assert_eq!(get(&empty), None, "{name}: empty header");
    }
}

// Go: TestResponseTextHeaders (the reset time is returned as sent)
#[tokio::test]
async fn the_reset_time_is_returned_as_sent() {
    let server =
        TestServer::always(Reply::json(200, SPORTS).header("X-Datapoints-Reset", "2026-12-07T00:00:00Z"))
            .await;
    let response = support::client(&server.url).sports().list().send().await.unwrap();
    assert_eq!(response.meta.data_points_reset(), Some("2026-12-07T00:00:00Z"));
}

// Go: TestResponseRequestIDPreference
#[tokio::test]
async fn the_request_id_prefers_x_request_id() {
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], Option<&'a str>);
    let cases: [Case<'_>; 6] = [
        ("X-Request-Id", &[("X-Request-Id", "a")], Some("a")),
        ("CF-Ray only", &[("CF-Ray", "b")], Some("b")),
        (
            "both: X-Request-Id wins",
            &[("CF-Ray", "b"), ("X-Request-Id", "a")],
            Some("a"),
        ),
        ("neither", &[], None),
        (
            "a blank X-Request-Id falls back",
            &[("X-Request-Id", "  "), ("CF-Ray", "b")],
            Some("b"),
        ),
        ("trimmed", &[("X-Request-Id", " a ")], Some("a")),
    ];
    let server = cased(move |case| {
        let mut reply = Reply::json(200, SPORTS);
        for (name, value) in cases[case].1 {
            reply = reply.header(name, *value);
        }
        reply
    })
    .await;
    for (index, (name, _, want)) in cases.iter().enumerate() {
        let meta = meta_for_case(&server, index).await;
        assert_eq!(meta.request_id(), *want, "{name}");
    }
}

// ---------------------------------------------------------------------------------------
// Go: TestParseRetryAfter and TestResponseRetryAfter, through `ResponseMeta::retry_after`
// ---------------------------------------------------------------------------------------

/// The days since 1970-01-01 as year, month (1 to 12) and day.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

struct Parts {
    weekday: usize,
    year: i64,
    month: usize,
    day: i64,
    time: String,
}

fn parts(at: SystemTime) -> Parts {
    let seconds = at.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let days = seconds.div_euclid(86_400);
    let rest = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    Parts {
        // 1970-01-01 was a Thursday, and 0 is Sunday.
        weekday: (days + 4).rem_euclid(7) as usize,
        year,
        month: month as usize - 1,
        day,
        time: format!("{:02}:{:02}:{:02}", rest / 3600, rest % 3600 / 60, rest % 60),
    }
}

const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// `Sun, 06 Nov 1994 08:49:37 GMT`
fn imf_date(at: SystemTime) -> String {
    let p = parts(at);
    format!(
        "{}, {:02} {} {} {} GMT",
        &DAYS[p.weekday][..3],
        p.day,
        MONTHS[p.month],
        p.year,
        p.time
    )
}

/// `Sunday, 06-Nov-94 08:49:37 GMT`
fn rfc850_date(at: SystemTime) -> String {
    let p = parts(at);
    format!(
        "{}, {:02}-{}-{:02} {} GMT",
        DAYS[p.weekday],
        p.day,
        MONTHS[p.month],
        p.year % 100,
        p.time
    )
}

/// `Sun Nov  6 08:49:37 1994`
fn ansi_c_date(at: SystemTime) -> String {
    let p = parts(at);
    format!(
        "{} {} {:2} {} {}",
        &DAYS[p.weekday][..3],
        MONTHS[p.month],
        p.day,
        p.time,
        p.year
    )
}

#[derive(Clone, Copy, Debug)]
enum Want {
    /// Exactly this wait.
    Exactly(Duration),
    /// A wait between these two bounds in seconds, for a date measured against the real clock.
    Between(u64, u64),
    /// No usable wait.
    Nothing,
}

// Go: TestParseRetryAfter
//
// The Go table tests an internal function with a fixed clock. This version sends each value in
// a real `Retry-After` header and reads `ResponseMeta::retry_after`. A date is measured
// against the real clock, so its rows are checked against a range.
#[tokio::test]
async fn retry_after_is_read_as_seconds_or_as_an_http_date() {
    let now = SystemTime::now();
    let future_90 = now + Duration::from_secs(90);
    let two_minutes = now + Duration::from_secs(120);
    let thirty = now + Duration::from_secs(30);
    let past = now - Duration::from_secs(3600);
    let secs = Duration::from_secs;
    let cases: Vec<(&str, String, Want)> = vec![
        ("whole seconds", "5".into(), Want::Exactly(secs(5))),
        ("zero seconds", "0".into(), Want::Exactly(Duration::ZERO)),
        (
            "fractional seconds",
            "1.5".into(),
            Want::Exactly(Duration::from_millis(1500)),
        ),
        (
            "a small fraction",
            "0.25".into(),
            Want::Exactly(Duration::from_millis(250)),
        ),
        ("surrounding space", "  7 ".into(), Want::Exactly(secs(7))),
        (
            "the largest accepted number",
            "1000000000".into(),
            Want::Exactly(secs(1_000_000_000)),
        ),
        ("a number above the limit", "1000000001".into(), Want::Nothing),
        (
            "an HTTP date in the future",
            imf_date(future_90),
            Want::Between(86, 91),
        ),
        ("an HTTP date now", imf_date(now), Want::Exactly(Duration::ZERO)),
        (
            "an HTTP date in the past",
            imf_date(past),
            Want::Exactly(Duration::ZERO),
        ),
        (
            "an RFC 850 date",
            rfc850_date(two_minutes),
            Want::Between(116, 121),
        ),
        ("an ANSI C date", ansi_c_date(thirty), Want::Between(26, 31)),
        ("garbage", "soon".into(), Want::Nothing),
        ("empty", "".into(), Want::Nothing),
        ("blank", "   ".into(), Want::Nothing),
        ("a negative number", "-5".into(), Want::Nothing),
        ("a negative fraction", "-0.5".into(), Want::Nothing),
        ("an exponent", "1e3".into(), Want::Nothing),
        ("a trailing dot", "5.".into(), Want::Nothing),
        ("a leading dot", ".5".into(), Want::Nothing),
        ("a plus sign", "+5".into(), Want::Nothing),
        ("two numbers", "5 6".into(), Want::Nothing),
        ("an ISO date", "2026-12-06".into(), Want::Nothing),
    ];
    let values: Vec<String> = cases.iter().map(|(_, value, _)| value.clone()).collect();
    let server =
        cased(move |case| Reply::json(200, SPORTS).header("Retry-After", values[case].clone())).await;
    for (index, (name, value, want)) in cases.iter().enumerate() {
        let meta = meta_for_case(&server, index).await;
        let got = meta.retry_after();
        match want {
            Want::Exactly(expected) => assert_eq!(got, Some(*expected), "{name}: Retry-After {value:?}"),
            Want::Between(low, high) => {
                let got = got.unwrap_or_else(|| panic!("{name}: Retry-After {value:?} gave no wait"));
                assert!(
                    got >= secs(*low) && got <= secs(*high),
                    "{name}: Retry-After {value:?} gave {got:?}, want {low} to {high} s"
                );
            }
            Want::Nothing => assert_eq!(got, None, "{name}: Retry-After {value:?}"),
        }
    }
}

// Go: TestResponseRetryAfter
#[tokio::test]
async fn retry_after_on_a_response() {
    let now = SystemTime::now();
    let future = imf_date(now + Duration::from_secs(30));
    let past = imf_date(now - Duration::from_secs(60));
    let server = cased(move |case| match case {
        0 => Reply::json(200, SPORTS).header("Retry-After", "3"),
        1 => Reply::json(200, SPORTS),
        2 => Reply::json(200, SPORTS).header("Retry-After", "nonsense"),
        3 => Reply::json(200, SPORTS).header("Retry-After", future.clone()),
        _ => Reply::json(200, SPORTS).header("Retry-After", past.clone()),
    })
    .await;
    assert_eq!(
        meta_for_case(&server, 0).await.retry_after(),
        Some(Duration::from_secs(3))
    );
    assert_eq!(
        meta_for_case(&server, 1).await.retry_after(),
        None,
        "absent header"
    );
    assert_eq!(
        meta_for_case(&server, 2).await.retry_after(),
        None,
        "garbage header"
    );
    // An HTTP date is measured from the present: about 30 s.
    let wait = meta_for_case(&server, 3)
        .await
        .retry_after()
        .expect("a wait for a date in the future");
    assert!(
        wait >= Duration::from_secs(27) && wait <= Duration::from_secs(31),
        "{wait:?}, want about 30 s"
    );
    // A date in the past is a wait of 0, which is still a value.
    assert_eq!(
        meta_for_case(&server, 4).await.retry_after(),
        Some(Duration::ZERO)
    );
}

// Go: TestResponseRetryAfter (the error of a 429 carries the same value as the response)
#[tokio::test]
async fn retry_after_is_the_same_on_the_error_and_its_response() {
    let err = error_for(failure(429, "{}").header("Retry-After", "2")).await;
    let inner = api(&err);
    assert_eq!(inner.retry_after, Some(Duration::from_secs(2)));
    assert_eq!(inner.response.retry_after(), Some(Duration::from_secs(2)));
}

// Go: TestResponseFromACall
#[tokio::test]
async fn a_response_from_a_call_carries_its_details() {
    let body = r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}],"unknown_field":{"a":1}}"#;
    let server = TestServer::always(
        Reply::json(200, body)
            .header("X-Tier", "ultra")
            .header("X-Datapoints", "12")
            .header("X-Datapoints-Used", "100")
            .header("X-Datapoints-Remaining", "900")
            .header("X-Datapoints-Limit", "1000")
            .header("X-Datapoints-Period", "daily")
            .header("X-Rate-Limit", "20")
            .header("X-Data-Delay-Seconds", "0")
            .header("X-Request-Id", "req-77"),
    )
    .await;
    let response = support::client(&server.url).sports().list().send().await.unwrap();
    let meta = &response.meta;
    assert_eq!(meta.status(), 200);
    assert_eq!(meta.retries(), 0);
    assert_eq!(
        meta.body(),
        body.as_bytes(),
        "the body is not the raw bytes as sent"
    );
    assert_eq!(meta.tier(), Some("ultra"));
    assert_eq!(meta.data_points_period(), Some("daily"));
    assert_eq!(meta.request_id(), Some("req-77"));
    assert_eq!(meta.data_points(), Some(12));
    assert_eq!(meta.data_points_used(), Some(100));
    assert_eq!(meta.data_points_remaining(), Some(900));
    assert_eq!(meta.data_points_limit(), Some(1000));
    assert_eq!(meta.rate_limit(), Some(20));
    assert_eq!(meta.data_delay_seconds(), Some(0));
    assert_eq!(meta.header("x-tier"), Some("ultra"));
    assert_eq!(
        meta.headers().get("X-Tier").and_then(|v| v.to_str().ok()),
        Some("ultra")
    );
    assert_eq!(response.data.sports.len(), 1);
    assert_eq!(response.data.sports[0].sport_name.as_deref(), Some("NBA"));
}

// Go: TestResponseFromACall (the same details on the response of a failed call)
#[tokio::test]
async fn the_usage_headers_are_also_read_on_an_error_response() {
    let reply = failure(429, r#"{"error":"Rate limit exceeded"}"#)
        .header("X-Tier", "pro")
        .header("X-Datapoints-Remaining", "0")
        .header("X-Rate-Limit", "5")
        .header("Retry-After", "1");
    let err = error_for(reply).await;
    let meta = &api(&err).response;
    assert_eq!(meta.status(), 429);
    assert_eq!(meta.tier(), Some("pro"));
    assert_eq!(meta.data_points_remaining(), Some(0));
    assert_eq!(meta.rate_limit(), Some(5));
    assert_eq!(meta.retry_after(), Some(Duration::from_secs(1)));
    assert_eq!(meta.retries(), 0);
}
