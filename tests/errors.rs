//! Errors and response details, each read from a real call to a local server.

mod support;

use std::error::Error as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use support::client;
use support::server::{dead_url, Reply, TestServer};
use therundown::RateLimitType::{Daily, Monthly, Rate, Unknown};
use therundown::{ApiError, Error, OddsFormat, ResponseMeta};

/// The error of one call that gets the given answer.
async fn error(reply: Reply) -> Error {
    let server = TestServer::always(reply).await;
    let call = client(&server.url)
        .events()
        .get("a/b")
        .odds_format(OddsFormat::Decimal);
    call.send().await.expect_err("the call fails")
}

async fn api_error(reply: Reply) -> ApiError {
    match error(reply).await {
        Error::Api(api) => *api,
        err => panic!("want an API error, got {err:?}"),
    }
}

/// The response details of one call that works.
async fn details(reply: Reply) -> ResponseMeta {
    let server = TestServer::always(reply).await;
    client(&server.url).sports().list().send().await.unwrap().meta
}

#[tokio::test]
async fn a_status_is_at_most_one_kind_of_error() {
    type Kind = (fn(&Error) -> bool, &'static [u16]);
    let kinds: [Kind; 8] = [
        (Error::is_bad_request, &[400]),
        (Error::is_authentication, &[401]),
        (Error::is_permission_denied, &[403]),
        (Error::is_not_found, &[404]),
        (Error::is_rate_limit, &[429]),
        (Error::is_server, &[500, 599]),
        (Error::is_connection, &[]),
        (Error::is_timeout, &[]),
    ];
    for status in [400, 401, 402, 403, 404, 429, 499, 500, 599, 600] {
        let err = error(Reply::status(status)).await;
        assert_eq!(err.status(), Some(status));
        for (is_kind, statuses) in kinds {
            assert_eq!(
                is_kind(&err),
                statuses.contains(&status),
                "{status}: {statuses:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_api_error_says_what_was_asked_and_what_came_back() {
    let reply = Reply::json(404, r#"{"message":"no such event","code":"event_not_found"}"#);
    let text = "therundown: HTTP 404 from GET /api/v2/events/a%2Fb: no such event";
    assert_eq!(error(reply.clone()).await.to_string(), text);

    let err = error(reply.header("X-Request-Id", "req-9")).await;
    assert_eq!(err.to_string(), format!("{text} (request id req-9)"));
    assert_eq!(err.request_id(), Some("req-9"));
    let api = err.as_api().unwrap();
    assert_eq!(
        (api.method.as_str(), api.path.as_str()),
        ("GET", "/api/v2/events/a%2Fb")
    );
    assert_eq!((api.status, api.response.status()), (404, 404));
    assert_eq!(api.code.as_deref(), Some("event_not_found"));
    assert_eq!(api.upgrade_url, None);
}

#[tokio::test]
async fn the_message_comes_from_the_body_or_the_status() {
    for (status, body, message) in [
        (400, r#"{"message":"one","error":"two"}"#, "one"),
        (400, r#"{"message":"","error":"two"}"#, "two"),
        (400, r#"{"message":42,"error":"two"}"#, "two"),
        (404, "{}", "Not Found"),
        (400, r#"["x"]"#, "Bad Request"),
        (502, "<html>bad gateway</html>", "Bad Gateway"),
        (599, "", "HTTP 599"),
    ] {
        let api = api_error(Reply::json(status, body)).await;
        assert_eq!(api.message, message, "{body}");
        assert_eq!(api.response.body(), body.as_bytes());
    }
}

#[tokio::test]
async fn a_403_says_what_the_plan_lacks() {
    let body = r#"{"feature":"futures","required_tier":"ultra","earliest_available_date":"2026-01-02","history_days_limit":30.0,"upgrade_url":"/pricing"}"#;
    for (status, read) in [(403, true), (402, false)] {
        let api = api_error(Reply::json(status, body)).await;
        assert_eq!(api.feature.as_deref(), read.then_some("futures"));
        assert_eq!(api.required_tier.as_deref(), read.then_some("ultra"));
        assert_eq!(
            api.earliest_available_date.as_deref(),
            read.then_some("2026-01-02")
        );
        assert_eq!(api.history_days_limit, read.then_some(30));
        assert_eq!(api.upgrade_url.as_deref(), Some("https://therundown.io/pricing"));
    }
    let body = r#"{"upgrade_url":"https://example.com/plans","history_days_limit":"30"}"#;
    let api = api_error(Reply::json(403, body)).await;
    assert_eq!(api.upgrade_url.as_deref(), Some("https://example.com/plans"));
    assert_eq!(api.history_days_limit, None);
}

#[tokio::test]
async fn a_429_is_sorted_by_its_text_its_period_and_its_retry_after() {
    for (body, retry_after, kind) in [
        (r#"{"error":"DAILY rate limit"}"#, "1", Daily),
        (r#"{"message":"daily limit"}"#, "", Daily),
        (r#"{"error":"Monthly limit"}"#, "", Monthly),
        (r#"{"error":"weekly limit"}"#, "", Monthly),
        (r#"{"period":"Daily"}"#, "", Daily),
        (r#"{"period":"monthly"}"#, "", Monthly),
        (r#"{"period":"weekly"}"#, "", Monthly),
        (r#"{"error":"Rate limit exceeded"}"#, "", Rate),
        ("{}", "5", Rate),
        ("{}", "6", Unknown),
        ("", "", Unknown),
    ] {
        let api = api_error(Reply::json(429, body).header("Retry-After", retry_after)).await;
        assert_eq!(api.limit_type, Some(kind), "{body} {retry_after}");
    }
}

#[tokio::test]
async fn a_429_reports_its_figures_and_its_wait() {
    let two = Duration::from_secs(2);
    for (status, read) in [(429, true), (503, false)] {
        let reply = Reply::json(status, r#"{"limit":9007199254740993,"used":2.9}"#);
        let api = api_error(reply.header("Retry-After", "2")).await;
        assert_eq!(api.limit, read.then_some(9_007_199_254_740_993));
        assert_eq!(api.used, read.then_some(2));
        assert_eq!(api.retry_after, read.then_some(two));
        assert_eq!(api.limit_type.is_some(), read);
        assert_eq!(api.response.retry_after(), Some(two));
    }
    // A date is measured from now. This one is 4133980799 seconds after 1970.
    let date = "Fri, 31 Dec 2100 23:59:59 GMT";
    let wait = api_error(Reply::status(429).header("Retry-After", date)).await;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let left = Duration::from_secs(4_133_980_799) - now;
    assert!(wait.retry_after.unwrap().abs_diff(left) < Duration::from_secs(10));
}

#[tokio::test]
async fn a_refused_connection_keeps_its_cause() {
    let (url, _port) = dead_url();
    let client = client(&url);
    let err = client.sports().list().send().await.unwrap_err();
    assert!(err.is_connection() && !err.is_timeout(), "{err:?}");
    let text = err.to_string();
    let reason = text.strip_prefix("therundown: could not reach the API: ");
    assert!(reason.unwrap().contains("refused"), "{text}");
    assert!(err.source().is_some());
    assert_eq!((err.status(), err.request_id()), (None, None));
}

#[tokio::test]
async fn a_200_that_cannot_be_read_is_an_unexpected_response() {
    for (body, problem, has_cause) in [
        (" \n", "an empty body", false),
        ("{not json", "a body that is not JSON", true),
        (r#"{"event_id":"#, "a body that is not JSON", true),
        (
            r#""text""#,
            "a body this version of the crate cannot read: invalid type: ",
            true,
        ),
    ] {
        let err = error(Reply::json(200, body).header("CF-Ray", "ray-1")).await;
        let text = err.to_string();
        assert!(
            text.starts_with(&format!("therundown: the API answered with {problem}")),
            "{text}"
        );
        assert_eq!(err.source().is_some(), has_cause, "{body}");
        assert_eq!((err.status(), err.request_id()), (None, Some("ray-1")));
        let Error::UnexpectedResponse(unexpected) = err else {
            panic!("{err:?}")
        };
        assert_eq!(
            (unexpected.status, unexpected.response.body()),
            (200, body.as_bytes())
        );
    }
}

#[tokio::test]
async fn a_null_answer_is_an_empty_result() {
    let server = TestServer::always(Reply::json(200, " null\n")).await;
    let response = client(&server.url).sports().list().send().await.unwrap();
    assert!(response.into_data().sports.is_empty());
}

#[tokio::test]
async fn the_response_details_come_from_the_headers() {
    let meta = details(
        Reply::json(200, "{}")
            .header("X-Datapoints", "0")
            .header("X-Datapoints-Used", "8343459254")
            .header("X-Datapoints-Remaining", "-5")
            .header("X-Datapoints-Limit", "1000")
            .header("X-Rate-Limit", " 20 ")
            .header("X-Data-Delay-Seconds", "300")
            .header("X-Datapoints-Period", "daily")
            .header("X-Datapoints-Reset", "2026-12-07T00:00:00Z")
            .header("X-Tier", " ultra ")
            .header("X-Request-Id", "req-77")
            .header("CF-Ray", "ray-77"),
    )
    .await;
    assert_eq!(meta.data_points(), Some(0));
    assert_eq!(meta.data_points_used(), Some(8_343_459_254));
    assert_eq!(meta.data_points_remaining(), Some(-5));
    assert_eq!(meta.data_points_limit(), Some(1000));
    assert_eq!(meta.rate_limit(), Some(20));
    assert_eq!(meta.data_delay_seconds(), Some(300));
    assert_eq!(meta.data_points_period(), Some("daily"));
    assert_eq!(meta.data_points_reset(), Some("2026-12-07T00:00:00Z"));
    assert_eq!(meta.tier(), Some("ultra"));
    assert_eq!(meta.request_id(), Some("req-77"));
}

#[tokio::test]
async fn a_header_that_is_missing_blank_or_not_a_whole_number_is_not_read() {
    let meta = details(Reply::json(200, "{}").header("X-Tier", "  ")).await;
    assert_eq!(
        (meta.tier(), meta.request_id(), meta.data_points()),
        (None, None, None)
    );
    for value in ["12abc", "1.5", "+5", "-", "1 2", "99999999999999999999"] {
        let meta = details(Reply::json(200, "{}").header("X-Datapoints", value)).await;
        assert_eq!(meta.data_points(), None, "{value}");
    }
}
