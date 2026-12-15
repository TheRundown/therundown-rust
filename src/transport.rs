//! Sending one API call: the URL and headers, the timeout, the retries and the decoding.

use std::error::Error as StdError;
use std::time::Duration;

use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, CONTENT_TYPE, USER_AGENT};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::client::{Config, RetryPolicy, MAX_RETRIES_LIMIT};
use crate::error::{
    redact, ApiError, ConnectionError, Error, RateLimitType, Result, UnexpectedResponseError,
};
use crate::query::{escape, Query};
use crate::response::{Response, ResponseMeta};

pub(crate) const USER_AGENT_VALUE: &str = concat!("therundown-rust/", env!("CARGO_PKG_VERSION"));
pub(crate) const KEY_HEADER: &str = "x-therundown-key";

/// One API call, ready to send.
#[derive(Debug, Clone)]
pub(crate) struct Operation {
    pub(crate) method: &'static str,
    /// The path with its arguments filled in.
    pub(crate) path: String,
    pub(crate) query: Query,
    /// The request body, already encoded as JSON.
    pub(crate) body: Option<Vec<u8>>,
    /// True when the call works without an API key.
    pub(crate) keyless: bool,
}

/// The settings of one call that differ from the client's.
#[derive(Debug, Clone, Default)]
pub(crate) struct CallOptions {
    pub(crate) timeout: Option<Duration>,
    pub(crate) max_retries: Option<u32>,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) query: Vec<(String, String)>,
}

/// Encodes a request body as JSON.
pub(crate) fn encode_body<T: Serialize>(body: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(body)
        .map_err(|err| Error::invalid(format!("the request body cannot be encoded: {err}")))
}

/// Escapes a text path argument so it stays one path segment.
pub(crate) fn path_segment(value: &str) -> String {
    escape(value)
}

/// Fails when a required text argument is empty.
pub(crate) fn require_text(name: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::invalid(format!("{name} must not be empty")));
    }
    Ok(())
}

/// Fails when a text path argument is empty or cannot stay one path segment. `.` and `..`
/// cannot be escaped: a URL treats them as "here" and "up one level" even when they are
/// percent-encoded, so they would change the route.
pub(crate) fn require_segment(name: &str, value: &str) -> Result<()> {
    require_text(name, value)?;
    if matches!(value, "." | "..") {
        return Err(Error::invalid(format!("{name} must not be \".\" or \"..\"")));
    }
    Ok(())
}

/// Fails when a required list argument is empty.
pub(crate) fn require_items<T>(name: &str, values: &[T]) -> Result<()> {
    if values.is_empty() {
        return Err(Error::invalid(format!("{name} must not be empty")));
    }
    Ok(())
}

/// Checks a header given as text and turns it into the types of the `http` crate.
pub(crate) fn parse_header(name: &str, value: &str) -> Result<(HeaderName, HeaderValue)> {
    if name.trim().is_empty() {
        return Err(Error::invalid("a header name must not be empty"));
    }
    let header = HeaderName::from_bytes(name.trim().as_bytes())
        .map_err(|_| Error::invalid(format!("{name:?} is not a valid header name")))?;
    let value = HeaderValue::from_str(value).map_err(|_| {
        Error::invalid(format!(
            "the value of the {name} header holds characters a header cannot carry"
        ))
    })?;
    Ok((header, value))
}

/// Sends an operation and returns the response details of a 2xx answer.
pub(crate) async fn send(
    config: &Config,
    http: &reqwest::Client,
    op: &Operation,
    options: &CallOptions,
) -> Result<ResponseMeta> {
    let timeout = options.timeout.unwrap_or(config.timeout);
    if timeout.is_zero() {
        return Err(Error::invalid("the timeout must be positive"));
    }
    let max_retries = options.max_retries.unwrap_or(config.max_retries);
    if max_retries > MAX_RETRIES_LIMIT {
        return Err(Error::invalid(format!(
            "max retries must be from 0 to {MAX_RETRIES_LIMIT}"
        )));
    }
    let key = config.api_key.as_deref();
    if !op.keyless && key.is_none() {
        return Err(Error::MissingApiKey);
    }

    let mut query = op.query.clone();
    for (name, _) in &options.query {
        if name.is_empty() {
            return Err(Error::invalid("a query parameter name must not be empty"));
        }
    }
    // The client's own parameters go after the method's, the call's after those, the key last.
    query.extend(&config.query);
    query.extend(&options.query);
    if let (Some(key), true) = (key, config.query_auth) {
        query.add("key", key);
    }
    let mut target = format!("{}{}", config.base_url, op.path);
    let encoded = query.encode();
    if !encoded.is_empty() {
        target.push('?');
        target.push_str(&encoded);
    }
    let url = reqwest::Url::parse(&target).map_err(|err| {
        Error::invalid(format!(
            "the request cannot be built: {}",
            redact(&err.to_string(), key)
        ))
    })?;
    let method = reqwest::Method::from_bytes(op.method.as_bytes())
        .map_err(|_| Error::invalid(format!("{:?} is not an HTTP method", op.method)))?;
    let headers = request_headers(config, options, op.body.is_some())?;
    let body = op.body.clone().map(Bytes::from);

    let mut attempt: u32 = 1;
    loop {
        let err = match attempt_once(
            config,
            http,
            &method,
            &url,
            &headers,
            body.as_ref(),
            timeout,
            op,
            attempt - 1,
        )
        .await
        {
            Ok(meta) => return Ok(meta),
            Err(err) => err,
        };
        if attempt > max_retries {
            return Err(err);
        }
        let Some(delay) = retry_delay(&err, attempt, &config.retry, fastrand::f64()) else {
            return Err(err);
        };
        tokio::time::sleep(delay).await;
        attempt += 1;
    }
}

/// Whether a body is the JSON value `null`, which the API sends for an empty result.
pub(crate) fn is_null(body: &[u8]) -> bool {
    body.trim_ascii() == b"null"
}

/// Decodes the body of a 2xx response.
pub(crate) fn decode<T: DeserializeOwned>(meta: ResponseMeta, key: Option<&str>) -> Result<Response<T>> {
    if meta.body.iter().all(u8::is_ascii_whitespace) {
        return Err(unexpected(
            meta,
            "therundown: the API answered with an empty body".to_string(),
            None,
        ));
    }
    match serde_json::from_slice::<T>(&meta.body) {
        Ok(data) => Ok(Response { data, meta }),
        Err(err) => {
            use serde_json::error::Category;
            let message = match err.classify() {
                Category::Syntax | Category::Eof => "therundown: the API answered with a body that is not JSON".to_string(),
                // The text of a decoding error can quote the body, and the body can echo the URL.
                _ => redact(&format!("therundown: the API answered with a body this version of the crate cannot read: {err}"), key),
            };
            let text = err.to_string();
            let source = (redact(&text, key) == text).then_some(err);
            Err(unexpected(meta, message, source))
        }
    }
}

fn unexpected(meta: ResponseMeta, message: String, source: Option<serde_json::Error>) -> Error {
    Error::UnexpectedResponse(Box::new(UnexpectedResponseError {
        status: meta.status,
        response: meta,
        message,
        source,
    }))
}

/// The request headers. The client's own headers come last, so a setting can never replace the
/// key or the content type.
fn request_headers(config: &Config, options: &CallOptions, has_body: bool) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(USER_AGENT, HeaderValue::from_static(USER_AGENT_VALUE));
    for (name, value) in &config.headers {
        headers.insert(name.clone(), value.clone());
    }
    for (name, value) in &options.headers {
        let (name, value) = parse_header(name, value)?;
        headers.insert(name, value);
    }
    headers.remove(KEY_HEADER);
    if let (Some(key), false) = (config.api_key.as_deref(), config.query_auth) {
        headers.insert(HeaderName::from_static(KEY_HEADER), key_header(key)?);
    }
    if has_body {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    Ok(headers)
}

/// The key as a header value that debug output hides.
pub(crate) fn key_header(key: &str) -> Result<HeaderValue> {
    // The key was checked when the client was built, so it is a valid header value.
    let mut value =
        HeaderValue::from_str(key).map_err(|_| Error::invalid("the API key cannot be sent in a header"))?;
    value.set_sensitive(true);
    Ok(value)
}

/// Sends the request once. A response with an error status becomes an [`ApiError`].
#[allow(clippy::too_many_arguments)]
async fn attempt_once(
    config: &Config,
    http: &reqwest::Client,
    method: &reqwest::Method,
    url: &reqwest::Url,
    headers: &HeaderMap,
    body: Option<&Bytes>,
    timeout: Duration,
    op: &Operation,
    retries: u32,
) -> Result<ResponseMeta> {
    let key = config.api_key.as_deref();
    let mut request = http
        .request(method.clone(), url.clone())
        .headers(headers.clone())
        .timeout(timeout);
    if let Some(body) = body {
        request = request.body(body.clone());
    }
    let response = request
        .send()
        .await
        .map_err(|err| connection_error(err, timeout, key))?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = response
        .bytes()
        .await
        .map_err(|err| connection_error(err, timeout, key))?;
    let mut meta = ResponseMeta {
        status,
        headers,
        body,
        retries,
    };
    if (200..300).contains(&status) {
        redact_headers(&mut meta.headers, key);
        return Ok(meta);
    }
    Err(api_error(meta, op.method, &op.path, key).into())
}

/// The error for an answer that is not a success. An error page from a proxy can echo the
/// request URL, so the key is removed from the headers, the body and the message.
pub(crate) fn api_error(mut meta: ResponseMeta, method: &str, path: &str, key: Option<&str>) -> ApiError {
    redact_headers(&mut meta.headers, key);
    if key.is_some() {
        let text = String::from_utf8_lossy(&meta.body);
        let safe = redact(&text, key);
        if safe != text {
            meta.body = Bytes::from(safe);
        }
    }
    let mut err = ApiError::from_response(meta, method, path);
    err.message = redact(&err.message, key);
    err
}

/// Removes the key from the headers. With the key in the URL, one such as Location could repeat it.
fn redact_headers(headers: &mut HeaderMap, key: Option<&str>) {
    let Some(key) = key else { return };
    for value in headers.values_mut() {
        // Bytes, because `to_str` and `from_str` refuse a value with any non-ASCII character.
        let text = String::from_utf8_lossy(value.as_bytes());
        let safe = redact(&text, Some(key));
        if safe != text {
            *value = HeaderValue::from_bytes(safe.as_bytes())
                .unwrap_or_else(|_| HeaderValue::from_static("[redacted]"));
        }
    }
}

/// Builds the error for an attempt that got no response.
fn connection_error(err: reqwest::Error, timeout: Duration, key: Option<&str>) -> Error {
    // The text of a reqwest error ends with the request URL, which can hold the key.
    let err = err.without_url();
    let timed_out = err.is_timeout();
    let mut causes: Vec<String> = Vec::new();
    let mut source: Option<&(dyn StdError + 'static)> = err.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if !text.is_empty() && !causes.iter().any(|seen| seen.contains(&text)) {
            causes.push(text);
        }
        source = cause.source();
    }
    let detail = if causes.is_empty() {
        err.to_string()
    } else {
        causes.join(": ")
    };
    let message = if timed_out {
        format!("therundown: the request timed out after {}", human(timeout))
    } else {
        redact(&format!("therundown: could not reach the API: {detail}"), key)
    };
    // The cause is kept for `source()` unless its text holds the key.
    let chain = format!("{err} {detail}");
    let source: Option<Box<dyn StdError + Send + Sync>> =
        (redact(&chain, key) == chain).then(|| Box::new(err) as _);
    Error::Connection(ConnectionError {
        timeout: timed_out,
        message,
        source,
    })
}

/// A duration as short text: `30s`, `1.5s`, `250ms`.
pub(crate) fn human(d: Duration) -> String {
    if d.subsec_millis() == 0 {
        format!("{}s", d.as_secs())
    } else if d < Duration::from_secs(1) {
        format!("{}ms", d.as_millis())
    } else {
        format!("{}s", d.as_secs_f64())
    }
}

/// The wait before the next attempt, or `None` when the error must not be retried.
///
/// Retried: connection errors and timeouts; 408, 500, 502, 503 and 504; and a 429 unless it
/// reports a daily or monthly data point limit or asks for a wait longer than the longest
/// accepted `Retry-After`. A `Retry-After` header sets the wait. Otherwise the wait doubles
/// from the initial delay up to the maximum, with jitter. `attempt` is the number of the
/// attempt that just failed, from 1, and `random` is a value in [0, 1).
pub(crate) fn retry_delay(err: &Error, attempt: u32, policy: &RetryPolicy, random: f64) -> Option<Duration> {
    let api = match err {
        Error::Connection(_) => {
            return Some(backoff(attempt, policy.initial_delay, policy.max_delay, random))
        }
        Error::Api(api) => api,
        _ => return None,
    };
    if api.status == 429 {
        if matches!(
            api.limit_type,
            Some(RateLimitType::Daily | RateLimitType::Monthly)
        ) {
            return None;
        }
    } else if !matches!(api.status, 408 | 500 | 502 | 503 | 504) {
        return None;
    }
    if let Some(wait) = api.response.retry_after() {
        if wait > policy.max_retry_after {
            return None;
        }
        // A little jitter so many clients told to wait one second do not all return together.
        return Some(wait + Duration::from_secs_f64(random * 0.25));
    }
    Some(backoff(attempt, policy.initial_delay, policy.max_delay, random))
}

/// A delay that doubles from `initial` with each attempt, up to `max`, spread by a quarter up
/// and down. `attempt` counts from 1 and `random` is a value in [0, 1).
pub(crate) fn backoff(attempt: u32, initial: Duration, max: Duration, random: f64) -> Duration {
    let shift = attempt.saturating_sub(1).min(32);
    let base = initial
        .saturating_mul(1u32.checked_shl(shift).unwrap_or(u32::MAX))
        .min(max);
    base.mul_f64(0.75 + random * 0.5)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> RetryPolicy {
        RetryPolicy {
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(8),
            max_retry_after: Duration::from_secs(60),
        }
    }

    fn api_error(status: u16, headers: &[(&str, &str)], body: &str) -> Error {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.insert(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        let meta = ResponseMeta {
            status,
            headers: map,
            body: Bytes::from(body.to_string()),
            retries: 0,
        };
        ApiError::from_response(meta, "GET", "/api/v2/sports").into()
    }

    fn connection(timeout: bool) -> Error {
        Error::Connection(ConnectionError {
            timeout,
            message: "therundown: could not reach the API".into(),
            source: None,
        })
    }

    #[test]
    fn backoff_doubles_up_to_the_maximum() {
        let (initial, max) = (Duration::from_millis(500), Duration::from_secs(8));
        let at = |attempt| backoff(attempt, initial, max, 0.5);
        assert_eq!(at(1), Duration::from_millis(500));
        assert_eq!(at(2), Duration::from_secs(1));
        assert_eq!(at(3), Duration::from_secs(2));
        assert_eq!(at(4), Duration::from_secs(4));
        assert_eq!(at(5), Duration::from_secs(8));
        assert_eq!(at(6), Duration::from_secs(8));
        assert_eq!(at(40), Duration::from_secs(8));
        assert_eq!(at(u32::MAX), Duration::from_secs(8));
        // Jitter spreads the wait from 75% to 125%.
        assert_eq!(backoff(1, initial, max, 0.0), Duration::from_millis(375));
        assert!(backoff(1, initial, max, 0.999_999) < Duration::from_millis(625));
        assert!(backoff(1, initial, max, 0.999_999) > Duration::from_millis(624));
        assert_eq!(backoff(9, initial, max, 0.0), Duration::from_secs(6));
    }

    #[test]
    fn retried_and_not_retried() {
        let p = policy();
        for status in [408, 500, 502, 503, 504] {
            assert_eq!(
                retry_delay(&api_error(status, &[], ""), 1, &p, 0.5),
                Some(Duration::from_millis(500)),
                "{status}"
            );
        }
        for status in [400, 401, 403, 404, 409, 422, 501, 505] {
            assert_eq!(
                retry_delay(&api_error(status, &[], ""), 1, &p, 0.5),
                None,
                "{status}"
            );
        }
        assert_eq!(
            retry_delay(&connection(false), 2, &p, 0.5),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            retry_delay(&connection(true), 1, &p, 0.5),
            Some(Duration::from_millis(500))
        );
        assert_eq!(retry_delay(&Error::MissingApiKey, 1, &p, 0.5), None);
        assert_eq!(retry_delay(&Error::invalid("x"), 1, &p, 0.5), None);
    }

    #[test]
    fn rate_limits() {
        let p = policy();
        // The per-second limit is retried, after the wait the API asks for plus a little jitter.
        let rate = api_error(429, &[("retry-after", "1")], r#"{"error":"rate limit exceeded"}"#);
        assert_eq!(rate.as_api().unwrap().limit_type, Some(RateLimitType::Rate));
        assert_eq!(retry_delay(&rate, 1, &p, 0.0), Some(Duration::from_secs(1)));
        assert_eq!(retry_delay(&rate, 1, &p, 0.5), Some(Duration::from_millis(1125)));
        // Without Retry-After, plain backoff.
        assert_eq!(
            retry_delay(&api_error(429, &[], "{}"), 2, &p, 0.5),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            retry_delay(
                &api_error(429, &[], r#"{"error":"rate limit exceeded"}"#),
                1,
                &p,
                0.5
            ),
            Some(Duration::from_millis(500))
        );
        // A daily or monthly data point limit is not retried, whatever Retry-After says.
        let daily = api_error(
            429,
            &[("retry-after", "1")],
            r#"{"error":"daily data point limit reached","limit":1000,"used":1000}"#,
        );
        assert_eq!(daily.as_api().unwrap().limit_type, Some(RateLimitType::Daily));
        assert_eq!(
            (daily.as_api().unwrap().limit, daily.as_api().unwrap().used),
            (Some(1000), Some(1000))
        );
        assert_eq!(retry_delay(&daily, 1, &p, 0.5), None);
        for body in [
            r#"{"message":"Monthly limit"}"#,
            r#"{"error":"weekly cap"}"#,
            r#"{"period":"monthly"}"#,
            r#"{"period":"weekly"}"#,
        ] {
            let monthly = api_error(429, &[], body);
            assert_eq!(
                monthly.as_api().unwrap().limit_type,
                Some(RateLimitType::Monthly),
                "{body}"
            );
            assert_eq!(retry_delay(&monthly, 1, &p, 0.5), None, "{body}");
        }
        assert_eq!(
            api_error(429, &[], r#"{"period":"daily"}"#)
                .as_api()
                .unwrap()
                .limit_type,
            Some(RateLimitType::Daily)
        );
        // A wait longer than the longest accepted Retry-After is returned at once.
        assert_eq!(
            retry_delay(&api_error(429, &[("retry-after", "61")], "{}"), 1, &p, 0.5),
            None
        );
        assert_eq!(
            retry_delay(&api_error(429, &[("retry-after", "60")], "{}"), 1, &p, 0.0),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            retry_delay(&api_error(503, &[("retry-after", "3")], ""), 1, &p, 0.0),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            retry_delay(&api_error(503, &[("retry-after", "3600")], ""), 1, &p, 0.0),
            None
        );
        // A 429 that names no limit: a short Retry-After means the per-second limit.
        assert_eq!(
            api_error(429, &[("retry-after", "5")], "{}")
                .as_api()
                .unwrap()
                .limit_type,
            Some(RateLimitType::Rate)
        );
        assert_eq!(
            api_error(429, &[("retry-after", "6")], "{}")
                .as_api()
                .unwrap()
                .limit_type,
            Some(RateLimitType::Unknown)
        );
        assert_eq!(
            api_error(429, &[], "not json").as_api().unwrap().limit_type,
            Some(RateLimitType::Unknown)
        );
    }

    #[test]
    fn api_error_fields() {
        let err = api_error(
            403,
            &[("x-request-id", "req-1"), ("cf-ray", "ray-1")],
            r#"{"message":"History window exceeded","code":"history_window","upgrade_url":"/pricing","feature":"history","required_tier":"pro","earliest_available_date":"2026-11-06","history_days_limit":30}"#,
        );
        let api = err.as_api().unwrap();
        assert_eq!(api.status, 403);
        assert_eq!(api.message, "History window exceeded");
        assert_eq!(api.code.as_deref(), Some("history_window"));
        assert_eq!(api.request_id.as_deref(), Some("req-1"));
        assert_eq!(api.upgrade_url.as_deref(), Some("https://therundown.io/pricing"));
        assert_eq!(api.feature.as_deref(), Some("history"));
        assert_eq!(api.required_tier.as_deref(), Some("pro"));
        assert_eq!(api.earliest_available_date.as_deref(), Some("2026-11-06"));
        assert_eq!(api.history_days_limit, Some(30));
        assert_eq!(api.limit_type, None);
        assert_eq!(
            err.to_string(),
            "therundown: HTTP 403 from GET /api/v2/sports: History window exceeded (request id req-1)"
        );
        assert!(err.is_permission_denied() && !err.is_not_found());
        assert_eq!(err.request_id(), Some("req-1"));

        // The request id falls back to CF-Ray, and the message to the error field or the status text.
        let err = api_error(404, &[("cf-ray", "ray-2")], r#"{"error":"no such event"}"#);
        assert_eq!(
            err.to_string(),
            "therundown: HTTP 404 from GET /api/v2/sports: no such event (request id ray-2)"
        );
        assert!(err.is_not_found());
        let err = api_error(502, &[], "<html>bad gateway</html>");
        assert_eq!(
            err.to_string(),
            "therundown: HTTP 502 from GET /api/v2/sports: Bad Gateway"
        );
        assert!(err.is_server());
        assert_eq!(
            api_error(302, &[], "").as_api().unwrap().message,
            "the API answered with a redirect, which the client does not follow"
        );
        assert_eq!(api_error(599, &[], "").as_api().unwrap().message, "HTTP 599");
        assert_eq!(
            api_error(400, &[], r#"{"upgrade_url":"https://example.com/x"}"#)
                .as_api()
                .unwrap()
                .upgrade_url
                .as_deref(),
            Some("https://example.com/x")
        );
        assert!(api_error(400, &[], "").is_bad_request());
        assert!(api_error(401, &[], "").is_authentication());
        assert!(api_error(429, &[], "").is_rate_limit());
    }

    #[test]
    fn durations_as_text() {
        assert_eq!(human(Duration::from_secs(30)), "30s");
        assert_eq!(human(Duration::from_millis(250)), "250ms");
        assert_eq!(human(Duration::from_millis(1500)), "1.5s");
    }

    #[test]
    fn required_arguments() {
        assert!(require_text("event_id", "abc").is_ok());
        assert_eq!(
            require_text("event_id", "  ").unwrap_err().to_string(),
            "therundown: invalid argument: event_id must not be empty"
        );
        assert!(require_items("sport_ids", &[1]).is_ok());
        assert!(require_items::<i64>("sport_ids", &[]).is_err());
        assert_eq!(path_segment("a b/c"), "a%20b%2Fc");
    }
}
