//! The errors of the crate.

use std::fmt;
use std::time::Duration;

use crate::response::ResponseMeta;

/// The result type of every call in this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

const SITE_URL: &str = "https://therundown.io";

/// Everything that can go wrong in a call or on a stream.
///
/// The helper methods answer the common questions without a `match`:
///
/// ```no_run
/// # async fn run(client: therundown::Client) {
/// match client.events().get("an-event-id").send().await {
///     Ok(event) => println!("{:?}", event.data),
///     Err(err) if err.is_not_found() => println!("no such event"),
///     Err(err) if err.is_rate_limit() => println!("slow down: {err}"),
///     Err(err) => println!("failed: {err} (request id {:?})", err.request_id()),
/// }
/// # }
/// ```
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An argument failed validation. Nothing was sent.
    #[error("therundown: invalid argument: {0}")]
    InvalidArgument(String),

    /// The call needs an API key and the client has none. Nothing was sent.
    #[error(
        "therundown: this call needs an API key: set one on the client builder or in the \
         THERUNDOWN_API_KEY environment variable (https://docs.therundown.io/authentication)"
    )]
    MissingApiKey,

    /// The API answered with an error status.
    #[error(transparent)]
    Api(Box<ApiError>),

    /// No response arrived: DNS, TLS, a refused or dropped connection, or a timeout.
    #[error(transparent)]
    Connection(ConnectionError),

    /// The API answered with a 2xx status and a body that is not the JSON the call expects.
    #[error(transparent)]
    UnexpectedResponse(Box<UnexpectedResponseError>),

    /// The stream has ended, so the action cannot be done.
    #[error("therundown: the stream is closed")]
    StreamClosed,

    /// Messages arrived faster than they were read, and the stream's buffer filled up. The
    /// stream has ended. The value is the size of the buffer.
    #[error("therundown: stream buffer overflow: more than {0} messages were waiting to be read")]
    StreamBufferOverflow(usize),

    /// The server closed the stream and the client will not reconnect.
    #[error(transparent)]
    StreamEnded(StreamEndedError),

    /// A request on a multiplexed stream failed: the server refused it, it timed out, or the
    /// subscription id is unknown.
    #[error(transparent)]
    StreamAction(StreamActionError),
}

impl Error {
    /// The API error, when the API answered with an error status.
    pub fn as_api(&self) -> Option<&ApiError> {
        match self {
            Error::Api(err) => Some(err),
            _ => None,
        }
    }

    /// The HTTP status, when the API answered with an error status.
    pub fn status(&self) -> Option<u16> {
        self.as_api().map(|err| err.status)
    }

    /// The id of the failed request, when the API sent one. Quote it to support.
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Error::Api(err) => err.request_id.as_deref(),
            Error::UnexpectedResponse(err) => err.response.request_id(),
            _ => None,
        }
    }

    /// HTTP 400: a parameter is invalid, or a V2 event id matches no event.
    pub fn is_bad_request(&self) -> bool {
        self.status() == Some(400)
    }

    /// HTTP 401: the API key is missing or not valid.
    pub fn is_authentication(&self) -> bool {
        self.status() == Some(401)
    }

    /// HTTP 403: the key is valid, but the plan, the history window or an account limit does
    /// not cover the request.
    pub fn is_permission_denied(&self) -> bool {
        self.status() == Some(403)
    }

    /// HTTP 404: no such resource, or a misspelled path.
    pub fn is_not_found(&self) -> bool {
        self.status() == Some(404)
    }

    /// HTTP 429. [`ApiError::limit_type`] says which limit was reached.
    pub fn is_rate_limit(&self) -> bool {
        self.status() == Some(429)
    }

    /// HTTP 500 to 599.
    pub fn is_server(&self) -> bool {
        matches!(self.status(), Some(500..=599))
    }

    /// No response arrived at all.
    pub fn is_connection(&self) -> bool {
        matches!(self, Error::Connection(_))
    }

    /// The attempt did not finish within the timeout.
    pub fn is_timeout(&self) -> bool {
        matches!(self, Error::Connection(err) if err.timeout)
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Error {
        Error::InvalidArgument(message.into())
    }
}

impl From<ApiError> for Error {
    fn from(err: ApiError) -> Self {
        Error::Api(Box::new(err))
    }
}

/// Which limit an HTTP 429 reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RateLimitType {
    /// The per-second request limit. It clears in about a second.
    Rate,
    /// A daily data point limit. It clears when the day resets.
    Daily,
    /// A weekly or monthly data point limit. It clears when the window resets.
    Monthly,
    /// A 429 that names no limit.
    Unknown,
}

impl RateLimitType {
    /// The value as text: `rate`, `daily`, `monthly` or `unknown`.
    pub fn as_str(&self) -> &'static str {
        match self {
            RateLimitType::Rate => "rate",
            RateLimitType::Daily => "daily",
            RateLimitType::Monthly => "monthly",
            RateLimitType::Unknown => "unknown",
        }
    }
}

impl fmt::Display for RateLimitType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An error status from the API.
///
/// Its text reads `therundown: HTTP 403 from GET /api/v2/...: message (request id ...)`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApiError {
    /// The HTTP status code.
    pub status: u16,
    /// The API's machine-readable error code, when the body has one.
    pub code: Option<String>,
    /// The API's description of the error, or the standard text for the status.
    pub message: String,
    /// The id of the failed request, from `X-Request-Id` or else `CF-Ray`. Quote it to support.
    pub request_id: Option<String>,
    /// The request method.
    pub method: String,
    /// The request path, without host or query string, so it never holds a key.
    pub path: String,
    /// The status, the headers, the usage figures and the body of the error response.
    pub response: ResponseMeta,
    /// Where to upgrade the plan, when the API suggests it.
    pub upgrade_url: Option<String>,

    /// The capability the key lacks, when a 403 names it.
    pub feature: Option<String>,
    /// The lowest plan that includes the request, when a 403 names it.
    pub required_tier: Option<String>,
    /// The earliest date the plan can read, for a history-window 403.
    pub earliest_available_date: Option<String>,
    /// The plan's history window in days, for a history-window 403.
    pub history_days_limit: Option<i64>,

    /// Which limit a 429 reports. `None` for other statuses.
    pub limit_type: Option<RateLimitType>,
    /// How long to wait before trying again, from the `Retry-After` header.
    pub retry_after: Option<Duration>,
    /// The limit that was reached, when a 429 body reports it.
    pub limit: Option<i64>,
    /// The amount used, when a 429 body reports it.
    pub used: Option<i64>,
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "therundown: HTTP {} from {} {}: {}",
            self.status, self.method, self.path, self.message
        )?;
        if let Some(id) = &self.request_id {
            write!(f, " (request id {id})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiError {}

impl ApiError {
    /// Builds the error for a response with an error status. The body must already have the key
    /// removed.
    pub(crate) fn from_response(response: ResponseMeta, method: &str, path: &str) -> ApiError {
        // Not JSON, or not an object: an HTML or text page from a proxy. The raw body stays on
        // the response.
        let body: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(response.body()).unwrap_or_default();
        let text = |name: &str| {
            body.get(name)
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        let int = |name: &str| {
            body.get(name)
                .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        };
        let status = response.status();
        let message = text("message").or_else(|| text("error")).unwrap_or_else(|| {
            if (300..400).contains(&status) {
                "the API answered with a redirect, which the client does not follow".to_string()
            } else {
                match http::StatusCode::from_u16(status)
                    .ok()
                    .and_then(|s| s.canonical_reason())
                {
                    Some(reason) => reason.to_string(),
                    None => format!("HTTP {status}"),
                }
            }
        });
        let mut err = ApiError {
            status,
            code: text("code"),
            message,
            request_id: response.request_id().map(str::to_string),
            method: method.to_string(),
            path: path.to_string(),
            upgrade_url: text("upgrade_url").map(|url| {
                if url.starts_with('/') {
                    format!("{SITE_URL}{url}")
                } else {
                    url
                }
            }),
            feature: None,
            required_tier: None,
            earliest_available_date: None,
            history_days_limit: None,
            limit_type: None,
            retry_after: None,
            limit: None,
            used: None,
            response,
        };
        match status {
            403 => {
                err.feature = text("feature");
                err.required_tier = text("required_tier");
                err.earliest_available_date = text("earliest_available_date");
                err.history_days_limit = int("history_days_limit");
            }
            429 => {
                err.retry_after = err.response.retry_after();
                err.limit_type = Some(classify_rate_limit(&body, err.retry_after));
                err.limit = int("limit");
                err.used = int("used");
            }
            _ => {}
        }
        err
    }
}

fn classify_rate_limit(
    body: &serde_json::Map<String, serde_json::Value>,
    retry_after: Option<Duration>,
) -> RateLimitType {
    let field = |name: &str| {
        body.get(name)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_lowercase()
    };
    let mut text = field("error");
    if text.is_empty() {
        text = field("message");
    }
    let period = field("period");
    if text.contains("daily") || period == "daily" {
        return RateLimitType::Daily;
    }
    if text.contains("monthly") || text.contains("weekly") || period == "monthly" || period == "weekly" {
        return RateLimitType::Monthly;
    }
    if text.contains("rate limit") {
        return RateLimitType::Rate;
    }
    match retry_after {
        Some(wait) if wait <= Duration::from_secs(5) => RateLimitType::Rate,
        _ => RateLimitType::Unknown,
    }
}

/// No response arrived: DNS, TLS, a refused or dropped connection, or a timeout.
///
/// The text never holds an API key.
#[derive(Debug)]
#[non_exhaustive]
pub struct ConnectionError {
    /// True when the attempt did not finish within the timeout.
    pub timeout: bool,
    pub(crate) message: String,
    pub(crate) source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConnectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|err| err as &(dyn std::error::Error + 'static))
    }
}

/// A 2xx response whose body is not the JSON the call expects.
#[derive(Debug)]
#[non_exhaustive]
pub struct UnexpectedResponseError {
    /// The HTTP status code.
    pub status: u16,
    /// The status, the headers and the body.
    pub response: ResponseMeta,
    pub(crate) message: String,
    pub(crate) source: Option<serde_json::Error>,
}

impl fmt::Display for UnexpectedResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for UnexpectedResponseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|err| err as &(dyn std::error::Error + 'static))
    }
}

/// The server closed a stream and the client will not reconnect: the close reason says not to
/// (`quota_exceeded`, `account_suspended`, `credential_revoked`), reconnecting is turned off,
/// or too many attempts in a row failed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamEndedError {
    /// The WebSocket close code, or 1006 when the connection dropped without one.
    pub code: u16,
    /// The close reason, such as `quota_exceeded:do_not_reconnect_until_reset`. Empty when the
    /// server sent none.
    pub reason: String,
    pub(crate) message: Option<String>,
}

impl fmt::Display for StreamEndedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(message) = &self.message {
            return f.write_str(message);
        }
        write!(f, "therundown: the stream closed with code {}", self.code)?;
        if !self.reason.is_empty() {
            write!(f, " ({})", self.reason)?;
        }
        f.write_str(" and will not reconnect")
    }
}

impl std::error::Error for StreamEndedError {}

/// A request on a multiplexed stream that failed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamActionError {
    /// The action that failed: `subscribe`, `snapshot`, `resync` and so on.
    pub action: String,
    /// The id of the subscription the action was for, when it has one.
    pub subscription_id: Option<String>,
    /// The error code the server sent, when it refused the action.
    pub code: Option<String>,
    /// What went wrong.
    pub message: String,
}

impl fmt::Display for StreamActionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "therundown: stream {} failed", self.action)?;
        if let Some(id) = &self.subscription_id {
            write!(f, " for subscription {id}")?;
        }
        write!(f, ": {}", self.message)?;
        if let Some(code) = &self.code {
            write!(f, " ({code})")?;
        }
        Ok(())
    }
}

impl std::error::Error for StreamActionError {}

/// Removes an API key from text, wherever it appears, including `key=` in a URL.
pub(crate) fn redact(text: &str, api_key: Option<&str>) -> String {
    let mut out = redact_key_param(text);
    if let Some(key) = api_key.filter(|key| !key.is_empty()) {
        out = out.replace(key, "[redacted]");
        // A key can also appear escaped, as it travels in a URL.
        let escaped = crate::query::escape(key);
        if escaped != key {
            out = out.replace(&escaped, "[redacted]");
        }
    }
    out
}

/// Replaces the value of every `?key=` or `&key=` (in any letter case) with `[redacted]`.
fn redact_key_param(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut i = 0;
    while i + 5 <= bytes.len() {
        let is_param =
            (bytes[i] == b'?' || bytes[i] == b'&') && bytes[i + 1..i + 5].eq_ignore_ascii_case(b"key=");
        if !is_param {
            i += 1;
            continue;
        }
        let start = i + 5;
        let mut end = start;
        while end < bytes.len()
            && !matches!(bytes[end], b'&' | b'"' | b'\'' | b'<' | b'>')
            && !bytes[end].is_ascii_whitespace()
        {
            end += 1;
        }
        if end == start {
            i = start;
            continue;
        }
        // Every index here sits next to an ASCII byte, so the slices are valid UTF-8.
        out.push_str(&text[copied..start]);
        out.push_str("[redacted]");
        copied = end;
        i = end;
    }
    out.push_str(&text[copied..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_cases() {
        let cases: &[(&str, &str, Option<&str>, &str)] = &[
            (
                "a key= value in a URL",
                "GET https://h/api?key=abc123 failed",
                Some("other"),
                "GET https://h/api?key=[redacted] failed",
            ),
            (
                "a key= value in the middle of a query",
                "https://h/p?a=1&key=abc&b=2",
                None,
                "https://h/p?a=1&key=[redacted]&b=2",
            ),
            (
                "a KEY= value in any case",
                "https://h/p?KEY=abc&x=1",
                None,
                "https://h/p?KEY=[redacted]&x=1",
            ),
            (
                "a key= value in a quoted string",
                "\"https://h/p?key=abc\"",
                None,
                "\"https://h/p?key=[redacted]\"",
            ),
            (
                "two key= values",
                "?key=one and &key=two",
                None,
                "?key=[redacted] and &key=[redacted]",
            ),
            (
                "the key anywhere in the text",
                "your key test-key-123 is bad",
                Some("test-key-123"),
                "your key [redacted] is bad",
            ),
            (
                "the key twice",
                "test-key-123 and test-key-123",
                Some("test-key-123"),
                "[redacted] and [redacted]",
            ),
            (
                "the URL-escaped form of a key",
                "sent sp%2Bec%2Fial%3Dkey",
                Some("sp+ec/ial=key"),
                "sent [redacted]",
            ),
            (
                "both the raw and escaped forms",
                "raw sp+ec/ial=key escaped sp%2Bec%2Fial%3Dkey",
                Some("sp+ec/ial=key"),
                "raw [redacted] escaped [redacted]",
            ),
            (
                "a key that is also in a key= value",
                "https://h?key=test-key-123",
                Some("test-key-123"),
                "https://h?key=[redacted]",
            ),
            (
                "text with no key is unchanged",
                "nothing to see; monkey=1",
                Some("test-key-123"),
                "nothing to see; monkey=1",
            ),
            (
                "an empty key redacts only the URL form",
                "key is test-key-123 ?key=abc",
                Some(""),
                "key is test-key-123 ?key=[redacted]",
            ),
            ("an empty text", "", Some("test-key-123"), ""),
            (
                "key= without ? or & is not a URL parameter",
                "key=abc",
                None,
                "key=abc",
            ),
            (
                "text that is not ASCII",
                "caf\u{e9} ?key=s\u{e9}cret&x=\u{e9}",
                None,
                "caf\u{e9} ?key=[redacted]&x=\u{e9}",
            ),
            ("an empty key= value", "?key=&a=1", None, "?key=&a=1"),
        ];
        for (name, text, key, want) in cases {
            assert_eq!(redact(text, *key), *want, "{name}");
        }
    }
}
