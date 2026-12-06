//! The client and its builder.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::header::{HeaderName, HeaderValue};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::{Error, Result};
use crate::query::Query;
use crate::response::Response;
use crate::transport::{self, CallOptions, Operation};

const DEFAULT_BASE_URL: &str = "https://therundown.io";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_RETRIES: u32 = 2;
pub(crate) const MAX_RETRIES_LIMIT: u32 = 10;

/// The environment variables read for the API key, in order.
const KEY_ENV_NAMES: [&str; 2] = ["THERUNDOWN_API_KEY", "RUNDOWN_KEY"];

/// How long to wait between retries.
#[derive(Debug, Clone)]
pub(crate) struct RetryPolicy {
    pub(crate) initial_delay: Duration,
    pub(crate) max_delay: Duration,
    pub(crate) max_retry_after: Duration,
}

/// The settings of a client. They never change after the client is built.
pub(crate) struct Config {
    pub(crate) api_key: Option<String>,
    pub(crate) query_auth: bool,
    pub(crate) base_url: String,
    pub(crate) timeout: Duration,
    pub(crate) max_retries: u32,
    pub(crate) retry: RetryPolicy,
    pub(crate) headers: Vec<(HeaderName, HeaderValue)>,
    /// Query parameters added to every request and stream, after the ones a method sends.
    pub(crate) query: Vec<(String, String)>,
}

struct Inner {
    config: Config,
    http: reqwest::Client,
}

/// A client for TheRundown API.
///
/// A client is cheap to clone, and every clone shares one connection pool. Build one and reuse
/// it for the life of the program.
///
/// ```no_run
/// # async fn run() -> therundown::Result<()> {
/// // Reads the API key from the THERUNDOWN_API_KEY environment variable.
/// let client = therundown::Client::new()?;
/// let sports = client.sports().list().send().await?;
/// println!("{} sports", sports.data.sports.len());
/// # Ok(())
/// # }
/// ```
///
/// Endpoints are grouped: `client.events()`, `client.markets()`, `client.odds()` and so on. A
/// method builds a request, optional parameters are methods on that request, and `send` makes
/// the call. Live data comes from [`client.stream()`](Client::stream).
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// A client with the default settings: the API key from the `THERUNDOWN_API_KEY`
    /// environment variable, `https://therundown.io`, a 30 second timeout and up to 2 retries.
    ///
    /// A client without a key still reaches the endpoints that need none. A call that needs a
    /// key then fails with [`Error::MissingApiKey`] before anything is sent.
    pub fn new() -> Result<Client> {
        Client::builder().build()
    }

    /// A client with the default settings and the given API key.
    pub fn with_api_key(api_key: impl Into<String>) -> Result<Client> {
        Client::builder().api_key(api_key).build()
    }

    /// A builder, to change the settings.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// Whether the client has an API key. The key itself is never exposed.
    pub fn has_api_key(&self) -> bool {
        self.inner.config.api_key.is_some()
    }

    /// A request to an API path this crate has no method for yet. It gets the same
    /// authentication, retries, errors and response details as every other call.
    ///
    /// The path starts with a slash and holds no query string. The key is sent when the client
    /// has one, and the call does not fail when it has none, so it also reaches the endpoints
    /// that need no key.
    ///
    /// ```no_run
    /// # async fn run(client: therundown::Client) -> therundown::Result<()> {
    /// let response = client
    ///     .request("GET", "/api/v2/sports")
    ///     .query("some_new_parameter", "1")
    ///     .send::<serde_json::Value>()
    ///     .await?;
    /// println!("{}", response.data);
    /// # Ok(())
    /// # }
    /// ```
    pub fn request(&self, method: &str, path: impl Into<String>) -> RawRequest {
        RawRequest {
            client: self.clone(),
            method: method.trim().to_ascii_uppercase(),
            path: path.into(),
            body: None,
            options: CallOptions::default(),
        }
    }

    pub(crate) fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Sends an operation and decodes the answer. The API sends `null` for an empty result,
    /// which decodes to the empty value of the type.
    pub(crate) async fn execute<T>(&self, operation: Operation, options: &CallOptions) -> Result<Response<T>>
    where
        T: DeserializeOwned + Default,
    {
        let meta = transport::send(&self.inner.config, &self.inner.http, &operation, options).await?;
        if transport::is_null(meta.body()) {
            return Ok(Response {
                data: T::default(),
                meta,
            });
        }
        transport::decode(meta, self.inner.config.api_key.as_deref())
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config = &self.inner.config;
        f.debug_struct("Client")
            .field("base_url", &config.base_url)
            .field("api_key", &config.api_key.as_ref().map(|_| "[redacted]"))
            .field("query_auth", &config.query_auth)
            .field("timeout", &config.timeout)
            .field("max_retries", &config.max_retries)
            .finish_non_exhaustive()
    }
}

/// Builds a [`Client`] with settings other than the defaults.
///
/// ```no_run
/// # fn run() -> therundown::Result<()> {
/// use std::time::Duration;
///
/// let client = therundown::Client::builder()
///     .api_key("YOUR_API_KEY")
///     .timeout(Duration::from_secs(10))
///     .max_retries(4)
///     .build()?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a builder does nothing until build is called"]
pub struct ClientBuilder {
    api_key: Option<String>,
    query_auth: bool,
    base_url: Option<String>,
    timeout: Duration,
    max_retries: u32,
    retry: RetryPolicy,
    headers: Vec<(String, String)>,
    query: Vec<(String, String)>,
    http: Option<reqwest::ClientBuilder>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        ClientBuilder {
            api_key: None,
            query_auth: false,
            base_url: None,
            timeout: DEFAULT_TIMEOUT,
            max_retries: DEFAULT_MAX_RETRIES,
            retry: RetryPolicy {
                initial_delay: Duration::from_millis(500),
                max_delay: Duration::from_secs(8),
                max_retry_after: Duration::from_secs(60),
            },
            headers: Vec::new(),
            query: Vec::new(),
            http: None,
        }
    }
}

impl ClientBuilder {
    /// Sets the API key. Without it, the key comes from the `THERUNDOWN_API_KEY` environment
    /// variable. Calls that need no key work without one.
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Sends the key as the `key` query parameter. The default is the `X-TheRundown-Key`
    /// request header, which keeps the key out of URLs and logs.
    pub fn query_auth(mut self, query_auth: bool) -> Self {
        self.query_auth = query_auth;
        self
    }

    /// Sets the API origin. The default is `https://therundown.io`.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// Sets the time allowed for each attempt. The default is 30 seconds. To bound a whole
    /// call, retries included, wrap it in `tokio::time::timeout`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets how many times a failed call is tried again. The default is 2, and the most is 10.
    /// Rate limits (429 with a short `Retry-After`), server errors (500, 502, 503, 504),
    /// timeouts and connection errors are retried. 0 turns retries off.
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Sets the first wait between retries. Each later wait doubles. The default is 500 ms.
    pub fn retry_initial_delay(mut self, delay: Duration) -> Self {
        self.retry.initial_delay = delay;
        self
    }

    /// Sets the longest computed wait between retries. The default is 8 seconds.
    pub fn retry_max_delay(mut self, delay: Duration) -> Self {
        self.retry.max_delay = delay;
        self
    }

    /// Sets the longest `Retry-After` the client will wait for. A longer one, such as a daily
    /// data point limit, is returned at once instead of waited out. The default is 60 seconds.
    pub fn max_retry_after(mut self, delay: Duration) -> Self {
        self.retry.max_retry_after = delay;
        self
    }

    /// Adds a header to every request. It replaces an earlier header of the same name.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Adds a query parameter to every request and every stream, after the ones a method sends
    /// itself. Use it for a parameter this version of the crate does not know yet.
    pub fn query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((name.into(), value.into()));
        self
    }

    /// Sets the `reqwest` client to build on, for a proxy, custom TLS settings or a connection
    /// pool of another size.
    ///
    /// It takes a builder and not a finished client, because the SDK sets one thing itself:
    /// redirects are never followed, so a key is never sent on to another host.
    pub fn http_client(mut self, builder: reqwest::ClientBuilder) -> Self {
        self.http = Some(builder);
        self
    }

    /// Checks the settings and builds the client.
    ///
    /// It fails with [`Error::InvalidArgument`] when a setting is not valid.
    pub fn build(self) -> Result<Client> {
        let api_key = match self.api_key {
            Some(key) => Some(
                check_api_key(&key).map_err(|problem| Error::invalid(format!("the API key {problem}")))?,
            ),
            None => key_from_env()?,
        };
        let base_url = check_base_url(self.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL))?;
        if self.timeout.is_zero() {
            return Err(Error::invalid("the timeout must be positive"));
        }
        if self.max_retries > MAX_RETRIES_LIMIT {
            return Err(Error::invalid(format!(
                "max retries must be from 0 to {MAX_RETRIES_LIMIT}"
            )));
        }
        if self.retry.initial_delay.is_zero() || self.retry.max_delay.is_zero() {
            return Err(Error::invalid("retry delays must be positive"));
        }
        let mut headers = Vec::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            headers.push(transport::parse_header(name, value)?);
        }
        if self.query.iter().any(|(name, _)| name.is_empty()) {
            return Err(Error::invalid("a query parameter name must not be empty"));
        }
        let http = self
            .http
            .unwrap_or_default()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| Error::invalid(format!("the HTTP client cannot be built: {err}")))?;
        let config = Config {
            api_key,
            query_auth: self.query_auth,
            base_url,
            timeout: self.timeout,
            max_retries: self.max_retries,
            retry: self.retry,
            headers,
            query: self.query,
        };
        Ok(Client {
            inner: Arc::new(Inner { config, http }),
        })
    }
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "[redacted]"))
            .field("query_auth", &self.query_auth)
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .finish_non_exhaustive()
    }
}

fn key_from_env() -> Result<Option<String>> {
    for name in KEY_ENV_NAMES {
        let Ok(value) = std::env::var(name) else { continue };
        if value.trim().is_empty() {
            continue;
        }
        return check_api_key(&value)
            .map(Some)
            .map_err(|problem| Error::invalid(format!("the {name} environment variable {problem}")));
    }
    Ok(None)
}

/// Returns the key with surrounding space removed, or what is wrong with it.
fn check_api_key(key: &str) -> std::result::Result<String, &'static str> {
    let key = key.trim();
    if key.is_empty() {
        return Err("must not be empty or blank");
    }
    for c in key.chars() {
        if (c as u32) < 0x20 || c as u32 == 0x7f {
            return Err("must not contain control characters");
        }
        if !c.is_ascii() {
            return Err("contains characters that cannot be sent in an HTTP header");
        }
    }
    Ok(key.to_string())
}

/// Returns the origin without a trailing slash, or an error that says what is wrong with it.
fn check_base_url(base_url: &str) -> Result<String> {
    let trimmed = base_url.trim();
    let url = reqwest::Url::parse(trimmed).map_err(|_| Error::invalid("the base URL must be a valid URL"))?;
    if url.scheme() != "https" && url.scheme() != "http" {
        return Err(Error::invalid("the base URL must start with https:// or http://"));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(Error::invalid("the base URL must be a valid URL"));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::invalid(
            "the base URL must not hold credentials, a query or a fragment",
        ));
    }
    let origin = url.origin().ascii_serialization();
    Ok(format!("{origin}{}", url.path().trim_end_matches('/')))
}

/// A request to a path the crate has no method for. [`Client::request`] builds one.
#[derive(Debug, Clone)]
#[must_use = "a request does nothing until it is sent"]
pub struct RawRequest {
    client: Client,
    method: String,
    path: String,
    body: Option<Result<Vec<u8>, String>>,
    options: CallOptions,
}

impl RawRequest {
    /// Sets the request body, which is sent as JSON.
    pub fn json<B: Serialize + ?Sized>(mut self, body: &B) -> Self {
        self.body = Some(serde_json::to_vec(body).map_err(|err| err.to_string()));
        self
    }

    fn operation(&self) -> Result<Operation> {
        const METHODS: [&str; 7] = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];
        let Some(method) = METHODS.iter().copied().find(|m| *m == self.method) else {
            return Err(Error::invalid(
                "the HTTP method must be one of GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS",
            ));
        };
        if !self.path.starts_with('/') || self.path.contains(['?', '#']) {
            return Err(Error::invalid(
                "the path must start with a slash and hold no query string (pass query parameters with the query method)",
            ));
        }
        let body = match &self.body {
            None => None,
            Some(Ok(body)) => Some(body.clone()),
            Some(Err(problem)) => {
                return Err(Error::invalid(format!(
                    "the request body cannot be encoded: {problem}"
                )))
            }
        };
        Ok(Operation {
            method,
            path: self.path.clone(),
            query: Query::default(),
            body,
            keyless: true,
        })
    }

    /// Sends the request and decodes the JSON answer into `T`. Use `serde_json::Value` to read
    /// any answer, and an `Option` when the answer can be `null`.
    pub async fn send<T: DeserializeOwned>(self) -> Result<Response<T>> {
        let operation = self.operation()?;
        let inner = &self.client.inner;
        let meta = transport::send(&inner.config, &inner.http, &operation, &self.options).await?;
        transport::decode(meta, inner.config.api_key.as_deref())
    }

    /// Sends the request and decodes nothing. The raw body, which may be empty, is in the
    /// response details.
    pub async fn send_raw(self) -> Result<Response<()>> {
        let operation = self.operation()?;
        let inner = &self.client.inner;
        let meta = transport::send(&inner.config, &inner.http, &operation, &self.options).await?;
        Ok(Response { data: (), meta })
    }
}

call_options!(RawRequest);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_keys() {
        assert_eq!(check_api_key("  abc123  "), Ok("abc123".to_string()));
        assert_eq!(
            check_api_key("sp+ec/ial=key&x"),
            Ok("sp+ec/ial=key&x".to_string())
        );
        assert_eq!(check_api_key(""), Err("must not be empty or blank"));
        assert_eq!(check_api_key("   "), Err("must not be empty or blank"));
        assert_eq!(check_api_key("a\nb"), Err("must not contain control characters"));
        assert_eq!(
            check_api_key("a\u{7f}b"),
            Err("must not contain control characters")
        );
        assert_eq!(
            check_api_key("cl\u{e9}"),
            Err("contains characters that cannot be sent in an HTTP header")
        );
    }

    #[test]
    fn base_urls() {
        assert_eq!(
            check_base_url("https://therundown.io").unwrap(),
            "https://therundown.io"
        );
        assert_eq!(
            check_base_url(" https://therundown.io/ ").unwrap(),
            "https://therundown.io"
        );
        assert_eq!(
            check_base_url("http://127.0.0.1:8080").unwrap(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            check_base_url("https://proxy.example.com/rundown/").unwrap(),
            "https://proxy.example.com/rundown"
        );
        for bad in [
            "",
            "therundown.io",
            "ftp://therundown.io",
            "https://user:pass@therundown.io",
            "https://therundown.io?x=1",
            "https://therundown.io#top",
        ] {
            assert!(
                matches!(check_base_url(bad), Err(Error::InvalidArgument(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn builder_checks_its_settings() {
        let invalid =
            |builder: ClientBuilder| matches!(builder.api_key("k").build(), Err(Error::InvalidArgument(_)));
        assert!(invalid(Client::builder().timeout(Duration::ZERO)));
        assert!(invalid(Client::builder().max_retries(11)));
        assert!(invalid(Client::builder().retry_initial_delay(Duration::ZERO)));
        assert!(invalid(Client::builder().header("", "x")));
        assert!(invalid(Client::builder().header("x-test", "line\nbreak")));
        assert!(invalid(Client::builder().header("bad name", "x")));
        assert!(invalid(Client::builder().base_url("nope")));
        assert!(matches!(
            Client::builder().api_key(" ").build(),
            Err(Error::InvalidArgument(_))
        ));
        let client = Client::builder()
            .api_key(" secret-key ")
            .max_retries(10)
            .header("x-test", "1")
            .build()
            .unwrap();
        assert!(client.has_api_key());
        let debug = format!("{client:?}");
        assert!(
            !debug.contains("secret-key") && debug.contains("[redacted]"),
            "{debug}"
        );
        let debug = format!("{:?}", Client::builder().api_key("secret-key"));
        assert!(!debug.contains("secret-key"), "{debug}");
    }

    #[test]
    fn raw_requests_are_checked() {
        let client = Client::builder().api_key("k").build().unwrap();
        assert!(client.request("get", "/api/v2/sports").operation().is_ok());
        assert_eq!(client.request(" post ", "/x").operation().unwrap().method, "POST");
        for (method, path) in [
            ("", "/x"),
            ("FETCH", "/x"),
            ("GET", "x"),
            ("GET", "/x?a=1"),
            ("GET", "/x#a"),
        ] {
            assert!(
                matches!(
                    client.request(method, path).operation(),
                    Err(Error::InvalidArgument(_))
                ),
                "{method} {path}"
            );
        }
        let op = client
            .request("POST", "/x")
            .json(&serde_json::json!({"a": 1}))
            .operation()
            .unwrap();
        assert_eq!(op.body.as_deref(), Some(br#"{"a":1}"#.as_slice()));
        assert!(op.keyless);
    }
}
