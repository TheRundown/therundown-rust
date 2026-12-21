//! The connection behind a stream: one background task that connects, reads and reconnects.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{HeaderName, HeaderValue, USER_AGENT};
use rustls::pki_types::ServerName;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};
use tokio_tungstenite::WebSocketStream;

use crate::client::{Client, Config};
use crate::error::{redact, ApiError, ConnectionError, Error, RateLimitType, Result, StreamEndedError};
use crate::query::Query;
use crate::response::ResponseMeta;
use crate::stream::messages::{decode_frame, StreamMessage};
use crate::stream::multiplexed::Mux;
use crate::stream::{StreamCloseInfo, StreamOptions, StreamState};
use crate::transport::{api_error, backoff, human, key_header, KEY_HEADER, USER_AGENT_VALUE};

/// How many connection attempts in a row may fail while the stream has never been open.
const FIRST_CONNECTION_ATTEMPTS: u32 = 5;
/// The longest `Retry-After` a refused connection may ask for before the stream gives up.
const MAX_UPGRADE_RETRY_AFTER: Duration = Duration::from_secs(120);
/// The time allowed for one write to the connection.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// The time allowed for the close handshake.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The time allowed to send the answer to a close frame, and to end the TLS session.
const HANG_UP_TIMEOUT: Duration = Duration::from_secs(1);

/// The WebSocket close code for a connection that dropped without a close frame.
const ABNORMAL: u16 = 1006;
/// The WebSocket close code for a close frame that carried no code.
const NO_STATUS: u16 = 1005;

/// Locks a mutex. A panic elsewhere while the lock was held does not make the data unusable:
/// every update made under these locks is complete before anything can panic.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes the frames to send on one connection. It fails once that connection has ended.
pub(crate) type Outbox = mpsc::UnboundedSender<String>;

/// Where a stream is, read and written as one value.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Status {
    pub(crate) phase: StreamState,
    pub(crate) ever_opened: bool,
}

/// How a stream ended.
#[derive(Default)]
struct End {
    by_user: bool,
    /// Why the stream ended. `next` hands it out once.
    error: Option<Error>,
}

/// The state a stream's handle and its background task share.
pub(crate) struct Shared {
    options: StreamOptions,
    key: String,
    status: watch::Sender<Status>,
    end: Mutex<End>,
    /// True once the task has returned.
    finished: watch::Sender<bool>,
    /// The subscriptions of a multiplexed stream.
    mux: Option<Arc<Mux>>,
}

impl Shared {
    pub(crate) fn status(&self) -> Status {
        *self.status.borrow()
    }

    pub(crate) fn closed_by_user(&self) -> bool {
        lock(&self.end).by_user
    }

    /// The error that ended the stream. It is handed out once.
    pub(crate) fn take_end_error(&self) -> Option<Error> {
        lock(&self.end).error.take()
    }

    /// Moves the stream to a phase, unless it has ended. It reports whether it did.
    fn enter(&self, phase: StreamState) -> bool {
        self.status.send_if_modified(|status| {
            let alive = status.phase != StreamState::Closed;
            if alive {
                status.phase = phase;
                status.ever_opened |= phase == StreamState::Open;
            }
            alive
        })
    }

    /// Ends the stream: with an error, and then messages already received can still be read
    /// first, or without one because its owner asked, and then they are dropped.
    pub(crate) fn end(&self, error: Option<Error>) {
        let reason = error.as_ref().map(Error::to_string);
        let mut end = lock(&self.end);
        if !self.enter(StreamState::Closed) {
            return;
        }
        *end = End {
            by_user: error.is_none(),
            error,
        };
        drop(end);
        if let Some(mux) = &self.mux {
            mux.ended(reason.as_deref());
        }
    }

    /// Waits until the stream has ended. It is a function of its own because the guard that the
    /// wait gives back must not be held across an `await`.
    async fn ended(&self) {
        let mut status = self.status.subscribe();
        let _ = status
            .wait_for(|status| status.phase == StreamState::Closed)
            .await;
    }

    /// Waits until the background task has returned, for at most `limit`.
    pub(crate) async fn wait_finished(&self, limit: Duration) {
        let mut finished = self.finished.subscribe();
        let _ = tokio::time::timeout(limit, finished.wait_for(|done| *done)).await;
    }
}

/// Sets the `finished` flag when the task returns, however it returns.
struct Finished(Arc<Shared>);

impl Drop for Finished {
    fn drop(&mut self) {
        // The task ends the stream before it returns. If the stream is still alive here, the
        // task panicked, most likely in a callback. Ending the stream makes `next` report it.
        self.0.end(Some(Error::StreamEnded(StreamEndedError {
            code: ABNORMAL,
            reason: String::new(),
            message: Some("therundown: the stream stopped because its background task panicked".to_string()),
        })));
        self.0.finished.send_replace(true);
    }
}

/// Checks the settings and starts the background task of a stream. It returns the state they
/// share and the receiving end of the message queue.
pub(crate) fn start(
    client: &Client,
    path: &'static str,
    mut query: Query,
    v1: bool,
    options: StreamOptions,
    mux: Option<Arc<Mux>>,
) -> Result<(Arc<Shared>, mpsc::Receiver<StreamMessage>)> {
    if let Some(problem) = &options.invalid {
        return Err(Error::invalid(problem.clone()));
    }
    let config = client.config();
    let key = config.api_key.clone().ok_or(Error::MissingApiKey)?;
    if let Some(interval) = options.usage_interval {
        query.add("usage_frames", interval.as_secs().to_string());
    }
    // The client's own parameters go after the stream's. The key, when it is sent here, is last.
    query.extend(&config.query);
    let target = Target::new(config, path, query, &key)?;
    let (sender, receiver) = mpsc::channel(options.buffer);
    let status = Status {
        phase: StreamState::Connecting,
        ever_opened: false,
    };
    let shared = Arc::new(Shared {
        options,
        key,
        status: watch::Sender::new(status),
        end: Mutex::new(End::default()),
        finished: watch::Sender::new(false),
        mux,
    });
    let runner = Runner {
        shared: shared.clone(),
        sender,
        target,
        v1,
    };
    tokio::spawn(runner.run());
    Ok((shared, receiver))
}

/// Waits until the first connection is open. It returns the error that ended the stream when
/// it never opened.
pub(crate) async fn wait_open(shared: &Shared) -> Result<()> {
    let mut status = shared.status.subscribe();
    let settled = status.wait_for(|status| status.ever_opened || status.phase == StreamState::Closed);
    // The stream may have opened and failed at once. Then the error waits in `next`.
    if settled.await.is_ok_and(|status| status.ever_opened) {
        return Ok(());
    }
    Err(shared.take_end_error().unwrap_or(Error::StreamClosed))
}

/// Where a stream connects, worked out once.
struct Target {
    host: String,
    port: u16,
    /// The TLS settings, for an `https` base URL.
    tls: Option<Arc<rustls::ClientConfig>>,
    /// The `ws` or `wss` address with the path and the query.
    uri: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    path: &'static str,
}

impl Target {
    fn new(config: &Config, path: &'static str, mut query: Query, key: &str) -> Result<Target> {
        let invalid = || Error::invalid("the base URL must be a valid URL");
        let base = reqwest::Url::parse(&config.base_url).map_err(|_| invalid())?;
        let secure = base.scheme() == "https";
        let host = base.host_str().ok_or_else(invalid)?;
        // An IPv6 address is in brackets in a URL and bare everywhere else.
        let host = host.trim_start_matches('[').trim_end_matches(']').to_string();
        let port = base.port_or_known_default().ok_or_else(invalid)?;

        if config.query_auth {
            query.add("key", key);
        }
        let (_, address) = config.base_url.split_once("://").ok_or_else(invalid)?;
        let mut uri = format!("{}://{address}{path}", if secure { "wss" } else { "ws" });
        let encoded = query.encode();
        if !encoded.is_empty() {
            uri.push('?');
            uri.push_str(&encoded);
        }

        let mut headers = vec![(USER_AGENT, HeaderValue::from_static(USER_AGENT_VALUE))];
        for (name, value) in &config.headers {
            // The headers of the WebSocket handshake itself, and the key, are not the caller's to set.
            let name_text = name.as_str();
            let reserved = matches!(name_text, "host" | "connection" | "upgrade" | KEY_HEADER)
                || name_text.starts_with("sec-websocket-");
            if !reserved {
                headers.retain(|(existing, _)| existing != name);
                headers.push((name.clone(), value.clone()));
            }
        }
        if !config.query_auth {
            headers.push((HeaderName::from_static(KEY_HEADER), key_header(key)?));
        }
        let tls = if secure { Some(tls_config()?) } else { None };
        Ok(Target {
            host,
            port,
            tls,
            uri,
            headers,
            path,
        })
    }
}

/// The TLS settings of a stream: the certificates the operating system trusts, as the HTTP
/// client uses them, with the process-wide crypto provider when the application installed one.
fn tls_config() -> Result<Arc<rustls::ClientConfig>> {
    let provider = match rustls::crypto::CryptoProvider::get_default() {
        Some(provider) => provider.clone(),
        None => Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    };
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .and_then(|builder| builder.with_platform_verifier())
        .map_err(|err| {
            Error::Connection(ConnectionError {
                timeout: false,
                message: format!("therundown: TLS could not be set up for the stream: {err}"),
                source: Some(Box::new(err)),
            })
        })?
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// A connection to the API, with or without TLS.
trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Socket for T {}

type Connection = WebSocketStream<Box<dyn Socket>>;

/// How one connection, or one attempt at one, ended.
#[derive(Debug, Default)]
pub(crate) struct CloseEvent {
    pub(crate) code: u16,
    pub(crate) reason: String,
    /// When the connection opened, if it did.
    pub(crate) opened_at: Option<Instant>,
    /// Set when the API answered the connection attempt with an error status.
    pub(crate) refusal: Option<Box<ApiError>>,
    /// What went wrong, for the message of a later error. It never holds the key.
    pub(crate) cause: Option<String>,
    /// True when the attempt did not connect in time.
    pub(crate) timed_out: bool,
}

impl CloseEvent {
    fn abnormal(cause: impl Into<String>) -> CloseEvent {
        CloseEvent {
            code: ABNORMAL,
            cause: Some(cause.into()),
            ..CloseEvent::default()
        }
    }
}

/// The background task of one stream.
struct Runner {
    shared: Arc<Shared>,
    sender: mpsc::Sender<StreamMessage>,
    target: Target,
    /// The legacy stream, where a message of an unknown type is a V1 line change.
    v1: bool,
}

impl Runner {
    /// Connects, reads and reconnects until the stream ends.
    async fn run(self) {
        let _finished = Finished(self.shared.clone());
        let mut counters = Counters::default();
        loop {
            let event = self.session().await;
            if !self.shared.enter(StreamState::Reconnecting) {
                return;
            }
            let (code, reason) = (event.code, event.reason.clone());
            let ever_opened = self.shared.status().ever_opened;
            let options = &self.shared.options;
            let next = after_close(
                options,
                event,
                ever_opened,
                &mut counters,
                Instant::now(),
                fastrand::f64(),
            );
            if next.is_ok() {
                if let Some(mux) = &self.shared.mux {
                    mux.disconnected(&reason);
                }
                // A callback that ran for the close can have ended the stream.
                if self.shared.status().phase == StreamState::Closed {
                    return;
                }
            }
            if let Some(on_close) = &options.on_close {
                on_close(StreamCloseInfo {
                    code,
                    reason,
                    will_reconnect: next.is_ok(),
                    retry_in: *next.as_ref().unwrap_or(&Duration::ZERO),
                });
            }
            match next {
                Err(ending) => return self.shared.end(Some(ending)),
                Ok(delay) => tokio::select! {
                    _ = self.shared.ended() => return,
                    _ = tokio::time::sleep(delay) => {}
                },
            }
        }
    }

    /// Makes one connection and reads it until it ends. When the stream has ended too, the
    /// event says nothing.
    async fn session(&self) -> CloseEvent {
        let dialed = tokio::select! {
            biased;
            _ = self.shared.ended() => return CloseEvent::default(),
            dialed = self.dial() => dialed,
        };
        let mut connection = match dialed {
            Ok(connection) => connection,
            Err(event) => return event,
        };
        let opened_at = Some(Instant::now());
        let reconnected = self.shared.status().ever_opened;
        let (outbox, frames) = mpsc::unbounded_channel();
        if let Some(mux) = &self.shared.mux {
            mux.connected(outbox);
        }
        // When the stream has ended meanwhile, `read` hangs up at once.
        if self.shared.enter(StreamState::Open) {
            if let Some(on_open) = &self.shared.options.on_open {
                on_open(reconnected);
            }
        }
        let event = self.read(&mut connection, frames).await;
        CloseEvent { opened_at, ..event }
    }

    /// Makes one connection attempt.
    async fn dial(&self) -> std::result::Result<Connection, CloseEvent> {
        let key = Some(self.shared.key.as_str());
        let limit = self.shared.options.connect_timeout;
        let attempt = async {
            let tcp = TcpStream::connect((self.target.host.as_str(), self.target.port)).await?;
            // Frames are small and time matters, so they are not held back to be batched.
            let _ = tcp.set_nodelay(true);
            let socket: Box<dyn Socket> = match &self.target.tls {
                None => Box::new(tcp),
                Some(config) => {
                    let name = ServerName::try_from(self.target.host.clone()).map_err(|_| {
                        std::io::Error::other("the host name of the base URL is not valid for TLS")
                    })?;
                    let connector = tokio_rustls::TlsConnector::from(config.clone());
                    Box::new(connector.connect(name, tcp).await?)
                }
            };
            let mut request = self.target.uri.as_str().into_client_request()?;
            for (name, value) in &self.target.headers {
                request.headers_mut().insert(name.clone(), value.clone());
            }
            // A snapshot can be large, so the library's limits on the size of a message are lifted.
            let config = WebSocketConfig::default()
                .max_message_size(None)
                .max_frame_size(None);
            let (connection, _) =
                tokio_tungstenite::client_async_with_config(request, socket, Some(config)).await?;
            Ok(connection)
        };
        let cause = match tokio::time::timeout(limit, attempt).await {
            Ok(Ok(connection)) => return Ok(connection),
            Err(_) => {
                return Err(CloseEvent {
                    code: ABNORMAL,
                    reason: "connect_timeout".to_string(),
                    cause: Some(format!("the stream did not connect within {}", human(limit))),
                    timed_out: true,
                    ..CloseEvent::default()
                });
            }
            // The API answered the request with an error instead of opening the stream.
            Ok(Err(WsError::Http(response))) => {
                let (parts, body) = (*response).into_parts();
                let meta = ResponseMeta {
                    status: parts.status.as_u16(),
                    headers: parts.headers,
                    body: Bytes::from(body.unwrap_or_default()),
                    retries: 0,
                };
                return Err(CloseEvent {
                    code: ABNORMAL,
                    refusal: Some(Box::new(api_error(meta, "GET", self.target.path, key))),
                    ..CloseEvent::default()
                });
            }
            // The library would put "IO error: " in front.
            Ok(Err(WsError::Io(err))) => err.to_string(),
            Ok(Err(err)) => err.to_string(),
        };
        // An error can quote the address, which holds the key when it is sent in the query.
        Err(CloseEvent::abnormal(redact(&cause, key)))
    }

    /// Sends the frames and delivers the messages of one connection until it ends.
    async fn read(
        &self,
        connection: &mut Connection,
        mut frames: mpsc::UnboundedReceiver<String>,
    ) -> CloseEvent {
        let timeout = self.shared.options.heartbeat_timeout;
        let mut deadline = timeout.map(|timeout| Instant::now() + timeout);
        let mut ended = std::pin::pin!(self.shared.ended());
        loop {
            let silence = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = &mut ended => {
                    close_politely(connection).await;
                    return CloseEvent::default();
                }
                Some(text) = frames.recv() => {
                    // When a write fails, the connection has ended, and reading tells why.
                    let write = connection.send(Message::text(text));
                    if tokio::time::timeout(WRITE_TIMEOUT, write).await.is_err() {
                        return CloseEvent::abnormal("a request could not be written to the connection");
                    }
                }
                frame = connection.next() => {
                    let message = match frame {
                        Some(Ok(message)) => message,
                        Some(Err(err)) => {
                            return CloseEvent::abnormal(redact(&err.to_string(), Some(self.shared.key.as_str())));
                        }
                        None => return CloseEvent::abnormal("the connection ended without a close frame"),
                    };
                    deadline = timeout.map(|timeout| Instant::now() + timeout);
                    match message {
                        Message::Text(text) => {
                            if !self.deliver(text) {
                                return CloseEvent::default();
                            }
                        }
                        Message::Close(frame) => {
                            let (code, reason) = match frame {
                                Some(frame) => (u16::from(frame.code), frame.reason.as_str().to_string()),
                                None => (NO_STATUS, String::new()),
                            };
                            // The library has queued the answer to the close. Send it, then hang up.
                            let _ = tokio::time::timeout(HANG_UP_TIMEOUT, connection.flush()).await;
                            hang_up(connection).await;
                            return CloseEvent { code, reason, ..CloseEvent::default() };
                        }
                        _ => {}
                    }
                }
                _ = silence => {
                    let waited = human(timeout.unwrap_or_default());
                    return CloseEvent {
                        code: ABNORMAL,
                        reason: "heartbeat_timeout".to_string(),
                        cause: Some(format!("no message arrived for {waited}, so the connection was dropped")),
                        ..CloseEvent::default()
                    };
                }
            }
        }
    }

    /// Turns a frame into a message and queues it. It reports false when the stream has ended.
    fn deliver(&self, text: Utf8Bytes) -> bool {
        let Some((head, message)) = decode_frame(text, self.v1) else {
            return true;
        };
        if let Some(mux) = &self.shared.mux {
            mux.frame(&head, &message);
        }
        if matches!(message, StreamMessage::Heartbeat(_)) && !self.shared.options.heartbeats {
            return true;
        }
        match self.sender.try_send(message) {
            Ok(()) => return true,
            Err(TrySendError::Full(_)) => {
                let overflow = Error::StreamBufferOverflow(self.shared.options.buffer);
                self.shared.end(Some(overflow));
            }
            // The handle is gone, so nobody is reading.
            Err(TrySendError::Closed(_)) => self.shared.end(None),
        }
        false
    }
}

/// Closes a connection with code 1000 and waits for the server's own close frame.
async fn close_politely(connection: &mut Connection) {
    let handshake = async {
        let frame = CloseFrame {
            code: CloseCode::Normal,
            reason: "".into(),
        };
        if connection.close(Some(frame)).await.is_ok() {
            // The handshake is done when the server's close frame arrives. Messages that were
            // still on their way are dropped.
            while let Some(Ok(message)) = connection.next().await {
                if message.is_close() {
                    break;
                }
            }
        }
    };
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, handshake).await;
    hang_up(connection).await;
}

/// Ends the TLS session and the connection, without waiting on the other side for long.
async fn hang_up(connection: &mut Connection) {
    let _ = tokio::time::timeout(HANG_UP_TIMEOUT, connection.get_mut().shutdown()).await;
}

/// The closes and failures in a row since the last healthy connection.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    /// Closes in a row. It sets the wait before the next attempt.
    closes: u32,
    /// Attempts in a row that did not give a healthy connection.
    failed: u32,
}

/// Decides what follows the end of a connection: the wait before the next attempt, or the
/// error that ends the stream. `random` is a value in [0, 1) for jitter.
pub(crate) fn after_close(
    options: &StreamOptions,
    event: CloseEvent,
    ever_opened: bool,
    counters: &mut Counters,
    now: Instant,
    random: f64,
) -> std::result::Result<Duration, Error> {
    // A connection that stayed open was healthy: its loss starts a new count.
    let healthy = event
        .opened_at
        .is_some_and(|at| now.saturating_duration_since(at) >= options.stable_after);
    if healthy {
        *counters = Counters::default();
    }

    let mut delay = None;
    if let Some(refusal) = &event.refusal {
        let status = refusal.status;
        let limit_reached = matches!(
            refusal.limit_type,
            Some(RateLimitType::Daily | RateLimitType::Monthly)
        );
        let client_error = (400..500).contains(&status) && status != 408 && status != 429;
        // A first connection over the plan's connection limit will not fix itself.
        if client_error || limit_reached || (status == 429 && !ever_opened) {
            return Err(closed_error(event, ever_opened, 0));
        }
        if let Some(wait) = refusal.response.retry_after() {
            if wait > MAX_UPGRADE_RETRY_AFTER {
                return Err(closed_error(event, ever_opened, 0));
            }
            delay = Some(wait + Duration::from_secs_f64(random * 0.25));
        }
    } else if event.reason.contains("do_not_reconnect") {
        return Err(Error::StreamEnded(StreamEndedError {
            code: event.code,
            reason: event.reason,
            message: None,
        }));
    }
    if !options.reconnect {
        return Err(closed_error(event, ever_opened, 0));
    }

    counters.closes += 1;
    if !healthy {
        counters.failed += 1;
    }
    let limit = match options.max_attempts {
        Some(limit) => limit,
        None if ever_opened => u32::MAX,
        None => FIRST_CONNECTION_ATTEMPTS,
    };
    if counters.failed >= limit {
        let failed = counters.failed;
        return Err(closed_error(event, ever_opened, failed));
    }

    Ok(delay.unwrap_or_else(|| {
        // The server asked for this reconnect, so there is nothing to back off from.
        if event.reason.ends_with(":reconnect_normally") || event.reason.starts_with("server_draining") {
            Duration::from_secs_f64(random * 0.25)
        } else {
            backoff(counters.closes, options.initial_delay, options.max_delay, random)
        }
    }))
}

/// Builds the error for a stream that will not reconnect. `attempts` is how many attempts in a
/// row failed, or 0 when the count is not the reason.
fn closed_error(event: CloseEvent, ever_opened: bool, attempts: u32) -> Error {
    if let Some(refusal) = event.refusal {
        return Error::Api(refusal);
    }
    let detail = match event.cause.as_deref() {
        Some(cause) if !cause.is_empty() => format!(": {cause}"),
        _ => String::new(),
    };
    let counted = if attempts == 1 {
        "1 attempt".to_string()
    } else {
        format!("{attempts} attempts")
    };
    if !ever_opened {
        let tried = if attempts > 0 {
            format!(" after {counted}")
        } else {
            String::new()
        };
        return Error::Connection(ConnectionError {
            timeout: event.timed_out,
            message: format!(
                "therundown: could not open the stream{tried}{detail}. Check the API key and that the plan \
                 includes WebSocket access."
            ),
            source: None,
        });
    }
    let reason = if event.reason.is_empty() {
        String::new()
    } else {
        format!(" ({})", event.reason)
    };
    let message = (attempts > 0).then(|| {
        format!(
            "therundown: the stream closed with code {}{reason} and could not be restored in {counted}{detail}",
            event.code
        )
    });
    Error::StreamEnded(StreamEndedError {
        code: event.code,
        reason: event.reason,
        message,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The end of an open connection.
    fn closed(code: u16, reason: &str) -> CloseEvent {
        CloseEvent {
            code,
            reason: reason.to_string(),
            opened_at: Some(Instant::now()),
            ..CloseEvent::default()
        }
    }

    fn lost() -> CloseEvent {
        closed(ABNORMAL, "")
    }

    /// The end of a connection that stayed open for long enough to count as healthy.
    fn healthy() -> CloseEvent {
        CloseEvent {
            opened_at: Instant::now().checked_sub(Duration::from_secs(5)),
            ..lost()
        }
    }

    fn unreachable() -> CloseEvent {
        CloseEvent::abnormal("connection refused")
    }

    fn refused(status: u16, retry_after: &'static str, message: &str) -> CloseEvent {
        let retry_after = (http::header::RETRY_AFTER, HeaderValue::from_static(retry_after));
        let meta = ResponseMeta {
            status,
            headers: http::HeaderMap::from_iter([retry_after]),
            body: Bytes::from(format!(r#"{{"message":"{message}"}}"#)),
            retries: 0,
        };
        CloseEvent {
            refusal: Some(Box::new(ApiError::from_response(meta, "GET", "/"))),
            ..CloseEvent::default()
        }
    }

    fn options() -> StreamOptions {
        StreamOptions::default()
    }

    fn attempts(limit: u32) -> StreamOptions {
        StreamOptions {
            max_attempts: Some(limit),
            ..options()
        }
    }

    /// What follows each close in turn: the wait, or the error that ends the stream.
    fn follow(
        options: &StreamOptions,
        ever_opened: bool,
        events: impl IntoIterator<Item = CloseEvent>,
    ) -> Vec<String> {
        let mut counters = Counters::default();
        let mut next = |event| after_close(options, event, ever_opened, &mut counters, Instant::now(), 0.5);
        let events = events.into_iter();
        events
            .map(|event| next(event).map_or_else(|err| err.to_string(), human))
            .collect()
    }

    #[test]
    fn the_waits_double_until_a_connection_lasts() {
        let waits = follow(&options(), true, (0..200).map(|_| lost()));
        assert_eq!(waits[..8], ["500ms", "1s", "2s", "4s", "8s", "16s", "30s", "30s"]);
        assert_eq!(waits[199], "30s");
        let waits = follow(&options(), true, [lost(), lost(), healthy(), lost()]);
        assert_eq!(waits, ["500ms", "1s", "500ms", "1s"]);
        // The server asked for these reconnects.
        for reason in [
            "max_lifetime:reconnect_normally",
            "server_draining",
            "server_draining:now",
        ] {
            let waits = follow(&options(), true, [lost(), closed(1001, reason)]);
            assert_eq!(waits, ["500ms", "125ms"], "{reason}");
        }
    }

    #[test]
    fn a_stream_ends_after_too_many_attempts() {
        let ended = follow(&attempts(2), true, [lost(), healthy(), lost(), lost()]);
        let text = "therundown: the stream closed with code 1006 and could not be restored in 2 attempts";
        assert_eq!(ended, ["500ms", "500ms", "1s", text]);
        let going = CloseEvent {
            cause: Some("reset by peer".to_string()),
            ..closed(1001, "going away")
        };
        assert_eq!(
            follow(&attempts(1), true, [going]),
            ["therundown: the stream closed with code 1001 (going away) and could not be restored in 1 attempt: \
              reset by peer"]
        );
        // A stream that was never open has five.
        let ended = follow(&options(), false, (0..5).map(|_| unreachable()));
        assert_eq!(ended[..4], ["500ms", "1s", "2s", "4s"]);
        assert_eq!(
            ended[4],
            "therundown: could not open the stream after 5 attempts: connection refused. Check the API key and \
             that the plan includes WebSocket access."
        );
    }

    #[test]
    fn without_reconnects_the_first_close_is_the_last() {
        let once = StreamOptions {
            reconnect: false,
            ..options()
        };
        assert_eq!(
            follow(&once, true, [healthy()]),
            ["therundown: the stream closed with code 1006 and will not reconnect"]
        );
        assert_eq!(
            follow(&once, false, [unreachable()]),
            ["therundown: could not open the stream: connection refused. Check the API key and that the plan \
              includes WebSocket access."]
        );
    }

    #[test]
    fn a_refused_connection() {
        // The server's trouble passes, and it may say when: in two minutes at the latest.
        let trouble = [(408, ""), (500, ""), (503, "120"), (503, "121")];
        let trouble = trouble.map(|(status, retry_after)| refused(status, retry_after, "busy"));
        let ended = "therundown: HTTP 503 from GET /: busy";
        assert_eq!(
            follow(&options(), false, trouble),
            ["500ms", "1s", "120.125s", ended]
        );
        // The key or the plan is the problem: trying again cannot help.
        for status in [400, 404, 499] {
            let ended = format!("therundown: HTTP {status} from GET /: no");
            assert_eq!(follow(&options(), true, [refused(status, "", "no")]), [ended]);
        }
        // Too many connections at once is a state that passes, but not before the first one. A
        // data point limit does not pass soon, whatever Retry-After says.
        for (ever_opened, message, next) in [
            (true, "rate limit", "2.125s"),
            (false, "rate limit", "therundown: HTTP 429 from GET /: rate limit"),
            (
                true,
                "daily limit",
                "therundown: HTTP 429 from GET /: daily limit",
            ),
            (
                true,
                "monthly limit",
                "therundown: HTTP 429 from GET /: monthly limit",
            ),
        ] {
            let limited = refused(429, "2", message);
            assert_eq!(follow(&options(), ever_opened, [limited]), [next]);
        }
    }
}
