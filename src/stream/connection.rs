//! The connection behind a stream: one background task that connects, reads and reconnects.

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{HeaderName, HeaderValue, USER_AGENT};
use rustls::pki_types::ServerName;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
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
use crate::stream::messages::{decode_frame, FrameHead, StreamMessage};
use crate::stream::{StreamCloseInfo, StreamOptions, StreamState};
use crate::transport::{backoff, human, redact_headers, KEY_HEADER, USER_AGENT_VALUE};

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
const NORMAL: u16 = 1000;

/// Locks a mutex. A panic elsewhere while the lock was held does not make the data unusable:
/// every update made under these locks is complete before anything can panic.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the multiplexed stream needs to know about the connection.
pub(crate) trait Hooks: Send + Sync {
    /// Runs each time a connection opens, before any of its messages is read. It returns the
    /// frames to send first.
    fn connected(&self, generation: u64, reconnected: bool) -> Vec<String>;
    /// Runs for every message, before it is queued.
    fn frame(&self, head: &FrameHead, message: &StreamMessage);
    /// Runs once, when the stream ends: with the reason, or `None` after a close.
    fn ended(&self, reason: Option<&str>);
}

/// Where a stream is, read and written as one value.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Status {
    pub(crate) phase: StreamState,
    /// The number of the current connection. It goes up by one with each connection.
    pub(crate) generation: u64,
    pub(crate) ever_opened: bool,
}

/// How a stream ended.
#[derive(Default)]
struct End {
    closed: bool,
    by_user: bool,
    /// Why the stream ended. `next` hands it out once.
    error: Option<Error>,
}

/// A frame to send, and the connection it was meant for.
struct Command {
    generation: u64,
    text: String,
}

/// The state a stream's handle and its background task share.
pub(crate) struct Shared {
    pub(crate) options: StreamOptions,
    key: String,
    status: watch::Sender<Status>,
    end: Mutex<End>,
    /// True once the stream is closing. It wakes the task wherever it waits.
    closing: watch::Sender<bool>,
    /// True once the task has returned.
    finished: watch::Sender<bool>,
    commands: mpsc::UnboundedSender<Command>,
    hooks: Mutex<Option<Arc<dyn Hooks>>>,
}

impl Shared {
    pub(crate) fn status(&self) -> Status {
        *self.status.borrow()
    }

    /// The number of the open connection, or `None` when the stream is not connected.
    pub(crate) fn open_generation(&self) -> Option<u64> {
        let status = self.status();
        (status.phase == StreamState::Open).then_some(status.generation)
    }

    /// Queues a frame for one connection. The task drops it if that connection has gone.
    pub(crate) fn send(&self, generation: u64, text: String) -> bool {
        self.commands.send(Command { generation, text }).is_ok()
    }

    /// Queues a frame for the open connection. False when the stream is not connected.
    pub(crate) fn send_now(&self, text: String) -> bool {
        match self.open_generation() {
            Some(generation) => self.send(generation, text),
            None => false,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        lock(&self.end).closed
    }

    pub(crate) fn closed_by_user(&self) -> bool {
        lock(&self.end).by_user
    }

    /// The error that ended the stream. It is handed out once.
    pub(crate) fn take_end_error(&self) -> Option<Error> {
        lock(&self.end).error.take()
    }

    /// Ends the stream. It reports whether this call was the one that ended it.
    fn shutdown(&self, error: Option<Error>, by_user: bool) -> bool {
        let mut end = lock(&self.end);
        if end.closed {
            return false;
        }
        end.closed = true;
        end.by_user = by_user;
        end.error = error;
        self.status
            .send_modify(|status| status.phase = StreamState::Closed);
        drop(end);
        self.closing.send_replace(true);
        true
    }

    fn ended(&self, reason: Option<&str>) {
        // Taking the hooks out also breaks the reference cycle with the multiplexed stream.
        let hooks = lock(&self.hooks).take();
        if let Some(hooks) = hooks {
            hooks.ended(reason);
        }
    }

    /// Ends the stream with an error. Messages already received can still be read first.
    pub(crate) fn fail(&self, error: Error) {
        let reason = error.to_string();
        if self.shutdown(Some(error), false) {
            self.ended(Some(&reason));
        }
    }

    /// Ends the stream because its owner asked. Messages not yet read are dropped.
    pub(crate) fn close(&self) {
        if self.shutdown(None, true) {
            self.ended(None);
        }
    }

    /// Waits until the background task has returned, for at most `limit`.
    pub(crate) async fn wait_finished(&self, limit: Duration) {
        let mut finished = self.finished.subscribe();
        let _ = tokio::time::timeout(limit, finished.wait_for(|done| *done)).await;
    }

    /// Marks a new connection open. `None` when the stream has ended meanwhile.
    fn set_open(&self) -> Option<(u64, bool)> {
        let end = lock(&self.end);
        if end.closed {
            return None;
        }
        let mut opened = (0, false);
        self.status.send_modify(|status| {
            opened = (status.generation + 1, status.ever_opened);
            status.generation += 1;
            status.ever_opened = true;
            status.phase = StreamState::Open;
        });
        Some(opened)
    }

    fn set_reconnecting(&self) {
        let end = lock(&self.end);
        if !end.closed {
            self.status
                .send_modify(|status| status.phase = StreamState::Reconnecting);
        }
    }
}

/// Waits until the stream is closing. The watch guard is dropped before this returns, so the
/// future that awaits it stays `Send`.
async fn closing_signal(closing: &mut watch::Receiver<bool>) {
    let _ = closing.wait_for(|closing| *closing).await;
}

/// Sets the `finished` flag when the task returns, however it returns.
struct Finished(Arc<Shared>);

impl Drop for Finished {
    fn drop(&mut self) {
        // The task ends the stream before it returns. If the stream is still alive here, the
        // task panicked, most likely in a callback. Ending the stream makes `next` report it.
        self.0.fail(Error::StreamEnded(StreamEndedError {
            code: ABNORMAL,
            reason: String::new(),
            message: Some("therundown: the stream stopped because its background task panicked".to_string()),
        }));
        self.0.finished.send_replace(true);
    }
}

/// A stream that is ready to connect.
pub(crate) struct Prepared {
    pub(crate) shared: Arc<Shared>,
    runner: Runner,
    receiver: mpsc::Receiver<StreamMessage>,
}

/// Checks the settings and builds a stream, without connecting.
pub(crate) fn prepare(
    client: &Client,
    path: &'static str,
    mut query: Query,
    v1: bool,
    options: StreamOptions,
) -> Result<Prepared> {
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
    let (commands, command_queue) = mpsc::unbounded_channel();
    let (closing, closing_seen) = watch::channel(false);
    let status = Status {
        phase: StreamState::Connecting,
        generation: 0,
        ever_opened: false,
    };
    let shared = Arc::new(Shared {
        options,
        key,
        status: watch::Sender::new(status),
        end: Mutex::new(End::default()),
        closing,
        finished: watch::Sender::new(false),
        commands,
        hooks: Mutex::new(None),
    });
    let runner = Runner {
        shared: shared.clone(),
        hooks: None,
        sender,
        commands: command_queue,
        closing: closing_seen,
        target,
        v1,
    };
    Ok(Prepared {
        shared,
        runner,
        receiver,
    })
}

impl Prepared {
    /// Starts the background task. It returns the receiving end of the message queue.
    pub(crate) fn spawn(self, hooks: Option<Arc<dyn Hooks>>) -> mpsc::Receiver<StreamMessage> {
        let Prepared {
            shared,
            mut runner,
            receiver,
        } = self;
        *lock(&shared.hooks) = hooks.clone();
        runner.hooks = hooks;
        tokio::spawn(runner.run());
        receiver
    }
}

/// Waits until the first connection is open. It returns the error that ended the stream when
/// it never opened.
pub(crate) async fn wait_open(shared: &Shared) -> Result<()> {
    let mut status = shared.status.subscribe();
    let opened = match status
        .wait_for(|status| status.ever_opened || status.phase == StreamState::Closed)
        .await
    {
        // The stream may have opened and failed at once. Then the error waits in `next`.
        Ok(status) => status.ever_opened,
        Err(_) => false,
    };
    if opened {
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
            let mut value = HeaderValue::from_str(key)
                .map_err(|_| Error::invalid("the API key cannot be sent in a header"))?;
            value.set_sensitive(true);
            headers.push((HeaderName::from_static(KEY_HEADER), value));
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
enum Socket {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for Socket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Socket::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Socket {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Socket::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Socket::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Socket::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Socket::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

type Connection = WebSocketStream<Socket>;

/// How one connection, or one attempt at one, ended.
#[derive(Debug, Default)]
pub(crate) struct CloseEvent {
    pub(crate) code: u16,
    pub(crate) reason: String,
    pub(crate) was_open: bool,
    pub(crate) opened_at: Option<Instant>,
    /// Set when the API answered the connection attempt with an error status.
    pub(crate) refusal: Option<Box<ApiError>>,
    /// What went wrong, for the message of a later error. It never holds the key.
    pub(crate) cause: Option<String>,
    /// True when the attempt did not connect in time.
    pub(crate) timed_out: bool,
}

impl CloseEvent {
    fn normal() -> CloseEvent {
        CloseEvent {
            code: NORMAL,
            ..CloseEvent::default()
        }
    }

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
    hooks: Option<Arc<dyn Hooks>>,
    sender: mpsc::Sender<StreamMessage>,
    commands: mpsc::UnboundedReceiver<Command>,
    closing: watch::Receiver<bool>,
    target: Target,
    /// The legacy stream, where a message of an unknown type is a V1 line change.
    v1: bool,
}

impl Runner {
    /// Connects, reads and reconnects until the stream ends.
    async fn run(mut self) {
        let _finished = Finished(self.shared.clone());
        let mut counters = Counters::default();
        loop {
            let event = self.session().await;
            if self.shared.is_closed() {
                return;
            }
            self.shared.set_reconnecting();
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
            let on_close = options.on_close.as_ref();
            match next {
                Err(ending) => {
                    if let Some(on_close) = on_close {
                        on_close(StreamCloseInfo {
                            code,
                            reason,
                            will_reconnect: false,
                            retry_in: Duration::ZERO,
                        });
                    }
                    self.shared.fail(ending);
                    return;
                }
                Ok(delay) => {
                    if let Some(on_close) = on_close {
                        on_close(StreamCloseInfo {
                            code,
                            reason,
                            will_reconnect: true,
                            retry_in: delay,
                        });
                    }
                    tokio::select! {
                        _ = closing_signal(&mut self.closing) => return,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }

    /// Makes one connection and reads it until it ends.
    async fn session(&mut self) -> CloseEvent {
        let dialed = {
            let mut closing = self.closing.clone();
            tokio::select! {
                biased;
                _ = closing_signal(&mut closing) => return CloseEvent::normal(),
                dialed = self.dial() => dialed,
            }
        };
        let mut connection = match dialed {
            Ok(connection) => connection,
            Err(event) => return event,
        };
        let Some((generation, reconnected)) = self.shared.set_open() else {
            close_politely(&mut connection).await;
            return CloseEvent::normal();
        };
        let opened_at = Instant::now();
        if let Some(hooks) = &self.hooks {
            for frame in hooks.connected(generation, reconnected) {
                if !write(&mut connection, frame).await {
                    break;
                }
            }
        }
        if let Some(on_open) = &self.shared.options.on_open {
            on_open(reconnected);
        }
        let mut event = self.read(&mut connection, generation).await;
        event.was_open = true;
        event.opened_at = Some(opened_at);
        event
    }

    /// Makes one connection attempt.
    async fn dial(&self) -> std::result::Result<Connection, CloseEvent> {
        let key = Some(self.shared.key.as_str());
        let limit = self.shared.options.connect_timeout;
        let attempt = async {
            let tcp = TcpStream::connect((self.target.host.as_str(), self.target.port))
                .await
                .map_err(Dial::Io)?;
            // Frames are small and time matters, so they are not held back to be batched.
            let _ = tcp.set_nodelay(true);
            let socket = match &self.target.tls {
                None => Socket::Plain(tcp),
                Some(config) => {
                    let name = ServerName::try_from(self.target.host.clone()).map_err(|_| {
                        Dial::Other("the host name of the base URL is not valid for TLS".to_string())
                    })?;
                    let connector = tokio_rustls::TlsConnector::from(config.clone());
                    Socket::Tls(Box::new(connector.connect(name, tcp).await.map_err(Dial::Io)?))
                }
            };
            let mut request = self
                .target
                .uri
                .as_str()
                .into_client_request()
                .map_err(Dial::WebSocket)?;
            for (name, value) in &self.target.headers {
                request.headers_mut().insert(name.clone(), value.clone());
            }
            // A snapshot can be large, so the library's limits on the size of a message are lifted.
            let config = WebSocketConfig::default()
                .max_message_size(None)
                .max_frame_size(None);
            let (connection, _) = tokio_tungstenite::client_async_with_config(request, socket, Some(config))
                .await
                .map_err(Dial::WebSocket)?;
            Ok(connection)
        };
        let failure = match tokio::time::timeout(limit, attempt).await {
            Ok(Ok(connection)) => return Ok(connection),
            Ok(Err(failure)) => failure,
            Err(_) => {
                return Err(CloseEvent {
                    code: ABNORMAL,
                    reason: "connect_timeout".to_string(),
                    cause: Some(format!("the stream did not connect within {}", human(limit))),
                    timed_out: true,
                    ..CloseEvent::default()
                });
            }
        };
        let cause = match failure {
            // The API answered the request with an error instead of opening the stream.
            Dial::WebSocket(WsError::Http(response)) => {
                let (parts, body) = (*response).into_parts();
                let mut headers = parts.headers;
                redact_headers(&mut headers, key);
                let body = redact(&String::from_utf8_lossy(&body.unwrap_or_default()), key);
                let meta = ResponseMeta {
                    status: parts.status.as_u16(),
                    headers,
                    body: Bytes::from(body),
                    retries: 0,
                };
                let mut refusal = ApiError::from_response(meta, "GET", self.target.path);
                refusal.message = redact(&refusal.message, key);
                return Err(CloseEvent {
                    code: ABNORMAL,
                    refusal: Some(Box::new(refusal)),
                    ..CloseEvent::default()
                });
            }
            Dial::WebSocket(err) => err.to_string(),
            Dial::Io(err) => err.to_string(),
            Dial::Other(text) => text,
        };
        // An error can quote the address, which holds the key when it is sent in the query.
        Err(CloseEvent::abnormal(redact(&cause, key)))
    }

    /// Delivers the messages of one connection until it ends.
    async fn read(&mut self, connection: &mut Connection, generation: u64) -> CloseEvent {
        let timeout = self.shared.options.heartbeat_timeout;
        let mut deadline = timeout.map(|timeout| Instant::now() + timeout);
        let mut closing = self.closing.clone();
        loop {
            let silence = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = closing_signal(&mut closing) => {
                    close_politely(connection).await;
                    return CloseEvent::normal();
                }
                command = self.commands.recv() => {
                    // The sender lives in the shared state, which this task holds, so there is
                    // always a command or a wait.
                    let Some(command) = command else { return CloseEvent::normal() };
                    // A frame meant for an earlier connection is dropped.
                    if command.generation == generation && !write(connection, command.text).await {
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
                                return CloseEvent::normal();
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
        if let Some(hooks) = &self.hooks {
            hooks.frame(&head, &message);
        }
        if matches!(message, StreamMessage::Heartbeat(_)) && !self.shared.options.heartbeats {
            return true;
        }
        match self.sender.try_send(message) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                self.shared
                    .fail(Error::StreamBufferOverflow(self.shared.options.buffer));
                false
            }
            // The handle is gone, so nobody is reading.
            Err(TrySendError::Closed(_)) => {
                self.shared.close();
                false
            }
        }
    }
}

/// Why a connection attempt failed.
enum Dial {
    Io(std::io::Error),
    WebSocket(WsError),
    Other(String),
}

/// Sends one text frame. It reports whether the frame was written.
async fn write(connection: &mut Connection, text: String) -> bool {
    matches!(
        tokio::time::timeout(WRITE_TIMEOUT, connection.send(Message::text(text))).await,
        Ok(Ok(()))
    )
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
    let healthy = event.was_open
        && event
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
            return Err(refused(event));
        }
        if let Some(wait) = refusal.response.retry_after() {
            if wait > MAX_UPGRADE_RETRY_AFTER {
                return Err(refused(event));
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
        let immediate =
            event.reason.ends_with(":reconnect_normally") || event.reason.starts_with("server_draining");
        if immediate && event.was_open {
            Duration::from_secs_f64(random * 0.25)
        } else {
            backoff(counters.closes, options.initial_delay, options.max_delay, random)
        }
    }))
}

fn refused(event: CloseEvent) -> Error {
    match event.refusal {
        Some(refusal) => Error::Api(refusal),
        None => closed_error(event, false, 0),
    }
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
    use http::HeaderMap;

    fn options() -> StreamOptions {
        StreamOptions::default()
    }

    fn opened(reason: &str, code: u16, age: Duration, now: Instant) -> CloseEvent {
        CloseEvent {
            code,
            reason: reason.to_string(),
            was_open: true,
            opened_at: Some(now - age),
            ..CloseEvent::default()
        }
    }

    fn refusal(status: u16, headers: &[(&str, &str)], body: &str) -> CloseEvent {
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
        CloseEvent {
            code: ABNORMAL,
            refusal: Some(Box::new(ApiError::from_response(meta, "GET", "/api/v2/ws"))),
            ..CloseEvent::default()
        }
    }

    fn now() -> Instant {
        Instant::now() + Duration::from_secs(3600)
    }

    #[test]
    fn a_lost_connection_backs_off_and_doubles() {
        let now = now();
        let mut counters = Counters::default();
        let mut waits = Vec::new();
        for _ in 0..8 {
            let event = opened("", ABNORMAL, Duration::from_millis(100), now);
            waits.push(after_close(&options(), event, true, &mut counters, now, 0.5).unwrap());
        }
        let millis: Vec<u128> = waits.iter().map(Duration::as_millis).collect();
        assert_eq!(millis, [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000]);
    }

    #[test]
    fn jitter_spreads_the_wait_by_a_quarter() {
        let now = now();
        let wait = |random: f64| {
            let event = opened("", ABNORMAL, Duration::ZERO, now);
            after_close(&options(), event, true, &mut Counters::default(), now, random).unwrap()
        };
        assert_eq!(wait(0.0), Duration::from_millis(375));
        assert_eq!(wait(0.5), Duration::from_millis(500));
        assert!(wait(0.999_999) < Duration::from_millis(625) && wait(0.999_999) > Duration::from_millis(624));
    }

    #[test]
    fn a_healthy_connection_starts_the_count_again() {
        let now = now();
        let mut counters = Counters::default();
        for _ in 0..4 {
            let event = opened("", ABNORMAL, Duration::from_secs(1), now);
            after_close(&options(), event, true, &mut counters, now, 0.5).unwrap();
        }
        // The fifth connection stayed open for the stable time, so its loss counts as the first.
        let event = opened("", ABNORMAL, Duration::from_secs(5), now);
        let wait = after_close(&options(), event, true, &mut counters, now, 0.5).unwrap();
        assert_eq!(wait, Duration::from_millis(500));
        assert_eq!((counters.closes, counters.failed), (1, 0));
    }

    #[test]
    fn a_reconnect_the_server_asked_for_is_immediate() {
        let now = now();
        for reason in [
            "max_lifetime:reconnect_normally",
            "server_draining",
            "server_draining:reconnect_normally",
        ] {
            let event = opened(reason, 1001, Duration::from_secs(60), now);
            let wait = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap();
            assert_eq!(wait, Duration::from_millis(125), "{reason}");
        }
        // The same reason on an attempt that never opened backs off.
        let event = CloseEvent {
            code: 1001,
            reason: "server_draining".to_string(),
            ..CloseEvent::default()
        };
        let wait = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap();
        assert_eq!(wait, Duration::from_millis(500));
    }

    #[test]
    fn a_reason_that_says_do_not_reconnect_ends_the_stream() {
        let now = now();
        for reason in [
            "quota_exceeded:do_not_reconnect_until_reset",
            "account_suspended:do_not_reconnect",
            "credential_revoked:do_not_reconnect",
        ] {
            let event = opened(reason, 1008, Duration::from_secs(60), now);
            let err = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap_err();
            let Error::StreamEnded(ended) = &err else {
                panic!("{reason}: {err:?}")
            };
            assert_eq!((ended.code, ended.reason.as_str()), (1008, reason));
            assert_eq!(
                err.to_string(),
                format!("therundown: the stream closed with code 1008 ({reason}) and will not reconnect")
            );
        }
    }

    #[test]
    fn reconnect_turned_off_ends_the_stream_on_the_first_close() {
        let now = now();
        let options = StreamOptions {
            reconnect: false,
            ..options()
        };
        let event = opened("", ABNORMAL, Duration::from_secs(60), now);
        let err = after_close(&options, event, true, &mut Counters::default(), now, 0.5).unwrap_err();
        assert_eq!(
            err.to_string(),
            "therundown: the stream closed with code 1006 and will not reconnect"
        );

        // Before the first connection it is a connection error.
        let event = CloseEvent::abnormal("connection refused");
        let err = after_close(&options, event, false, &mut Counters::default(), now, 0.5).unwrap_err();
        assert!(err.is_connection(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "therundown: could not open the stream: connection refused. Check the API key and that the plan \
             includes WebSocket access."
        );
    }

    #[test]
    fn the_first_connection_gets_five_attempts() {
        let now = now();
        let mut counters = Counters::default();
        for attempt in 1..=4 {
            let event = CloseEvent::abnormal("connection refused");
            assert!(
                after_close(&options(), event, false, &mut counters, now, 0.5).is_ok(),
                "attempt {attempt}"
            );
        }
        let event = CloseEvent {
            timed_out: true,
            ..CloseEvent::abnormal("the stream did not connect within 15s")
        };
        let err = after_close(&options(), event, false, &mut counters, now, 0.5).unwrap_err();
        assert!(err.is_timeout(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "therundown: could not open the stream after 5 attempts: the stream did not connect within 15s. Check \
             the API key and that the plan includes WebSocket access."
        );
    }

    #[test]
    fn a_stream_that_was_open_keeps_trying_unless_a_limit_is_set() {
        let now = now();
        let mut counters = Counters::default();
        for _ in 0..200 {
            let event = CloseEvent::abnormal("connection refused");
            assert!(after_close(&options(), event, true, &mut counters, now, 0.5).is_ok());
        }

        let limited = StreamOptions {
            max_attempts: Some(3),
            ..options()
        };
        let mut counters = Counters::default();
        for _ in 0..2 {
            let event = opened("going away", 1001, Duration::from_millis(10), now);
            assert!(after_close(&limited, event, true, &mut counters, now, 0.5).is_ok());
        }
        let event = opened("going away", 1001, Duration::from_millis(10), now);
        let err = after_close(&limited, event, true, &mut counters, now, 0.5).unwrap_err();
        let Error::StreamEnded(ended) = &err else {
            panic!("{err:?}")
        };
        assert_eq!((ended.code, ended.reason.as_str()), (1001, "going away"));
        assert_eq!(
            err.to_string(),
            "therundown: the stream closed with code 1001 (going away) and could not be restored in 3 attempts"
        );

        // One attempt is counted in the singular.
        let once = StreamOptions {
            max_attempts: Some(1),
            ..options()
        };
        let event = CloseEvent {
            was_open: true,
            opened_at: Some(now),
            ..CloseEvent::abnormal("reset by peer")
        };
        let err = after_close(&once, event, true, &mut Counters::default(), now, 0.5).unwrap_err();
        assert_eq!(
            err.to_string(),
            "therundown: the stream closed with code 1006 and could not be restored in 1 attempt: reset by peer"
        );
    }

    #[test]
    fn a_refused_connection() {
        let now = now();
        // The key or the plan is the problem: trying again cannot help.
        for status in [400, 401, 403, 404] {
            let event = refusal(status, &[], r#"{"message":"no"}"#);
            let err = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap_err();
            assert_eq!(err.status(), Some(status));
        }
        // The server's trouble passes.
        for status in [408, 500, 502, 503, 504] {
            let event = refusal(status, &[], "");
            let wait = after_close(&options(), event, false, &mut Counters::default(), now, 0.5).unwrap();
            assert_eq!(wait, Duration::from_millis(500), "{status}");
        }
        // Over the connection limit on the first connection: it will not fix itself.
        let event = refusal(
            429,
            &[("retry-after", "1")],
            r#"{"message":"too many connections"}"#,
        );
        let err = after_close(&options(), event, false, &mut Counters::default(), now, 0.5).unwrap_err();
        assert!(err.is_rate_limit());
        // Later, a 429 is waited out as the server asks.
        let event = refusal(
            429,
            &[("retry-after", "2")],
            r#"{"message":"rate limit exceeded"}"#,
        );
        let wait = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap();
        assert_eq!(wait, Duration::from_millis(2125));
        // A data point limit does not pass by waiting a little.
        let event = refusal(
            429,
            &[("retry-after", "2")],
            r#"{"message":"daily data point limit reached"}"#,
        );
        let err = after_close(&options(), event, true, &mut Counters::default(), now, 0.5).unwrap_err();
        assert!(err.is_rate_limit());
        // A wait the server asks for is honored up to two minutes.
        let event = refusal(503, &[("retry-after", "120")], "");
        let wait = after_close(&options(), event, true, &mut Counters::default(), now, 0.0).unwrap();
        assert_eq!(wait, Duration::from_secs(120));
        let event = refusal(503, &[("retry-after", "121")], "");
        let err = after_close(&options(), event, true, &mut Counters::default(), now, 0.0).unwrap_err();
        assert_eq!(err.status(), Some(503));
    }

    #[test]
    fn a_refusal_ends_the_stream_when_attempts_run_out() {
        let now = now();
        let mut counters = Counters::default();
        for _ in 0..4 {
            assert!(after_close(&options(), refusal(503, &[], ""), false, &mut counters, now, 0.5).is_ok());
        }
        let err = after_close(&options(), refusal(503, &[], ""), false, &mut counters, now, 0.5).unwrap_err();
        assert_eq!(err.status(), Some(503));
    }
}
