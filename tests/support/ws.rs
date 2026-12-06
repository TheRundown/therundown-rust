//! A local WebSocket server that a test drives by hand. The test decides whether each
//! connection request is accepted or refused, sends frames to the client, reads what the client
//! sent, and ends connections with or without a close frame.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use therundown::stream::{MultiplexedStream, Stream, StreamMessage};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use super::server::{read_request, Reply, Seen};
use super::TEST_KEY;

/// How long a test waits for something that should happen at once.
pub const WAIT: Duration = Duration::from_secs(10);

type Refuse = dyn Fn(usize, &Seen) -> Option<Reply> + Send + Sync;

struct State {
    requests: Mutex<Vec<Seen>>,
    refuse: Mutex<Option<Arc<Refuse>>>,
    hold_after_close: AtomicBool,
    accept_delay: Mutex<Duration>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

/// A running WebSocket test server. It stops, and ends every connection, when it is dropped.
pub struct WsServer {
    /// The origin to give a client as its base URL, such as `http://127.0.0.1:41234`.
    pub url: String,
    state: Arc<State>,
    accepted: tokio::sync::Mutex<mpsc::UnboundedReceiver<WsConn>>,
    task: JoinHandle<()>,
}

impl WsServer {
    pub async fn start() -> WsServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free local port");
        let url = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(State {
            requests: Mutex::new(Vec::new()),
            refuse: Mutex::new(None),
            hold_after_close: AtomicBool::new(false),
            accept_delay: Mutex::new(Duration::ZERO),
            tasks: Mutex::new(Vec::new()),
        });
        let (accepted_tx, accepted) = mpsc::unbounded_channel();
        let shared = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let connection = tokio::spawn(serve(stream, shared.clone(), accepted_tx.clone()));
                shared.tasks.lock().unwrap().push(connection);
            }
        });
        WsServer {
            url,
            state,
            accepted: tokio::sync::Mutex::new(accepted),
            task,
        }
    }

    /// Sets a function that may answer a connection request itself, with an HTTP response,
    /// instead of opening a stream. It gets the number of the request, from 1, and the request.
    /// `None` accepts the connection. A reply with `hang_up` closes the connection without an
    /// answer, and `after` delays the answer.
    pub fn refuse<F>(&self, refuse: F)
    where
        F: Fn(usize, &Seen) -> Option<Reply> + Send + Sync + 'static,
    {
        *self.state.refuse.lock().unwrap() = Some(Arc::new(refuse));
    }

    /// Makes the server keep the TCP connection open after the close handshake, as some
    /// servers and proxies do. By default it closes the connection.
    pub fn hold_after_close(&self, hold: bool) {
        self.state.hold_after_close.store(hold, Ordering::SeqCst);
    }

    /// Makes the server wait this long before it accepts a connection, so that a test can act
    /// while the client is still connecting.
    pub fn delay_accept(&self, delay: Duration) {
        *self.state.accept_delay.lock().unwrap() = delay;
    }

    /// A client that talks to this server with the test key.
    pub fn client(&self) -> therundown::Client {
        self.builder().build().expect("a valid test client")
    }

    /// A client builder with this server's address and the test key, for a test that sets more.
    pub fn builder(&self) -> therundown::ClientBuilder {
        therundown::Client::builder()
            .api_key(TEST_KEY)
            .base_url(&self.url)
            .max_retries(0)
    }

    /// The next connection the server accepted. It panics when none arrives in time.
    pub async fn next(&self) -> WsConn {
        let mut accepted = self.accepted.lock().await;
        match tokio::time::timeout(WAIT, accepted.recv()).await {
            Ok(Some(connection)) => connection,
            _ => panic!("no connection arrived"),
        }
    }

    /// Checks that no further connection is accepted for a short while.
    pub async fn expect_no_connection(&self) {
        let mut accepted = self.accepted.lock().await;
        if let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(150), accepted.recv()).await {
            panic!("a connection arrived, want none");
        }
    }

    /// How many connection requests arrived, accepted or refused.
    pub fn request_count(&self) -> usize {
        self.state.requests.lock().unwrap().len()
    }

    /// The nth connection request, from 0.
    pub fn request(&self, n: usize) -> Seen {
        let requests = self.state.requests.lock().unwrap();
        match requests.get(n) {
            Some(request) => request.clone(),
            None => panic!(
                "only {} connection requests arrived, want request {n}",
                requests.len()
            ),
        }
    }

    /// Waits until at least `count` connection requests have arrived.
    pub async fn wait_for_requests(&self, count: usize) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while self.request_count() < count {
            assert!(
                tokio::time::Instant::now() < deadline,
                "only {} connection requests arrived, want {count}",
                self.request_count()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

impl Drop for WsServer {
    fn drop(&mut self) {
        self.task.abort();
        for task in self.state.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

enum Command {
    Send(String),
    Ping,
    Close(u16, String),
    Drop,
}

/// How a connection ended, as the server saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Ending {
    /// The connection is over.
    done: bool,
    /// The close code the client sent, when it sent a close frame.
    code: Option<u16>,
    /// The client closed the TCP connection.
    hung_up: bool,
}

/// The server's end of one connection.
pub struct WsConn {
    commands: mpsc::UnboundedSender<Command>,
    received: mpsc::UnboundedReceiver<String>,
    ending: watch::Receiver<Ending>,
}

impl WsConn {
    /// Sends a text frame to the client.
    pub fn send(&self, text: impl Into<String>) {
        self.commands
            .send(Command::Send(text.into()))
            .expect("the connection is open");
    }

    /// Sends a JSON value to the client as a text frame.
    pub fn send_json(&self, value: &Value) {
        self.send(value.to_string());
    }

    /// Sends a ping frame to the client.
    pub fn ping(&self) {
        self.commands.send(Command::Ping).expect("the connection is open");
    }

    /// Ends the connection from the server's side with a close frame.
    pub fn close(&self, code: u16, reason: &str) {
        let _ = self.commands.send(Command::Close(code, reason.to_string()));
    }

    /// Ends the connection from the server's side without a close frame.
    pub fn drop_connection(&self) {
        let _ = self.commands.send(Command::Drop);
    }

    /// The next frame the client sent, as JSON. It panics when none arrives in time.
    pub async fn expect(&mut self) -> Value {
        let text = match tokio::time::timeout(WAIT, self.received.recv()).await {
            Ok(Some(text)) => text,
            _ => panic!("the client sent nothing"),
        };
        match serde_json::from_str::<Value>(&text) {
            Ok(value) if value.is_object() => value,
            _ => panic!("the client sent {text:?}, which is not a JSON object"),
        }
    }

    /// Checks that the client sends no frame for a short while.
    pub async fn expect_nothing(&mut self) {
        if let Ok(Some(text)) = tokio::time::timeout(Duration::from_millis(100), self.received.recv()).await {
            panic!("the client sent {text}, want nothing");
        }
    }

    /// Waits for the connection to end and returns the close code the client sent, or `None`
    /// when it sent no close frame.
    pub async fn close_status(&mut self) -> Option<u16> {
        match tokio::time::timeout(WAIT, self.ending.wait_for(|ending| ending.done)).await {
            Ok(Ok(ending)) => ending.code,
            _ => panic!("the connection did not end"),
        }
    }

    /// Waits until the client has closed the TCP connection. It needs `hold_after_close`,
    /// because otherwise the server closes the connection first.
    pub async fn hung_up(&mut self) {
        match tokio::time::timeout(WAIT, self.ending.wait_for(|ending| ending.hung_up)).await {
            Ok(Ok(_)) => {}
            _ => panic!("the client did not close the connection"),
        }
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        408 => "Request Timeout",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Status",
    }
}

/// Answers one connection request, then runs the connection.
async fn serve(mut stream: TcpStream, state: Arc<State>, accepted: mpsc::UnboundedSender<WsConn>) {
    let mut buffer = Vec::new();
    let Some(request) = read_request(&mut stream, &mut buffer).await else {
        return;
    };
    let (number, refuse) = {
        let mut requests = state.requests.lock().unwrap();
        requests.push(request.clone());
        (requests.len(), state.refuse.lock().unwrap().clone())
    };
    if let Some(reply) = refuse.and_then(|refuse| refuse(number, &request)) {
        if let Some(delay) = reply.delay {
            tokio::time::sleep(delay).await;
        }
        if reply.hang_up {
            return;
        }
        let mut response = format!(
            "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
            reply.status,
            reason_phrase(reply.status),
            reply.body.len()
        )
        .into_bytes();
        for (name, value) in &reply.headers {
            response.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        response.extend_from_slice(b"\r\n");
        response.extend_from_slice(&reply.body);
        // One write, so the client gets the head and the body together.
        let _ = stream.write_all(&response).await;
        let _ = stream.shutdown().await;
        return;
    }

    let delay = *state.accept_delay.lock().unwrap();
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    let key = request.header("sec-websocket-key").unwrap_or_default();
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        derive_accept_key(key.as_bytes())
    );
    if stream.write_all(response.as_bytes()).await.is_err() {
        return;
    }
    let socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
    let (commands_tx, commands) = mpsc::unbounded_channel();
    let (received_tx, received) = mpsc::unbounded_channel();
    let (ending_tx, ending) = watch::channel(Ending::default());
    if accepted
        .send(WsConn {
            commands: commands_tx,
            received,
            ending,
        })
        .is_err()
    {
        return;
    }
    run(socket, commands, received_tx, ending_tx, &state).await;
}

async fn run(
    mut socket: WebSocketStream<TcpStream>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    received: mpsc::UnboundedSender<String>,
    ending: watch::Sender<Ending>,
    state: &State,
) {
    let mut code = None;
    let mut handle_alive = true;
    let mut handshake_done = false;
    loop {
        tokio::select! {
            command = commands.recv(), if handle_alive => match command {
                Some(Command::Send(text)) => {
                    if socket.send(Message::text(text)).await.is_err() {
                        break;
                    }
                }
                Some(Command::Ping) => {
                    if socket.send(Message::Ping(Default::default())).await.is_err() {
                        break;
                    }
                }
                Some(Command::Close(close_code, reason)) => {
                    let frame = CloseFrame { code: CloseCode::from(close_code), reason: reason.into() };
                    if socket.send(Message::Close(Some(frame))).await.is_err() {
                        break;
                    }
                }
                Some(Command::Drop) => break,
                // The test let go of its handle. The connection stays open.
                None => handle_alive = false,
            },
            frame = socket.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let _ = received.send(text.as_str().to_string());
                }
                Some(Ok(Message::Close(frame))) => {
                    code = Some(frame.map(|frame| u16::from(frame.code)).unwrap_or(1005));
                    // Sends the answer to the client's close frame, when one is owed.
                    let _ = socket.flush().await;
                    handshake_done = true;
                    break;
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
        }
    }
    ending.send_modify(|ending| {
        ending.done = true;
        ending.code = code;
    });
    if handshake_done && state.hold_after_close.load(Ordering::SeqCst) {
        // Keep the TCP connection open until the client closes it.
        let mut scratch = [0u8; 256];
        while let Ok(read) = socket.get_mut().read(&mut scratch).await {
            if read == 0 {
                break;
            }
        }
        ending.send_modify(|ending| ending.hung_up = true);
    }
}

/// What the tests need of a stream.
pub trait Reader {
    fn read(&self) -> impl Future<Output = Option<therundown::Result<StreamMessage>>> + Send;
}

impl Reader for Stream {
    fn read(&self) -> impl Future<Output = Option<therundown::Result<StreamMessage>>> + Send {
        self.next()
    }
}

impl Reader for MultiplexedStream {
    fn read(&self) -> impl Future<Output = Option<therundown::Result<StreamMessage>>> + Send {
        self.next()
    }
}

/// The next message of a stream. It panics when none arrives in time or the stream ends.
pub async fn next_message(stream: &impl Reader) -> StreamMessage {
    match tokio::time::timeout(WAIT, stream.read()).await {
        Ok(Some(Ok(message))) => message,
        Ok(Some(Err(err))) => panic!("the stream ended: {err}"),
        Ok(None) => panic!("the stream is over"),
        Err(_) => panic!("no message arrived"),
    }
}

/// Reads a stream until it yields its error. It returns the error and the messages that came
/// before it, and panics when the stream does not end in time or ends without an error.
pub async fn next_error(stream: &impl Reader) -> (therundown::Error, Vec<StreamMessage>) {
    let mut before = Vec::new();
    let read = async {
        loop {
            match stream.read().await {
                Some(Ok(message)) => before.push(message),
                Some(Err(err)) => return Some(err),
                None => return None,
            }
        }
    };
    match tokio::time::timeout(WAIT, read).await {
        Ok(Some(err)) => (err, before),
        Ok(None) => panic!("the stream ended without an error"),
        Err(_) => panic!("the stream did not end"),
    }
}

/// Checks that a stream yields nothing for a short while.
pub async fn expect_no_message(stream: &impl Reader) {
    match tokio::time::timeout(Duration::from_millis(100), stream.read()).await {
        Err(_) => {}
        Ok(Some(Ok(message))) => panic!("a {} message arrived, want none", message.message_type()),
        Ok(Some(Err(err))) => panic!("the stream ended: {err}"),
        Ok(None) => panic!("the stream is over"),
    }
}

/// One entry of `tests/data/stream_frames.json`: a frame captured from the live API.
#[derive(Debug, Clone)]
pub struct CapturedFrame {
    pub name: String,
    /// The stream the frame came from: `markets`, `multiplexed` or `v1`.
    pub stream: String,
    /// What the frame is, such as `market_price`, `delta.play` or `snapshot.events`.
    pub kind: String,
    /// The frame as one line of JSON.
    pub text: String,
    pub value: Value,
}

/// Every captured frame, in file order.
pub fn captured_frames() -> Vec<CapturedFrame> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/stream_frames.json");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    let file: Value = serde_json::from_str(&text).expect("stream_frames.json is JSON");
    file["frames"]
        .as_array()
        .expect("frames")
        .iter()
        .map(|entry| CapturedFrame {
            name: entry["name"].as_str().expect("name").to_string(),
            stream: entry["stream"].as_str().expect("stream").to_string(),
            kind: entry["kind"].as_str().expect("kind").to_string(),
            text: entry["frame"].to_string(),
            value: entry["frame"].clone(),
        })
        .collect()
}

/// A captured frame by name, as one line of JSON.
pub fn frame(name: &str) -> String {
    match captured_frames().into_iter().find(|frame| frame.name == name) {
        Some(frame) => frame.text,
        None => panic!("no captured frame named {name:?}"),
    }
}
