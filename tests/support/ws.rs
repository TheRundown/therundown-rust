//! A local WebSocket server that a test drives by hand. The test decides whether a connection
//! request is accepted, sends frames to the client, reads what the client sent, and ends
//! connections with or without a close frame.

use std::future::Future;
use std::panic::Location;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use therundown::stream::StreamMessage;
use therundown::{Error, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use super::server::{read_request, Reply, Seen};

type Refuse = dyn Fn(usize, &Seen) -> Option<Reply> + Send + Sync;

/// How the server treats the connections that follow.
#[derive(Clone, Default)]
struct Settings {
    refuse: Option<Arc<Refuse>>,
    accept_delay: Duration,
    hold_after_close: bool,
}

#[derive(Default)]
struct State {
    requests: Mutex<Vec<Seen>>,
    settings: Mutex<Settings>,
}

/// A running WebSocket test server. It takes no new connection once it is dropped.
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
        let state = Arc::new(State::default());
        let (sender, accepted) = mpsc::unbounded_channel();
        let shared = state.clone();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, shared.clone(), sender.clone()));
            }
        });
        WsServer {
            url,
            state,
            accepted: tokio::sync::Mutex::new(accepted),
            task,
        }
    }

    /// Sets a function that may answer a connection request with an HTTP response instead of
    /// opening a stream. It gets the number of the request, from 1, and the request.
    pub fn refuse(&self, refuse: impl Fn(usize, &Seen) -> Option<Reply> + Send + Sync + 'static) {
        self.state.settings.lock().unwrap().refuse = Some(Arc::new(refuse));
    }

    /// Makes the server keep the TCP connection open after the close handshake, as some servers
    /// and proxies do.
    pub fn hold_after_close(&self) {
        self.state.settings.lock().unwrap().hold_after_close = true;
    }

    /// Makes the server wait before it accepts a connection, so that a test can act while the
    /// client is still connecting.
    pub fn delay_accept(&self, delay: Duration) {
        self.state.settings.lock().unwrap().accept_delay = delay;
    }

    /// A client builder with this server's address and the test key.
    pub fn builder(&self) -> therundown::ClientBuilder {
        super::builder(&self.url)
    }

    pub fn client(&self) -> therundown::Client {
        super::client(&self.url)
    }

    /// The next connection the server accepted.
    #[track_caller]
    pub fn next(&self) -> impl Future<Output = WsConn> + '_ {
        within(async { self.accepted.lock().await.recv().await.unwrap() })
    }

    /// Checks that no further connection is accepted for a short while.
    pub async fn expect_no_connection(&self) {
        let next = self.next();
        assert!(timeout(Duration::from_millis(150), next).await.is_err());
    }

    /// How many connection requests arrived, accepted or refused.
    pub fn request_count(&self) -> usize {
        self.state.requests.lock().unwrap().len()
    }

    /// The nth connection request, from 0.
    pub fn request(&self, n: usize) -> Seen {
        self.state.requests.lock().unwrap()[n].clone()
    }
}

impl Drop for WsServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The server's end of one connection. It stays open when a test lets go of this.
pub struct WsConn {
    /// The messages to send. `None` drops the connection.
    commands: mpsc::UnboundedSender<Option<Message>>,
    received: mpsc::UnboundedReceiver<String>,
    ended: oneshot::Receiver<Option<u16>>,
    hung_up: oneshot::Receiver<()>,
}

impl WsConn {
    /// Sends a text frame for a string and a binary frame for bytes.
    pub fn send(&self, message: impl Into<Message>) {
        self.commands.send(Some(message.into())).unwrap();
    }

    /// Ends the connection with a close frame.
    pub fn close(&self, code: u16, reason: &str) {
        self.send(Message::Close(Some(CloseFrame {
            code: code.into(),
            reason: reason.into(),
        })));
    }

    /// Ends the connection without a close frame.
    pub fn drop_connection(&self) {
        self.commands.send(None).unwrap();
    }

    /// The next frame the client sent.
    #[track_caller]
    pub fn expect(&mut self) -> impl Future<Output = Value> + '_ {
        within(async { serde_json::from_str(&self.received.recv().await.unwrap()).unwrap() })
    }

    /// Checks that the client sends no frame for a short while.
    pub async fn expect_nothing(&mut self) {
        if let Ok(Some(text)) = timeout(Duration::from_millis(100), self.received.recv()).await {
            panic!("the client sent {text}, want nothing");
        }
    }

    /// Waits for the connection to end. It gives the close code the client sent, or `None` when
    /// the client sent no close frame. Call it once.
    #[track_caller]
    pub fn close_status(&mut self) -> impl Future<Output = Option<u16>> + '_ {
        within(async { (&mut self.ended).await.unwrap() })
    }

    /// Waits until the client has closed the TCP connection. It needs `hold_after_close`,
    /// because otherwise the server closes the connection first.
    #[track_caller]
    pub fn hung_up(&mut self) -> impl Future<Output = ()> + '_ {
        within(async { (&mut self.hung_up).await.unwrap() })
    }
}

/// Answers one connection request, then runs the connection.
async fn serve(mut stream: TcpStream, state: Arc<State>, accepted: mpsc::UnboundedSender<WsConn>) {
    let Some(request) = read_request(&mut stream, &mut Vec::new()).await else {
        return;
    };
    let number = {
        let mut requests = state.requests.lock().unwrap();
        requests.push(request.clone());
        requests.len()
    };
    let settings = state.settings.lock().unwrap().clone();
    if let Some(reply) = settings.refuse.and_then(|refuse| refuse(number, &request)) {
        let _ = stream
            .write_all(&reply.header("Connection", "close").encode())
            .await;
        return;
    }

    sleep(settings.accept_delay).await;
    let key = request.header("sec-websocket-key").unwrap_or_default();
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        derive_accept_key(key.as_bytes())
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
    let (commands_sender, mut commands) = mpsc::unbounded_channel();
    let (received_sender, received) = mpsc::unbounded_channel();
    let (ended_sender, ended) = oneshot::channel();
    let (hung_up_sender, hung_up) = oneshot::channel();
    let _ = accepted.send(WsConn {
        commands: commands_sender,
        received,
        ended,
        hung_up,
    });

    let mut code = None;
    loop {
        tokio::select! {
            Some(command) = commands.recv() => {
                let Some(message) = command else { break };
                if socket.send(message).await.is_err() {
                    break;
                }
            }
            frame = socket.next() => match frame {
                Some(Ok(Message::Text(text))) => drop(received_sender.send(text.to_string())),
                Some(Ok(Message::Close(frame))) => {
                    code = Some(frame.map_or(1005, |frame| frame.code.into()));
                    break;
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
        }
    }
    // The library has queued the answer to the client's close frame, when one is owed.
    let _ = socket.flush().await;
    let _ = ended_sender.send(code);
    if settings.hold_after_close {
        while matches!(socket.get_mut().read(&mut [0; 256]).await, Ok(1..)) {}
        let _ = hung_up_sender.send(());
    }
}

/// What a future gives. It fails the test when that takes far longer than it should.
#[track_caller]
pub fn within<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let caller = Location::caller();
    async move {
        match timeout(Duration::from_secs(10), future).await {
            Ok(value) => value,
            Err(_) => panic!("nothing happened in time at {caller}"),
        }
    }
}

/// Waits until something is so.
#[track_caller]
pub fn until(is_so: impl Fn() -> bool) -> impl Future<Output = ()> {
    within(async move {
        while !is_so() {
            sleep(Duration::from_millis(2)).await;
        }
    })
}

/// What the `next` of a stream gives.
type Next = Option<Result<StreamMessage>>;

/// The next message of a stream. Anything else fails the test.
#[track_caller]
pub fn message(next: impl Future<Output = Next>) -> impl Future<Output = StreamMessage> {
    let caller = Location::caller();
    let next = within(next);
    async move {
        match next.await {
            Some(Ok(message)) => message,
            other => panic!("want a message at {caller}, got {other:?}"),
        }
    }
}

/// The error that ends a stream. Anything else fails the test.
#[track_caller]
pub fn error(next: impl Future<Output = Next>) -> impl Future<Output = Error> {
    let caller = Location::caller();
    let next = within(next);
    async move {
        match next.await {
            Some(Err(err)) => err,
            other => panic!("want an error at {caller}, got {other:?}"),
        }
    }
}
