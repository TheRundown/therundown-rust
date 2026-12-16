//! A small HTTP/1.1 server on a local port. A test gives it a function that answers each
//! request, and reads back what the server saw.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::task::JoinHandle;

pub const SPORTS_BODY: &str = r#"{"sports":[{"sport_id":4,"sport_name":"NBA"}]}"#;
pub const KEY_HEADER: &str = "x-therundown-key";

/// One request as the server saw it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: String,
    /// The path exactly as sent, still percent-encoded.
    pub path: String,
    /// The query string exactly as sent, without the question mark.
    pub raw_query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// When the request arrived.
    pub at: Instant,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.header_values(name).first().copied()
    }

    pub fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect()
    }

    /// The query as decoded name and value pairs, in the order sent.
    pub fn query(&self) -> Vec<(String, String)> {
        self.raw_query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(name, value)| (percent_decode(name), percent_decode(value)))
            .collect()
    }

    pub fn query_values(&self, name: &str) -> Vec<String> {
        self.query()
            .into_iter()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| v)
            .collect()
    }

    /// The path and query as sent: what a proxy would echo.
    pub fn target(&self) -> String {
        format!("{}?{}", self.path, self.raw_query)
    }
}

fn percent_decode(text: &str) -> String {
    let mut bytes = text.bytes();
    let mut out = Vec::new();
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let hex: Vec<u8> = bytes.by_ref().take(2).collect();
                u8::from_str_radix(std::str::from_utf8(&hex).unwrap(), 16).expect("two hex digits")
            }
            other => other,
        });
    }
    String::from_utf8(out).expect("UTF-8")
}

/// The answer to one request.
#[derive(Debug, Clone, Default)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// Wait this long before answering.
    pub delay: Duration,
    /// Close the connection without answering.
    pub hang_up: bool,
}

impl Reply {
    pub fn status(status: u16) -> Reply {
        Reply {
            status,
            ..Reply::default()
        }
    }

    pub fn json(status: u16, body: impl Into<Vec<u8>>) -> Reply {
        Reply {
            body: body.into(),
            ..Reply::status(status)
        }
        .header("Content-Type", "application/json")
    }

    pub fn hang_up() -> Reply {
        Reply {
            hang_up: true,
            ..Reply::default()
        }
    }

    pub fn header(mut self, name: &str, value: impl Into<String>) -> Reply {
        self.headers.push((name.to_string(), value.into()));
        self
    }

    pub fn after(mut self, delay: Duration) -> Reply {
        self.delay = delay;
        self
    }

    /// The answer as it is sent. A reply that sets its own Content-Length keeps it, so a test
    /// can promise more than the body holds.
    pub fn encode(&self) -> Vec<u8> {
        let mut head = format!("HTTP/1.1 {} Status\r\n", self.status);
        for (name, value) in &self.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if !head.contains("Content-Length") {
            head.push_str(&format!("Content-Length: {}\r\n", self.body.len()));
        }
        [head.as_bytes(), b"\r\n", &self.body].concat()
    }
}

type Handler = dyn Fn(&Seen, usize) -> Reply + Send + Sync;

/// A running test server. It stops when it is dropped.
pub struct TestServer {
    /// The origin to give a client as its base URL, such as `http://127.0.0.1:41234`.
    pub url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}

impl TestServer {
    /// Starts a server. `handler` gets each request and its number, from 1, and returns the
    /// answer.
    pub async fn start<F>(handler: F) -> TestServer
    where
        F: Fn(&Seen, usize) -> Reply + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free local port");
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let handler: Arc<Handler> = Arc::new(handler);
        let log = seen.clone();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, handler.clone(), log.clone()));
            }
        });
        TestServer { url, seen, task }
    }

    /// A server that gives every request the same answer.
    pub async fn always(reply: Reply) -> TestServer {
        TestServer::start(move |_, _| reply.clone()).await
    }

    /// A server where reply N answers request N, and the last one answers every later request.
    pub async fn scripted<const N: usize>(replies: [Reply; N]) -> TestServer {
        TestServer::start(move |_, number| replies[number.min(N) - 1].clone()).await
    }

    /// Every request so far, in order.
    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    pub fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn sports_server() -> TestServer {
    TestServer::always(Reply::json(200, SPORTS_BODY)).await
}

/// The address of a local port that refuses connections for as long as the socket is kept.
pub fn dead_url() -> (String, TcpSocket) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    (format!("http://{}", socket.local_addr().unwrap()), socket)
}

async fn serve(mut stream: TcpStream, handler: Arc<Handler>, log: Arc<Mutex<Vec<Seen>>>) {
    let mut buffer = Vec::new();
    while let Some(request) = read_request(&mut stream, &mut buffer).await {
        let number = {
            let mut seen = log.lock().unwrap();
            seen.push(request.clone());
            seen.len()
        };
        let reply = handler(&request, number);
        tokio::time::sleep(reply.delay).await;
        if reply.hang_up || stream.write_all(&reply.encode()).await.is_err() {
            return;
        }
    }
}

/// Reads one request from the connection. `None` when the client has closed it.
pub async fn read_request(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> Option<Seen> {
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        fill(stream, buffer).await?;
    };
    let head = String::from_utf8(buffer.drain(..head_end).collect()).expect("an ASCII head");
    let mut lines = head.trim_end().split("\r\n");
    let mut request_line = lines.next()?.split(' ');
    let (method, target) = (request_line.next()?, request_line.next()?);
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let mut seen = Seen {
        method: method.to_string(),
        path: path.to_string(),
        raw_query: raw_query.to_string(),
        headers: lines
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        body: Vec::new(),
        at: Instant::now(),
    };
    let length = seen.header("content-length").map_or(0, |v| v.parse().unwrap());
    while buffer.len() < length {
        fill(stream, buffer).await?;
    }
    seen.body = buffer.drain(..length).collect();
    Some(seen)
}

/// Reads more bytes. `None` when the client has closed the connection.
async fn fill(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> Option<()> {
    (stream.read_buf(buffer).await.ok()? > 0).then_some(())
}
