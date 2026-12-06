//! The live WebSocket streams.
//!
//! The API has three, all reached from [`Client::stream`]:
//!
//! - [`markets`](Streams::markets): one message per price change, with filters.
//! - [`multiplexed`](Streams::multiplexed): markets, scores, plays, stats, live and futures
//!   subscriptions over one connection, with snapshots.
//! - [`v1`](Streams::v1): the legacy stream of V1 line and score changes.
//!
//! WebSocket access needs a plan that includes it.
//!
//! ```no_run
//! # async fn run(client: therundown::Client) -> therundown::Result<()> {
//! use therundown::stream::StreamMessage;
//!
//! let stream = client.stream().markets().sport_ids([4]).market_ids([1, 2, 3]).main_line(true).connect().await?;
//! while let Some(message) = stream.next().await {
//!     if let StreamMessage::MarketPrice(price) = message? {
//!         println!("{:?} {:?} {:?}", price.data.event_id, price.data.line, price.data.price);
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Reconnecting
//!
//! A stream reconnects by itself, with exponential backoff and jitter, and a multiplexed
//! stream subscribes again. A lost connection is not an error: [`Stream::next`] keeps waiting.
//! The stream ends only when it is closed, when the API refuses the key or the plan, when the
//! server says not to reconnect, or when too many attempts in a row fail. `next` then yields
//! that error once.
//!
//! If no message arrives for 45 seconds, a heartbeat included, the connection is taken for
//! dead and replaced.
//!
//! # Reading fast enough
//!
//! Messages wait in a buffer until they are read. If more than 65536 are waiting, the stream
//! ends with [`Error::StreamBufferOverflow`](crate::Error::StreamBufferOverflow). Read in a loop that does little work, filter the
//! stream, or raise the limit with `buffer`.
//!
//! # Limits of this version
//!
//! A stream connects straight to the API. The proxy and TLS settings of a custom `reqwest`
//! client apply to REST calls and not to streams.

mod connection;
mod messages;
mod multiplexed;
pub mod payloads;

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::mpsc;

use crate::client::Client;
use crate::error::Result;
use crate::query::Query;
use connection::Shared;

pub use messages::{
    EventsSnapshotFrame, FuturesSnapshotFrame, GameStatsDelta, GameStatsMessage, HeartbeatMessage,
    MarketPriceDelta, MarketPriceMessage, PlayDelta, PlayMessage, PlaysSnapshotCursor, PlaysSnapshotFrame,
    ResumeCompleteFrame, ResyncAckFrame, ScoreDelta, ScoreMessage, SnapshotCompleteFrame, SnapshotErrorFrame,
    StreamErrorFrame, StreamMessage, StreamMeta, SubscribedFrame, UnknownFrame, UnsubscribedFrame,
    UsageMessage, V1LineMessage,
};
pub use multiplexed::{
    Channel, MultiplexedStream, MultiplexedStreamRequest, Subscription, SubscriptionParams,
};

/// The largest buffer a stream accepts.
pub(crate) const MAX_BUFFER: usize = 1 << 24;

/// Where a stream is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StreamState {
    /// Before the first connection opens.
    Connecting,
    /// The stream is connected.
    Open,
    /// The connection was lost and the stream is restoring it.
    Reconnecting,
    /// The stream has ended for good.
    Closed,
}

impl StreamState {
    /// The state as a lower-case word.
    pub fn as_str(&self) -> &'static str {
        match self {
            StreamState::Connecting => "connecting",
            StreamState::Open => "open",
            StreamState::Reconnecting => "reconnecting",
            StreamState::Closed => "closed",
        }
    }
}

impl fmt::Display for StreamState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a connection ended and what the stream does next. The `on_close` callback receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamCloseInfo {
    /// The WebSocket close code, or 1006 when the connection dropped without one.
    pub code: u16,
    /// The close reason, such as `max_lifetime:reconnect_normally`. Empty when there is none.
    pub reason: String,
    /// Whether the stream is going to reconnect.
    pub will_reconnect: bool,
    /// The wait before the next attempt. Zero when the stream will not reconnect.
    pub retry_in: Duration,
}

/// Updates were missed on a subscription of the multiplexed stream. The `on_gap` callback
/// receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamGap {
    /// The subscription.
    pub id: String,
    /// The `sub_sequence` that should have arrived.
    pub expected: i64,
    /// The `sub_sequence` that arrived instead.
    pub received: i64,
}

type OpenCallback = Arc<dyn Fn(bool) + Send + Sync>;
type CloseCallback = Arc<dyn Fn(StreamCloseInfo) + Send + Sync>;
type GapCallback = Arc<dyn Fn(StreamGap) + Send + Sync>;

/// Everything a stream request can set.
#[derive(Clone)]
pub(crate) struct StreamOptions {
    pub(crate) reconnect: bool,
    pub(crate) initial_delay: Duration,
    pub(crate) max_delay: Duration,
    /// `None` keeps the default: 5 before the first connection, no limit after it.
    pub(crate) max_attempts: Option<u32>,
    /// `None` turns the check off.
    pub(crate) heartbeat_timeout: Option<Duration>,
    pub(crate) connect_timeout: Duration,
    pub(crate) subscribe_timeout: Duration,
    pub(crate) stable_after: Duration,
    pub(crate) buffer: usize,
    pub(crate) heartbeats: bool,
    pub(crate) usage_interval: Option<Duration>,
    pub(crate) on_open: Option<OpenCallback>,
    pub(crate) on_close: Option<CloseCallback>,
    pub(crate) on_gap: Option<GapCallback>,
    /// The first setting that was not valid. `connect` reports it.
    pub(crate) invalid: Option<String>,
}

impl Default for StreamOptions {
    fn default() -> Self {
        StreamOptions {
            reconnect: true,
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
            max_attempts: None,
            heartbeat_timeout: Some(Duration::from_secs(45)),
            connect_timeout: Duration::from_secs(15),
            subscribe_timeout: Duration::from_secs(30),
            stable_after: Duration::from_secs(5),
            buffer: 65536,
            heartbeats: false,
            usage_interval: None,
            on_open: None,
            on_close: None,
            on_gap: None,
            invalid: None,
        }
    }
}

impl StreamOptions {
    pub(crate) fn reject(&mut self, problem: &str) {
        if self.invalid.is_none() {
            self.invalid = Some(problem.to_string());
        }
    }
}

impl fmt::Debug for StreamOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamOptions")
            .field("reconnect", &self.reconnect)
            .field("initial_delay", &self.initial_delay)
            .field("max_delay", &self.max_delay)
            .field("max_attempts", &self.max_attempts)
            .field("heartbeat_timeout", &self.heartbeat_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("buffer", &self.buffer)
            .field("heartbeats", &self.heartbeats)
            .field("usage_interval", &self.usage_interval)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// The live WebSocket streams. See the [`stream`](crate::stream) module.
    pub fn stream(&self) -> Streams<'_> {
        Streams { client: self }
    }
}

/// Opens the live WebSocket streams. Reach it as `client.stream()`.
#[derive(Debug, Clone, Copy)]
pub struct Streams<'a> {
    client: &'a Client,
}

impl Streams<'_> {
    /// The markets stream (`/api/v2/ws/markets`): one message per price change. Filters are
    /// methods on the request this returns, and `connect` opens the stream. With no filter the
    /// stream carries every game market update.
    ///
    /// The stream delivers [`StreamMessage::MarketPrice`], [`StreamMessage::Usage`],
    /// [`StreamMessage::Error`] and, when asked for, [`StreamMessage::Heartbeat`].
    pub fn markets(&self) -> MarketsStreamRequest {
        MarketsStreamRequest {
            client: self.client.clone(),
            sport_ids: Vec::new(),
            event_ids: Vec::new(),
            market_ids: Vec::new(),
            affiliate_ids: Vec::new(),
            main_line: false,
            include_live: None,
            exclude_liquidity_only: false,
            exclude_alternates_affiliate_ids: Vec::new(),
            options: StreamOptions::default(),
        }
    }

    /// The multiplexed stream (`/api/v2/ws`): markets, scores, plays, stats, live and futures
    /// subscriptions over one connection, with snapshots. `connect` opens the stream, and
    /// [`MultiplexedStream::subscribe`] adds a subscription.
    ///
    /// ```no_run
    /// # async fn run(client: therundown::Client) -> therundown::Result<()> {
    /// use therundown::stream::{Channel, StreamMessage, SubscriptionParams};
    ///
    /// let stream = client.stream().multiplexed().connect().await?;
    /// let params = SubscriptionParams::new().sport_ids([4]).date("2026-12-06").snapshot(true);
    /// stream.subscribe(Channel::Markets, params).await?;
    /// while let Some(message) = stream.next().await {
    ///     match message? {
    ///         StreamMessage::EventsSnapshot(snapshot) => println!("{} events", snapshot.data.events.len()),
    ///         StreamMessage::MarketPriceDelta(delta) => println!("{:?} {:?}", delta.data.line, delta.data.price),
    ///         _ => {}
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn multiplexed(&self) -> MultiplexedStreamRequest {
        MultiplexedStreamRequest::new(self.client.clone())
    }

    /// The legacy V1 stream (`/api/v1/ws`): V1 line and score changes, plus V2 price changes
    /// unless `v2_prices(false)` is set. New integrations should use `markets` or
    /// `multiplexed`.
    ///
    /// The stream delivers [`StreamMessage::V1Line`], [`StreamMessage::Score`],
    /// [`StreamMessage::MarketPrice`], [`StreamMessage::Usage`], [`StreamMessage::Error`] and,
    /// when asked for, [`StreamMessage::Heartbeat`].
    pub fn v1(&self) -> V1StreamRequest {
        V1StreamRequest {
            client: self.client.clone(),
            affiliate_ids: Vec::new(),
            sport_ids: Vec::new(),
            event_ids: Vec::new(),
            date: None,
            v2_prices: None,
            options: StreamOptions::default(),
        }
    }
}

/// The request that `client.stream().markets()` builds. Call `connect` to open the stream.
#[derive(Debug, Clone)]
#[must_use = "a stream request does nothing until connect is called"]
pub struct MarketsStreamRequest {
    client: Client,
    sport_ids: Vec<i64>,
    event_ids: Vec<String>,
    market_ids: Vec<i64>,
    affiliate_ids: Vec<i64>,
    main_line: bool,
    include_live: Option<bool>,
    exclude_liquidity_only: bool,
    exclude_alternates_affiliate_ids: Vec<i64>,
    options: StreamOptions,
}

impl MarketsStreamRequest {
    /// Keeps updates for these sports.
    pub fn sport_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.sport_ids = value.into_iter().collect();
        self
    }

    /// Keeps updates for these events.
    pub fn event_ids<S: Into<String>>(mut self, value: impl IntoIterator<Item = S>) -> Self {
        self.event_ids = value.into_iter().map(Into::into).collect();
        self
    }

    /// Keeps updates for these markets. A pre-game ID also matches its in-play twin (1, 2, 3
    /// also match 41, 42, 43) unless `include_live(false)` is set.
    pub fn market_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.market_ids = value.into_iter().collect();
        self
    }

    /// Keeps updates from these sportsbooks.
    pub fn affiliate_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.affiliate_ids = value.into_iter().collect();
        self
    }

    /// Delivers main lines and leaves alternate lines out.
    pub fn main_line(mut self, value: bool) -> Self {
        self.main_line = value;
        self
    }

    /// Set to `false` to stop pre-game market IDs from also matching their in-play twins.
    pub fn include_live(mut self, value: bool) -> Self {
        self.include_live = Some(value);
        self
    }

    /// Skips updates where the size changed and the price did not.
    pub fn exclude_liquidity_only(mut self, value: bool) -> Self {
        self.exclude_liquidity_only = value;
        self
    }

    /// Lists sportsbooks whose alternate-line updates are skipped while that book has an open
    /// main line for the same market.
    pub fn exclude_alternates_affiliate_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.exclude_alternates_affiliate_ids = value.into_iter().collect();
        self
    }

    /// Opens the stream. It returns once the stream is connected. If the connection is lost
    /// later, the stream reconnects by itself.
    ///
    /// It fails with [`Error::MissingApiKey`](crate::Error::MissingApiKey) when the client has
    /// no key, with an [`ApiError`](crate::ApiError) when the API refuses the key or the plan,
    /// and with a [`ConnectionError`](crate::ConnectionError) when no connection could be made.
    pub async fn connect(self) -> Result<Stream> {
        let mut query = Query::default();
        query.ints("sport_ids", &self.sport_ids);
        query.strs("event_ids", &self.event_ids);
        query.ints("market_ids", &self.market_ids);
        query.ints("affiliate_ids", &self.affiliate_ids);
        query.flag_true("main_line", self.main_line);
        query.boolean("include_live", self.include_live);
        query.flag_true("exclude_liquidity_only", self.exclude_liquidity_only);
        query.ints(
            "exclude_alternates_affiliate_ids",
            &self.exclude_alternates_affiliate_ids,
        );
        Stream::open(&self.client, "/api/v2/ws/markets", query, false, self.options).await
    }
}

stream_options!(MarketsStreamRequest);

/// The request that `client.stream().v1()` builds. Call `connect` to open the stream.
#[derive(Debug, Clone)]
#[must_use = "a stream request does nothing until connect is called"]
pub struct V1StreamRequest {
    client: Client,
    affiliate_ids: Vec<i64>,
    sport_ids: Vec<i64>,
    event_ids: Vec<String>,
    date: Option<String>,
    v2_prices: Option<bool>,
    options: StreamOptions,
}

impl V1StreamRequest {
    /// Keeps messages from these sportsbooks. Include 0 to keep score messages when filtering
    /// by sportsbook.
    pub fn affiliate_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.affiliate_ids = value.into_iter().collect();
        self
    }

    /// Keeps V1 messages for these sports.
    pub fn sport_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.sport_ids = value.into_iter().collect();
        self
    }

    /// Keeps messages for these events.
    pub fn event_ids<S: Into<String>>(mut self, value: impl IntoIterator<Item = S>) -> Self {
        self.event_ids = value.into_iter().map(Into::into).collect();
        self
    }

    /// Keeps V1 line messages whose event date matches this day, formatted `YYYY-MM-DD`.
    pub fn date(mut self, value: impl Into<String>) -> Self {
        self.date = Some(value.into());
        self
    }

    /// Set to `false` to leave out the V2 `market_price` messages this stream also carries.
    pub fn v2_prices(mut self, value: bool) -> Self {
        self.v2_prices = Some(value);
        self
    }

    /// Opens the stream. It returns once the stream is connected. See
    /// [`MarketsStreamRequest::connect`] for the errors.
    pub async fn connect(self) -> Result<Stream> {
        let mut query = Query::default();
        query.ints("affiliate_ids", &self.affiliate_ids);
        query.ints("sport_ids", &self.sport_ids);
        query.strs("event_ids", &self.event_ids);
        query.text("date", self.date.as_deref());
        if self.v2_prices == Some(false) {
            query.add("v2_prices", "0");
        }
        Stream::open(&self.client, "/api/v1/ws", query, true, self.options).await
    }
}

stream_options!(V1StreamRequest);

/// A live WebSocket stream that reconnects by itself. Read it with [`next`](Stream::next), and
/// call [`close`](Stream::close) when you are done with it. Dropping the stream closes it too.
///
/// Every method takes `&self`, so a stream can be shared between tasks behind an `Arc`: one
/// task reads while another closes it. It is also a [`futures` stream](futures_util::Stream)
/// of `Result<StreamMessage>`.
pub struct Stream {
    shared: Arc<Shared>,
    receiver: tokio::sync::Mutex<mpsc::Receiver<StreamMessage>>,
}

impl Stream {
    pub(crate) fn from_parts(shared: Arc<Shared>, receiver: mpsc::Receiver<StreamMessage>) -> Stream {
        Stream {
            shared,
            receiver: tokio::sync::Mutex::new(receiver),
        }
    }

    async fn open(
        client: &Client,
        path: &'static str,
        query: Query,
        v1: bool,
        options: StreamOptions,
    ) -> Result<Stream> {
        let prepared = connection::prepare(client, path, query, v1, options)?;
        let shared = prepared.shared.clone();
        // The handle exists before the wait: if the caller gives up, dropping it ends the stream.
        let stream = Stream::from_parts(shared, prepared.spawn(None));
        connection::wait_open(&stream.shared).await?;
        Ok(stream)
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// The next message. It waits until one arrives or the stream ends.
    ///
    /// `None` means the stream is over: it was closed, or it ended with an error that an
    /// earlier call already returned. `Some(Err(..))` is returned once, when the stream ends
    /// for good: an [`ApiError`](crate::ApiError) when the API refuses the key or the plan,
    /// [`Error::StreamEnded`](crate::Error::StreamEnded) when the server says not to
    /// reconnect, a [`ConnectionError`](crate::ConnectionError) when the connection could not
    /// be made, or [`Error::StreamBufferOverflow`](crate::Error::StreamBufferOverflow).
    /// Messages that arrived before the stream ended are returned first.
    ///
    /// A lost connection is not an error: the stream reconnects and `next` keeps waiting.
    ///
    /// This method is cancel safe: no message is lost when the future is dropped.
    pub async fn next(&self) -> Option<Result<StreamMessage>> {
        let mut receiver = self.receiver.lock().await;
        if self.shared.closed_by_user() {
            return None;
        }
        let message = receiver.recv().await;
        self.finish(message)
    }

    /// What `next` returns for what the queue gave.
    fn finish(&self, message: Option<StreamMessage>) -> Option<Result<StreamMessage>> {
        match message {
            // Messages that were waiting when the stream was closed are dropped.
            Some(_) if self.shared.closed_by_user() => None,
            Some(message) => Some(Ok(message)),
            None => self.shared.take_end_error().map(Err),
        }
    }

    /// Closes the stream for good. The connection ends with code 1000, a waiting `next`
    /// returns `None`, and messages not yet read are dropped. It returns when the close
    /// handshake is done, which takes at most a few seconds. Closing twice is fine.
    pub async fn close(&self) {
        self.shared.close();
        self.shared
            .wait_finished(connection::CLOSE_TIMEOUT + Duration::from_secs(1))
            .await;
    }

    /// Where the stream is in its life.
    pub fn state(&self) -> StreamState {
        self.shared.status().phase
    }
}

impl futures_util::Stream for Stream {
    type Item = Result<StreamMessage>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.shared.closed_by_user() {
            return Poll::Ready(None);
        }
        match this.receiver.get_mut().poll_recv(cx) {
            Poll::Ready(message) => Poll::Ready(this.finish(message)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.shared.close();
    }
}

impl fmt::Debug for Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}
