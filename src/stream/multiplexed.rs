//! The multiplexed stream: several subscriptions over one connection, with snapshots.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{json, Map, Value};
use tokio::sync::oneshot;

use crate::client::Client;
use crate::enums::ParticipantType;
use crate::error::{Error, Result, StreamActionError};
use crate::query::Query;
use crate::stream::connection::{self, lock, Hooks, Shared};
use crate::stream::messages::{FrameHead, StreamMessage};
use crate::stream::{GapCallback, Stream, StreamGap, StreamOptions, StreamState};
use crate::transport::human;

/// The most events a play subscription can resume in one request.
const MAX_RESUME_EVENTS: usize = 256;

/// A channel of the multiplexed stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Channel {
    /// Price changes for game markets.
    Markets,
    /// Score, clock and status changes.
    Scores,
    /// Plays.
    Plays,
    /// Box-score statistics.
    Stats,
    /// Scores with game state, plays and statistics.
    Live,
    /// Price changes for futures markets.
    Futures,
}

impl Channel {
    /// The channel as the API spells it.
    pub fn as_str(&self) -> &'static str {
        match self {
            Channel::Markets => "markets",
            Channel::Scores => "scores",
            Channel::Plays => "plays",
            Channel::Stats => "stats",
            Channel::Live => "live",
            Channel::Futures => "futures",
        }
    }
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for Channel {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// The filters and options of a subscription on the multiplexed stream. Each method notes the
/// channels that read it. A channel ignores the rest.
///
/// ```
/// use therundown::stream::SubscriptionParams;
///
/// let params = SubscriptionParams::new().sport_ids([4]).market_ids([1, 2, 3]).main_line(true);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SubscriptionParams {
    sport_ids: Vec<i64>,
    event_ids: Vec<String>,
    market_ids: Vec<i64>,
    affiliate_ids: Vec<i64>,
    main_line: bool,
    include_live: Option<bool>,
    exclude_liquidity_only: bool,
    exclude_alternates_affiliate_ids: Vec<i64>,
    snapshot: bool,
    date: Option<String>,
    offset: Option<i64>,
    participant_ids: Vec<i64>,
    participant_type: Option<ParticipantType>,
    hide_no_markets: bool,
    event_status: Vec<String>,
    exclude_status: Vec<String>,
    limit: Option<i64>,
    before_sequence: Option<i64>,
    after_sequence: Option<i64>,
    resume_plays: Option<BTreeMap<String, i64>>,
}

impl SubscriptionParams {
    /// Parameters with no filter: every update of the channel.
    pub fn new() -> Self {
        Self::default()
    }

    /// Keeps updates for these sports. All channels.
    pub fn sport_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.sport_ids = value.into_iter().collect();
        self
    }

    /// Keeps updates for these events. All channels. A plays snapshot needs it.
    pub fn event_ids<S: Into<String>>(mut self, value: impl IntoIterator<Item = S>) -> Self {
        self.event_ids = value.into_iter().map(Into::into).collect();
        self
    }

    /// Keeps updates for these markets. Channels: markets and futures. On markets, a pre-game
    /// ID also matches its in-play twin (1, 2, 3 also match 41, 42, 43) unless
    /// `include_live(false)` is set.
    pub fn market_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.market_ids = value.into_iter().collect();
        self
    }

    /// Keeps updates from these sportsbooks. Channels: markets and futures.
    pub fn affiliate_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.affiliate_ids = value.into_iter().collect();
        self
    }

    /// Delivers main lines and leaves alternate lines out. Channels: markets and futures.
    pub fn main_line(mut self, value: bool) -> Self {
        self.main_line = value;
        self
    }

    /// Set to `false` to stop pre-game market IDs from also matching their in-play twins.
    /// Channel: markets.
    pub fn include_live(mut self, value: bool) -> Self {
        self.include_live = Some(value);
        self
    }

    /// Skips updates where the size changed and the price did not. Channels: markets and
    /// futures.
    pub fn exclude_liquidity_only(mut self, value: bool) -> Self {
        self.exclude_liquidity_only = value;
        self
    }

    /// Lists sportsbooks whose alternate-line updates are skipped while that book has an open
    /// main line for the same market. Channel: markets.
    pub fn exclude_alternates_affiliate_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.exclude_alternates_affiliate_ids = value.into_iter().collect();
        self
    }

    /// Asks for the current state before live updates start. All channels except stats, which
    /// has no snapshot. It needs a bounded scope: `event_ids`, or `sport_ids` with `date`.
    pub fn snapshot(mut self, value: bool) -> Self {
        self.snapshot = value;
        self
    }

    /// The day a snapshot covers when `event_ids` is not given, formatted `YYYY-MM-DD`.
    /// Channels: markets, scores and live.
    pub fn date(mut self, value: impl Into<String>) -> Self {
        self.date = Some(value.into());
        self
    }

    /// The UTC offset in minutes for `date`. Channels: markets, scores and live.
    pub fn offset(mut self, value: i64) -> Self {
        self.offset = Some(value);
        self
    }

    /// Keeps these participants in a snapshot. Channel: markets.
    pub fn participant_ids(mut self, value: impl IntoIterator<Item = i64>) -> Self {
        self.participant_ids = value.into_iter().collect();
        self
    }

    /// Keeps one participant type in a snapshot. Channel: markets.
    pub fn participant_type(mut self, value: ParticipantType) -> Self {
        self.participant_type = Some(value);
        self
    }

    /// Leaves events with no matching markets out of a snapshot. Channel: markets.
    pub fn hide_no_markets(mut self, value: bool) -> Self {
        self.hide_no_markets = value;
        self
    }

    /// Keeps events with these statuses in a snapshot. Channels: markets, scores and live.
    pub fn event_status<S: Into<String>>(mut self, value: impl IntoIterator<Item = S>) -> Self {
        self.event_status = value.into_iter().map(Into::into).collect();
        self
    }

    /// Leaves events with these statuses out of a snapshot. Channels: markets, scores and
    /// live.
    pub fn exclude_status<S: Into<String>>(mut self, value: impl IntoIterator<Item = S>) -> Self {
        self.exclude_status = value.into_iter().map(Into::into).collect();
        self
    }

    /// The most plays per event in a play snapshot, up to 500. Channels: plays and live.
    pub fn limit(mut self, value: i64) -> Self {
        self.limit = Some(value);
        self
    }

    /// Returns plays before this sequence in a play snapshot. Channels: plays and live.
    pub fn before_sequence(mut self, value: i64) -> Self {
        self.before_sequence = Some(value);
        self
    }

    /// Returns plays after this sequence in a play snapshot. Channels: plays and live.
    pub fn after_sequence(mut self, value: i64) -> Self {
        self.after_sequence = Some(value);
        self
    }

    /// Replays the plays missed since a known position, without loss: for each event ID, the
    /// last play sequence you processed. Channel: plays. It cannot be combined with
    /// `snapshot`, `before_sequence` or `after_sequence`. After a reconnect the stream fills
    /// this in by itself.
    pub fn resume_plays<S: Into<String>>(mut self, value: impl IntoIterator<Item = (S, i64)>) -> Self {
        self.resume_plays = Some(
            value
                .into_iter()
                .map(|(event, sequence)| (event.into(), sequence))
                .collect(),
        );
        self
    }

    /// The parameters as the API reads them.
    fn wire(&self) -> Map<String, Value> {
        let mut out = Map::new();
        put_ints(&mut out, "sport_ids", &self.sport_ids);
        if !self.event_ids.is_empty() {
            out.insert("event_ids".to_string(), json!(self.event_ids));
        }
        put_ints(&mut out, "market_ids", &self.market_ids);
        put_ints(&mut out, "affiliate_ids", &self.affiliate_ids);
        put_true(&mut out, "main_line", self.main_line);
        if let Some(include_live) = self.include_live {
            out.insert("include_live".to_string(), json!(include_live));
        }
        put_true(&mut out, "exclude_liquidity_only", self.exclude_liquidity_only);
        put_ints(
            &mut out,
            "exclude_alternates_affiliate_ids",
            &self.exclude_alternates_affiliate_ids,
        );
        put_true(&mut out, "snapshot", self.snapshot);
        if let Some(date) = self.date.as_deref().filter(|date| !date.is_empty()) {
            out.insert("date".to_string(), json!(date));
        }
        // The API reads the offset as text.
        if let Some(offset) = self.offset {
            out.insert("offset".to_string(), json!(offset.to_string()));
        }
        put_ints(&mut out, "participant_ids", &self.participant_ids);
        if let Some(participant_type) = self.participant_type {
            out.insert("participant_type".to_string(), json!(participant_type.as_str()));
        }
        put_true(&mut out, "hide_no_markets", self.hide_no_markets);
        if !self.event_status.is_empty() {
            out.insert("event_status".to_string(), json!(self.event_status.join(",")));
        }
        if !self.exclude_status.is_empty() {
            out.insert("exclude_status".to_string(), json!(self.exclude_status.join(",")));
        }
        for (name, value) in [
            ("limit", self.limit),
            ("before_sequence", self.before_sequence),
            ("after_sequence", self.after_sequence),
        ] {
            if let Some(value) = value {
                out.insert(name.to_string(), json!(value));
            }
        }
        if let Some(plays) = &self.resume_plays {
            out.insert("resume".to_string(), json!({ "plays": plays }));
        }
        out
    }
}

fn put_ints(out: &mut Map<String, Value>, name: &str, values: &[i64]) {
    if !values.is_empty() {
        out.insert(name.to_string(), json!(values));
    }
}

fn put_true(out: &mut Map<String, Value>, name: &str, value: bool) {
    if value {
        out.insert(name.to_string(), json!(true));
    }
}

/// One subscription on the multiplexed stream. [`MultiplexedStream::subscribe`] returns it.
/// Every frame for the subscription carries its id.
#[derive(Clone)]
pub struct Subscription {
    id: String,
    channel: Channel,
    mux: Arc<Mux>,
}

impl Subscription {
    /// The id of the subscription.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The channel subscribed to.
    pub fn channel(&self) -> Channel {
        self.channel
    }

    /// Ends the subscription. See [`MultiplexedStream::unsubscribe`].
    pub fn unsubscribe(&self) {
        self.mux.unsubscribe(&self.id);
    }

    /// Asks for a fresh snapshot. See [`MultiplexedStream::snapshot`].
    pub fn snapshot(&self) -> Result<()> {
        self.mux.action("snapshot", &self.id, None)
    }

    /// Asks for a fresh snapshot with other filters. See [`MultiplexedStream::snapshot_with`].
    pub fn snapshot_with(&self, params: &SubscriptionParams) -> Result<()> {
        self.mux.action("snapshot", &self.id, Some(params))
    }

    /// Asks for a fresh snapshot after a gap. See [`MultiplexedStream::resync`].
    pub fn resync(&self) -> Result<()> {
        self.mux.action("resync", &self.id, None)
    }

    /// Asks for a fresh snapshot after a gap, with other filters. See
    /// [`MultiplexedStream::resync_with`].
    pub fn resync_with(&self, params: &SubscriptionParams) -> Result<()> {
        self.mux.action("resync", &self.id, Some(params))
    }
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("id", &self.id)
            .field("channel", &self.channel)
            .finish()
    }
}

/// The request that `client.stream().multiplexed()` builds. Call `connect` to open the stream.
#[derive(Debug, Clone)]
#[must_use = "a stream request does nothing until connect is called"]
pub struct MultiplexedStreamRequest {
    client: Client,
    options: StreamOptions,
}

impl MultiplexedStreamRequest {
    pub(crate) fn new(client: Client) -> Self {
        MultiplexedStreamRequest {
            client,
            options: StreamOptions::default(),
        }
    }

    /// Sets how long `subscribe` waits for the server's answer. When the time runs out the
    /// subscription is dropped and `subscribe` returns an error. The default is 30 seconds.
    pub fn subscribe_timeout(mut self, timeout: Duration) -> Self {
        if timeout.is_zero() {
            self.options.reject("the subscribe timeout must be positive");
        }
        self.options.subscribe_timeout = timeout;
        self
    }

    /// Sets a function to call when a subscription's `sub_sequence` skips, which means updates
    /// were missed. Call `resync` with the id to get a fresh snapshot. The function runs on the
    /// stream's own task, so it must not block.
    pub fn on_gap(mut self, callback: impl Fn(StreamGap) + Send + Sync + 'static) -> Self {
        self.options.on_gap = Some(Arc::new(callback));
        self
    }

    /// Opens the stream. It returns once the stream is connected. See
    /// [`MarketsStreamRequest::connect`](crate::stream::MarketsStreamRequest::connect) for the
    /// errors.
    pub async fn connect(self) -> Result<MultiplexedStream> {
        let prepared =
            connection::prepare(&self.client, "/api/v2/ws", Query::default(), false, self.options)?;
        let shared = prepared.shared.clone();
        let mux = Arc::new(Mux {
            subscribe_timeout: shared.options.subscribe_timeout,
            on_gap: shared.options.on_gap.clone(),
            shared: shared.clone(),
            registry: Mutex::new(Registry {
                next_id: 1,
                ..Registry::default()
            }),
        });
        let stream = Stream::from_parts(shared, prepared.spawn(Some(mux.clone())));
        connection::wait_open(stream.shared()).await?;
        Ok(MultiplexedStream { stream, mux })
    }
}

stream_options!(MultiplexedStreamRequest);

/// The multiplexed stream (`/api/v2/ws`): several subscriptions over one connection, with
/// snapshots. Open it with `client.stream().multiplexed().connect()`.
///
/// After a reconnect the stream subscribes again by itself. A plays subscription with
/// `event_ids` resumes from the last play it delivered, so no play is lost.
///
/// Every method takes `&self`, so the stream can be shared between tasks behind an `Arc`. It
/// is also a [`futures` stream](futures_util::Stream) of `Result<StreamMessage>`.
pub struct MultiplexedStream {
    stream: Stream,
    mux: Arc<Mux>,
}

impl MultiplexedStream {
    /// The next message. It waits until one arrives or the stream ends. See [`Stream::next`].
    pub async fn next(&self) -> Option<Result<StreamMessage>> {
        self.stream.next().await
    }

    /// Closes the stream for good. See [`Stream::close`].
    pub async fn close(&self) {
        self.stream.close().await;
    }

    /// Where the stream is in its life.
    pub fn state(&self) -> StreamState {
        self.stream.state()
    }

    /// The newest position in the market delta feed that the stream has seen, or `None` before
    /// the first one. After a reconnect, pass it to `client.markets().delta` to fetch the price
    /// changes you missed.
    pub fn last_delta_id(&self) -> Option<String> {
        lock(&self.mux.registry).last_delta_id.clone()
    }

    /// The ids of the current subscriptions, in the order they were made.
    pub fn subscription_ids(&self) -> Vec<String> {
        lock(&self.mux.registry).order.clone()
    }

    /// Subscribes to a channel under an id the stream makes up, such as `markets-1`. It returns
    /// when the server accepts.
    ///
    /// It fails with [`Error::StreamAction`] when the server refuses, for example because the
    /// plan lacks the channel, or when no answer arrives in time (see `subscribe_timeout` on
    /// the request). Call `snapshot(true)` on the parameters to receive the current state
    /// first.
    ///
    /// If the future is dropped before the answer arrives, the subscription is taken back.
    pub async fn subscribe(&self, channel: Channel, params: SubscriptionParams) -> Result<Subscription> {
        self.mux.subscribe(None, channel, params).await
    }

    /// `subscribe` with an id you choose. Every frame for the subscription carries the id.
    pub async fn subscribe_with_id(
        &self,
        id: impl Into<String>,
        channel: Channel,
        params: SubscriptionParams,
    ) -> Result<Subscription> {
        let id = id.into();
        if id.is_empty() {
            return Err(Error::invalid("id must not be empty"));
        }
        self.mux.subscribe(Some(id), channel, params).await
    }

    /// Ends a subscription. It does nothing when the id is not subscribed.
    ///
    /// It cannot fail: the subscription ends here at once, also while the stream is
    /// reconnecting, and it is not subscribed again. The server confirms with a
    /// [`StreamMessage::Unsubscribed`] when the stream is connected.
    pub fn unsubscribe(&self, id: &str) {
        self.mux.unsubscribe(id);
    }

    /// Asks for a fresh snapshot of a subscription. The answer arrives in the stream as
    /// snapshot frames followed by a [`StreamMessage::SnapshotComplete`], or as a
    /// [`StreamMessage::SnapshotError`].
    ///
    /// It fails with [`Error::StreamAction`] when the id is not subscribed or the stream is not
    /// connected.
    pub fn snapshot(&self, id: &str) -> Result<()> {
        self.mux.action("snapshot", id, None)
    }

    /// `snapshot` with filters for this snapshot alone. The live filters stay as subscribed.
    pub fn snapshot_with(&self, id: &str, params: &SubscriptionParams) -> Result<()> {
        self.mux.action("snapshot", id, Some(params))
    }

    /// Asks for a fresh snapshot after a suspected gap, while live updates continue. The
    /// answer ends with a [`StreamMessage::ResyncAck`]. Plans limit how often this may be
    /// called.
    ///
    /// It fails with [`Error::StreamAction`] when the id is not subscribed or the stream is not
    /// connected.
    pub fn resync(&self, id: &str) -> Result<()> {
        self.mux.action("resync", id, None)
    }

    /// `resync` with filters for this snapshot alone.
    pub fn resync_with(&self, id: &str, params: &SubscriptionParams) -> Result<()> {
        self.mux.action("resync", id, Some(params))
    }

    /// Asks for a usage message now. The server allows one request every 5 seconds. It fails
    /// with [`Error::StreamAction`] when the stream is not connected.
    pub fn request_usage(&self) -> Result<()> {
        if self.mux.shared.send_now(json!({ "action": "usage" }).to_string()) {
            return Ok(());
        }
        Err(not_connected("usage", None))
    }
}

impl futures_util::Stream for MultiplexedStream {
    type Item = Result<StreamMessage>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().stream).poll_next(cx)
    }
}

impl fmt::Debug for MultiplexedStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiplexedStream")
            .field("state", &self.state())
            .field("subscriptions", &self.subscription_ids())
            .finish_non_exhaustive()
    }
}

fn action_error(action: &str, id: Option<&str>, code: Option<&str>, message: impl Into<String>) -> Error {
    Error::StreamAction(StreamActionError {
        action: action.to_string(),
        subscription_id: id.map(str::to_string),
        code: code.filter(|code| !code.is_empty()).map(str::to_string),
        message: message.into(),
    })
}

fn not_connected(action: &str, id: Option<&str>) -> Error {
    action_error(action, id, None, "the stream is not connected")
}

/// What the stream knows about one subscription.
struct Registration {
    id: String,
    channel: Channel,
    params: SubscriptionParams,
    /// Receives the result of the first subscribe. It is `None` once that result is in.
    answer: Option<oneshot::Sender<Result<()>>>,
    /// The number of the connection the subscribe was last sent on.
    sent_on: u64,
    /// The last `sub_sequence` seen, for gap detection.
    last_sub_sequence: i64,
    /// The last play sequence seen per event, for replay after a reconnect.
    play_cursors: HashMap<String, i64>,
}

impl Registration {
    /// Gives a waiting `subscribe` its result, once.
    fn answer(&mut self, result: Result<()>) {
        if let Some(answer) = self.answer.take() {
            let _ = answer.send(result);
        }
    }

    /// The subscribe frame for this subscription. After a reconnect a plays subscription
    /// resumes from the last play of every event, when it knows one for each.
    fn subscribe_frame(&mut self, after_reconnect: bool) -> String {
        let mut params = self.params.clone();
        if after_reconnect && self.channel == Channel::Plays {
            // Replay without loss needs a position for every subscribed event.
            let events = &self.params.event_ids;
            let complete = !events.is_empty()
                && events.len() <= MAX_RESUME_EVENTS
                && events.iter().all(|event| self.play_cursors.contains_key(event));
            if complete {
                params.snapshot = false;
                params.before_sequence = None;
                params.after_sequence = None;
                params.resume_plays = Some(
                    events
                        .iter()
                        .map(|event| (event.clone(), self.play_cursors[event]))
                        .collect(),
                );
            }
        }
        self.last_sub_sequence = 0;
        json!({ "action": "subscribe", "id": self.id, "channel": self.channel.as_str(), "params": params.wire() })
            .to_string()
    }
}

#[derive(Default)]
struct Registry {
    subscriptions: HashMap<String, Registration>,
    /// The ids in the order they were subscribed, so a reconnect repeats it.
    order: Vec<String>,
    next_id: u64,
    last_delta_id: Option<String>,
    ended: bool,
}

impl Registry {
    fn remove(&mut self, id: &str) -> Option<Registration> {
        self.order.retain(|known| known != id);
        self.subscriptions.remove(id)
    }
}

/// The subscriptions of one multiplexed stream.
struct Mux {
    shared: Arc<Shared>,
    subscribe_timeout: Duration,
    on_gap: Option<GapCallback>,
    registry: Mutex<Registry>,
}

/// Takes a subscription back when the `subscribe` that made it is dropped before its answer.
struct Abandon<'a> {
    mux: &'a Mux,
    id: &'a str,
    armed: bool,
}

impl Drop for Abandon<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.mux.discard(self.id);
        }
    }
}

impl Mux {
    async fn subscribe(
        self: &Arc<Self>,
        id: Option<String>,
        channel: Channel,
        params: SubscriptionParams,
    ) -> Result<Subscription> {
        let (answer, mut result) = oneshot::channel();
        let id = {
            let mut registry = lock(&self.registry);
            if registry.ended {
                return Err(Error::StreamClosed);
            }
            let id = match id {
                Some(id) => {
                    if registry.subscriptions.contains_key(&id) {
                        let message = format!("a subscription with id {id:?} already exists");
                        return Err(action_error(
                            "subscribe",
                            Some(&id),
                            Some("duplicate_id"),
                            message,
                        ));
                    }
                    id
                }
                None => loop {
                    let id = format!("{}-{}", channel.as_str(), registry.next_id);
                    registry.next_id += 1;
                    if !registry.subscriptions.contains_key(&id) {
                        break id;
                    }
                },
            };
            let mut registration = Registration {
                id: id.clone(),
                channel,
                params,
                answer: Some(answer),
                sent_on: 0,
                last_sub_sequence: 0,
                play_cursors: HashMap::new(),
            };
            // When the stream is between connections, the next one sends the subscribe.
            if let Some(generation) = self.shared.open_generation() {
                if self.shared.send(generation, registration.subscribe_frame(false)) {
                    registration.sent_on = generation;
                }
            }
            registry.subscriptions.insert(id.clone(), registration);
            registry.order.push(id.clone());
            id
        };

        let waited = {
            // If the caller drops this future while it waits, the guard takes the subscription back.
            let mut guard = Abandon {
                mux: self,
                id: &id,
                armed: true,
            };
            let waited = tokio::time::timeout(self.subscribe_timeout, &mut result).await;
            guard.armed = false;
            waited
        };
        // `None` means the stream ended while the subscribe was waiting.
        let outcome = match waited {
            Ok(outcome) => outcome.ok(),
            Err(_) => {
                // No answer in time. An answer that arrived at the last moment still counts.
                self.abandon(&id);
                match result.try_recv() {
                    Ok(answer) => Some(answer),
                    Err(_) => {
                        let waited = human(self.subscribe_timeout);
                        let message = format!("the server did not answer the subscribe within {waited}");
                        return Err(action_error("subscribe", Some(&id), None, message));
                    }
                }
            }
        };
        match outcome {
            Some(Ok(())) => Ok(Subscription {
                id,
                channel,
                mux: self.clone(),
            }),
            Some(Err(err)) => Err(err),
            None => Err(Error::StreamClosed),
        }
    }

    /// Takes back a subscription whose `subscribe` gave up while the answer was still open. A
    /// subscription that has its answer is left alone.
    fn abandon(&self, id: &str) {
        let mut registry = lock(&self.registry);
        if registry
            .subscriptions
            .get(id)
            .is_some_and(|registration| registration.answer.is_some())
        {
            registry.remove(id);
            // The server may have taken the subscribe without answering, so take it back.
            self.shared
                .send_now(json!({ "action": "unsubscribe", "id": id }).to_string());
        }
    }

    /// Takes back a subscription whose `subscribe` future was dropped, answered or not.
    fn discard(&self, id: &str) {
        let mut registry = lock(&self.registry);
        if registry.remove(id).is_some() {
            self.shared
                .send_now(json!({ "action": "unsubscribe", "id": id }).to_string());
        }
    }

    fn unsubscribe(&self, id: &str) {
        let mut registry = lock(&self.registry);
        let Some(mut registration) = registry.remove(id) else {
            return;
        };
        registration.answer(Err(action_error(
            "subscribe",
            Some(id),
            None,
            "the subscription was cancelled",
        )));
        self.shared
            .send_now(json!({ "action": "unsubscribe", "id": id }).to_string());
    }

    fn action(&self, action: &'static str, id: &str, params: Option<&SubscriptionParams>) -> Result<()> {
        if !lock(&self.registry).subscriptions.contains_key(id) {
            let message = format!("there is no subscription with id {id:?}");
            return Err(action_error(action, Some(id), Some("not_found"), message));
        }
        let mut request = Map::new();
        request.insert("action".to_string(), json!(action));
        request.insert("id".to_string(), json!(id));
        if let Some(params) = params {
            request.insert("params".to_string(), Value::Object(params.wire()));
        }
        if self.shared.send_now(Value::Object(request).to_string()) {
            return Ok(());
        }
        Err(not_connected(action, Some(id)))
    }
}

impl Hooks for Mux {
    /// Subscribes again on a new connection.
    fn connected(&self, generation: u64, reconnected: bool) -> Vec<String> {
        let mut registry = lock(&self.registry);
        let Registry {
            subscriptions, order, ..
        } = &mut *registry;
        let mut frames = Vec::new();
        for id in order.iter() {
            let Some(registration) = subscriptions.get_mut(id) else {
                continue;
            };
            // A subscribe made while this connection was opening may have been sent on it already.
            if registration.sent_on != generation {
                frames.push(registration.subscribe_frame(reconnected));
                registration.sent_on = generation;
            }
        }
        frames
    }

    /// Follows the subscriptions through the frames the server sends.
    fn frame(&self, head: &FrameHead, message: &StreamMessage) {
        let mut gap = None;
        {
            let mut registry = lock(&self.registry);
            if let Some(id) = head.delta_last_id() {
                registry.last_delta_id = Some(id);
            }
            let id = head.id();
            match head.kind.as_str() {
                "delta" => {
                    if let Some(registration) = registry.subscriptions.get_mut(id) {
                        if let Some(received) = head.sub_sequence {
                            let expected = registration.last_sub_sequence + 1;
                            if registration.last_sub_sequence > 0 && received != expected {
                                gap = Some(StreamGap {
                                    id: registration.id.clone(),
                                    expected,
                                    received,
                                });
                            }
                            registration.last_sub_sequence = received;
                        }
                        if let StreamMessage::PlayDelta(play) = message {
                            let event = play.data.event_id.as_deref().unwrap_or("");
                            let sequence = play.data.sequence.unwrap_or(0);
                            let known = registration.play_cursors.get(event).copied().unwrap_or(0);
                            if !event.is_empty() && sequence > known {
                                registration.play_cursors.insert(event.to_string(), sequence);
                            }
                        }
                    }
                }
                "subscribed" => {
                    if let Some(registration) = registry.subscriptions.get_mut(id) {
                        registration.last_sub_sequence = 0;
                        registration.answer(Ok(()));
                    }
                }
                "error" => {
                    // The server refused a subscription that was waiting for its answer.
                    let waiting = registry.subscriptions.get(id).is_some_and(|r| r.answer.is_some());
                    if let Some(mut registration) = waiting.then(|| registry.remove(id)).flatten() {
                        let text = head.message.as_deref().filter(|text| !text.is_empty());
                        let text = text.unwrap_or("the subscription was refused");
                        registration.answer(Err(action_error(
                            "subscribe",
                            Some(id),
                            head.code.as_deref(),
                            text,
                        )));
                    }
                }
                "unsubscribed" => {
                    // The server removed it, for example after a failed first snapshot.
                    if let Some(mut registration) = registry.remove(id) {
                        let text = head.message.as_deref().filter(|text| !text.is_empty());
                        let text = text.unwrap_or("the server removed the subscription");
                        registration.answer(Err(action_error("subscribe", Some(id), None, text)));
                    }
                }
                "resume_complete" => {
                    if let (Some(registration), Some(cursors)) =
                        (registry.subscriptions.get_mut(id), &head.cursors)
                    {
                        for (event, sequence) in cursors {
                            let known = registration.play_cursors.get(event).copied().unwrap_or(0);
                            if *sequence > known {
                                registration.play_cursors.insert(event.clone(), *sequence);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if let (Some(gap), Some(on_gap)) = (gap, &self.on_gap) {
            on_gap(gap);
        }
    }

    /// Fails the subscribes still waiting when the stream ends.
    fn ended(&self, reason: Option<&str>) {
        let mut registry = lock(&self.registry);
        registry.ended = true;
        let message = match reason {
            Some(reason) => format!(
                "the stream ended: {}",
                reason.strip_prefix("therundown: ").unwrap_or(reason)
            ),
            None => "the stream was closed".to_string(),
        };
        for (id, mut registration) in registry.subscriptions.drain() {
            registration.answer(Err(action_error("subscribe", Some(&id), None, message.clone())));
        }
        registry.order.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_parameters_send_nothing() {
        assert!(SubscriptionParams::new().wire().is_empty());
    }

    #[test]
    fn parameters_as_the_api_reads_them() {
        let params = SubscriptionParams::new()
            .sport_ids([4, 2])
            .event_ids(["ev1", "ev2"])
            .market_ids([1, 2, 3])
            .affiliate_ids([19, 23])
            .main_line(true)
            .include_live(false)
            .exclude_liquidity_only(true)
            .exclude_alternates_affiliate_ids([19])
            .snapshot(true)
            .date("2026-12-06")
            .offset(-300)
            .participant_ids([7, 8])
            .participant_type(ParticipantType::Player)
            .hide_no_markets(true)
            .event_status(["STATUS_SCHEDULED", "STATUS_IN_PROGRESS"])
            .exclude_status(["STATUS_CANCELED"])
            .limit(50)
            .before_sequence(900)
            .after_sequence(100)
            .resume_plays([("ev1", 40), ("ev2", 7)]);
        let want = json!({
            "sport_ids": [4, 2],
            "event_ids": ["ev1", "ev2"],
            "market_ids": [1, 2, 3],
            "affiliate_ids": [19, 23],
            "main_line": true,
            "include_live": false,
            "exclude_liquidity_only": true,
            "exclude_alternates_affiliate_ids": [19],
            "snapshot": true,
            "date": "2026-12-06",
            "offset": "-300",
            "participant_ids": [7, 8],
            "participant_type": "TYPE_PLAYER",
            "hide_no_markets": true,
            "event_status": "STATUS_SCHEDULED,STATUS_IN_PROGRESS",
            "exclude_status": "STATUS_CANCELED",
            "limit": 50,
            "before_sequence": 900,
            "after_sequence": 100,
            "resume": { "plays": { "ev1": 40, "ev2": 7 } },
        });
        assert_eq!(Value::Object(params.wire()), want);
    }

    #[test]
    fn switches_that_are_off_are_left_out() {
        let params = SubscriptionParams::new()
            .main_line(false)
            .snapshot(false)
            .hide_no_markets(false)
            .include_live(true);
        assert_eq!(Value::Object(params.wire()), json!({ "include_live": true }));
    }

    fn registration(channel: Channel, params: SubscriptionParams) -> Registration {
        Registration {
            id: "sub-1".to_string(),
            channel,
            params,
            answer: None,
            sent_on: 0,
            last_sub_sequence: 9,
            play_cursors: HashMap::new(),
        }
    }

    fn frame(registration: &mut Registration, after_reconnect: bool) -> Value {
        serde_json::from_str(&registration.subscribe_frame(after_reconnect)).unwrap()
    }

    #[test]
    fn the_subscribe_frame() {
        let mut registration = registration(
            Channel::Markets,
            SubscriptionParams::new().sport_ids([4]).snapshot(true),
        );
        let want = json!({
            "action": "subscribe",
            "id": "sub-1",
            "channel": "markets",
            "params": { "sport_ids": [4], "snapshot": true },
        });
        assert_eq!(frame(&mut registration, false), want);
        // A new subscribe starts the gap count again.
        assert_eq!(registration.last_sub_sequence, 0);
        // Other channels subscribe the same way after a reconnect.
        assert_eq!(frame(&mut registration, true), want);

        // Empty parameters are still sent, as an empty object.
        let mut empty = registration_with(Channel::Scores);
        assert_eq!(frame(&mut empty, false)["params"], json!({}));
    }

    fn registration_with(channel: Channel) -> Registration {
        registration(channel, SubscriptionParams::new())
    }

    #[test]
    fn plays_resume_after_a_reconnect_when_every_event_has_a_position() {
        let params = SubscriptionParams::new()
            .event_ids(["ev1", "ev2"])
            .snapshot(true)
            .after_sequence(5)
            .limit(100);
        let mut registration = registration(Channel::Plays, params);
        registration.play_cursors.insert("ev1".to_string(), 40);

        // One event has no position yet: the subscribe is repeated as it was.
        let repeated = frame(&mut registration, true);
        assert_eq!(
            repeated["params"],
            json!({ "event_ids": ["ev1", "ev2"], "snapshot": true, "after_sequence": 5, "limit": 100 })
        );

        registration.play_cursors.insert("ev2".to_string(), 7);
        let resumed = frame(&mut registration, true);
        assert_eq!(
            resumed["params"],
            json!({ "event_ids": ["ev1", "ev2"], "limit": 100, "resume": { "plays": { "ev1": 40, "ev2": 7 } } })
        );
        // The first subscribe on a connection never resumes.
        assert_eq!(frame(&mut registration, false)["params"]["snapshot"], json!(true));
        // The stored parameters are not changed.
        assert!(registration.params.snapshot);
    }

    #[test]
    fn plays_do_not_resume_without_events_or_with_too_many() {
        let mut all = registration_with(Channel::Plays);
        all.play_cursors.insert("ev1".to_string(), 40);
        assert_eq!(frame(&mut all, true)["params"], json!({}));

        let events: Vec<String> = (0..=MAX_RESUME_EVENTS).map(|i| format!("ev{i}")).collect();
        let mut many = registration(
            Channel::Plays,
            SubscriptionParams::new().event_ids(events.clone()),
        );
        for event in &events {
            many.play_cursors.insert(event.clone(), 1);
        }
        assert!(frame(&mut many, true)["params"].get("resume").is_none());

        let mut most = registration(
            Channel::Plays,
            SubscriptionParams::new().event_ids(events[..MAX_RESUME_EVENTS].to_vec()),
        );
        for event in &events {
            most.play_cursors.insert(event.clone(), 1);
        }
        assert_eq!(
            frame(&mut most, true)["params"]["resume"]["plays"]
                .as_object()
                .unwrap()
                .len(),
            MAX_RESUME_EVENTS
        );
    }

    #[test]
    fn channels() {
        let names: Vec<&str> = [
            Channel::Markets,
            Channel::Scores,
            Channel::Plays,
            Channel::Stats,
            Channel::Live,
            Channel::Futures,
        ]
        .iter()
        .map(Channel::as_str)
        .collect();
        assert_eq!(names, ["markets", "scores", "plays", "stats", "live", "futures"]);
        assert_eq!(Channel::Live.to_string(), "live");
    }
}
