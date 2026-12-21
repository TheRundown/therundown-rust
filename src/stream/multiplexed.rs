//! The multiplexed stream: several subscriptions over one connection, with snapshots.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, oneshot};

use crate::client::Client;
use crate::enums::ParticipantType;
use crate::error::{Error, Result, StreamActionError};
use crate::query::{csv, Query};
use crate::stream::connection::{lock, Outbox};
use crate::stream::messages::{FrameHead, StreamMessage};
use crate::stream::{
    GapCallback, ResumeFailedCallback, ResumeFailure, Stream, StreamGap, StreamOptions, StreamState,
};
use crate::transport::human;

/// The most events a play subscription can resume in one request.
const MAX_RESUME_EVENTS: usize = 256;

/// A replay that does not complete this many times in a row is given up.
const MAX_RESUME_FAILURES: u32 = 2;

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
    /// The parameters as the API reads them.
    wire: Map<String, Value>,
}

impl SubscriptionParams {
    /// Parameters with no filter: every update of the channel.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores a parameter. An empty filter and a switch that is off are not sent.
    fn set(mut self, name: &str, value: Value) -> Self {
        if [json!(""), json!([]), json!(false)].contains(&value) {
            self.wire.remove(name);
        } else {
            self.wire.insert(name.to_string(), value);
        }
        self
    }

    /// Keeps updates for these sports. All channels.
    pub fn sport_ids(self, value: impl IntoIterator<Item = i64>) -> Self {
        self.set("sport_ids", value.into_iter().collect())
    }

    /// Keeps updates for these events. All channels. A plays snapshot needs it.
    pub fn event_ids<S: Into<String>>(self, value: impl IntoIterator<Item = S>) -> Self {
        self.set("event_ids", value.into_iter().map(Into::<String>::into).collect())
    }

    /// Keeps updates for these markets. Channels: markets and futures. On markets, a pre-game
    /// ID also matches its in-play twin (1, 2, 3 also match 41, 42, 43) unless
    /// `include_live(false)` is set.
    pub fn market_ids(self, value: impl IntoIterator<Item = i64>) -> Self {
        self.set("market_ids", value.into_iter().collect())
    }

    /// Keeps updates from these sportsbooks. Channels: markets and futures.
    pub fn affiliate_ids(self, value: impl IntoIterator<Item = i64>) -> Self {
        self.set("affiliate_ids", value.into_iter().collect())
    }

    /// Delivers main lines and leaves alternate lines out. Channels: markets and futures.
    pub fn main_line(self, value: bool) -> Self {
        self.set("main_line", json!(value))
    }

    /// Set to `false` to stop pre-game market IDs from also matching their in-play twins.
    /// Channel: markets.
    pub fn include_live(mut self, value: bool) -> Self {
        self.wire.insert("include_live".to_string(), json!(value));
        self
    }

    /// Skips updates where the size changed and the price did not. Channels: markets and
    /// futures.
    pub fn exclude_liquidity_only(self, value: bool) -> Self {
        self.set("exclude_liquidity_only", json!(value))
    }

    /// Lists sportsbooks whose alternate-line updates are skipped while that book has an open
    /// main line for the same market. Channel: markets.
    pub fn exclude_alternates_affiliate_ids(self, value: impl IntoIterator<Item = i64>) -> Self {
        self.set("exclude_alternates_affiliate_ids", value.into_iter().collect())
    }

    /// Asks for the current state before live updates start. All channels except stats, which
    /// has no snapshot. It needs a bounded scope: `event_ids`, or `sport_ids` with `date`.
    pub fn snapshot(self, value: bool) -> Self {
        self.set("snapshot", json!(value))
    }

    /// The day a snapshot covers when `event_ids` is not given, formatted `YYYY-MM-DD`.
    /// Channels: markets, scores and live.
    pub fn date(self, value: impl Into<String>) -> Self {
        self.set("date", json!(value.into()))
    }

    /// Minutes behind UTC for `date`, such as 300 for US Eastern standard time. Channels:
    /// markets, scores and live.
    pub fn offset(self, value: i64) -> Self {
        // The API reads the offset as text.
        self.set("offset", json!(value.to_string()))
    }

    /// Keeps these participants in a snapshot. Channel: markets.
    pub fn participant_ids(self, value: impl IntoIterator<Item = i64>) -> Self {
        self.set("participant_ids", value.into_iter().collect())
    }

    /// Keeps one participant type in a snapshot. Channel: markets.
    pub fn participant_type(self, value: ParticipantType) -> Self {
        self.set("participant_type", json!(value.as_str()))
    }

    /// Leaves events with no matching markets out of a snapshot. Channel: markets.
    pub fn hide_no_markets(self, value: bool) -> Self {
        self.set("hide_no_markets", json!(value))
    }

    /// Keeps events with these statuses in a snapshot. Channels: markets, scores and live.
    pub fn event_status<S: Into<String>>(self, value: impl IntoIterator<Item = S>) -> Self {
        self.set(
            "event_status",
            json!(csv(value.into_iter().map(Into::<String>::into))),
        )
    }

    /// Leaves events with these statuses out of a snapshot. Channels: markets, scores and
    /// live.
    pub fn exclude_status<S: Into<String>>(self, value: impl IntoIterator<Item = S>) -> Self {
        self.set(
            "exclude_status",
            json!(csv(value.into_iter().map(Into::<String>::into))),
        )
    }

    /// The most plays per event in a play snapshot, up to 500. Channels: plays and live.
    pub fn limit(self, value: i64) -> Self {
        self.set("limit", json!(value))
    }

    /// Returns plays before this sequence in a play snapshot. Channels: plays and live.
    pub fn before_sequence(self, value: i64) -> Self {
        self.set("before_sequence", json!(value))
    }

    /// Returns plays after this sequence in a play snapshot. Channels: plays and live.
    pub fn after_sequence(self, value: i64) -> Self {
        self.set("after_sequence", json!(value))
    }

    /// Replays the plays missed since a known position: for each event ID, the last play
    /// sequence you processed. Channel: plays. It cannot be combined with `snapshot`,
    /// `before_sequence` or `after_sequence`. Without `event_ids`, these events are the
    /// subscription's events. After a reconnect the stream fills this in by itself, and it gives
    /// up on a replay that the server cannot send: see
    /// [`MultiplexedStreamRequest::on_resume_failed`].
    pub fn resume_plays<S: Into<String>>(self, value: impl IntoIterator<Item = (S, i64)>) -> Self {
        let plays: Map<String, Value> = value
            .into_iter()
            .map(|(event, sequence)| (event.into(), json!(sequence)))
            .collect();
        self.set("resume", json!({ "plays": plays }))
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

    /// Sets a function to call when the plays that a plays subscription missed could not be
    /// replayed: twice in a row the connection ended before the subscription's `resume_complete`,
    /// with no replayed play. The server closes such a connection with
    /// `resume_failed:reconnect_and_retry`, but that reason does not always arrive, so any end
    /// counts except the closes the server plans (`server_draining`, `server_shutdown`,
    /// `…:reconnect_normally`). The stream then subscribes it again without `resume`, with its
    /// events in `event_ids`, and calls the function once that subscribe's `subscribed` arrives. Plays after `cursors` may be
    /// missing: read them then, as
    /// <https://docs.therundown.io/api-reference/v2/websocket#when-a-plays-resume-fails>
    /// describes. The function runs on the stream's own task, so it must not block.
    pub fn on_resume_failed(mut self, callback: impl Fn(ResumeFailure) + Send + Sync + 'static) -> Self {
        self.options.on_resume_failed = Some(Arc::new(callback));
        self
    }

    /// Opens the stream. It returns once the stream is connected. See
    /// [`MarketsStreamRequest::connect`](crate::stream::MarketsStreamRequest::connect) for the
    /// errors.
    pub async fn connect(self) -> Result<MultiplexedStream> {
        let mux = Arc::new(Mux {
            subscribe_timeout: self.options.subscribe_timeout,
            on_gap: self.options.on_gap.clone(),
            on_resume_failed: self.options.on_resume_failed.clone(),
            registry: Mutex::new(Registry {
                subscriptions: Vec::new(),
                next_id: 1,
                last_delta_id: None,
                outbox: Some(mpsc::unbounded_channel().0),
            }),
        });
        let query = Query::default();
        let shared = Some(mux.clone());
        let stream = Stream::open(&self.client, "/api/v2/ws", query, false, self.options, shared).await?;
        Ok(MultiplexedStream { stream, mux })
    }
}

stream_options!(MultiplexedStreamRequest);

/// The multiplexed stream (`/api/v2/ws`): several subscriptions over one connection, with
/// snapshots. Open it with `client.stream().multiplexed().connect()`.
///
/// After a reconnect the stream subscribes again by itself. A plays subscription resumes from the
/// last play it delivered for each of its events. When the server cannot replay the plays it
/// missed, the stream gives up on that replay and calls the `on_resume_failed` callback once the
/// subscription is live again.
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

    /// The newest market delta position the stream has seen on any message, such as a delta,
    /// `snapshot_complete` or `resume_complete`, or `None` before the first one. It is only a
    /// recent position in the feed and can be past changes you have not received, so do not
    /// resume `client.markets().delta(...)` from it. Keep your own checkpoint:
    /// <https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change>
    pub fn last_delta_id(&self) -> Option<String> {
        lock(&self.mux.registry).last_delta_id.clone()
    }

    /// The ids of the current subscriptions, in the order they were made.
    pub fn subscription_ids(&self) -> Vec<String> {
        let registry = lock(&self.mux.registry);
        registry
            .subscriptions
            .iter()
            .map(|known| known.id.clone())
            .collect()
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
        lock(&self.mux.registry).request("usage", None, None)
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

/// What the stream knows about one subscription.
struct Registration {
    id: String,
    channel: Channel,
    params: SubscriptionParams,
    /// Receives the result of the first subscribe. It is `None` once that result is in.
    answer: Option<oneshot::Sender<Result<()>>>,
    /// The last `sub_sequence` seen, for gap detection.
    last_sub_sequence: i64,
    /// The last play sequence seen per event, for replay after a reconnect.
    play_cursors: HashMap<String, i64>,
    /// The positions of the replay asked for on this connection, until it completes or ends.
    resuming: Option<HashMap<String, i64>>,
    /// Replays of this subscription in a row that ended without completing or progressing.
    resume_failures: u32,
    /// A replay given up on, reported when the subscription is live again.
    failure: Option<ResumeFailure>,
}

/// The positions of the `resume` in subscription parameters, if they have one.
fn resume_positions(params: &Map<String, Value>) -> Option<HashMap<String, i64>> {
    let plays = params.get("resume")?.get("plays")?.as_object()?;
    let position = |(event, sequence): (&String, &Value)| Some((event.clone(), sequence.as_i64()?));
    Some(plays.iter().filter_map(position).collect())
}

impl Registration {
    /// Gives a waiting `subscribe` its result, once.
    fn answer(&mut self, result: Result<()>) {
        if let Some(answer) = self.answer.take() {
            let _ = answer.send(result);
        }
    }

    /// Moves the play cursor of an event forward, never back.
    fn advance(&mut self, event: &str, sequence: i64) {
        let known = self.play_cursors.get(event).copied().unwrap_or(0);
        if !event.is_empty() && sequence > known {
            self.play_cursors.insert(event.to_string(), sequence);
        }
    }

    /// The position to resume each event from, for a plays subscription that has one for every
    /// event: the later of the one the caller passed in `resume` and the last play delivered, so
    /// that a replay cut short resumes from where it got to. Without `event_ids`, the events of
    /// the caller's `resume` are the subscription's. Before any play, the caller's own parameters
    /// go as they are.
    fn positions(&self) -> Option<Map<String, Value>> {
        if self.channel != Channel::Plays || self.play_cursors.is_empty() {
            return None;
        }
        let given = resume_positions(&self.params.wire).unwrap_or_default();
        let events: Vec<String> = match self.params.wire.get("event_ids") {
            Some(events) => events
                .as_array()?
                .iter()
                .map(|event| event.as_str().map(str::to_string))
                .collect::<Option<Vec<String>>>()?,
            None => given.keys().cloned().collect(),
        };
        if events.is_empty() || events.len() > MAX_RESUME_EVENTS {
            return None;
        }
        let position = |event: String| {
            let played = self.play_cursors.get(&event).copied();
            let sequence = played.max(given.get(&event).copied())?;
            Some((event, json!(sequence)))
        };
        events.into_iter().map(position).collect()
    }

    /// Stops asking for a replay. A `resume` from the caller goes, and its events stay the
    /// filter. The positions go too, so that a later reconnect does not ask for the same replay.
    fn give_up_resume(&mut self) {
        if let Some(resume) = self.params.wire.remove("resume") {
            let events: Vec<Value> = resume
                .get("plays")
                .and_then(Value::as_object)
                .map(|plays| plays.keys().map(|event| json!(event)).collect::<Vec<Value>>())
                .unwrap_or_default();
            if !self.params.wire.contains_key("event_ids") && !events.is_empty() {
                self.params
                    .wire
                    .insert("event_ids".to_string(), Value::Array(events));
            }
        }
        self.play_cursors.clear();
        self.resuming = None;
        self.resume_failures = 0;
    }

    /// The subscribe frame for this subscription. A plays subscription resumes from the last
    /// play of every event once it knows one for each, which it can only after a reconnect.
    fn subscribe_frame(&mut self) -> String {
        let mut params = self.params.wire.clone();
        if let Some(plays) = self.positions() {
            for replaced in ["snapshot", "before_sequence", "after_sequence"] {
                params.remove(replaced);
            }
            params.insert("resume".to_string(), json!({ "plays": plays }));
        }
        self.resuming = if self.channel == Channel::Plays {
            resume_positions(&params)
        } else {
            None
        };
        self.last_sub_sequence = 0;
        json!({ "action": "subscribe", "id": self.id, "channel": self.channel.as_str(), "params": params })
            .to_string()
    }
}

struct Registry {
    /// In the order they were made, so a reconnect repeats it.
    subscriptions: Vec<Registration>,
    next_id: u64,
    last_delta_id: Option<String>,
    /// Takes what is sent on the current connection. Between connections it leads nowhere, and
    /// it is `None` once the stream has ended.
    outbox: Option<Outbox>,
}

impl Registry {
    fn get(&mut self, id: &str) -> Option<&mut Registration> {
        self.subscriptions.iter_mut().find(|known| known.id == id)
    }

    fn remove(&mut self, id: &str) -> Option<Registration> {
        let position = self.subscriptions.iter().position(|known| known.id == id)?;
        Some(self.subscriptions.remove(position))
    }

    /// Sends a request on the open connection.
    fn request(&self, action: &str, id: Option<&str>, params: Option<&SubscriptionParams>) -> Result<()> {
        let mut request = json!({ "action": action });
        if let Some(id) = id {
            request["id"] = json!(id);
        }
        if let Some(params) = params {
            request["params"] = json!(params.wire);
        }
        let sent = self
            .outbox
            .as_ref()
            .map(|outbox| outbox.send(request.to_string()));
        match sent {
            Some(Ok(())) => Ok(()),
            _ => Err(action_error(action, id, None, "the stream is not connected")),
        }
    }
}

/// The subscriptions of one multiplexed stream.
pub(crate) struct Mux {
    subscribe_timeout: Duration,
    on_gap: Option<GapCallback>,
    on_resume_failed: Option<ResumeFailedCallback>,
    registry: Mutex<Registry>,
}

/// Takes a subscription back when the `subscribe` that made it ends without an answer: none came
/// in time, or the caller dropped the future.
struct Abandon<'a> {
    mux: &'a Mux,
    id: &'a str,
    armed: bool,
}

impl Drop for Abandon<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.mux.unsubscribe(self.id);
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
        let (answer, result) = oneshot::channel();
        let id = {
            let mut registry = lock(&self.registry);
            let id = match id {
                Some(id) if registry.get(&id).is_some() => {
                    let message = format!("a subscription with id {id:?} already exists");
                    return Err(action_error(
                        "subscribe",
                        Some(&id),
                        Some("duplicate_id"),
                        message,
                    ));
                }
                Some(id) => id,
                None => loop {
                    let id = format!("{}-{}", channel.as_str(), registry.next_id);
                    registry.next_id += 1;
                    if registry.get(&id).is_none() {
                        break id;
                    }
                },
            };
            let mut registration = Registration {
                id: id.clone(),
                channel,
                params,
                answer: Some(answer),
                last_sub_sequence: 0,
                play_cursors: HashMap::new(),
                resuming: None,
                resume_failures: 0,
                failure: None,
            };
            let outbox = registry.outbox.as_ref().ok_or(Error::StreamClosed)?;
            // Between connections this fails, and the next one sends the subscribe.
            let _ = outbox.send(registration.subscribe_frame());
            registry.subscriptions.push(registration);
            id
        };

        let answer = {
            let mut guard = Abandon {
                mux: self,
                id: &id,
                armed: true,
            };
            let answer = tokio::time::timeout(self.subscribe_timeout, result).await;
            guard.armed = answer.is_err();
            answer
        };
        let Ok(answer) = answer else {
            let waited = human(self.subscribe_timeout);
            let message = format!("the server did not answer the subscribe within {waited}");
            return Err(action_error("subscribe", Some(&id), None, message));
        };
        answer.unwrap_or(Err(Error::StreamClosed))?;
        Ok(Subscription {
            id,
            channel,
            mux: self.clone(),
        })
    }

    fn unsubscribe(&self, id: &str) {
        let mut registry = lock(&self.registry);
        if let Some(mut registration) = registry.remove(id) {
            let cancelled = "the subscription was cancelled";
            registration.answer(Err(action_error("subscribe", Some(id), None, cancelled)));
            let _ = registry.request("unsubscribe", Some(id), None);
        }
    }

    /// Asks for something about a subscription the stream has.
    fn action(&self, action: &str, id: &str, params: Option<&SubscriptionParams>) -> Result<()> {
        let mut registry = lock(&self.registry);
        if registry.get(id).is_none() {
            let message = format!("there is no subscription with id {id:?}");
            return Err(action_error(action, Some(id), Some("not_found"), message));
        }
        registry.request(action, Some(id), params)
    }

    /// Subscribes again on a new connection, before any of its messages is read. A `subscribe`
    /// made at this moment waits for the lock: either it is one of these, or it finds the new
    /// outbox and sends its own frame.
    pub(crate) fn connected(&self, outbox: Outbox) {
        let mut registry = lock(&self.registry);
        // The stream may have ended while the connection was made.
        if registry.outbox.is_some() {
            for registration in &mut registry.subscriptions {
                let _ = outbox.send(registration.subscribe_frame());
            }
            registry.outbox = Some(outbox);
        }
    }

    /// Counts a failed replay against every plays subscription whose replay was under way, and
    /// gives up on a replay that failed too often. A close the server plans says nothing about a
    /// replay. Any other end counts: the close names no subscription, and its reason
    /// (`resume_failed:reconnect_and_retry`) does not always reach the client. The failure is
    /// reported once the subscription is live again, so that a catch-up from REST misses nothing
    /// that the new subscription does not deliver.
    pub(crate) fn disconnected(&self, reason: &str) {
        let planned = reason.ends_with(":reconnect_normally")
            || reason.starts_with("server_draining")
            || reason.starts_with("server_shutdown");
        let mut registry = lock(&self.registry);
        for registration in &mut registry.subscriptions {
            // The replay ended with the connection, so an attempt that does not connect cannot
            // count it a second time.
            let Some(cursors) = registration.resuming.take() else {
                continue;
            };
            if planned {
                continue;
            }
            // A replay that delivered plays made progress, and the next one starts from there.
            let played = &registration.play_cursors;
            let progressed = cursors
                .iter()
                .any(|(event, sequence)| played.get(event).is_some_and(|last| last > sequence));
            registration.resume_failures = if progressed {
                0
            } else {
                registration.resume_failures + 1
            };
            if registration.resume_failures >= MAX_RESUME_FAILURES {
                registration.give_up_resume();
                registration.failure = Some(ResumeFailure {
                    id: registration.id.clone(),
                    cursors,
                });
            }
        }
    }

    /// Follows the subscriptions through the frames the server sends. It sees each one before the
    /// caller does.
    pub(crate) fn frame(&self, head: &FrameHead, message: &StreamMessage) {
        let mut gap = None;
        let mut failure = None;
        {
            let mut registry = lock(&self.registry);
            if let Some(id) = head.delta_last_id() {
                registry.last_delta_id = Some(id);
            }
            let id = head.id();
            match head.kind.as_str() {
                "delta" => {
                    if let Some(registration) = registry.get(id) {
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
                            registration.advance(event, play.data.sequence.unwrap_or(0));
                        }
                    }
                }
                "subscribed" => {
                    if let Some(registration) = registry.get(id) {
                        registration.last_sub_sequence = 0;
                        registration.answer(Ok(()));
                        failure = registration.failure.take();
                    }
                }
                "error" | "unsubscribed" => {
                    // An error ends a subscription only while it waits for its answer. The server
                    // can also remove one later, for example after a failed first snapshot.
                    let removed = head.kind == "unsubscribed";
                    let waiting = registry.get(id).is_some_and(|known| known.answer.is_some());
                    if let Some(mut registration) =
                        (removed || waiting).then(|| registry.remove(id)).flatten()
                    {
                        let text = head.message.as_deref().filter(|text| !text.is_empty());
                        let text = text.unwrap_or(if removed {
                            "the server removed the subscription"
                        } else {
                            "the subscription was refused"
                        });
                        let code = head.code.as_deref();
                        registration.answer(Err(action_error("subscribe", Some(id), code, text)));
                    }
                }
                "resume_complete" => {
                    if let Some(registration) = registry.get(id) {
                        registration.resuming = None;
                        registration.resume_failures = 0;
                        if let Some(cursors) = &head.cursors {
                            for (event, sequence) in cursors {
                                registration.advance(event, *sequence);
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
        if let (Some(failure), Some(on_resume_failed)) = (failure, &self.on_resume_failed) {
            on_resume_failed(failure);
        }
    }

    /// Fails the subscribes still waiting when the stream ends: with the reason, or without one
    /// after a close.
    pub(crate) fn ended(&self, reason: Option<&str>) {
        let mut registry = lock(&self.registry);
        registry.outbox = None;
        let message = match reason {
            Some(reason) => format!(
                "the stream ended: {}",
                reason.strip_prefix("therundown: ").unwrap_or(reason)
            ),
            None => "the stream was closed".to_string(),
        };
        for mut registration in registry.subscriptions.drain(..) {
            let err = action_error("subscribe", Some(&registration.id), None, message.clone());
            registration.answer(Err(err));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            .offset(300)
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
            "offset": "300",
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
        assert_eq!(json!(params.wire), want);
    }

    #[test]
    fn switches_that_are_off_are_left_out() {
        let params = SubscriptionParams::new()
            .main_line(true)
            .main_line(false)
            .snapshot(false)
            .hide_no_markets(false)
            .date("")
            .market_ids([1])
            .market_ids([])
            .event_status([""; 0])
            .include_live(true)
            .offset(0);
        let want = json!({ "include_live": true, "offset": "0" });
        assert_eq!(json!(params.wire), want);
    }

    #[test]
    fn plays_resume_when_every_event_has_a_position() {
        let most = MAX_RESUME_EVENTS;
        let ids = |count| (0..count).map(|n| format!("ev{n}"));
        for (channel, events, known, resumes) in [
            (Channel::Plays, 2, 2, true),
            (Channel::Plays, 2, 1, false),
            (Channel::Plays, 0, 1, false),
            (Channel::Plays, most, most, true),
            (Channel::Plays, most + 1, most + 1, false),
            // The live channel carries plays too, but it cannot resume them.
            (Channel::Live, 2, 2, false),
        ] {
            let params = SubscriptionParams::new().event_ids(ids(events)).limit(100);
            let params = params.snapshot(true).before_sequence(90).after_sequence(5);
            let mut want = json!(params.wire);
            if resumes {
                let plays: Map<_, _> = ids(events).map(|id| (id, json!(7))).collect();
                want = json!({ "event_ids": want["event_ids"], "limit": 100, "resume": { "plays": plays } });
            }
            let mut registration = Registration {
                id: "a".to_string(),
                channel,
                params,
                answer: None,
                last_sub_sequence: 9,
                play_cursors: ids(known).map(|id| (id, 7)).collect(),
                resuming: None,
                resume_failures: 0,
                failure: None,
            };
            let frame: Value = serde_json::from_str(&registration.subscribe_frame()).unwrap();
            assert_eq!(frame["params"], want, "{channel} {events} {known}");
            // The server numbers the updates of a new subscribe from 1.
            assert_eq!(registration.last_sub_sequence, 0);
        }
    }
}
