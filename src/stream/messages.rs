//! The messages a stream delivers, and how a frame becomes one.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use tokio_tungstenite::tungstenite::Utf8Bytes;

use crate::models::{EventsResponse, FuturesEventsResponse, PlaysResponse};
use crate::stream::payloads::{
    GameStatsUpdate, MarketPriceUpdate, PlayUpdate, ScoreUpdate, StreamHeartbeat, StreamUsage, V1LineUpdate,
};
use crate::values::IntOrString;

/// The frame text as the server sent it. Its `Debug` form is short, so that printing a message
/// does not print everything twice.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Raw(Utf8Bytes);

impl Raw {
    pub(crate) fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Debug for Raw {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

/// One message from a stream. Tell the messages apart with a `match`:
///
/// ```no_run
/// # use therundown::stream::StreamMessage;
/// # fn handle(message: StreamMessage) {
/// match message {
///     StreamMessage::MarketPrice(price) => {
///         let shown = if price.data.closed_at.is_some() {
///             "closed" // a closed line keeps its last price
///         } else {
///             price.data.price.as_deref().unwrap_or("-")
///         };
///         println!("{:?} {:?} {}", price.data.event_id, price.data.line, shown);
///     }
///     StreamMessage::Usage(usage) => println!("{:?} data points left", usage.data.remaining),
///     _ => {}
/// }
/// # }
/// ```
///
/// A message of a type this version of the crate does not know arrives as
/// [`StreamMessage::Unknown`], never as an error. The enum is `#[non_exhaustive]`, so a `match`
/// needs a `_` arm.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum StreamMessage {
    /// One price change, on the markets stream and the V1 stream.
    MarketPrice(MarketPriceMessage),
    /// A score, clock or status change, on the V1 stream.
    Score(ScoreMessage),
    /// One play, sent outside a subscription.
    Play(PlayMessage),
    /// Box-score statistics that changed, sent outside a subscription.
    GameStats(GameStatsMessage),
    /// The keep-alive the server sends every 15 seconds. Delivered only when the stream was
    /// opened with `heartbeats(true)`.
    Heartbeat(HeartbeatMessage),
    /// Data point usage for the key.
    Usage(UsageMessage),
    /// A legacy V1 line change, on the V1 stream.
    V1Line(V1LineMessage),
    /// An error the server reports on the stream.
    Error(StreamErrorFrame),
    /// The server accepted a subscription.
    Subscribed(SubscribedFrame),
    /// The server removed a subscription.
    Unsubscribed(UnsubscribedFrame),
    /// A snapshot of events with their scores and, on the markets channel, their prices.
    EventsSnapshot(EventsSnapshotFrame),
    /// A snapshot of the plays of one event.
    PlaysSnapshot(PlaysSnapshotFrame),
    /// A snapshot of futures competitions.
    FuturesSnapshot(FuturesSnapshotFrame),
    /// Every snapshot frame for a request has been sent.
    SnapshotComplete(SnapshotCompleteFrame),
    /// A snapshot could not be produced.
    SnapshotError(SnapshotErrorFrame),
    /// The snapshot asked for with `resync` has been delivered.
    ResyncAck(ResyncAckFrame),
    /// The server may have missed some price updates on a markets or futures subscription. The
    /// connection stays open. Call `resync` for its current prices, or load them over REST if the
    /// server refuses with `resync_cooldown`. To get every change, read `markets().delta(...)`
    /// from your checkpoint. This is not a skipped `sub_sequence`, which `on_gap` reports.
    ResyncHint(ResyncHintFrame),
    /// The server may have missed some price updates, on the markets stream. The connection
    /// stays open. Load the current prices over REST. To get every change, read
    /// `markets().delta(...)` from your checkpoint; this stream carries no cursor.
    MarketsResyncHint(ResyncHintMessage),
    /// A play replay has caught up.
    ResumeComplete(ResumeCompleteFrame),
    /// A price change on a subscription of the multiplexed stream.
    MarketPriceDelta(MarketPriceDelta),
    /// A score, clock or status change on a subscription of the multiplexed stream.
    ScoreDelta(ScoreDelta),
    /// One play on a subscription of the multiplexed stream.
    PlayDelta(PlayDelta),
    /// Box-score statistics that changed, on a subscription of the multiplexed stream.
    GameStatsDelta(GameStatsDelta),
    /// A message of a type this version of the crate does not know, or one it could not read.
    Unknown(UnknownFrame),
}

/// The `meta` object of a message in the API's `{ meta, data }` envelope.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct StreamMeta {
    /// What the message carries, such as `market_price`.
    #[serde(rename = "type")]
    pub type_: String,
    /// The API version of the payload, such as `v2`. Heartbeat and usage messages leave it out.
    pub version: Option<String>,
    /// When the server produced the message, in Unix seconds.
    pub timestamp: Option<i64>,
    /// The same in Unix milliseconds. Compare it with your clock to see whether your program
    /// keeps up. Heartbeat and usage messages leave it out.
    pub timestamp_ms: Option<i64>,
}

macro_rules! envelope_message {
    ($(#[$doc:meta])* $name:ident, $data:ty) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub struct $name {
            /// The `meta` object of the message.
            pub meta: StreamMeta,
            /// The payload. A field the server left out is `None`.
            pub data: $data,
            pub(crate) raw: Raw,
        }

        impl $name {
            fn build(head: &FrameHead, raw: Raw) -> Result<Self, serde_json::Error> {
                Ok(Self {
                    meta: head.meta(),
                    data: payload(head.data.as_deref())?,
                    raw,
                })
            }
        }
    };
}

envelope_message!(
    /// One price change. The markets stream and the V1 stream deliver it.
    MarketPriceMessage,
    MarketPriceUpdate
);
envelope_message!(
    /// A score, clock or status change. The V1 stream delivers it.
    ScoreMessage,
    ScoreUpdate
);
envelope_message!(
    /// One play, sent outside a subscription.
    PlayMessage,
    PlayUpdate
);
envelope_message!(
    /// Box-score statistics that changed, sent outside a subscription.
    GameStatsMessage,
    GameStatsUpdate
);
envelope_message!(
    /// The keep-alive the server sends every 15 seconds. It is delivered when the stream was
    /// opened with `heartbeats(true)`.
    HeartbeatMessage,
    StreamHeartbeat
);
envelope_message!(
    /// Data point usage for the key. A usage message is never billed.
    UsageMessage,
    StreamUsage
);
envelope_message!(
    /// A legacy V1 line change, delivered by the V1 stream. `meta.type_` is the line family,
    /// such as `moneyline`, `spread_live` or `total_first_half_live`, and decides which price
    /// fields of `data` are set.
    V1LineMessage,
    V1LineUpdate
);

/// The payload of a `resync_hint` message on the markets stream.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct StreamResyncHint {
    /// A machine-readable code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// A machine-readable reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What the server says about it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

envelope_message!(
    /// The server may have missed some price updates, on the markets stream. The connection stays
    /// open. Load the current prices over REST. To get every change, read `markets().delta(...)`
    /// from your checkpoint; this stream carries no cursor.
    ResyncHintMessage,
    StreamResyncHint
);

/// An error the server reports on a stream.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StreamErrorFrame {
    /// The subscription the error is about, on the multiplexed stream. `None` for an error that
    /// concerns the whole connection.
    pub id: Option<String>,
    /// A machine-readable code such as `forbidden`, `duplicate_id` or `buffer_overflow`. Empty
    /// when the server sends none.
    pub code: String,
    /// What went wrong.
    pub message: String,
    /// The connection-wide counter of the frame, when the server sends one.
    pub sequence: Option<i64>,
    pub(crate) raw: Raw,
}

/// The server accepted a subscription.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SubscribedFrame {
    /// The subscription.
    pub id: String,
    /// The server's note, such as "subscribed to plays".
    pub message: Option<String>,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    /// The sportsbook IDs applied for the filter of the same name, when it was requested.
    pub exclude_alternates_affiliate_ids: Vec<i64>,
    pub(crate) raw: Raw,
}

/// The server removed a subscription, after `unsubscribe` or a failed first snapshot.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct UnsubscribedFrame {
    /// The subscription.
    pub id: String,
    /// The server's note.
    pub message: Option<String>,
    pub(crate) raw: Raw,
}

macro_rules! snapshot_frame {
    ($(#[$doc:meta])* $name:ident, $data:ty, $what:literal $(, $(#[$extra_doc:meta])* $extra:ident: $extra_type:ty)?) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub struct $name {
            /// The subscription the snapshot belongs to.
            pub id: String,
            /// The connection-wide counter of the frame.
            pub sequence: i64,
            /// The subscription's channel, such as `markets`.
            pub channel: String,
            /// A position in the market delta feed taken before the snapshot was read, the lowest
            /// of the parts sent so far. A later part can lower it, so take your checkpoint from
            /// `snapshot_complete`.
            pub delta_last_id: Option<String>,
            /// The filters the server applied.
            pub scope: Map<String, Value>,
            $($(#[$extra_doc])* pub $extra: $extra_type,)?
            #[doc = $what]
            pub data: $data,
            pub(crate) raw: Raw,
        }

        impl $name {
            fn build(head: &mut FrameHead, raw: Raw) -> Result<Self, serde_json::Error> {
                Ok(Self {
                    id: head.id().to_string(),
                    sequence: head.sequence.unwrap_or(0),
                    channel: head.channel.clone().unwrap_or_default(),
                    delta_last_id: head.delta_last_id(),
                    scope: head.scope.take().unwrap_or_default(),
                    $($extra: head.$extra,)?
                    data: payload(head.data.as_deref())?,
                    raw,
                })
            }
        }
    };
}

snapshot_frame!(
    /// A snapshot of events with their scores and, on the markets channel, their prices.
    EventsSnapshotFrame,
    EventsResponse,
    "The events."
);
snapshot_frame!(
    /// A snapshot of the plays of one event.
    PlaysSnapshotFrame,
    PlaysResponse,
    "The plays.",
    /// How many plays the snapshot holds and the range of their sequences. `None` when the
    /// server sends none.
    cursor: Option<PlaysSnapshotCursor>
);
snapshot_frame!(
    /// A snapshot of futures competitions.
    FuturesSnapshotFrame,
    FuturesEventsResponse,
    "The competitions."
);

/// How many plays a play snapshot holds and the range of their sequences.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct PlaysSnapshotCursor {
    /// The number of plays in the snapshot.
    pub count: i64,
    /// The lowest play sequence in the snapshot.
    pub oldest_sequence: i64,
    /// The highest play sequence in the snapshot.
    pub newest_sequence: i64,
}

/// Every snapshot frame for a request has been sent. Live updates follow.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SnapshotCompleteFrame {
    /// The subscription.
    pub id: String,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    /// The subscription's channel, such as `markets`.
    pub channel: String,
    /// The lowest position in the market delta feed taken before the snapshot was read. Once you
    /// have applied the whole snapshot, it is a checkpoint for `markets().delta(...)`.
    pub delta_last_id: Option<String>,
    /// The server's note.
    pub message: Option<String>,
    pub(crate) raw: Raw,
}

/// A snapshot could not be produced. `code` says why, for example `missing_snapshot_params`,
/// `snapshot_rate_limited` or `resync_cooldown`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SnapshotErrorFrame {
    /// The subscription.
    pub id: String,
    /// A machine-readable code. Empty when the server sends none.
    pub code: String,
    /// What went wrong.
    pub message: String,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    pub(crate) raw: Raw,
}

/// The snapshot asked for with `resync` has been delivered. The live updates continue.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResyncAckFrame {
    /// The subscription.
    pub id: String,
    /// The server's note.
    pub message: Option<String>,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    pub(crate) raw: Raw,
}

/// The server may have missed some price updates on a markets or futures subscription. The
/// connection stays open. Call `resync` for its current prices, or load them over REST if the
/// server refuses with `resync_cooldown`. To get every change, read `markets().delta(...)` from
/// your checkpoint. This is not a skipped `sub_sequence`, which `on_gap` reports.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResyncHintFrame {
    /// The subscription.
    pub id: String,
    /// A machine-readable code. Empty when the server sends none.
    pub code: String,
    /// What the server says about it. Empty when the server sends none.
    pub message: String,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    pub(crate) raw: Raw,
}

/// A play replay requested with `resume_plays` has caught up. Live plays follow.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResumeCompleteFrame {
    /// The subscription.
    pub id: String,
    /// The connection-wide counter of the frame.
    pub sequence: i64,
    /// For each event, the highest play sequence that was replayed.
    pub cursors: HashMap<String, i64>,
    pub(crate) raw: Raw,
}

macro_rules! delta_frame {
    ($(#[$doc:meta])* $name:ident, $data:ty, $what:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        #[non_exhaustive]
        pub struct $name {
            /// The subscription this update belongs to.
            pub id: String,
            /// A counter across the whole connection. Use `sub_sequence`, not this, to detect
            /// gaps.
            pub sequence: i64,
            /// A counter for this subscription that goes up by one per update, from 1.
            pub sub_sequence: i64,
            /// A recent position in the market delta feed when this update was sent. It is not
            /// this update's own position and can be past changes you have not received, so do
            /// not resume `markets().delta(...)` from it: keep a checkpoint instead. On `score`,
            /// `play` and `game_stats` deltas it is still a markets delta position, not a play or
            /// stat cursor.
            pub delta_last_id: Option<String>,
            /// The `meta` object of the update.
            pub meta: StreamMeta,
            #[doc = $what]
            pub data: $data,
            pub(crate) raw: Raw,
        }

        impl $name {
            fn build(head: &FrameHead, update: Update, raw: Raw) -> Result<Self, serde_json::Error> {
                Ok(Self {
                    id: head.id().to_string(),
                    sequence: head.sequence.unwrap_or(0),
                    sub_sequence: head.sub_sequence.unwrap_or(0),
                    delta_last_id: head.delta_last_id(),
                    meta: update.meta,
                    data: payload(update.data.as_deref())?,
                    raw,
                })
            }
        }
    };
}

delta_frame!(
    /// A price change on a subscription of the multiplexed stream.
    MarketPriceDelta,
    MarketPriceUpdate,
    "The price change."
);
delta_frame!(
    /// A score, clock or status change on a subscription of the multiplexed stream.
    ScoreDelta,
    ScoreUpdate,
    "The change."
);
delta_frame!(
    /// One play on a subscription of the multiplexed stream.
    PlayDelta,
    PlayUpdate,
    "The play."
);
delta_frame!(
    /// Box-score statistics that changed, on a subscription of the multiplexed stream.
    GameStatsDelta,
    GameStatsUpdate,
    "The rows that changed."
);

/// A message of a type this version of the crate does not know, or one it could not read.
/// [`raw`](UnknownFrame::raw) returns everything the server sent.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct UnknownFrame {
    /// The type of the message as the API names it. It can be empty.
    pub type_: String,
    /// Why the message could not be read, when it is of a known type.
    pub error: Option<String>,
    pub(crate) raw: Raw,
}

macro_rules! raw_text {
    ($($variant:ident($name:ident)),* $(,)?) => {
        $(impl $name {
            /// The message exactly as the server sent it: for a field this version of the crate
            /// does not know, or to pass the message on unchanged.
            pub fn raw(&self) -> &str {
                self.raw.as_str()
            }
        })*

        impl StreamMessage {
            /// The message exactly as the server sent it: for a field this version of the crate
            /// does not know, or to pass the message on unchanged.
            pub fn raw(&self) -> &str {
                match self {
                    $(StreamMessage::$variant(message) => message.raw(),)*
                }
            }
        }
    };
}

raw_text!(
    MarketPrice(MarketPriceMessage),
    Score(ScoreMessage),
    Play(PlayMessage),
    GameStats(GameStatsMessage),
    Heartbeat(HeartbeatMessage),
    Usage(UsageMessage),
    V1Line(V1LineMessage),
    Error(StreamErrorFrame),
    Subscribed(SubscribedFrame),
    Unsubscribed(UnsubscribedFrame),
    EventsSnapshot(EventsSnapshotFrame),
    PlaysSnapshot(PlaysSnapshotFrame),
    FuturesSnapshot(FuturesSnapshotFrame),
    SnapshotComplete(SnapshotCompleteFrame),
    SnapshotError(SnapshotErrorFrame),
    ResyncAck(ResyncAckFrame),
    ResyncHint(ResyncHintFrame),
    MarketsResyncHint(ResyncHintMessage),
    ResumeComplete(ResumeCompleteFrame),
    MarketPriceDelta(MarketPriceDelta),
    ScoreDelta(ScoreDelta),
    PlayDelta(PlayDelta),
    GameStatsDelta(GameStatsDelta),
    Unknown(UnknownFrame),
);

impl StreamMessage {
    /// The type of the message as the API names it, such as `market_price`, `delta` or
    /// `snapshot`. For a V1 line change it is the line family, such as `moneyline`.
    pub fn message_type(&self) -> &str {
        match self {
            StreamMessage::MarketPrice(_) => "market_price",
            StreamMessage::Score(_) => "score",
            StreamMessage::Play(_) => "play",
            StreamMessage::GameStats(_) => "game_stats",
            StreamMessage::Heartbeat(_) => "heartbeat",
            StreamMessage::Usage(_) => "usage",
            StreamMessage::V1Line(m) => &m.meta.type_,
            StreamMessage::Error(_) => "error",
            StreamMessage::Subscribed(_) => "subscribed",
            StreamMessage::Unsubscribed(_) => "unsubscribed",
            StreamMessage::EventsSnapshot(_)
            | StreamMessage::PlaysSnapshot(_)
            | StreamMessage::FuturesSnapshot(_) => "snapshot",
            StreamMessage::SnapshotComplete(_) => "snapshot_complete",
            StreamMessage::SnapshotError(_) => "snapshot_error",
            StreamMessage::ResyncAck(_) => "resync_ack",
            StreamMessage::ResyncHint(_) | StreamMessage::MarketsResyncHint(_) => "resync_hint",
            StreamMessage::ResumeComplete(_) => "resume_complete",
            StreamMessage::MarketPriceDelta(_)
            | StreamMessage::ScoreDelta(_)
            | StreamMessage::PlayDelta(_)
            | StreamMessage::GameStatsDelta(_) => "delta",
            StreamMessage::Unknown(m) => &m.type_,
        }
    }

    /// The subscription the message belongs to, on the multiplexed stream. `None` for a message
    /// that belongs to no subscription.
    pub fn subscription_id(&self) -> Option<&str> {
        let id = match self {
            StreamMessage::Error(m) => return m.id.as_deref(),
            StreamMessage::Subscribed(m) => &m.id,
            StreamMessage::Unsubscribed(m) => &m.id,
            StreamMessage::EventsSnapshot(m) => &m.id,
            StreamMessage::PlaysSnapshot(m) => &m.id,
            StreamMessage::FuturesSnapshot(m) => &m.id,
            StreamMessage::SnapshotComplete(m) => &m.id,
            StreamMessage::SnapshotError(m) => &m.id,
            StreamMessage::ResyncAck(m) => &m.id,
            StreamMessage::ResyncHint(m) => &m.id,
            StreamMessage::ResumeComplete(m) => &m.id,
            StreamMessage::MarketPriceDelta(m) => &m.id,
            StreamMessage::ScoreDelta(m) => &m.id,
            StreamMessage::PlayDelta(m) => &m.id,
            StreamMessage::GameStatsDelta(m) => &m.id,
            _ => return None,
        };
        Some(id.as_str()).filter(|id| !id.is_empty())
    }
}

/// The parts of a frame that say what it is, read in one pass. The payload in `data` is read
/// afterwards, once its type is known.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub(crate) struct FrameHead {
    #[serde(rename = "type")]
    type_: Option<String>,
    meta: Option<StreamMeta>,
    data: Option<Box<RawValue>>,
    pub(crate) id: Option<String>,
    sequence: Option<i64>,
    pub(crate) sub_sequence: Option<i64>,
    delta_last_id: Option<IntOrString>,
    channel: Option<String>,
    snapshot_type: Option<String>,
    pub(crate) code: Option<String>,
    pub(crate) message: Option<String>,
    scope: Option<Map<String, Value>>,
    cursor: Option<PlaysSnapshotCursor>,
    pub(crate) cursors: Option<HashMap<String, i64>>,
    exclude_alternates_affiliate_ids: Option<Vec<i64>>,

    /// The frame's own type, or else `meta.type`.
    #[serde(skip)]
    pub(crate) kind: String,
}

impl FrameHead {
    /// The subscription id, or an empty string.
    pub(crate) fn id(&self) -> &str {
        self.id.as_deref().unwrap_or("")
    }

    /// The position in the market delta feed, when the frame carries one.
    pub(crate) fn delta_last_id(&self) -> Option<String> {
        self.delta_last_id
            .as_ref()
            .map(ToString::to_string)
            .filter(|id| !id.is_empty())
    }

    fn set_kind(&mut self) {
        self.kind = match (&self.type_, &self.meta) {
            (Some(kind), _) if !kind.is_empty() => kind.clone(),
            (_, Some(meta)) => meta.type_.clone(),
            _ => String::new(),
        };
    }

    fn meta(&self) -> StreamMeta {
        match &self.meta {
            Some(meta) => meta.clone(),
            None => StreamMeta {
                type_: self.kind.clone(),
                ..StreamMeta::default()
            },
        }
    }
}

/// Reads a payload. A missing payload gives an empty value.
fn payload<T: serde::de::DeserializeOwned + Default>(
    data: Option<&RawValue>,
) -> Result<T, serde_json::Error> {
    match data {
        None => Ok(T::default()),
        Some(raw) if raw.get() == "null" => Ok(T::default()),
        Some(raw) => serde_json::from_str(raw.get()),
    }
}

/// Turns a frame into a message. It returns `None` for a frame that is not a JSON object,
/// which is ignored. On the V1 stream a message of an unknown type is a line change.
pub(crate) fn decode_frame(text: Utf8Bytes, v1: bool) -> Option<(FrameHead, StreamMessage)> {
    if !text.as_str().trim_start().starts_with('{') {
        return None;
    }
    let mut head: FrameHead = match serde_json::from_str(text.as_str()) {
        Ok(head) => head,
        Err(err) => {
            // Not JSON at all is ignored. Otherwise a field has a type this version does not
            // expect: the frame is passed on as it is, with its type when that can be read.
            let value: Value = serde_json::from_str(text.as_str()).ok()?;
            let kind = [&value["type"], &value["meta"]["type"]]
                .into_iter()
                .filter_map(Value::as_str)
                .find(|kind| !kind.is_empty())
                .unwrap_or("");
            let head = FrameHead {
                kind: kind.to_string(),
                ..FrameHead::default()
            };
            let message = unknown(&head, Raw(text), Some(err));
            return Some((head, message));
        }
    };
    head.set_kind();
    let raw = Raw(text);
    let message = build(&mut head, raw.clone(), v1).unwrap_or_else(|err| unknown(&head, raw, Some(err)));
    // The payload has been read. Its text is not needed again.
    head.data = None;
    Some((head, message))
}

/// Builds the typed message for a frame.
fn build(head: &mut FrameHead, raw: Raw, v1: bool) -> Result<StreamMessage, serde_json::Error> {
    let id = head.id().to_string();
    let sequence = head.sequence.unwrap_or(0);
    let message = match head.kind.as_str() {
        "market_price" => StreamMessage::MarketPrice(MarketPriceMessage::build(head, raw)?),
        "score" => StreamMessage::Score(ScoreMessage::build(head, raw)?),
        "play" => StreamMessage::Play(PlayMessage::build(head, raw)?),
        "game_stats" => StreamMessage::GameStats(GameStatsMessage::build(head, raw)?),
        "heartbeat" => StreamMessage::Heartbeat(HeartbeatMessage::build(head, raw)?),
        "usage" => StreamMessage::Usage(UsageMessage::build(head, raw)?),
        "error" => StreamMessage::Error(StreamErrorFrame {
            id: head.id.clone().filter(|id| !id.is_empty()),
            code: head.code.clone().unwrap_or_default(),
            message: head.message.clone().unwrap_or_default(),
            sequence: head.sequence,
            raw,
        }),
        "subscribed" => StreamMessage::Subscribed(SubscribedFrame {
            id,
            message: head.message.clone(),
            sequence,
            exclude_alternates_affiliate_ids: head
                .exclude_alternates_affiliate_ids
                .take()
                .unwrap_or_default(),
            raw,
        }),
        "unsubscribed" => StreamMessage::Unsubscribed(UnsubscribedFrame {
            id,
            message: head.message.clone(),
            raw,
        }),
        "snapshot_complete" => StreamMessage::SnapshotComplete(SnapshotCompleteFrame {
            id,
            sequence,
            channel: head.channel.clone().unwrap_or_default(),
            delta_last_id: head.delta_last_id(),
            message: head.message.clone(),
            raw,
        }),
        "snapshot_error" => StreamMessage::SnapshotError(SnapshotErrorFrame {
            id,
            code: head.code.clone().unwrap_or_default(),
            message: head.message.clone().unwrap_or_default(),
            sequence,
            raw,
        }),
        "resync_ack" => StreamMessage::ResyncAck(ResyncAckFrame {
            id,
            message: head.message.clone(),
            sequence,
            raw,
        }),
        "resync_hint" => {
            // On the multiplexed stream the frame names its own type. On the markets stream the
            // type is in `meta`.
            if head.type_.as_deref().unwrap_or("").is_empty() {
                StreamMessage::MarketsResyncHint(ResyncHintMessage::build(head, raw)?)
            } else {
                StreamMessage::ResyncHint(ResyncHintFrame {
                    id,
                    code: head.code.clone().unwrap_or_default(),
                    message: head.message.clone().unwrap_or_default(),
                    sequence,
                    raw,
                })
            }
        }
        "resume_complete" => StreamMessage::ResumeComplete(ResumeCompleteFrame {
            id,
            sequence,
            cursors: head.cursors.clone().unwrap_or_default(),
            raw,
        }),
        "snapshot" => match head.snapshot_type.as_deref() {
            Some("events") => StreamMessage::EventsSnapshot(EventsSnapshotFrame::build(head, raw)?),
            Some("plays") => StreamMessage::PlaysSnapshot(PlaysSnapshotFrame::build(head, raw)?),
            Some("futures") => StreamMessage::FuturesSnapshot(FuturesSnapshotFrame::build(head, raw)?),
            _ => unknown(head, raw, None),
        },
        "delta" => return delta(head, raw),
        kind => {
            let untyped = head.type_.as_deref().unwrap_or("").is_empty();
            if v1 && untyped && !kind.is_empty() {
                StreamMessage::V1Line(V1LineMessage::build(head, raw)?)
            } else {
                unknown(head, raw, None)
            }
        }
    };
    Ok(message)
}

fn unknown(head: &FrameHead, raw: Raw, error: Option<serde_json::Error>) -> StreamMessage {
    StreamMessage::Unknown(UnknownFrame {
        type_: head.kind.clone(),
        error: error.map(|err| err.to_string()),
        raw,
    })
}

/// The data of a delta frame, which is itself a `{ meta, data }` envelope.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Update {
    meta: StreamMeta,
    data: Option<Box<RawValue>>,
}

/// Builds the message for a delta frame.
fn delta(head: &FrameHead, raw: Raw) -> Result<StreamMessage, serde_json::Error> {
    let update: Update = payload(head.data.as_deref())?;
    Ok(match update.meta.type_.as_str() {
        "market_price" => StreamMessage::MarketPriceDelta(MarketPriceDelta::build(head, update, raw)?),
        "score" => StreamMessage::ScoreDelta(ScoreDelta::build(head, update, raw)?),
        "play" => StreamMessage::PlayDelta(PlayDelta::build(head, update, raw)?),
        "game_stats" => StreamMessage::GameStatsDelta(GameStatsDelta::build(head, update, raw)?),
        _ => unknown(head, raw, None),
    })
}
