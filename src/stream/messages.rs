//! The messages a stream delivers, and how a frame becomes one.

use std::collections::HashMap;
use std::fmt;

use serde::Deserialize;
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
///         println!("{:?} {:?} {:?}", price.data.event_id, price.data.line, price.data.price);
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
            /// A position in the market delta feed taken before the snapshot was read.
            pub delta_last_id: Option<String>,
            /// The filters the server applied.
            pub scope: Map<String, Value>,
            $($(#[$extra_doc])* pub $extra: $extra_type,)?
            #[doc = $what]
            pub data: $data,
            pub(crate) raw: Raw,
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
    /// A position in the market delta feed taken before the snapshot was read.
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
            /// A position in the market delta feed, for catching up over REST with
            /// `client.markets().delta`.
            pub delta_last_id: Option<String>,
            /// The `meta` object of the update.
            pub meta: StreamMeta,
            #[doc = $what]
            pub data: $data,
            pub(crate) raw: Raw,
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
    ($($name:ident),* $(,)?) => {$(
        impl $name {
            /// The message exactly as the server sent it: for a field this version of the crate
            /// does not know, or to pass the message on unchanged.
            pub fn raw(&self) -> &str {
                self.raw.as_str()
            }
        }
    )*};
}

raw_text!(
    MarketPriceMessage,
    ScoreMessage,
    PlayMessage,
    GameStatsMessage,
    HeartbeatMessage,
    UsageMessage,
    V1LineMessage,
    StreamErrorFrame,
    SubscribedFrame,
    UnsubscribedFrame,
    EventsSnapshotFrame,
    PlaysSnapshotFrame,
    FuturesSnapshotFrame,
    SnapshotCompleteFrame,
    SnapshotErrorFrame,
    ResyncAckFrame,
    ResumeCompleteFrame,
    MarketPriceDelta,
    ScoreDelta,
    PlayDelta,
    GameStatsDelta,
    UnknownFrame,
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
            StreamMessage::ResumeComplete(_) => "resume_complete",
            StreamMessage::MarketPriceDelta(_)
            | StreamMessage::ScoreDelta(_)
            | StreamMessage::PlayDelta(_)
            | StreamMessage::GameStatsDelta(_) => "delta",
            StreamMessage::Unknown(m) => &m.type_,
        }
    }

    /// The message exactly as the server sent it: for a field this version of the crate does
    /// not know, or to pass the message on unchanged.
    pub fn raw(&self) -> &str {
        match self {
            StreamMessage::MarketPrice(m) => m.raw(),
            StreamMessage::Score(m) => m.raw(),
            StreamMessage::Play(m) => m.raw(),
            StreamMessage::GameStats(m) => m.raw(),
            StreamMessage::Heartbeat(m) => m.raw(),
            StreamMessage::Usage(m) => m.raw(),
            StreamMessage::V1Line(m) => m.raw(),
            StreamMessage::Error(m) => m.raw(),
            StreamMessage::Subscribed(m) => m.raw(),
            StreamMessage::Unsubscribed(m) => m.raw(),
            StreamMessage::EventsSnapshot(m) => m.raw(),
            StreamMessage::PlaysSnapshot(m) => m.raw(),
            StreamMessage::FuturesSnapshot(m) => m.raw(),
            StreamMessage::SnapshotComplete(m) => m.raw(),
            StreamMessage::SnapshotError(m) => m.raw(),
            StreamMessage::ResyncAck(m) => m.raw(),
            StreamMessage::ResumeComplete(m) => m.raw(),
            StreamMessage::MarketPriceDelta(m) => m.raw(),
            StreamMessage::ScoreDelta(m) => m.raw(),
            StreamMessage::PlayDelta(m) => m.raw(),
            StreamMessage::GameStatsDelta(m) => m.raw(),
            StreamMessage::Unknown(m) => m.raw(),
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
            let kind = match value
                .get("type")
                .and_then(Value::as_str)
                .filter(|kind| !kind.is_empty())
            {
                Some(kind) => kind,
                None => value
                    .get("meta")
                    .and_then(|meta| meta.get("type"))
                    .and_then(Value::as_str)
                    .unwrap_or(""),
            };
            let head = FrameHead {
                kind: kind.to_string(),
                ..FrameHead::default()
            };
            let unknown = UnknownFrame {
                type_: head.kind.clone(),
                error: Some(err.to_string()),
                raw: Raw(text),
            };
            return Some((head, StreamMessage::Unknown(unknown)));
        }
    };
    head.set_kind();
    let raw = Raw(text);
    let message = match build(&mut head, raw.clone(), v1) {
        Ok(message) => message,
        Err(err) => StreamMessage::Unknown(UnknownFrame {
            type_: head.kind.clone(),
            error: Some(err.to_string()),
            raw,
        }),
    };
    // The payload has been read. Its text is not needed again.
    head.data = None;
    Some((head, message))
}

/// Builds the typed message for a frame.
fn build(head: &mut FrameHead, raw: Raw, v1: bool) -> Result<StreamMessage, serde_json::Error> {
    let data = head.data.as_deref();
    let id = head.id().to_string();
    let sequence = head.sequence.unwrap_or(0);
    let message = match head.kind.as_str() {
        "market_price" => StreamMessage::MarketPrice(MarketPriceMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
        "score" => StreamMessage::Score(ScoreMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
        "play" => StreamMessage::Play(PlayMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
        "game_stats" => StreamMessage::GameStats(GameStatsMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
        "heartbeat" => StreamMessage::Heartbeat(HeartbeatMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
        "usage" => StreamMessage::Usage(UsageMessage {
            meta: head.meta(),
            data: payload(data)?,
            raw,
        }),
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
        "resume_complete" => StreamMessage::ResumeComplete(ResumeCompleteFrame {
            id,
            sequence,
            cursors: head.cursors.clone().unwrap_or_default(),
            raw,
        }),
        "snapshot" => {
            let channel = head.channel.clone().unwrap_or_default();
            let delta_last_id = head.delta_last_id();
            match head.snapshot_type.as_deref() {
                Some("events") => StreamMessage::EventsSnapshot(EventsSnapshotFrame {
                    data: payload(data)?,
                    id,
                    sequence,
                    channel,
                    delta_last_id,
                    scope: head.scope.take().unwrap_or_default(),
                    raw,
                }),
                Some("plays") => StreamMessage::PlaysSnapshot(PlaysSnapshotFrame {
                    data: payload(data)?,
                    id,
                    sequence,
                    channel,
                    delta_last_id,
                    scope: head.scope.take().unwrap_or_default(),
                    cursor: head.cursor,
                    raw,
                }),
                Some("futures") => StreamMessage::FuturesSnapshot(FuturesSnapshotFrame {
                    data: payload(data)?,
                    id,
                    sequence,
                    channel,
                    delta_last_id,
                    scope: head.scope.take().unwrap_or_default(),
                    raw,
                }),
                _ => unknown(head, raw),
            }
        }
        "delta" => return delta(head, raw),
        kind => {
            let untyped = head.type_.as_deref().unwrap_or("").is_empty();
            match &head.meta {
                Some(meta) if v1 && untyped && !kind.is_empty() => StreamMessage::V1Line(V1LineMessage {
                    meta: meta.clone(),
                    data: payload(data)?,
                    raw,
                }),
                _ => unknown(head, raw),
            }
        }
    };
    Ok(message)
}

fn unknown(head: &FrameHead, raw: Raw) -> StreamMessage {
    StreamMessage::Unknown(UnknownFrame {
        type_: head.kind.clone(),
        error: None,
        raw,
    })
}

/// Builds the message for a delta frame, whose data is itself a `{ meta, data }` envelope.
fn delta(head: &FrameHead, raw: Raw) -> Result<StreamMessage, serde_json::Error> {
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct Inner {
        meta: StreamMeta,
        data: Option<Box<RawValue>>,
    }
    let inner: Inner = payload(head.data.as_deref())?;
    let data = inner.data.as_deref();
    let id = head.id().to_string();
    let sequence = head.sequence.unwrap_or(0);
    let sub_sequence = head.sub_sequence.unwrap_or(0);
    let delta_last_id = head.delta_last_id();
    let meta = inner.meta;
    let message = match meta.type_.as_str() {
        "market_price" => StreamMessage::MarketPriceDelta(MarketPriceDelta {
            data: payload(data)?,
            id,
            sequence,
            sub_sequence,
            delta_last_id,
            meta,
            raw,
        }),
        "score" => StreamMessage::ScoreDelta(ScoreDelta {
            data: payload(data)?,
            id,
            sequence,
            sub_sequence,
            delta_last_id,
            meta,
            raw,
        }),
        "play" => StreamMessage::PlayDelta(PlayDelta {
            data: payload(data)?,
            id,
            sequence,
            sub_sequence,
            delta_last_id,
            meta,
            raw,
        }),
        "game_stats" => StreamMessage::GameStatsDelta(GameStatsDelta {
            data: payload(data)?,
            id,
            sequence,
            sub_sequence,
            delta_last_id,
            meta,
            raw,
        }),
        _ => unknown(head, raw),
    };
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(text: &str, v1: bool) -> Option<(FrameHead, StreamMessage)> {
        decode_frame(Utf8Bytes::from(text), v1)
    }

    fn message(text: &str) -> StreamMessage {
        decode(text, false).expect("a message").1
    }

    #[test]
    fn frames_that_are_not_objects_are_ignored() {
        for text in [
            "",
            "   ",
            "[1,2]",
            "\"text\"",
            "42",
            "null",
            "{not json",
            "{\"type\": ",
        ] {
            assert!(decode(text, false).is_none(), "{text:?}");
        }
    }

    #[test]
    fn envelope_messages() {
        let text = r#"{"meta":{"type":"market_price","version":"v2","timestamp":1765045800},"data":{"event_id":"abc","market_id":1,"line":"-3.5","price":"-110"}}"#;
        let StreamMessage::MarketPrice(price) = message(text) else {
            panic!("not a price")
        };
        assert_eq!(price.meta.type_, "market_price");
        assert_eq!(price.meta.version.as_deref(), Some("v2"));
        assert_eq!(price.meta.timestamp, Some(1765045800));
        assert_eq!(price.data.event_id.as_deref(), Some("abc"));
        assert_eq!(price.raw(), text);

        let usage = message(r#"{"meta":{"type":"usage"},"data":{"used":10,"remaining":90,"limit":100}}"#);
        assert_eq!(usage.message_type(), "usage");
        let StreamMessage::Usage(usage) = usage else {
            panic!("not usage")
        };
        assert_eq!(
            (usage.data.used, usage.data.remaining, usage.data.limit),
            (Some(10), Some(90), Some(100))
        );

        let heartbeat = message(r#"{"meta":{"type":"heartbeat"},"data":{"now":"2026-12-06T18:30:00Z"}}"#);
        assert!(matches!(heartbeat, StreamMessage::Heartbeat(_)));
        assert_eq!(heartbeat.subscription_id(), None);
    }

    #[test]
    fn a_missing_or_null_payload_gives_an_empty_value() {
        for text in [
            r#"{"meta":{"type":"score"}}"#,
            r#"{"meta":{"type":"score"},"data":null}"#,
        ] {
            let StreamMessage::Score(score) = message(text) else {
                panic!("not a score")
            };
            assert_eq!(score.data, ScoreUpdate::default(), "{text}");
        }
    }

    #[test]
    fn the_frame_type_wins_over_the_meta_type() {
        let frame =
            message(r#"{"type":"subscribed","meta":{"type":"market_price"},"id":"markets-1","sequence":3}"#);
        let StreamMessage::Subscribed(frame) = frame else {
            panic!("not subscribed")
        };
        assert_eq!((frame.id.as_str(), frame.sequence), ("markets-1", 3));
        assert_eq!(frame.message, None);
    }

    #[test]
    fn subscription_frames() {
        let frame = message(
            r#"{"type":"subscribed","id":"m","message":"subscribed to markets","sequence":1,"exclude_alternates_affiliate_ids":[19,23]}"#,
        );
        assert_eq!(frame.subscription_id(), Some("m"));
        let StreamMessage::Subscribed(frame) = frame else {
            panic!("not subscribed")
        };
        assert_eq!(frame.message.as_deref(), Some("subscribed to markets"));
        assert_eq!(frame.exclude_alternates_affiliate_ids, vec![19, 23]);

        let StreamMessage::Unsubscribed(frame) =
            message(r#"{"type":"unsubscribed","id":"m","message":"bye"}"#)
        else {
            panic!("not unsubscribed")
        };
        assert_eq!((frame.id.as_str(), frame.message.as_deref()), ("m", Some("bye")));

        let StreamMessage::Error(frame) =
            message(r#"{"type":"error","id":"m","code":"forbidden","message":"no access","sequence":7}"#)
        else {
            panic!("not an error")
        };
        assert_eq!(frame.id.as_deref(), Some("m"));
        assert_eq!(
            (frame.code.as_str(), frame.message.as_str(), frame.sequence),
            ("forbidden", "no access", Some(7))
        );

        let frame = message(r#"{"type":"error","code":"buffer_overflow","message":"too slow"}"#);
        assert_eq!(frame.subscription_id(), None);
        let StreamMessage::Error(frame) = frame else {
            panic!("not an error")
        };
        assert_eq!((frame.id, frame.sequence), (None, None));

        let StreamMessage::SnapshotError(frame) = message(
            r#"{"type":"snapshot_error","id":"m","code":"resync_cooldown","message":"wait","sequence":9}"#,
        ) else {
            panic!("not a snapshot error")
        };
        assert_eq!(
            (frame.code.as_str(), frame.message.as_str(), frame.sequence),
            ("resync_cooldown", "wait", 9)
        );

        let StreamMessage::ResyncAck(frame) = message(r#"{"type":"resync_ack","id":"m","sequence":11}"#)
        else {
            panic!("not a resync ack")
        };
        assert_eq!(
            (frame.id.as_str(), frame.sequence, frame.message),
            ("m", 11, None)
        );

        let StreamMessage::ResumeComplete(frame) =
            message(r#"{"type":"resume_complete","id":"p","sequence":12,"cursors":{"ev1":40,"ev2":7}}"#)
        else {
            panic!("not resume complete")
        };
        assert_eq!(frame.cursors.get("ev1"), Some(&40));
        assert_eq!(frame.cursors.len(), 2);
    }

    #[test]
    fn snapshots() {
        let text = r#"{"type":"snapshot","snapshot_type":"events","id":"m","sequence":2,"channel":"markets","delta_last_id":"1765045800-5","scope":{"sport_ids":[4]},"data":{"events":[{"event_id":"e1"}]}}"#;
        let StreamMessage::EventsSnapshot(frame) = message(text) else {
            panic!("not an events snapshot")
        };
        assert_eq!(
            (frame.id.as_str(), frame.sequence, frame.channel.as_str()),
            ("m", 2, "markets")
        );
        assert_eq!(frame.delta_last_id.as_deref(), Some("1765045800-5"));
        assert_eq!(frame.scope.get("sport_ids"), Some(&serde_json::json!([4])));
        assert_eq!(frame.data.events.len(), 1);

        let text = r#"{"type":"snapshot","snapshot_type":"plays","id":"p","sequence":4,"channel":"plays","cursor":{"count":2,"oldest_sequence":5,"newest_sequence":6},"data":{"plays":[{"sequence":5},{"sequence":6}]}}"#;
        let StreamMessage::PlaysSnapshot(frame) = message(text) else {
            panic!("not a plays snapshot")
        };
        let cursor = frame.cursor.expect("a cursor");
        assert_eq!(
            (cursor.count, cursor.oldest_sequence, cursor.newest_sequence),
            (2, 5, 6)
        );
        assert_eq!(frame.delta_last_id, None);

        let text = r#"{"type":"snapshot","snapshot_type":"futures","id":"f","sequence":5,"channel":"futures","data":{}}"#;
        assert!(matches!(message(text), StreamMessage::FuturesSnapshot(_)));

        // A snapshot of a kind this version does not know is passed on, not dropped.
        let text = r#"{"type":"snapshot","snapshot_type":"standings","id":"s","data":{}}"#;
        let frame = message(text);
        assert_eq!(frame.message_type(), "snapshot");
        let StreamMessage::Unknown(frame) = frame else {
            panic!("not unknown")
        };
        assert_eq!((frame.error.as_deref(), frame.raw()), (None, text));

        let StreamMessage::SnapshotComplete(frame) = message(
            r#"{"type":"snapshot_complete","id":"m","sequence":6,"channel":"markets","delta_last_id":42,"message":"done"}"#,
        ) else {
            panic!("not snapshot complete")
        };
        // The position can arrive as a number.
        assert_eq!(frame.delta_last_id.as_deref(), Some("42"));
        assert_eq!(frame.message.as_deref(), Some("done"));
    }

    #[test]
    fn deltas() {
        let text = r#"{"type":"delta","id":"m","sequence":20,"sub_sequence":3,"delta_last_id":"99-1","data":{"meta":{"type":"market_price","version":"v2"},"data":{"event_id":"e1","price":"-105"}}}"#;
        let (head, frame) = decode(text, false).expect("a delta");
        assert_eq!(
            (head.kind.as_str(), head.id(), head.sub_sequence),
            ("delta", "m", Some(3))
        );
        assert_eq!(head.delta_last_id().as_deref(), Some("99-1"));
        assert_eq!(frame.message_type(), "delta");
        assert_eq!(frame.subscription_id(), Some("m"));
        let StreamMessage::MarketPriceDelta(frame) = frame else {
            panic!("not a price delta")
        };
        assert_eq!((frame.sequence, frame.sub_sequence), (20, 3));
        assert_eq!(frame.meta.type_, "market_price");
        assert_eq!(frame.data.event_id.as_deref(), Some("e1"));

        let score = r#"{"type":"delta","id":"s","sequence":1,"sub_sequence":1,"data":{"meta":{"type":"score"},"data":{"event_id":"e1"}}}"#;
        assert!(matches!(message(score), StreamMessage::ScoreDelta(_)));
        let play = r#"{"type":"delta","id":"p","sequence":1,"sub_sequence":1,"data":{"meta":{"type":"play"},"data":{"event_id":"e1","sequence":8}}}"#;
        let StreamMessage::PlayDelta(play) = message(play) else {
            panic!("not a play delta")
        };
        assert_eq!(play.data.sequence, Some(8));
        let stats = r#"{"type":"delta","id":"g","sequence":1,"sub_sequence":1,"data":{"meta":{"type":"game_stats"},"data":{}}}"#;
        assert!(matches!(message(stats), StreamMessage::GameStatsDelta(_)));

        // A delta of a kind this version does not know.
        let other = r#"{"type":"delta","id":"x","sequence":1,"sub_sequence":1,"data":{"meta":{"type":"weather"},"data":{}}}"#;
        let StreamMessage::Unknown(frame) = message(other) else {
            panic!("not unknown")
        };
        assert_eq!((frame.type_.as_str(), frame.error), ("delta", None));
    }

    #[test]
    fn unknown_types_and_unreadable_frames() {
        let StreamMessage::Unknown(frame) = message(r#"{"type":"brand_new","id":"x","value":1}"#) else {
            panic!("not unknown")
        };
        assert_eq!(
            (frame.type_.as_str(), frame.error.as_deref()),
            ("brand_new", None)
        );

        let StreamMessage::Unknown(frame) = message(r#"{"hello":"world"}"#) else {
            panic!("not unknown")
        };
        assert_eq!(frame.type_, "");

        // A known type whose payload has an unexpected shape: passed on with the reason.
        let text = r#"{"meta":{"type":"market_price"},"data":{"market_id":"not a number"}}"#;
        let frame = message(text);
        assert_eq!(frame.message_type(), "market_price");
        let StreamMessage::Unknown(frame) = frame else {
            panic!("not unknown")
        };
        assert!(frame.error.is_some());
        assert_eq!(frame.raw(), text);

        // A field of the frame itself has an unexpected type.
        let text = r#"{"type":"subscribed","id":{"nested":true},"sequence":"x"}"#;
        let (head, frame) = decode(text, false).expect("a frame");
        assert_eq!(head.kind, "subscribed");
        let StreamMessage::Unknown(frame) = frame else {
            panic!("not unknown")
        };
        assert_eq!(frame.type_, "subscribed");
        assert!(frame.error.is_some());
        let text = r#"{"meta":{"type":"score"},"sequence":[1]}"#;
        let StreamMessage::Unknown(frame) = message(text) else {
            panic!("not unknown")
        };
        assert_eq!(frame.type_, "score");
    }

    #[test]
    fn v1_line_changes() {
        let text = r#"{"meta":{"type":"moneyline","version":"v1"},"data":{"event_id":"e1"}}"#;
        let (_, frame) = decode(text, true).expect("a frame");
        assert_eq!(frame.message_type(), "moneyline");
        let StreamMessage::V1Line(line) = frame else {
            panic!("not a line change")
        };
        assert_eq!(line.meta.version.as_deref(), Some("v1"));
        assert_eq!(line.data.event_id.as_deref(), Some("e1"));

        // Only the V1 stream reads an unknown type as a line change.
        assert!(matches!(message(text), StreamMessage::Unknown(_)));
        // A known type stays what it is on the V1 stream.
        let (_, price) = decode(r#"{"meta":{"type":"market_price"},"data":{}}"#, true).expect("a frame");
        assert!(matches!(price, StreamMessage::MarketPrice(_)));
        // A frame with its own type is never a line change.
        let (_, other) =
            decode(r#"{"type":"brand_new","meta":{"type":"moneyline"}}"#, true).expect("a frame");
        assert!(matches!(other, StreamMessage::Unknown(_)));
        // No type at all.
        let (_, empty) = decode(r#"{"meta":{},"data":{}}"#, true).expect("a frame");
        assert!(matches!(empty, StreamMessage::Unknown(_)));
    }

    #[test]
    fn debug_output_does_not_repeat_the_frame() {
        let text = r#"{"meta":{"type":"usage"},"data":{"used":10}}"#;
        let debug = format!("{:?}", message(text));
        assert!(debug.contains(&format!("{} bytes", text.len())), "{debug}");
        assert!(!debug.contains(text), "{debug}");
    }

    /// Every frame captured from the live API decodes into the message its kind names. That no
    /// value is lost on the way is checked in `tests/stream_decode.rs`.
    #[test]
    fn captured_frames_decode() {
        let file: Value = serde_json::from_str(include_str!("../../tests/data/stream_frames.json")).unwrap();
        let frames = file["frames"].as_array().expect("frames");
        assert!(frames.len() >= 50, "only {} frames", frames.len());
        let mut kinds = std::collections::BTreeSet::new();
        for entry in frames {
            let name = entry["name"].as_str().unwrap();
            let v1 = entry["stream"].as_str() == Some("v1");
            let text = entry["frame"].to_string();
            let (_, decoded) = decode(&text, v1).unwrap_or_else(|| panic!("{name}: ignored"));
            if let StreamMessage::Unknown(frame) = &decoded {
                panic!("{name}: decoded as unknown ({:?})", frame.error);
            }
            assert_eq!(decoded.raw(), text, "{name}");
            let got = match &decoded {
                StreamMessage::V1Line(_) => "v1_line",
                StreamMessage::EventsSnapshot(_) => "snapshot.events",
                StreamMessage::PlaysSnapshot(_) => "snapshot.plays",
                StreamMessage::FuturesSnapshot(_) => "snapshot.futures",
                StreamMessage::MarketPriceDelta(_) => "delta.market_price",
                StreamMessage::ScoreDelta(_) => "delta.score",
                StreamMessage::PlayDelta(_) => "delta.play",
                StreamMessage::GameStatsDelta(_) => "delta.game_stats",
                other => other.message_type(),
            };
            assert_eq!(got, entry["kind"].as_str().unwrap(), "{name}");
            kinds.insert(got.to_string());
        }
        // The capture holds every kind of message except the two the API sends outside a
        // subscription only in rare cases (`play` and `game_stats`).
        assert_eq!(kinds.len(), 19, "{kinds:?}");
    }
}
