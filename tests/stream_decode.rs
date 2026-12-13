//! Decoding tests for WebSocket stream frames, ported from the Go SDK's `stream_decode_test.go`.
//! Every frame is driven over a local `WsServer` so only the public `therundown::stream` API is used.

mod support;

use std::collections::HashMap;

use serde_json::{json, Map, Value};
use support::json::lost;
use support::ws::{captured_frames, next_message, CapturedFrame, WsConn, WsServer};
use therundown::stream::{PlaysSnapshotCursor, Stream, StreamMessage, StreamMeta};

async fn open_stream(v1: bool) -> (WsServer, WsConn, Stream) {
    let server = WsServer::start().await;
    let client = server.client();
    let stream = if v1 {
        client.stream().v1().heartbeats(true).connect().await.unwrap()
    } else {
        client
            .stream()
            .markets()
            .heartbeats(true)
            .connect()
            .await
            .unwrap()
    };
    let conn = server.next().await;
    (server, conn, stream)
}

async fn send_and_recv(conn: &WsConn, stream: &Stream, text: &str) -> StreamMessage {
    conn.send(text);
    next_message(stream).await
}

struct DecodedParts<'a> {
    kind: &'static str,
    id: Option<Option<&'a str>>,
    sequence: Option<Option<i64>>,
    sub_sequence: Option<i64>,
    delta_last_id: Option<Option<&'a str>>,
    channel: Option<&'a str>,
    scope: Option<&'a Map<String, Value>>,
    cursor: Option<Option<&'a PlaysSnapshotCursor>>,
    cursors: Option<&'a HashMap<String, i64>>,
    code: Option<&'a str>,
    message: Option<Option<&'a str>>,
    exclude_alternates_affiliate_ids: Option<&'a [i64]>,
    meta: Option<&'a StreamMeta>,
    data: Option<Value>,
}

impl<'a> DecodedParts<'a> {
    fn new(kind: &'static str) -> Self {
        Self {
            kind,
            id: None,
            sequence: None,
            sub_sequence: None,
            delta_last_id: None,
            channel: None,
            scope: None,
            cursor: None,
            cursors: None,
            code: None,
            message: None,
            exclude_alternates_affiliate_ids: None,
            meta: None,
            data: None,
        }
    }
}

fn extract_parts<'a>(ctx: &str, message: &'a StreamMessage) -> DecodedParts<'a> {
    match message {
        StreamMessage::Subscribed(m) => {
            let mut p = DecodedParts::new("subscribed");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.message = Some(m.message.as_deref());
            p.exclude_alternates_affiliate_ids = Some(&m.exclude_alternates_affiliate_ids);
            p
        }
        StreamMessage::Unsubscribed(m) => {
            let mut p = DecodedParts::new("unsubscribed");
            p.id = Some(Some(&m.id));
            p.message = Some(m.message.as_deref());
            p
        }
        StreamMessage::EventsSnapshot(m) => {
            let mut p = DecodedParts::new("snapshot.events");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.channel = Some(&m.channel);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.scope = Some(&m.scope);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize EventsResponse"));
            p
        }
        StreamMessage::PlaysSnapshot(m) => {
            let mut p = DecodedParts::new("snapshot.plays");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.channel = Some(&m.channel);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.scope = Some(&m.scope);
            p.cursor = Some(m.cursor.as_ref());
            p.data = Some(serde_json::to_value(&m.data).expect("serialize PlaysResponse"));
            p
        }
        StreamMessage::FuturesSnapshot(m) => {
            let mut p = DecodedParts::new("snapshot.futures");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.channel = Some(&m.channel);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.scope = Some(&m.scope);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize FuturesEventsResponse"));
            p
        }
        StreamMessage::SnapshotComplete(m) => {
            let mut p = DecodedParts::new("snapshot_complete");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.channel = Some(&m.channel);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.message = Some(m.message.as_deref());
            p
        }
        StreamMessage::SnapshotError(m) => {
            let mut p = DecodedParts::new("snapshot_error");
            p.id = Some(Some(&m.id));
            p.code = Some(&m.code);
            p.message = Some(Some(&m.message));
            p.sequence = Some(Some(m.sequence));
            p
        }
        StreamMessage::ResyncAck(m) => {
            let mut p = DecodedParts::new("resync_ack");
            p.id = Some(Some(&m.id));
            p.message = Some(m.message.as_deref());
            p.sequence = Some(Some(m.sequence));
            p
        }
        StreamMessage::ResumeComplete(m) => {
            let mut p = DecodedParts::new("resume_complete");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.cursors = Some(&m.cursors);
            p
        }
        StreamMessage::Error(m) => {
            let mut p = DecodedParts::new("error");
            p.id = Some(m.id.as_deref());
            p.code = Some(&m.code);
            p.message = Some(Some(&m.message));
            p.sequence = Some(m.sequence);
            p
        }
        StreamMessage::Usage(m) => {
            let mut p = DecodedParts::new("usage");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize StreamUsage"));
            p
        }
        StreamMessage::Heartbeat(m) => {
            let mut p = DecodedParts::new("heartbeat");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize StreamHeartbeat"));
            p
        }
        StreamMessage::MarketPriceDelta(m) => {
            let mut p = DecodedParts::new("delta.market_price");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.sub_sequence = Some(m.sub_sequence);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize MarketPriceUpdate"));
            p
        }
        StreamMessage::ScoreDelta(m) => {
            let mut p = DecodedParts::new("delta.score");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.sub_sequence = Some(m.sub_sequence);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize ScoreUpdate"));
            p
        }
        StreamMessage::PlayDelta(m) => {
            let mut p = DecodedParts::new("delta.play");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.sub_sequence = Some(m.sub_sequence);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize PlayUpdate"));
            p
        }
        StreamMessage::GameStatsDelta(m) => {
            let mut p = DecodedParts::new("delta.game_stats");
            p.id = Some(Some(&m.id));
            p.sequence = Some(Some(m.sequence));
            p.sub_sequence = Some(m.sub_sequence);
            p.delta_last_id = Some(m.delta_last_id.as_deref());
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize GameStatsUpdate"));
            p
        }
        StreamMessage::MarketPrice(m) => {
            let mut p = DecodedParts::new("market_price");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize MarketPriceUpdate"));
            p
        }
        StreamMessage::Score(m) => {
            let mut p = DecodedParts::new("score");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize ScoreUpdate"));
            p
        }
        StreamMessage::Play(m) => {
            let mut p = DecodedParts::new("play");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize PlayUpdate"));
            p
        }
        StreamMessage::GameStats(m) => {
            let mut p = DecodedParts::new("game_stats");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize GameStatsUpdate"));
            p
        }
        StreamMessage::V1Line(m) => {
            let mut p = DecodedParts::new("v1_line");
            p.meta = Some(&m.meta);
            p.data = Some(serde_json::to_value(&m.data).expect("serialize V1LineUpdate"));
            p
        }
        other => panic!("{ctx}: unexpected StreamMessage variant: {other:?}"),
    }
}

fn check_decoded_frame(ctx: &str, frame: &CapturedFrame, message: &StreamMessage) {
    let parts = extract_parts(ctx, message);
    assert_eq!(parts.kind, frame.kind, "{ctx}: variant kind");

    let raw = &frame.value;

    if let Some(want) = raw.get("id") {
        let got = parts
            .id
            .unwrap_or_else(|| panic!("{ctx}: frame has \"id\" but {} has no id field", parts.kind));
        assert_eq!(got, want.as_str(), "{ctx}: id");
    }
    if let Some(want) = raw.get("sequence") {
        let got = parts.sequence.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"sequence\" but {} has no sequence field",
                parts.kind
            )
        });
        assert_eq!(got, want.as_i64(), "{ctx}: sequence");
    }
    if let Some(want) = raw.get("sub_sequence") {
        let got = parts.sub_sequence.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"sub_sequence\" but {} has no sub_sequence field",
                parts.kind
            )
        });
        assert_eq!(Some(got), want.as_i64(), "{ctx}: sub_sequence");
    }
    if let Some(want) = raw.get("delta_last_id") {
        let got = parts.delta_last_id.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"delta_last_id\" but {} has no delta_last_id field",
                parts.kind
            )
        });
        let want_str = match want {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            other => panic!("{ctx}: unexpected delta_last_id JSON value: {other}"),
        };
        assert_eq!(got, Some(want_str.as_str()), "{ctx}: delta_last_id");
    }
    if let Some(want) = raw.get("channel") {
        let got = parts.channel.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"channel\" but {} has no channel field",
                parts.kind
            )
        });
        assert_eq!(Some(got), want.as_str(), "{ctx}: channel");
    }
    if let Some(want) = raw.get("scope") {
        let got = parts
            .scope
            .unwrap_or_else(|| panic!("{ctx}: frame has \"scope\" but {} has no scope field", parts.kind));
        let got_val = Value::Object(got.clone());
        let problems = lost(want, &got_val);
        assert!(
            problems.is_empty(),
            "{ctx}: scope lost fields:\n{}",
            problems.join("\n")
        );
    }
    if let Some(want) = raw.get("cursor") {
        let got = parts
            .cursor
            .unwrap_or_else(|| {
                panic!(
                    "{ctx}: frame has \"cursor\" but {} has no cursor field",
                    parts.kind
                )
            })
            .unwrap_or_else(|| panic!("{ctx}: cursor is None although frame has cursor"));
        assert_eq!(Some(got.count), want["count"].as_i64(), "{ctx}: cursor.count");
        assert_eq!(
            Some(got.oldest_sequence),
            want["oldest_sequence"].as_i64(),
            "{ctx}: cursor.oldest_sequence"
        );
        assert_eq!(
            Some(got.newest_sequence),
            want["newest_sequence"].as_i64(),
            "{ctx}: cursor.newest_sequence"
        );
    }
    if let Some(want) = raw.get("cursors") {
        let got = parts.cursors.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"cursors\" but {} has no cursors field",
                parts.kind
            )
        });
        let got_val = serde_json::to_value(got).expect("serialize cursors");
        let problems = lost(want, &got_val);
        assert!(
            problems.is_empty(),
            "{ctx}: cursors lost fields:\n{}",
            problems.join("\n")
        );
    }
    if let Some(want) = raw.get("code") {
        let got = parts
            .code
            .unwrap_or_else(|| panic!("{ctx}: frame has \"code\" but {} has no code field", parts.kind));
        assert_eq!(Some(got), want.as_str(), "{ctx}: code");
    }
    if let Some(want) = raw.get("message") {
        let got = parts.message.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"message\" but {} has no message field",
                parts.kind
            )
        });
        assert_eq!(got, want.as_str(), "{ctx}: message");
    }
    if let Some(want) = raw.get("exclude_alternates_affiliate_ids") {
        let got = parts.exclude_alternates_affiliate_ids.unwrap_or_else(|| {
            panic!(
                "{ctx}: frame has \"exclude_alternates_affiliate_ids\" but {} has no field",
                parts.kind
            )
        });
        let got_val = serde_json::to_value(got).expect("serialize exclude_alternates_affiliate_ids");
        let problems = lost(want, &got_val);
        assert!(
            problems.is_empty(),
            "{ctx}: exclude_alternates_affiliate_ids lost fields:\n{}",
            problems.join("\n")
        );
    }

    let is_delta = frame.kind.starts_with("delta.");
    let want_meta = if is_delta {
        raw.get("data").and_then(|d| d.get("meta"))
    } else {
        raw.get("meta")
    };
    if let Some(want_meta) = want_meta.filter(|m| m.is_object()) {
        let meta = parts
            .meta
            .unwrap_or_else(|| panic!("{ctx}: frame has meta but {} has no meta field", parts.kind));
        let want_type = want_meta.get("type").and_then(Value::as_str).unwrap_or("");
        assert_eq!(meta.type_, want_type, "{ctx}: meta.type_");
        assert_eq!(
            meta.version.as_deref(),
            want_meta.get("version").and_then(Value::as_str),
            "{ctx}: meta.version"
        );
        assert_eq!(
            meta.timestamp,
            want_meta.get("timestamp").and_then(Value::as_i64),
            "{ctx}: meta.timestamp"
        );
    }

    let want_payload = if is_delta {
        raw.get("data").and_then(|d| d.get("data"))
    } else {
        raw.get("data")
    };
    if let Some(want_payload) = want_payload {
        let got_payload = parts
            .data
            .unwrap_or_else(|| panic!("{ctx}: frame has data but {} has no data field", parts.kind));
        let problems = lost(want_payload, &got_payload);
        assert!(
            problems.is_empty(),
            "{ctx}: data lost fields:\n{}",
            problems.join("\n")
        );
    }
}

#[tokio::test]
async fn decode_every_captured_frame() {
    let frames = captured_frames();
    assert_eq!(frames.len(), 51, "{} captured frames, want 51", frames.len());

    for v1 in [false, true] {
        let (_server, conn, stream) = open_stream(v1).await;
        for frame in &frames {
            let ctx = format!("{}/v1={v1}", frame.name);
            let message = send_and_recv(&conn, &stream, &frame.text).await;

            assert_eq!(
                message.raw(),
                frame.text,
                "{ctx}: raw() is not the frame byte for byte"
            );

            let want_message_type = frame
                .value
                .get("type")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    frame
                        .value
                        .get("meta")
                        .and_then(|m| m.get("type"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("");
            assert_eq!(message.message_type(), want_message_type, "{ctx}: message_type()");

            if frame.kind == "v1_line" && !v1 {
                let StreamMessage::Unknown(unknown) = &message else {
                    panic!("{ctx}: got {message:?}, want StreamMessage::Unknown");
                };
                assert_eq!(unknown.error, None, "{ctx}: UnknownFrame.error");
                assert_eq!(unknown.type_, want_message_type, "{ctx}: UnknownFrame.type_");
                continue;
            }

            check_decoded_frame(&ctx, frame, &message);
        }
    }
}

#[tokio::test]
async fn raw_preserves_leading_whitespace() {
    let (_server, conn, stream) = open_stream(false).await;
    let input = " \n\t{\"type\":\"subscribed\",\"id\":\"a\"}";
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Subscribed(ref subscribed) = message else {
        panic!("got {message:?}, want SubscribedFrame (leading whitespace is allowed)");
    };
    assert_eq!(subscribed.id, "a");
    assert_eq!(subscribed.raw(), input);
    assert_eq!(message.raw(), input);
}

#[tokio::test]
async fn ignores_non_json_and_non_object_frames() {
    let inputs = [
        ("text", "not json"),
        ("an array", "[1,2]"),
        ("a string", "\"text\""),
        ("a number", "42"),
        ("nothing", ""),
        ("white space", " \t\r\n "),
        ("an object that is cut", "{\"type\":\"subscribed"),
        ("an object with trailing", "{\"type\":\"subscribed\"} extra"),
        ("null", "null"),
    ];

    for v1 in [false, true] {
        let (_server, conn, stream) = open_stream(v1).await;
        for (i, (name, input)) in inputs.iter().enumerate() {
            conn.send(*input);
            let sentinel_id = format!("sentinel-{i}");
            let sentinel = json!({"type": "subscribed", "id": sentinel_id}).to_string();
            let message = send_and_recv(&conn, &stream, &sentinel).await;
            let StreamMessage::Subscribed(subscribed) = message else {
                panic!("{name}/v1={v1}: bad frame was not ignored; first message was {message:?}");
            };
            assert_eq!(
                subscribed.id, sentinel_id,
                "{name}/v1={v1}: unexpected subscribed id"
            );
        }

        // Also send all bad frames back-to-back before one final sentinel.
        for (_, input) in &inputs {
            conn.send(*input);
        }
        let message = send_and_recv(&conn, &stream, r#"{"type":"subscribed","id":"sentinel-all"}"#).await;
        let StreamMessage::Subscribed(subscribed) = message else {
            panic!("batch/v1={v1}: bad frames were not ignored; got {message:?}");
        };
        assert_eq!(subscribed.id, "sentinel-all");
    }
}

#[tokio::test]
async fn unknown_and_broken_frames() {
    let (_server, conn, stream) = open_stream(false).await;

    // A new type is an UnknownFrame without an error.
    let input = r#"{"type":"brand_new","x":1}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    assert_eq!(message.message_type(), "brand_new");
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "brand_new");
    assert_eq!(unknown.error, None);
    assert_eq!(unknown.raw(), input);

    // An empty object.
    let message = send_and_recv(&conn, &stream, "{}").await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "");
    assert_eq!(unknown.error, None);
    assert_eq!(unknown.raw(), "{}");

    // A payload of the wrong shape.
    let input = r#"{"meta":{"type":"market_price"},"data":"oops"}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(unknown.error.is_some(), "expected error on wrong-shape payload");
    assert_eq!(unknown.type_, "market_price");
    assert_eq!(unknown.raw(), input);

    // A header field of the wrong type.
    let input = r#"{"type":"subscribed","id":7}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(
        unknown.error.is_some(),
        "expected error on wrong-type header field"
    );
    assert_eq!(unknown.type_, "subscribed");
    assert_eq!(unknown.raw(), input);

    // A header field of the wrong type on a message that names its type only in meta.
    let input = r#"{"meta":{"type":"score"},"sequence":[1]}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(
        unknown.error.is_some(),
        "expected error on wrong-type header field"
    );
    assert_eq!(unknown.type_, "score");
    assert_eq!(unknown.raw(), input);

    // A delta whose inner type is unknown.
    let input = r#"{"type":"delta","id":"x","sub_sequence":1,"data":{"meta":{"type":"mystery"},"data":{}}}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "delta");
    assert_eq!(unknown.error, None);
    assert_eq!(unknown.raw(), input);

    // A delta whose data is not an object.
    let input = r#"{"type":"delta","id":"x","data":"oops"}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(unknown.error.is_some(), "expected error on non-object delta data");
    assert_eq!(unknown.type_, "delta");
    assert_eq!(unknown.raw(), input);

    // A delta whose payload is of the wrong shape.
    let input = r#"{"type":"delta","id":"x","data":{"meta":{"type":"play"},"data":"oops"}}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(
        unknown.error.is_some(),
        "expected error on wrong-shape delta payload"
    );
    assert_eq!(unknown.type_, "delta");
    assert_eq!(unknown.raw(), input);

    // A snapshot of an unknown kind.
    let input = r#"{"type":"snapshot","id":"x","snapshot_type":"nope","data":{}}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "snapshot");
    assert_eq!(unknown.error, None);
    assert_eq!(unknown.raw(), input);

    // A snapshot without a kind.
    let input = r#"{"type":"snapshot","id":"x","data":{}}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "snapshot");
    assert_eq!(unknown.error, None);
    assert_eq!(unknown.raw(), input);
}

#[tokio::test]
async fn v1_fallback() {
    let line = r#"{"meta":{"type":"moneyline","version":"v1"},"data":{"moneyline_away":"-107"}}"#;

    // On the V1 stream, an unknown meta.type with no top-level type becomes V1Line.
    let (_v1_server, v1_conn, v1_stream) = open_stream(true).await;
    let message = send_and_recv(&v1_conn, &v1_stream, line).await;
    assert_eq!(message.message_type(), "moneyline");
    let StreamMessage::V1Line(v1_line) = message else {
        panic!("got {message:?}, want V1Line");
    };
    assert_eq!(v1_line.meta.type_, "moneyline");
    assert_eq!(v1_line.meta.version.as_deref(), Some("v1"));
    assert_eq!(
        v1_line.data.moneyline_away.as_ref().and_then(|v| v.as_str()),
        Some("-107")
    );

    // On a non-V1 stream, the same frame becomes Unknown without an error.
    let (_mkt_server, mkt_conn, mkt_stream) = open_stream(false).await;
    let message = send_and_recv(&mkt_conn, &mkt_stream, line).await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("line change on non-V1 stream got {message:?}, want Unknown");
    };
    assert_eq!(unknown.type_, "moneyline");
    assert_eq!(unknown.error, None);

    // Only a frame with no type of its own and a non-empty meta.type is a line change.
    let non_v1_cases = [
        (
            "a type of its own",
            r#"{"type":"brand_new","meta":{"type":"moneyline"},"data":{}}"#,
        ),
        ("an empty object", r#"{}"#),
        ("an empty meta", r#"{"meta":{},"data":{}}"#),
        ("no meta", r#"{"data":{}}"#),
    ];
    for (name, input) in non_v1_cases {
        let message = send_and_recv(&v1_conn, &v1_stream, input).await;
        assert!(
            matches!(message, StreamMessage::Unknown(_)),
            "{name}: got {message:?}, want Unknown"
        );
    }

    // A line change whose data is of the wrong shape is reported with its type.
    let message = send_and_recv(
        &v1_conn,
        &v1_stream,
        r#"{"meta":{"type":"moneyline"},"data":"oops"}"#,
    )
    .await;
    let StreamMessage::Unknown(unknown) = message else {
        panic!("got {message:?}, want Unknown");
    };
    assert!(unknown.error.is_some(), "expected error for broken v1 data");
    assert_eq!(unknown.type_, "moneyline");
}

#[tokio::test]
async fn delta_last_id_as_a_number() {
    let (_server, conn, stream) = open_stream(false).await;

    let cases = [
        (
            "a number",
            r#"{"type":"snapshot_complete","id":"x","delta_last_id":8568710041}"#,
        ),
        (
            "a number in a delta",
            r#"{"type":"delta","id":"x","sub_sequence":1,"delta_last_id":8568710041,"data":{"meta":{"type":"market_price"},"data":{}}}"#,
        ),
        (
            "a number in a snapshot",
            r#"{"type":"snapshot","snapshot_type":"events","id":"x","delta_last_id":8568710041,"data":{}}"#,
        ),
        (
            "a string",
            r#"{"type":"snapshot_complete","id":"x","delta_last_id":"8568710041"}"#,
        ),
        (
            "a number the frame sets",
            r#"{"type":"delta","id":"x","delta_last_id":8568710041,"data":{"meta":{"type":"score"},"data":{}}}"#,
        ),
    ];

    for (name, input) in cases {
        let message = send_and_recv(&conn, &stream, input).await;
        let got = match &message {
            StreamMessage::SnapshotComplete(m) => m.delta_last_id.as_deref(),
            StreamMessage::MarketPriceDelta(m) => m.delta_last_id.as_deref(),
            StreamMessage::ScoreDelta(m) => m.delta_last_id.as_deref(),
            StreamMessage::EventsSnapshot(m) => m.delta_last_id.as_deref(),
            other => panic!("{name}: unexpected message {other:?}"),
        };
        assert_eq!(got, Some("8568710041"), "{name}: delta_last_id");
    }

    // Digits past 2^53 stay exact.
    let message = send_and_recv(
        &conn,
        &stream,
        r#"{"type":"snapshot_complete","id":"x","delta_last_id":9007199254740993}"#,
    )
    .await;
    let StreamMessage::SnapshotComplete(frame) = message else {
        panic!("got {message:?}, want SnapshotComplete");
    };
    assert_eq!(frame.delta_last_id.as_deref(), Some("9007199254740993"));
}

#[tokio::test]
async fn frames_without_data_or_null_data() {
    let (_server, conn, stream) = open_stream(false).await;

    for kind in [
        "market_price",
        "score",
        "play",
        "game_stats",
        "heartbeat",
        "usage",
    ] {
        let no_data = format!(r#"{{"meta":{{"type":{kind:?}}}}}"#);
        let null_data = format!(r#"{{"meta":{{"type":{kind:?}}},"data":null}}"#);

        for (case_name, input) in [("no data", no_data), ("null data", null_data)] {
            let message = send_and_recv(&conn, &stream, &input).await;
            assert_eq!(message.message_type(), kind, "{kind}/{case_name}");
            let data = match &message {
                StreamMessage::MarketPrice(m) => serde_json::to_value(&m.data).unwrap(),
                StreamMessage::Score(m) => serde_json::to_value(&m.data).unwrap(),
                StreamMessage::Play(m) => serde_json::to_value(&m.data).unwrap(),
                StreamMessage::GameStats(m) => serde_json::to_value(&m.data).unwrap(),
                StreamMessage::Heartbeat(m) => serde_json::to_value(&m.data).unwrap(),
                StreamMessage::Usage(m) => serde_json::to_value(&m.data).unwrap(),
                other => panic!("{kind}/{case_name}: unexpected message {other:?}"),
            };
            assert_eq!(data, json!({}), "{kind}/{case_name}: data serialized to {data}");
        }
    }
}

#[tokio::test]
async fn heartbeat_without_meta() {
    let (_server, conn, stream) = open_stream(false).await;
    let input = r#"{"type":"heartbeat"}"#;
    let message = send_and_recv(&conn, &stream, input).await;
    assert_eq!(message.message_type(), "heartbeat");
    let StreamMessage::Heartbeat(beat) = message else {
        panic!("got {message:?}, want Heartbeat");
    };
    assert_eq!(beat.meta.type_, "heartbeat");
    assert_eq!(beat.meta.version, None);
    assert_eq!(beat.meta.timestamp, None);
    assert_eq!(serde_json::to_value(&beat.data).unwrap(), json!({}));
    assert_eq!(beat.raw(), input);
}
