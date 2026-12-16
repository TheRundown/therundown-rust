//! How a frame becomes a message. A local server sends each frame, so that these tests use
//! only what the crate makes public.

mod support;

use serde_json::{json, Value};
use support::json::lost;
use support::ws::{message, WsConn, WsServer};
use therundown::stream::{Stream, StreamMessage};

async fn open(v1: bool) -> (WsConn, Stream) {
    let server = WsServer::start().await;
    let client = server.client();
    let stream = if v1 {
        client.stream().v1().heartbeats(true).connect().await
    } else {
        client.stream().markets().heartbeats(true).connect().await
    };
    (server.next().await, stream.unwrap())
}

/// What kind of message it is, and a frame put together from its fields.
fn rebuild(message: &StreamMessage) -> (&'static str, Value) {
    use StreamMessage::*;
    macro_rules! envelope {
        ($m:ident) => {
            json!({
                "meta": { "type": $m.meta.type_, "version": $m.meta.version, "timestamp": $m.meta.timestamp },
                "data": $m.data,
            })
        };
    }
    macro_rules! delta {
        ($m:ident) => {
            json!({
                "type": "delta", "id": $m.id, "sequence": $m.sequence, "sub_sequence": $m.sub_sequence,
                "delta_last_id": $m.delta_last_id, "data": envelope!($m),
            })
        };
    }
    macro_rules! snapshot {
        ($m:ident, $type:literal, $cursor:expr) => {
            json!({
                "type": "snapshot", "snapshot_type": $type, "id": $m.id, "sequence": $m.sequence,
                "channel": $m.channel, "delta_last_id": $m.delta_last_id, "scope": $m.scope,
                "cursor": $cursor, "data": $m.data,
            })
        };
    }
    match message {
        MarketPrice(m) => ("market_price", envelope!(m)),
        Score(m) => ("score", envelope!(m)),
        Play(m) => ("play", envelope!(m)),
        GameStats(m) => ("game_stats", envelope!(m)),
        Heartbeat(m) => ("heartbeat", envelope!(m)),
        Usage(m) => ("usage", envelope!(m)),
        V1Line(m) => ("v1_line", envelope!(m)),
        MarketPriceDelta(m) => ("delta.market_price", delta!(m)),
        ScoreDelta(m) => ("delta.score", delta!(m)),
        PlayDelta(m) => ("delta.play", delta!(m)),
        GameStatsDelta(m) => ("delta.game_stats", delta!(m)),
        EventsSnapshot(m) => ("snapshot.events", snapshot!(m, "events", ())),
        FuturesSnapshot(m) => ("snapshot.futures", snapshot!(m, "futures", ())),
        PlaysSnapshot(m) => {
            let cursor = m.cursor.map(|c| {
                json!({
                    "count": c.count, "oldest_sequence": c.oldest_sequence,
                    "newest_sequence": c.newest_sequence,
                })
            });
            ("snapshot.plays", snapshot!(m, "plays", cursor))
        }
        Error(m) => (
            "error",
            json!({
                "type": "error", "id": m.id, "code": m.code, "message": m.message,
                "sequence": m.sequence,
            }),
        ),
        Subscribed(m) => (
            "subscribed",
            json!({
                "type": "subscribed", "id": m.id, "message": m.message, "sequence": m.sequence,
                "exclude_alternates_affiliate_ids": m.exclude_alternates_affiliate_ids,
            }),
        ),
        Unsubscribed(m) => (
            "unsubscribed",
            json!({ "type": "unsubscribed", "id": m.id, "message": m.message }),
        ),
        SnapshotComplete(m) => (
            "snapshot_complete",
            json!({
                "type": "snapshot_complete", "id": m.id, "sequence": m.sequence,
                "channel": m.channel, "delta_last_id": m.delta_last_id, "message": m.message,
            }),
        ),
        SnapshotError(m) => (
            "snapshot_error",
            json!({
                "type": "snapshot_error", "id": m.id, "code": m.code, "message": m.message,
                "sequence": m.sequence,
            }),
        ),
        ResyncAck(m) => (
            "resync_ack",
            json!({ "type": "resync_ack", "id": m.id, "message": m.message, "sequence": m.sequence }),
        ),
        ResumeComplete(m) => (
            "resume_complete",
            json!({
                "type": "resume_complete", "id": m.id, "sequence": m.sequence, "cursors": m.cursors,
            }),
        ),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn every_captured_frame_keeps_its_values() {
    let captured: Value = serde_json::from_str(include_str!("data/stream_frames.json")).unwrap();
    let captured = captured["frames"].as_array().unwrap();
    assert_eq!(captured.len(), 51);
    let mut frames = Vec::new();
    for entry in captured {
        let (kind, frame) = (entry["kind"].as_str().unwrap(), &entry["frame"]);
        frames.push((kind, frame.clone()));
        // Inside a delta is a message that a server can also send by itself.
        if let Some(kind) = kind.strip_prefix("delta.") {
            frames.push((kind, frame["data"].clone()));
        }
    }
    // Fields that no captured frame has.
    let subscribed = json!({ "type": "subscribed", "id": "a", "exclude_alternates_affiliate_ids": [19, 23] });
    frames.push(("subscribed", subscribed));
    frames.push(("error", json!({ "type": "error", "sequence": 7 })));

    let (connection, stream) = open(true).await;
    for (kind, frame) in frames {
        let text = frame.to_string();
        connection.send(text.as_str());
        let message = message(stream.next()).await;
        let (got_kind, got) = rebuild(&message);
        assert_eq!((got_kind, lost(&frame, &got)), (kind, vec![]), "{text}");

        let named = [&frame["type"], &frame["meta"]["type"]];
        let named = named.into_iter().find_map(Value::as_str);
        assert_eq!(Some(message.message_type()), named, "{text}");
        assert_eq!(message.subscription_id(), frame["id"].as_str(), "{text}");
        assert_eq!(message.raw(), text);
        // Printing a message does not print the frame a second time.
        let bytes = format!("{} bytes", text.len());
        assert!(format!("{message:?}").contains(&bytes), "{message:?}");
    }
}

#[tokio::test]
async fn frames_that_cannot_be_read_are_passed_on() {
    for v1 in [false, true] {
        let (connection, stream) = open(v1).await;
        for (type_, broken, frame) in [
            // A type this version of the crate does not know.
            ("brand_new", false, r#"{"type":"brand_new","x":1}"#),
            (
                "snapshot",
                false,
                r#"{"type":"snapshot","snapshot_type":"new","data":{}}"#,
            ),
            ("snapshot", false, r#"{"type":"snapshot","data":{}}"#),
            (
                "delta",
                false,
                r#"{"type":"delta","data":{"meta":{"type":"new"},"data":{}}}"#,
            ),
            ("", false, "{}"),
            ("", false, r#"{"meta":{},"data":{}}"#),
            // A V1 line change has no type of its own.
            (
                "brand_new",
                false,
                r#"{"type":"brand_new","meta":{"type":"moneyline"}}"#,
            ),
            // A known type with something of the wrong shape.
            ("subscribed", true, r#"{"type":"subscribed","id":7}"#),
            (
                "score",
                true,
                r#"{"type":"","meta":{"type":"score"},"sequence":[1]}"#,
            ),
            (
                "market_price",
                true,
                r#"{"meta":{"type":"market_price"},"data":"oops"}"#,
            ),
            ("delta", true, r#"{"type":"delta","data":"oops"}"#),
            (
                "delta",
                true,
                r#"{"type":"delta","data":{"meta":{"type":"play"},"data":"oops"}}"#,
            ),
        ] {
            connection.send(frame);
            match message(stream.next()).await {
                StreamMessage::Unknown(unknown) => {
                    let got = (unknown.type_.as_str(), unknown.error.is_some(), unknown.raw());
                    assert_eq!(got, (type_, broken, frame));
                }
                other => panic!("{frame}: {other:?}"),
            }
        }

        // Only the V1 stream takes a type it does not know for a line change.
        connection.send(r#"{"meta":{"type":"moneyline"},"data":{}}"#);
        let line = message(stream.next()).await;
        assert_eq!(line.message_type(), "moneyline");
        assert_eq!(matches!(line, StreamMessage::V1Line(_)), v1, "{line:?}");
    }
}

#[tokio::test]
async fn what_is_not_a_json_object_is_ignored() {
    let (connection, stream) = open(false).await;
    for frame in [
        "not json",
        "[1,2]",
        "\"text\"",
        "42",
        "null",
        "",
        " \t\r\n ",
        r#"{"type":"subscribed"#,
        r#"{"type":"subscribed"} extra"#,
    ] {
        connection.send(frame);
    }
    connection.send(br#"{"type":"subscribed","id":"binary"}"#.to_vec());
    let spaced = " \n\t{\"type\":\"subscribed\",\"id\":\"a\"}";
    connection.send(spaced);
    assert_eq!(message(stream.next()).await.raw(), spaced);
}

#[tokio::test]
async fn parts_that_are_missing_or_numbers() {
    let (connection, stream) = open(false).await;
    for data in ["", r#","data":null"#] {
        connection.send(format!(r#"{{"meta":{{"type":"usage"}}{data}}}"#));
        let (kind, frame) = rebuild(&message(stream.next()).await);
        assert_eq!((kind, &frame["data"]), ("usage", &json!({})));
    }
    connection.send(r#"{"type":"heartbeat"}"#);
    let (kind, frame) = rebuild(&message(stream.next()).await);
    assert_eq!((kind, &frame["meta"]["type"]), ("heartbeat", &json!("heartbeat")));

    // A position keeps every digit, also past what a float can hold.
    connection.send(r#"{"type":"snapshot_complete","delta_last_id":9007199254740993}"#);
    let (_, frame) = rebuild(&message(stream.next()).await);
    assert_eq!(frame["delta_last_id"], "9007199254740993");
}
