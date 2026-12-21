//! The multiplexed stream, against a local WebSocket server: subscribing, the actions, what a
//! reconnect repeats, and gaps in the updates.

mod support;

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::{json, Value};
use support::server::Reply;
use support::ws::{error, message, WsConn, WsServer};
use support::{invalid, until, within};
use therundown::stream::{
    Channel, MultiplexedStream, MultiplexedStreamRequest, StreamMessage, StreamState, Subscription,
    SubscriptionParams,
};
use therundown::{Error, Result};
use tokio::sync::mpsc::unbounded_channel;

/// Opens a multiplexed stream that reconnects fast.
async fn open(
    server: &WsServer,
    configure: impl FnOnce(MultiplexedStreamRequest) -> MultiplexedStreamRequest,
) -> (MultiplexedStream, WsConn) {
    let delay = Duration::from_millis(10);
    let request = server.client().stream().multiplexed();
    let request = request.reconnect_initial_delay(delay).reconnect_max_delay(delay);
    let stream = configure(request).connect().await.unwrap();
    (stream, server.next().await)
}

fn params() -> SubscriptionParams {
    SubscriptionParams::new()
}

/// Runs a subscribe that the server answers with a frame, which gets the id of the
/// subscription. It gives the result and the frame the client sent.
async fn answered(
    subscribe: impl Future<Output = Result<Subscription>>,
    connection: &mut WsConn,
    mut answer: Value,
) -> (Result<Subscription>, Value) {
    tokio::join!(within(subscribe), async {
        let sent = connection.expect().await;
        answer["id"] = sent["id"].clone();
        connection.send(answer.to_string());
        sent
    })
}

/// Subscribes, and the server accepts.
async fn subscribed(
    stream: &MultiplexedStream,
    connection: &mut WsConn,
    channel: Channel,
    params: SubscriptionParams,
) -> (Subscription, Value) {
    let subscribe = stream.subscribe(channel, params);
    let (made, sent) = answered(subscribe, connection, json!({ "type": "subscribed" })).await;
    (made.unwrap(), sent)
}

fn unsubscribe(id: &str) -> Value {
    json!({ "action": "unsubscribe", "id": id })
}

const FAILED: &str = "resume_failed:reconnect_and_retry";

/// A play delta of a subscription, by the frame that subscribed it.
fn play(sent: &Value, event: &str, sequence: i64) -> String {
    let play = json!({ "meta": { "type": "play" }, "data": { "event_id": event, "sequence": sequence } });
    json!({ "type": "delta", "id": sent["id"], "data": play }).to_string()
}

/// The id of a subscription, by the frame that subscribed it.
fn id(sent: &Value) -> String {
    sent["id"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn subscribing_on_every_channel() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    // The ids the stream makes up skip one that is taken.
    let filters = params().sport_ids([4]).snapshot(true);
    let subscribe = stream.subscribe_with_id("scores-2", Channel::Live, filters);
    let (_, sent) = answered(subscribe, &mut connection, json!({ "type": "subscribed" })).await;
    let filters = json!({ "sport_ids": [4], "snapshot": true });
    assert_eq!(
        sent,
        json!({ "action": "subscribe", "id": "scores-2", "channel": "live", "params": filters })
    );
    let mut ids = vec!["scores-2"];
    for (channel, name, id) in [
        (Channel::Markets, "markets", "markets-1"),
        (Channel::Scores, "scores", "scores-3"),
        (Channel::Plays, "plays", "plays-4"),
        (Channel::Stats, "stats", "stats-5"),
        (Channel::Live, "live", "live-6"),
        (Channel::Futures, "futures", "futures-7"),
    ] {
        let (made, sent) = subscribed(&stream, &mut connection, channel, params()).await;
        assert_eq!(
            sent,
            json!({ "action": "subscribe", "id": id, "channel": name, "params": {} })
        );
        assert_eq!((made.id(), made.channel()), (id, channel));
        assert_eq!(channel.to_string(), name);
        ids.push(id);
    }

    // An id that is empty or taken is refused without asking the server.
    let empty = stream.subscribe_with_id("", Channel::Plays, params()).await;
    assert_eq!(invalid(empty), "id must not be empty");
    let taken = stream.subscribe_with_id("live-6", Channel::Plays, params()).await;
    assert_eq!(
        taken.unwrap_err().to_string(),
        "therundown: stream subscribe failed for subscription live-6: \
         a subscription with id \"live-6\" already exists (duplicate_id)"
    );
    connection.expect_nothing().await;
    assert_eq!(stream.subscription_ids(), ids);
}

#[tokio::test]
async fn a_subscribe_the_server_refuses() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    for (answer, text) in [
        (
            json!({ "type": "error", "code": "forbidden", "message": "a higher plan is needed" }),
            "a higher plan is needed (forbidden)",
        ),
        (json!({ "type": "error" }), "the subscription was refused"),
        (
            json!({ "type": "unsubscribed", "message": "initial snapshot failed" }),
            "initial snapshot failed",
        ),
        (
            json!({ "type": "unsubscribed" }),
            "the server removed the subscription",
        ),
    ] {
        let subscribe = stream.subscribe_with_id("a", Channel::Markets, params());
        let (made, _) = answered(subscribe, &mut connection, answer.clone()).await;
        assert_eq!(
            made.unwrap_err().to_string(),
            format!("therundown: stream subscribe failed for subscription a: {text}")
        );
        // The frame is a message too, and the id is free again.
        assert_eq!(message(stream.next()).await.message_type(), answer["type"]);
        assert!(stream.subscription_ids().is_empty());
    }
}

#[tokio::test]
async fn errors_that_leave_a_subscription_alone() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    // An error about something else does not answer a subscribe.
    let (made, ()) = tokio::join!(within(stream.subscribe(Channel::Plays, params())), async {
        connection.expect().await;
        connection.send(r#"{"type":"error","code":"unknown_action"}"#);
        connection.send(r#"{"type":"error","id":"other","code":"not_found"}"#);
        connection.send(r#"{"type":"subscribed","id":"plays-1"}"#);
    });
    made.unwrap();
    // Nor does one end a subscription that the server accepted. Only `unsubscribed` does.
    connection.send(r#"{"type":"error","id":"plays-1","code":"snapshot_rate_limited"}"#);
    connection.send(r#"{"type":"snapshot_error","id":"plays-1","code":"resync_cooldown"}"#);
    for _ in 0..5 {
        message(stream.next()).await;
    }
    assert_eq!(stream.subscription_ids(), ["plays-1"]);
    connection.send(r#"{"type":"unsubscribed","id":"plays-1"}"#);
    message(stream.next()).await;
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn a_subscribe_that_gets_no_answer() {
    let server = WsServer::start().await;
    let timeout = Duration::from_millis(50);
    let (stream, mut connection) = open(&server, |request| request.subscribe_timeout(timeout)).await;
    let made = within(stream.subscribe(Channel::Markets, params())).await;
    assert_eq!(
        made.unwrap_err().to_string(),
        "therundown: stream subscribe failed for subscription markets-1: \
         the server did not answer the subscribe within 50ms"
    );
    assert_eq!(connection.expect().await["action"], "subscribe");
    assert_eq!(connection.expect().await, unsubscribe("markets-1"));
    // An answer that comes after that changes nothing.
    connection.send(r#"{"type":"subscribed","id":"markets-1"}"#);
    message(stream.next()).await;
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn unsubscribing() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let (first, _) = subscribed(&stream, &mut connection, Channel::Markets, params()).await;
    subscribed(&stream, &mut connection, Channel::Scores, params()).await;
    first.unsubscribe();
    assert_eq!(stream.subscription_ids(), ["scores-2"]);
    stream.unsubscribe("scores-2");
    assert_eq!(connection.expect().await, unsubscribe("markets-1"));
    assert_eq!(connection.expect().await, unsubscribe("scores-2"));
    // A second time, or with an id that is not subscribed, it does nothing.
    first.unsubscribe();
    stream.unsubscribe("ghost");
    connection.expect_nothing().await;

    // A subscribe that still waits for its answer is cancelled.
    let (made, ()) = tokio::join!(within(stream.subscribe(Channel::Plays, params())), async {
        connection.expect().await;
        stream.unsubscribe("plays-3");
    });
    assert_eq!(
        made.unwrap_err().to_string(),
        "therundown: stream subscribe failed for subscription plays-3: the subscription was cancelled"
    );
    assert_eq!(connection.expect().await, unsubscribe("plays-3"));

    // Frames that were on their way are delivered and change nothing.
    for kind in ["subscribed", "delta", "resume_complete", "error", "unsubscribed"] {
        connection.send(json!({ "type": kind, "id": "plays-3", "sub_sequence": 5 }).to_string());
    }
    for _ in 0..7 {
        message(stream.next()).await;
    }
    assert!(stream.subscription_ids().is_empty());
}

#[tokio::test]
async fn snapshots_resyncs_and_usage() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let (made, _) = subscribed(&stream, &mut connection, Channel::Markets, params()).await;
    let (id, filters) = (made.id(), params().event_ids(["ev1"]));
    for (result, action, filtered) in [
        (stream.snapshot(id), "snapshot", false),
        (made.snapshot(), "snapshot", false),
        (stream.snapshot_with(id, &filters), "snapshot", true),
        (made.snapshot_with(&filters), "snapshot", true),
        (stream.resync(id), "resync", false),
        (made.resync(), "resync", false),
        (stream.resync_with(id, &filters), "resync", true),
        (made.resync_with(&filters), "resync", true),
    ] {
        result.unwrap();
        let mut want = json!({ "action": action, "id": "markets-1" });
        if filtered {
            want["params"] = json!({ "event_ids": ["ev1"] });
        }
        assert_eq!(connection.expect().await, want);
    }
    stream.request_usage().unwrap();
    assert_eq!(connection.expect().await, json!({ "action": "usage" }));

    for (result, action) in [
        (stream.snapshot("ghost"), "snapshot"),
        (stream.resync("ghost"), "resync"),
    ] {
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "therundown: stream {action} failed for subscription ghost: \
                 there is no subscription with id \"ghost\" (not_found)"
            )
        );
    }
}

#[tokio::test]
async fn between_two_connections() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let filters = params().sport_ids([4]).main_line(true);
    let (kept, sent) = subscribed(&stream, &mut connection, Channel::Markets, filters).await;
    let (ended, _) = subscribed(&stream, &mut connection, Channel::Plays, params()).await;
    let (last, last_sent) = subscribed(&stream, &mut connection, Channel::Scores, params()).await;

    // The server takes no new connection until the test has done what it wants to do.
    let ready = Arc::new(AtomicBool::new(false));
    let open = ready.clone();
    server.refuse(move |_, _| (!open.load(Ordering::SeqCst)).then(|| Reply::status(503)));
    connection.drop_connection();
    until(|| stream.state() == StreamState::Reconnecting).await;

    let of_kept = " for subscription markets-1";
    for (result, action, of) in [
        (kept.snapshot(), "snapshot", of_kept),
        (kept.resync(), "resync", of_kept),
        (stream.request_usage(), "usage", ""),
    ] {
        assert_eq!(
            result.unwrap_err().to_string(),
            format!("therundown: stream {action} failed{of}: the stream is not connected")
        );
    }

    // The next connection subscribes again, in the same order, once each. It leaves out what
    // ended in between and includes what was added.
    ended.unsubscribe();
    let (made, ()) = tokio::join!(within(stream.subscribe(Channel::Stats, params())), async {
        let ids = [kept.id(), last.id(), "stats-4"];
        until(|| stream.subscription_ids() == ids).await;
        ready.store(true, Ordering::SeqCst);
        let mut second = server.next().await;
        assert_eq!(second.expect().await, sent);
        assert_eq!(second.expect().await, last_sent);
        assert_eq!(second.expect().await["id"], "stats-4");
        second.expect_nothing().await;
        second.send(r#"{"type":"subscribed","id":"stats-4"}"#);
    });
    assert_eq!(made.unwrap().id(), "stats-4");
}

#[tokio::test]
async fn plays_resume_after_the_last_one_delivered() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let filters = params().event_ids(["ev1", "ev2"]).snapshot(true);
    let (_, sent) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    let play = |sequence| {
        let play = json!({ "meta": { "type": "play" }, "data": { "event_id": "ev1", "sequence": sequence } });
        json!({ "type": "delta", "id": "plays-1", "data": play }).to_string()
    };
    for sequence in [12, 15, 13] {
        connection.send(play(sequence));
    }
    // Without a position for every event the subscribe is repeated as it was.
    connection.drop_connection();
    let mut second = server.next().await;
    assert_eq!(second.expect().await, sent);
    // A finished replay gives a position as well. No position goes back.
    second.send(r#"{"type":"resume_complete","id":"plays-1","cursors":{"ev1":14,"ev2":7}}"#);
    second.drop_connection();
    let resumed = server.next().await.expect().await;
    let plays = json!({ "ev1": 15, "ev2": 7 });
    assert_eq!(
        resumed["params"],
        json!({ "event_ids": ["ev1", "ev2"], "resume": { "plays": plays } })
    );
}

#[tokio::test]
async fn a_resume_without_events_resumes_from_its_own_plays() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let filters = params().resume_plays([("e1", 5)]);
    let (_, sent) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    let complete = json!({ "type": "resume_complete", "id": sent["id"], "cursors": { "e1": 9 } });
    connection.send(complete.to_string());
    connection.send(play(&sent, "e1", 10));
    connection.drop_connection();
    let resumed = server.next().await.expect().await;
    assert_eq!(resumed["params"], json!({ "resume": { "plays": { "e1": 10 } } }));
}

/// The answer of the server that accepts a subscription, by the frame that subscribed it.
fn accepted(sent: &Value) -> String {
    json!({ "type": "subscribed", "id": sent["id"] }).to_string()
}

#[tokio::test]
async fn a_replay_the_server_cannot_send_is_given_up_after_two_tries() {
    let server = WsServer::start().await;
    let (sender, mut failures) = unbounded_channel();
    // Every connection counts as healthy, which starts the backoff again. The failures still count.
    let (stream, mut connection) = open(&server, move |request| {
        let request = request.reconnect_stable_after(Duration::ZERO);
        request.on_resume_failed(move |failure| {
            let _ = sender.send(failure);
        })
    })
    .await;
    let snapshot = params().snapshot(true);
    let (_, markets) = subscribed(&stream, &mut connection, Channel::Markets, snapshot).await;
    let filters = params().event_ids(["e1"]).snapshot(true);
    let (_, plays) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    connection.send(play(&plays, "e1", 12));
    connection.drop_connection();
    let mut resumed = plays.clone();
    resumed["params"] = json!({ "event_ids": ["e1"], "resume": { "plays": { "e1": 12 } } });
    for _ in 0..2 {
        let mut next = server.next().await;
        // The other subscriptions come back each time.
        assert_eq!(next.expect().await, markets);
        assert_eq!(next.expect().await, resumed);
        next.close(1000, FAILED);
    }
    // It subscribes as at first, and reports the failure once that subscription is live.
    let mut next = server.next().await;
    assert_eq!(next.expect().await, markets);
    assert_eq!(next.expect().await, plays);
    assert!(
        failures.try_recv().is_err(),
        "reported before the subscription was live"
    );
    next.send(accepted(&plays));
    let failure = within(failures.recv()).await.unwrap();
    let cursors = HashMap::from([("e1".to_string(), 12)]);
    assert_eq!((failure.id, failure.cursors), (id(&plays), cursors));
    // A later reconnect asks for no replay.
    next.drop_connection();
    let mut last = server.next().await;
    assert_eq!(last.expect().await, markets);
    assert_eq!(last.expect().await, plays);
}

#[tokio::test]
async fn a_resume_you_passed_is_given_up_the_same_way() {
    let server = WsServer::start().await;
    let (sender, mut failures) = unbounded_channel();
    let (stream, mut connection) = open(&server, move |request| {
        request.on_resume_failed(move |failure| {
            let _ = sender.send(failure);
        })
    })
    .await;
    let filters = params().limit(50).resume_plays([("e1", 5), ("e2", 9)]);
    let (_, sent) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    connection.close(1000, FAILED);
    let mut second = server.next().await;
    assert_eq!(second.expect().await, sent);
    second.close(1000, FAILED);
    // Its events stay the filter.
    let mut want = sent.clone();
    want["params"] = json!({ "limit": 50, "event_ids": ["e1", "e2"] });
    let mut third = server.next().await;
    assert_eq!(third.expect().await, want);
    assert!(
        failures.try_recv().is_err(),
        "reported before the subscription was live"
    );
    third.send(accepted(&sent));
    let failure = within(failures.recv()).await.unwrap();
    let cursors = HashMap::from([("e1".to_string(), 5), ("e2".to_string(), 9)]);
    assert_eq!((failure.id, failure.cursors), (id(&sent), cursors));
}

#[tokio::test]
async fn only_replays_under_way_count() {
    let server = WsServer::start().await;
    let (sender, mut failures) = unbounded_channel();
    // Every connection counts as healthy, as one open for more than five seconds does.
    let (stream, mut connection) = open(&server, move |request| {
        let request = request.reconnect_stable_after(Duration::ZERO);
        request.on_resume_failed(move |failure| {
            let _ = sender.send(failure);
        })
    })
    .await;
    let (_, a) = subscribed(
        &stream,
        &mut connection,
        Channel::Plays,
        params().event_ids(["e1"]),
    )
    .await;
    let (_, b) = subscribed(
        &stream,
        &mut connection,
        Channel::Plays,
        params().event_ids(["e2"]),
    )
    .await;
    connection.send(play(&a, "e1", 3));
    connection.send(play(&b, "e2", 4));
    connection.drop_connection();
    let resume = |sent: &Value, plays: Value| {
        let mut resumed = sent.clone();
        resumed["params"]["resume"] = json!({ "plays": plays });
        resumed
    };
    let (a_resumes, b_resumes) = (resume(&a, json!({ "e1": 3 })), resume(&b, json!({ "e2": 4 })));
    // What the stream sends on each connection, and whose replay completes before the failure.
    let rounds = [
        (&a_resumes, &b_resumes, None),
        (&a_resumes, &b_resumes, Some(&a)),
        // b failed twice in a row and is given up; a failed once since its replay completed.
        (&a_resumes, &b, None),
        (&a_resumes, &b, None),
    ];
    for (want_a, want_b, completed) in rounds {
        let mut next = server.next().await;
        assert_eq!(next.expect().await, *want_a);
        assert_eq!(next.expect().await, *want_b);
        // The server accepts both, and completes the replay listed, before it fails the resume.
        next.send(accepted(&a));
        next.send(accepted(&b));
        if let Some(sent) = completed {
            next.send(json!({ "type": "resume_complete", "id": sent["id"], "cursors": {} }).to_string());
        }
        next.close(1000, FAILED);
    }
    // a has now failed twice in a row too.
    let mut last = server.next().await;
    assert_eq!(last.expect().await, a);
    assert_eq!(last.expect().await, b);
    last.send(accepted(&a));
    last.send(accepted(&b));
    let mut got = Vec::new();
    for _ in 0..2 {
        let failure = within(failures.recv()).await.unwrap();
        got.push((failure.id, failure.cursors));
    }
    let want = vec![
        (id(&b), HashMap::from([("e2".to_string(), 4)])),
        (id(&a), HashMap::from([("e1".to_string(), 3)])),
    ];
    assert_eq!(got, want);
}

#[tokio::test]
async fn a_replay_counts_as_failed_however_the_connection_ends() {
    let server = WsServer::start().await;
    // The attempt after the first end with no reason is refused.
    server.refuse(|n, _| (n == 5).then(|| Reply::status(503)));
    let (sender, mut failures) = unbounded_channel();
    let (stream, mut connection) = open(&server, move |request| {
        request.on_resume_failed(move |failure| {
            let _ = sender.send(failure);
        })
    })
    .await;
    let filters = params().resume_plays([("e1", 5)]);
    let (_, sent) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    let mut resumed = sent.clone();
    resumed["params"] = json!({ "resume": { "plays": { "e1": 7 } } });
    // Closes the server plans do not count.
    connection.close(1000, "max_lifetime:reconnect_normally");
    let mut next = server.next().await;
    assert_eq!(next.expect().await, sent);
    next.close(1001, "server_draining");
    let mut next = server.next().await;
    assert_eq!(next.expect().await, sent);
    next.close(1001, "server_shutdown:retry_with_backoff");
    let mut next = server.next().await;
    assert_eq!(next.expect().await, sent);
    // A connection that ends with no reason counts, because the reason can be lost. The attempt
    // after it is refused, and that does not count a second time.
    next.drop_connection();
    let mut next = server.next().await;
    assert_eq!(next.expect().await, sent);
    // A replayed play is progress, so the count starts again from the new position.
    next.send(play(&sent, "e1", 7));
    next.drop_connection();
    let mut next = server.next().await;
    assert_eq!(next.expect().await, resumed);
    next.drop_connection();
    let mut next = server.next().await;
    assert_eq!(next.expect().await, resumed);
    assert!(failures.try_recv().is_err(), "reported too early");
    // A second end in a row with no progress gives the replay up.
    next.drop_connection();
    let mut next = server.next().await;
    let mut want = sent.clone();
    want["params"] = json!({ "event_ids": ["e1"] });
    assert_eq!(next.expect().await, want);
    next.send(accepted(&sent));
    let failure = within(failures.recv()).await.unwrap();
    let cursors = HashMap::from([("e1".to_string(), 7)]);
    assert_eq!((failure.id, failure.cursors), (id(&sent), cursors));
    // Eight connections and the refused attempt.
    assert_eq!(server.request_count(), 9);
}

#[tokio::test]
async fn a_replay_cut_short_resumes_from_the_newer_position_of_each_event() {
    let server = WsServer::start().await;
    let (sender, mut failures) = unbounded_channel();
    let (stream, mut connection) = open(&server, move |request| {
        request.on_resume_failed(move |failure| {
            let _ = sender.send(failure);
        })
    })
    .await;
    let filters = params().resume_plays([("a", 7), ("b", 11)]);
    let (_, sent) = subscribed(&stream, &mut connection, Channel::Plays, filters).await;
    // The replay delivers a play of a, then the connection ends before b and resume_complete.
    connection.send(play(&sent, "a", 8));
    connection.drop_connection();
    // That was progress. Then two ends in a row without a new play give the replay up.
    let mut resumed = sent.clone();
    resumed["params"] = json!({ "resume": { "plays": { "a": 8, "b": 11 } } });
    for _ in 0..2 {
        let mut next = server.next().await;
        assert_eq!(next.expect().await, resumed);
        next.drop_connection();
    }
    let mut next = server.next().await;
    let mut want = sent.clone();
    want["params"] = json!({ "event_ids": ["a", "b"] });
    assert_eq!(next.expect().await, want);
    next.send(accepted(&sent));
    let failure = within(failures.recv()).await.unwrap();
    let cursors = HashMap::from([("a".to_string(), 8), ("b".to_string(), 11)]);
    assert_eq!((failure.id, failure.cursors), (id(&sent), cursors));
}

#[tokio::test]
async fn a_gap_is_reported_and_can_be_repaired_at_once() {
    let server = WsServer::start().await;
    let (sender, mut gaps) = unbounded_channel();
    let subscription = Arc::new(OnceLock::<Subscription>::new());
    let handle = subscription.clone();
    let (stream, mut connection) = open(&server, |request| {
        request.on_gap(move |gap| {
            handle.get().unwrap().resync().unwrap();
            sender.send((gap.id, gap.expected, gap.received)).unwrap();
        })
    })
    .await;
    let (made, _) = subscribed(&stream, &mut connection, Channel::Markets, params()).await;
    subscription.set(made).unwrap();
    let update =
        |n: Option<i64>| json!({ "type": "delta", "id": "markets-1", "sub_sequence": n }).to_string();

    // The first number is where the count starts. A frame without one does not count.
    for n in [Some(7), Some(9), None, Some(10), Some(13)] {
        connection.send(update(n));
    }
    let resync = json!({ "action": "resync", "id": "markets-1" });
    assert_eq!(connection.expect().await, resync);
    assert_eq!(connection.expect().await, resync);
    // A new connection counts from the start again.
    connection.drop_connection();
    let mut second = server.next().await;
    second.expect().await;
    for n in [1, 3] {
        second.send(update(Some(n)));
    }
    assert_eq!(second.expect().await, resync);
    for (expected, received) in [(8, 9), (11, 13), (2, 3)] {
        let gap = within(gaps.recv()).await.unwrap();
        assert_eq!(gap, ("markets-1".to_string(), expected, received));
    }
    assert!(gaps.try_recv().is_err());
}

#[tokio::test]
async fn the_position_in_the_delta_feed() {
    let server = WsServer::start().await;
    let (stream, connection) = open(&server, |request| request).await;
    assert_eq!(stream.last_delta_id(), None);
    for (position, want) in [
        (json!("8568710041"), "8568710041"),
        (json!(8568710042_i64), "8568710042"),
        // A frame without a position leaves it as it is.
        (json!(null), "8568710042"),
        (json!(""), "8568710042"),
    ] {
        connection.send(json!({ "type": "delta", "delta_last_id": position }).to_string());
        message(stream.next()).await;
        assert_eq!(stream.last_delta_id().as_deref(), Some(want));
    }
}

#[tokio::test]
async fn the_stream_ends_while_a_subscribe_waits() {
    for (by_server, reason) in [
        (false, "the stream was closed"),
        (
            true,
            "the stream ended: the stream closed with code 1008 (do_not_reconnect) and will not reconnect",
        ),
    ] {
        let server = WsServer::start().await;
        let (stream, mut connection) = open(&server, |request| request).await;
        let (made, ()) = tokio::join!(within(stream.subscribe(Channel::Markets, params())), async {
            connection.expect().await;
            if by_server {
                connection.close(1008, "do_not_reconnect");
            } else {
                stream.close().await;
            }
        });
        assert_eq!(
            made.unwrap_err().to_string(),
            format!("therundown: stream subscribe failed for subscription markets-1: {reason}")
        );
        assert!(stream.subscription_ids().is_empty());
        let again = stream.subscribe(Channel::Markets, params()).await;
        assert!(matches!(again, Err(Error::StreamClosed)), "{again:?}");
    }
}

/// The server says why it ends the stream and hangs up while requests are being written. They
/// fail, and the reason still counts: reconnecting would go against what the server asked.
#[tokio::test]
async fn a_failed_write_does_not_hide_why_the_stream_ended() {
    let server = WsServer::start().await;
    let (stream, connection) = open(&server, |request| request).await;
    connection.close(1008, "quota_exceeded:do_not_reconnect_until_reset");
    connection.drop_connection();
    while stream.request_usage().is_ok() {
        tokio::task::yield_now().await;
    }
    let err = error(stream.next()).await;
    assert!(
        matches!(&err, Error::StreamEnded(ended) if ended.code == 1008),
        "{err:?}"
    );
    assert_eq!(server.request_count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tasks_can_share_a_stream() {
    let server = WsServer::start().await;
    let (stream, mut connection) = open(&server, |request| request).await;
    let stream = Arc::new(stream);
    let tasks: Vec<_> = (0..20)
        .map(|n| {
            let stream = stream.clone();
            tokio::spawn(async move {
                let made = stream.subscribe(Channel::Scores, params()).await.unwrap();
                if n % 2 == 0 {
                    made.unsubscribe();
                }
            })
        })
        .collect();
    let (mut made, mut ended) = (Vec::new(), Vec::new());
    while made.len() + ended.len() < 30 {
        let frame = connection.expect().await;
        let id = frame["id"].as_str().unwrap().to_string();
        if frame["action"] == "subscribe" {
            connection.send(json!({ "type": "subscribed", "id": id }).to_string());
            made.push(id);
        } else {
            ended.push(id);
        }
    }
    for task in tasks {
        within(task).await.unwrap();
    }
    made.retain(|id| !ended.contains(id));
    made.sort();
    let mut ids = stream.subscription_ids();
    ids.sort();
    assert_eq!((ids.len(), ids), (10, made));
}

#[tokio::test]
async fn a_resync_hint_is_not_a_gap() {
    let server = WsServer::start().await;
    let gapped = Arc::new(AtomicBool::new(false));
    let seen = gapped.clone();
    let (stream, mut connection) = open(&server, |request| {
        request.on_gap(move |_| seen.store(true, Ordering::SeqCst))
    })
    .await;
    let (_made, _) = subscribed(&stream, &mut connection, Channel::Markets, params()).await;
    assert_eq!(message(stream.next()).await.message_type(), "subscribed");
    // A price change with an empty payload, so that it arrives as a market price delta.
    let price = json!({ "meta": { "type": "market_price" }, "data": {} });
    let update =
        |n: i64| json!({ "type": "delta", "id": "markets-1", "sub_sequence": n, "data": price }).to_string();

    connection.send(update(1));
    connection.send(update(2));
    // The hint carries a field this version does not know.
    let hint = json!({
        "type": "resync_hint", "id": "markets-1", "code": "history_tail_gap",
        "message": "history tail dropped rows (queue_overflow); send resync or fetch REST snapshot/delta to catch up",
        "sequence": 812, "lower_bound": "8568710041",
    });
    connection.send(hint.to_string());
    connection.send(update(3));

    for n in [1, 2] {
        match message(stream.next()).await {
            StreamMessage::MarketPriceDelta(delta) => assert_eq!(delta.sub_sequence, n),
            other => panic!("{other:?}"),
        }
    }
    match message(stream.next()).await {
        StreamMessage::ResyncHint(hint) => {
            assert_eq!(hint.id, "markets-1");
            assert_eq!(hint.code, "history_tail_gap");
            assert_eq!(hint.sequence, 812);
        }
        other => panic!("{other:?}"),
    }
    match message(stream.next()).await {
        StreamMessage::MarketPriceDelta(delta) => assert_eq!(delta.sub_sequence, 3),
        other => panic!("{other:?}"),
    }
    assert!(!gapped.load(Ordering::SeqCst));
    // The stream does not ask for a snapshot by itself.
    connection.expect_nothing().await;
}
