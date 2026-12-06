//! Live end-to-end smoke checks against the real API.
//!
//! Run with:
//!
//!     THERUNDOWN_API_KEY=... cargo test --test smoke -- --ignored --nocapture
//!
//! The default `cargo test` skips this test so the suite never touches the network.
//! It reads data, opens one WebSocket connection at a time and closes it as soon as each check
//! is done. The key is never printed.

use std::collections::HashSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use therundown::stream::{Channel, StreamMessage, StreamState, SubscriptionParams};
use therundown::{Client, Error};

const NFL: i64 = 2;
const NBA: i64 = 4;

fn today() -> String {
    let days = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
        / 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

fn keyless_client() -> Client {
    let saved_primary = std::env::var_os("THERUNDOWN_API_KEY");
    let saved_fallback = std::env::var_os("RUNDOWN_KEY");
    std::env::remove_var("THERUNDOWN_API_KEY");
    std::env::remove_var("RUNDOWN_KEY");
    let client = Client::new().expect("keyless client");
    if let Some(v) = saved_primary {
        std::env::set_var("THERUNDOWN_API_KEY", v);
    }
    if let Some(v) = saved_fallback {
        std::env::set_var("RUNDOWN_KEY", v);
    }
    client
}

enum Outcome {
    Pass,
    Skip(String),
    Fail(String),
}

fn stream_outcome(err: Error) -> Outcome {
    if err.is_permission_denied() || err.is_rate_limit() {
        Outcome::Skip(format!("stream not available for this key: {err}"))
    } else {
        Outcome::Fail(err.to_string())
    }
}

#[tokio::test]
#[ignore = "calls the live API and requires THERUNDOWN_API_KEY"]
async fn live_smoke() {
    let key = std::env::var("THERUNDOWN_API_KEY").unwrap_or_default();
    if key.trim().is_empty() {
        println!("THERUNDOWN_API_KEY is not set: nothing to check");
        return;
    }
    let client = Client::new().expect("client");
    let date = today();
    let mut passed = 0usize;
    let mut failed = 0usize;
    let total = 11usize;

    let report = |name: &str, started: Instant, outcome: Outcome, passed: &mut usize, failed: &mut usize| {
        let ms = started.elapsed().as_millis();
        match outcome {
            Outcome::Pass => {
                *passed += 1;
                println!("PASS  {name} ({ms}ms)");
            }
            Outcome::Skip(reason) => {
                println!("SKIP  {name}: {}", reason.replace(&key, "[redacted]"));
            }
            Outcome::Fail(reason) => {
                *failed += 1;
                println!("FAIL  {name}: {}", reason.replace(&key, "[redacted]"));
            }
        }
    };

    // 1. lists sports without a key
    let started = Instant::now();
    let outcome = async {
        let anonymous = keyless_client();
        if anonymous.has_api_key() {
            return Outcome::Fail("the keyless client has a key".into());
        }
        match anonymous.sports().list().send().await {
            Ok(resp) => {
                let first = resp.data.sports.first();
                let ok = resp.meta.status() == 200
                    && first.is_some_and(|s| {
                        s.sport_id.unwrap_or(0) > 0 && !s.sport_name.as_deref().unwrap_or("").is_empty()
                    });
                if ok {
                    Outcome::Pass
                } else {
                    Outcome::Fail(format!(
                        "status {}, {} sports",
                        resp.meta.status(),
                        resp.data.sports.len()
                    ))
                }
            }
            Err(err) => Outcome::Fail(err.to_string()),
        }
    }
    .await;
    report(
        "lists sports without a key",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 2. gets events with markets and reports usage headers
    let started = Instant::now();
    let outcome = match client
        .events()
        .list(NBA, &date)
        .market_ids([1, 2, 3])
        .main_line(true)
        .send()
        .await
    {
        Ok(resp) => {
            if resp.meta.data_points().is_none()
                || resp.meta.tier().is_none()
                || resp.meta.request_id().is_none()
            {
                Outcome::Fail(format!(
                    "usage headers missing: tier {:?}, request id {:?}",
                    resp.meta.tier(),
                    resp.meta.request_id()
                ))
            } else if let Some(bad) = resp
                .data
                .events
                .iter()
                .find(|e| e.event_id.as_deref().unwrap_or("").is_empty() || e.sport_id != Some(NBA))
            {
                Outcome::Fail(format!("event {:?} has sport {:?}", bad.event_id, bad.sport_id))
            } else {
                Outcome::Pass
            }
        }
        Err(err) => Outcome::Fail(err.to_string()),
    };
    report(
        "gets events with markets and reports usage headers",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 3. accepts the key as a query parameter
    let started = Instant::now();
    let outcome = match Client::builder().query_auth(true).build() {
        Ok(qclient) => match qclient.sports().dates(NBA).send().await {
            Ok(resp) if resp.meta.status() == 200 => Outcome::Pass,
            Ok(resp) => Outcome::Fail(format!("status {}", resp.meta.status())),
            Err(err) => Outcome::Fail(err.to_string()),
        },
        Err(err) => Outcome::Fail(err.to_string()),
    };
    report(
        "accepts the key as a query parameter",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 4. pages through futures
    let started = Instant::now();
    let outcome = async {
        let mut seen = HashSet::new();
        let mut pages = client.futures().list(NFL).limit(5).items();
        while let Some(item) = pages.next().await {
            match item {
                Ok(comp) => {
                    let id = comp.event_id.unwrap_or_default();
                    if id.is_empty() || !seen.insert(id.clone()) {
                        return Outcome::Fail(format!("competition {id:?} is empty or repeated"));
                    }
                    if seen.len() >= 12 {
                        break;
                    }
                }
                Err(err) => return Outcome::Fail(err.to_string()),
            }
        }
        if seen.is_empty() {
            Outcome::Fail("no futures competitions".into())
        } else {
            Outcome::Pass
        }
    }
    .await;
    report(
        "pages through futures",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 5. lists market definitions, sportsbooks and teams
    let started = Instant::now();
    let outcome = async {
        let markets = match client.markets().list().send().await {
            Ok(r) => r.data,
            Err(e) => return Outcome::Fail(e.to_string()),
        };
        let affiliates = match client.reference().affiliates().send().await {
            Ok(r) => r.data.affiliates,
            Err(e) => return Outcome::Fail(e.to_string()),
        };
        let teams = match client.sports().teams(NBA).send().await {
            Ok(r) => r.data.teams,
            Err(e) => return Outcome::Fail(e.to_string()),
        };
        if !markets.is_empty() && !affiliates.is_empty() && !teams.is_empty() {
            Outcome::Pass
        } else {
            Outcome::Fail(format!(
                "{} markets, {} sportsbooks, {} teams",
                markets.len(),
                affiliates.len(),
                teams.len()
            ))
        }
    }
    .await;
    report(
        "lists market definitions, sportsbooks and teams",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 6. polls price changes with a cursor
    let started = Instant::now();
    let outcome = async {
        let events = match client
            .events()
            .list(NBA, &date)
            .market_ids([1, 2, 3])
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return Outcome::Fail(e.to_string()),
        };
        let Some(cursor) = events.data.meta.as_ref().and_then(|m| m.delta_last_id.as_ref()) else {
            return Outcome::Fail("the events response has no delta_last_id".into());
        };
        match client.markets().delta(cursor).send().await {
            Ok(resp) if resp.meta.status() == 200 => Outcome::Pass,
            Ok(resp) => Outcome::Fail(format!("status {}", resp.meta.status())),
            Err(err) => Outcome::Fail(err.to_string()),
        }
    }
    .await;
    report(
        "polls price changes with a cursor",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 7. rejects a key that is not valid
    let started = Instant::now();
    let outcome = async {
        let bad = Client::builder()
            .api_key("sdk-integration-test-invalid-key")
            .max_retries(0)
            .build()
            .expect("bad client");
        match bad.events().list(NBA, &date).send().await {
            Err(err) if err.is_authentication() && err.status() == Some(401) => Outcome::Pass,
            other => Outcome::Fail(format!("got {other:?}, want a 401")),
        }
    }
    .await;
    report(
        "rejects a key that is not valid",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 8. reports an unknown event as an ApiError with a request id
    let started = Instant::now();
    let outcome = match client
        .events()
        .get("sdk-integration-test-no-such-event")
        .send()
        .await
    {
        Err(Error::Api(api)) => {
            if (api.status == 400 || api.status == 404) && !api.message.is_empty() && api.request_id.is_some()
            {
                Outcome::Pass
            } else {
                Outcome::Fail(format!(
                    "status {}, message {:?}, request id {:?}",
                    api.status, api.message, api.request_id
                ))
            }
        }
        other => Outcome::Fail(format!("got {other:?}, want ApiError")),
    };
    report(
        "reports an unknown event as an ApiError with a request id",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    // 9. opens the markets stream and closes it cleanly
    let started = Instant::now();
    let outcome = async {
        let stream = match client
            .stream()
            .markets()
            .usage_interval(Duration::from_secs(15))
            .reconnect(false)
            .connect()
            .await
        {
            Ok(s) => s,
            Err(e) => return stream_outcome(e),
        };
        if stream.state() != StreamState::Open {
            stream.close().await;
            return Outcome::Fail(format!("state {}, want open", stream.state()));
        }
        let first = tokio::time::timeout(Duration::from_secs(30), stream.next()).await;
        let check = match first {
            Ok(Some(Ok(StreamMessage::MarketPrice(_)))) | Ok(Some(Ok(StreamMessage::Usage(_)))) => Ok(()),
            Ok(Some(Ok(other))) => Err(format!("first message type {}", other.message_type())),
            Ok(Some(Err(err))) => Err(err.to_string()),
            Ok(None) => Err("stream ended".into()),
            Err(_) => Err("timed out waiting for first message".into()),
        };
        stream.close().await;
        if let Err(msg) = check {
            return Outcome::Fail(msg);
        }
        if stream.next().await.is_some() || stream.state() != StreamState::Closed {
            return Outcome::Fail(format!("after close: state {}", stream.state()));
        }
        Outcome::Pass
    }
    .await;
    report(
        "opens the markets stream and closes it cleanly",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // 10. subscribes on the multiplexed stream and receives a snapshot
    let started = Instant::now();
    let outcome = async {
        let stream = match client.stream().multiplexed().reconnect(false).connect().await {
            Ok(s) => s,
            Err(e) => return stream_outcome(e),
        };
        let sub = match stream
            .subscribe(
                Channel::Scores,
                SubscriptionParams::new()
                    .sport_ids([NBA])
                    .date(&date)
                    .snapshot(true),
            )
            .await
        {
            Ok(s) => s,
            Err(e) => {
                stream.close().await;
                return stream_outcome(e);
            }
        };
        if sub.channel() != Channel::Scores || sub.id().is_empty() {
            stream.close().await;
            return Outcome::Fail(format!("subscription = {sub:?}"));
        }
        let mut subscribed = false;
        let mut snapshot = false;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            for _ in 0..500 {
                match stream.next().await {
                    Some(Ok(StreamMessage::Subscribed(_))) => subscribed = true,
                    Some(Ok(StreamMessage::EventsSnapshot(_))) => snapshot = true,
                    Some(Ok(StreamMessage::SnapshotComplete(_))) => {
                        return if subscribed && snapshot {
                            Outcome::Pass
                        } else {
                            Outcome::Fail(format!("subscribed {subscribed}, snapshot {snapshot}"))
                        };
                    }
                    Some(Ok(StreamMessage::SnapshotError(e))) => {
                        return Outcome::Fail(format!("snapshot error {}: {}", e.code, e.message));
                    }
                    Some(Ok(StreamMessage::Unknown(u))) => {
                        return Outcome::Fail(format!("unknown frame of type {:?}", u.type_));
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => return Outcome::Fail(err.to_string()),
                    None => return Outcome::Fail("stream ended before snapshot_complete".into()),
                }
            }
            Outcome::Fail("the snapshot did not end".into())
        })
        .await
        .unwrap_or_else(|_| Outcome::Fail("timed out waiting for snapshot".into()));
        stream.close().await;
        result
    }
    .await;
    report(
        "subscribes on the multiplexed stream and receives a snapshot",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // 11. opens the legacy V1 stream
    let started = Instant::now();
    let outcome = async {
        let stream = match client
            .stream()
            .v1()
            .usage_interval(Duration::from_secs(15))
            .reconnect(false)
            .connect()
            .await
        {
            Ok(s) => s,
            Err(e) => return stream_outcome(e),
        };
        let result = match tokio::time::timeout(Duration::from_secs(30), stream.next()).await {
            Ok(Some(Ok(StreamMessage::Unknown(u)))) => {
                Outcome::Fail(format!("unknown frame of type {:?}", u.type_))
            }
            Ok(Some(Ok(_))) => Outcome::Pass,
            Ok(Some(Err(err))) => Outcome::Fail(err.to_string()),
            Ok(None) => Outcome::Fail("stream ended".into()),
            Err(_) => Outcome::Fail("timed out waiting for V1 message".into()),
        };
        stream.close().await;
        result
    }
    .await;
    report(
        "opens the legacy V1 stream",
        started,
        outcome,
        &mut passed,
        &mut failed,
    );

    println!("{passed} of {total} checks passed");
    assert_eq!(failed, 0, "{failed} live smoke check(s) failed");
}
