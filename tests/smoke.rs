//! Live checks that call the real API. A normal test run skips them. They only read data.
//!
//!     THERUNDOWN_API_KEY=... cargo test --test smoke -- --ignored

use std::collections::HashSet;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use therundown::stream::{Channel, StreamMessage, StreamState, SubscriptionParams};
use therundown::{Client, Result};

const NFL: i64 = 2;
const NBA: i64 = 4;

/// A date with NBA games.
async fn game_day(client: &Client) -> String {
    let dates = client.sports().dates(NBA).send().await.unwrap().data.dates;
    dates[0].to_string()[..10].to_string()
}

#[tokio::test]
#[ignore = "calls the live API"]
async fn lists_with_the_key_in_the_url() {
    let client = Client::builder().query_auth(true).build().unwrap();
    assert!(!client
        .sports()
        .list()
        .send()
        .await
        .unwrap()
        .data
        .sports
        .is_empty());
    assert!(!client
        .sports()
        .teams(NBA)
        .send()
        .await
        .unwrap()
        .data
        .teams
        .is_empty());
    assert!(!client.markets().list().send().await.unwrap().data.is_empty());
    let books = client.reference().affiliates().send().await.unwrap().data;
    assert!(!books.affiliates.is_empty());
}

#[tokio::test]
#[ignore = "calls the live API"]
async fn events_their_prices_and_the_changes_since() {
    let client = Client::new().unwrap();
    let call = client.events().list(NBA, game_day(&client).await);
    let events = call.market_ids([1, 2, 3]).main_line(true).send().await.unwrap();
    assert!(events.meta.data_points().is_some() && events.meta.request_id().is_some());
    assert!(events.data.events.iter().all(|event| event.sport_id == Some(NBA)));
    let cursor = events.data.meta.unwrap().delta_last_id.unwrap();
    client.markets().delta(cursor).send().await.unwrap();
}

#[tokio::test]
#[ignore = "calls the live API"]
async fn futures_page_by_page() {
    let futures = Client::new().unwrap().futures().list(NFL).limit(5).items();
    let ids: Vec<_> = futures
        .take(12)
        .map(|item| item.unwrap().event_id.unwrap())
        .collect()
        .await;
    assert!(ids.len() > 5, "one page only: {ids:?}");
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len(), "{ids:?}");
}

#[tokio::test]
#[ignore = "calls the live API"]
async fn errors() {
    let err = Client::with_api_key("not-a-real-key").unwrap();
    let err = err.events().get("evt-1").send().await.unwrap_err();
    assert!(err.is_authentication(), "{err}");
    let err = Client::new().unwrap();
    let err = err.events().get("no-such-event").send().await.unwrap_err();
    assert!(
        (err.is_not_found() || err.is_bad_request()) && err.request_id().is_some(),
        "{err}"
    );
}

/// The next message of a stream.
async fn next(stream: &mut (impl Stream<Item = Result<StreamMessage>> + Unpin)) -> StreamMessage {
    let message = tokio::time::timeout(Duration::from_secs(30), stream.next());
    message
        .await
        .expect("a message arrives")
        .expect("the stream is open")
        .unwrap()
}

/// One after the other, because a plan may allow only one open stream.
#[tokio::test]
#[ignore = "calls the live API and needs a plan with streams"]
async fn streams() {
    let client = Client::new().unwrap();

    let mut stream = client.stream().markets().connect().await.unwrap();
    assert_eq!(stream.state(), StreamState::Open);
    let first = next(&mut stream).await;
    assert!(matches!(first, StreamMessage::MarketPrice(_)), "{first:?}");
    stream.close().await;
    assert_eq!(stream.state(), StreamState::Closed);

    let mut stream = client.stream().v1().connect().await.unwrap();
    let first = next(&mut stream).await;
    assert!(!matches!(first, StreamMessage::Unknown(_)), "{first:?}");
    stream.close().await;

    let mut stream = client.stream().multiplexed().connect().await.unwrap();
    let params = SubscriptionParams::new().sport_ids([NBA]).snapshot(true);
    let params = params.date(game_day(&client).await);
    stream.subscribe(Channel::Scores, params).await.unwrap();
    let mut events = 0;
    loop {
        match next(&mut stream).await {
            StreamMessage::EventsSnapshot(_) => events += 1,
            StreamMessage::SnapshotComplete(_) => break,
            message => assert!(!matches!(message, StreamMessage::Unknown(_)), "{message:?}"),
        }
    }
    assert!(events > 0);
    stream.close().await;
}
