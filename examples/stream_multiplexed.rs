//! Opens one connection with two subscriptions: scores with a snapshot of the current state,
//! and price changes.

use std::time::{SystemTime, UNIX_EPOCH};

use therundown::stream::{Channel, StreamMessage, SubscriptionParams};
use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    let stream = client.stream().multiplexed().connect().await?;

    stream
        .subscribe(
            Channel::Scores,
            SubscriptionParams::new()
                .sport_ids([4])
                .date(today())
                .offset(OFFSET)
                .snapshot(true),
        )
        .await?;
    stream
        .subscribe(
            Channel::Markets,
            SubscriptionParams::new()
                .sport_ids([4])
                .market_ids([1, 2, 3])
                .main_line(true),
        )
        .await?;

    let mut updates = 0;
    while let Some(message) = stream.next().await {
        match message? {
            StreamMessage::EventsSnapshot(snapshot) => {
                println!("snapshot: {} events", snapshot.data.events.len());
            }
            StreamMessage::ScoreDelta(delta) => {
                println!(
                    "score: {:?} {:?} {:?} {:?}",
                    delta.data.event_id,
                    delta.data.score_away,
                    delta.data.score_home,
                    delta.data.display_clock
                );
            }
            StreamMessage::MarketPriceDelta(delta) => {
                let shown = if delta.data.closed_at.is_some() {
                    "closed" // a closed line keeps its last price
                } else {
                    delta.data.price.as_deref().unwrap_or("-")
                };
                println!(
                    "price: {:?} {:?} {:?} {}",
                    delta.data.event_id, delta.data.market_id, delta.data.line, shown
                );
                updates += 1;
                if updates == 10 {
                    break;
                }
            }
            _ => {}
        }
    }
    stream.close().await;
    Ok(())
}

/// Today's date at that offset, as YYYY-MM-DD.
fn today() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let z = (now.as_secs() as i64 - OFFSET * 60) / 86_400 + 719_468;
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
