//! Prints the recent price changes of one game's moneyline at one sportsbook.

use std::time::{SystemTime, UNIX_EPOCH};

use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    let schedule = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1])
        .main_line(true)
        .send()
        .await?;
    let Some(event_id) = schedule.data.events.first().and_then(|e| e.event_id.as_deref()) else {
        println!("no games today");
        return Ok(());
    };

    let history = client
        .markets()
        .history(event_id)
        .market_ids([1])
        .affiliate_ids([19])
        .limit(20)
        .send()
        .await?;
    for change in &history.data.history {
        println!("{:?} {:?} {:?}", change.updated_at, change.line, change.price);
    }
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
