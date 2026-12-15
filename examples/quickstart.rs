//! Prints today's NBA games with the main moneyline, spread and total from two sportsbooks.

use std::time::{SystemTime, UNIX_EPOCH};

use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?; // reads THERUNDOWN_API_KEY

    // Today's NBA games with moneyline, spread and total main lines from two sportsbooks.
    let response = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1, 2, 3])
        .affiliate_ids([19, 23])
        .main_line(true)
        .send()
        .await?;

    for event in &response.data.events {
        let mut away = "";
        let mut home = "";
        for team in &event.teams {
            if team.is_away == Some(true) {
                away = team.name.as_deref().unwrap_or("");
            }
            if team.is_home == Some(true) {
                home = team.name.as_deref().unwrap_or("");
            }
        }
        println!("{away} at {home}, {}", event.event_date.as_deref().unwrap_or(""));

        for market in &event.markets {
            let market_name = market.name.as_deref().unwrap_or("");
            for participant in &market.participants {
                let participant_name = participant.name.as_deref().unwrap_or("");
                for line in &participant.lines {
                    let selection = format!("{participant_name} {}", line.value.as_deref().unwrap_or(""));
                    for (affiliate_id, price) in &line.prices {
                        if let Some(value) = &price.price {
                            println!(
                                "  {market_name} | {} | book {affiliate_id}: {value}",
                                selection.trim()
                            );
                        }
                    }
                }
            }
        }
    }

    if let Some(used) = response.meta.data_points() {
        println!("Data points used by this call: {used}");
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
