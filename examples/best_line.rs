//! Prints the best available moneyline price on the home team of an upcoming game, across
//! sportsbooks.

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
        .event_status(["STATUS_SCHEDULED"])
        .send()
        .await?;
    let Some(event) = schedule.data.events.first() else {
        println!("no upcoming games today");
        return Ok(());
    };
    let event_id = event.event_id.as_deref().unwrap_or_default();
    let home = event.teams.iter().find(|team| team.is_home == Some(true));

    // Without participant_id both teams are ranked together.
    let best = client
        .odds()
        .best_line_for_event(event_id, 1)
        .participant_id(home.and_then(|team| team.team_id).unwrap_or_default())
        .send()
        .await?;
    if let Some(top) = &best.data.best {
        println!(
            "best on {:?}: {:?} at {:?}",
            home.and_then(|team| team.name.as_deref()),
            top.price,
            top.affiliate_name
        );
    }
    for price in &best.data.all {
        println!(
            "{:?} {:?} {:?}",
            price.affiliate_name, price.price, price.updated_at
        );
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
