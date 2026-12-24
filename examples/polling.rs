//! Loads prices once and then asks only for what changed since.

use std::time::{SystemTime, UNIX_EPOCH};

use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new()?;

    // Load today's NBA moneylines, spreads and totals once, and keep the cursor that comes with
    // them.
    let snapshot = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1, 2, 3])
        .send()
        .await?;
    let meta = snapshot.data.meta.as_ref().ok_or("this response has no meta")?;
    let cursor = meta.delta_last_id.as_ref().ok_or("this response has no cursor")?;

    // Later: what changed since the snapshot. This call takes market IDs as written, so 41, 42
    // and 43 add the live versions of the three markets.
    let mut request = client
        .markets()
        .delta(cursor)
        .sport_id(4)
        .market_ids([1, 2, 3, 41, 42, 43]);
    if let Some(token) = &meta.affiliate_visibility_token {
        request = request.affiliate_visibility_token(token);
    }
    let changes = request.send().await?;

    for change in changes.data.deltas.iter().take(10) {
        let shown = if change.closed_at.is_some() {
            "closed" // a closed line keeps its last price
        } else {
            change.price.as_deref().unwrap_or("-")
        };
        println!(
            "{} {:?} {:?} -> {}",
            change.participant_name.as_deref().unwrap_or(""),
            change.line,
            change.previous_price,
            shown
        );
    }
    println!(
        "more waiting: {}",
        changes
            .data
            .meta
            .as_ref()
            .and_then(|m| m.has_more)
            .unwrap_or(false)
    );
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
