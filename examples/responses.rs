//! Shows what comes back from a call: the typed data and the details of the HTTP response.

use std::time::{SystemTime, UNIX_EPOCH};

use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    let response = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1])
        .main_line(true)
        .send()
        .await?;

    println!("{} events", response.data.events.len());
    println!("{}", response.meta.status()); // 200
    println!("{:?}", response.meta.request_id()); // an id to quote to support
    println!("{:?}", response.meta.tier()); // your plan
    if let Some(used) = response.meta.data_points() {
        println!("{used}"); // data points this call used
    }
    println!(
        "{:?} of {:?} left this {:?}",
        response.meta.data_points_remaining(),
        response.meta.data_points_limit(),
        response.meta.data_points_period()
    );
    if let Some(per_second) = response.meta.rate_limit() {
        println!("{per_second}"); // requests per second for your key
    }
    println!("{:?}", response.meta.header("content-type")); // every header is available
    println!("{} bytes of JSON", response.meta.body().len()); // the response body as it arrived

    // Response fields are Options because the API leaves out fields that have no value.
    for event in &response.data.events {
        let id = event.event_id.as_deref().unwrap_or("");
        if let Some(score) = &event.score {
            println!(
                "{id} {:?} {:?} {:?}",
                score.event_status, score.score_away, score.score_home
            );
            if score.score_home.is_none() {
                println!("  no home score yet");
            }
        }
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
