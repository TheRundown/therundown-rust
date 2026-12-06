//! Walks every page of a cursor-paged endpoint item by item.

use therundown::Client;

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    // Every NFL futures competition, fetched 25 at a time.
    let mut competitions = client.futures().list(2).limit(25).items();
    while let Some(competition) = competitions.next().await {
        let competition = competition?;
        println!(
            "{} {} {} markets",
            competition.event_id.as_deref().unwrap_or(""),
            competition.event_date.as_deref().unwrap_or(""),
            competition.markets.len()
        );
    }
    Ok(())
}
