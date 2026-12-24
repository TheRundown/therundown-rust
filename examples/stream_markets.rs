//! Prints the first ten price changes from the markets stream.

use therundown::stream::StreamMessage;
use therundown::Client;

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    let stream = client
        .stream()
        .markets()
        .sport_ids([2, 4])
        .market_ids([1, 2, 3])
        .main_line(true)
        .connect()
        .await?;

    let mut count = 0;
    while let Some(message) = stream.next().await {
        if let StreamMessage::MarketPrice(price) = message? {
            let update = &price.data;
            let shown = if update.closed_at.is_some() {
                "closed" // a closed line keeps its last price
            } else {
                update.price.as_deref().unwrap_or("-")
            };
            println!(
                "{:?} {:?} {:?} {:?} {}",
                update.event_id, update.market_id, update.affiliate_id, update.line, shown
            );
            count += 1;
            if count == 10 {
                break;
            }
        }
    }
    stream.close().await;
    Ok(())
}
