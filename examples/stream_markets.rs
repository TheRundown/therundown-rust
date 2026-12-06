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
            println!(
                "{:?} {:?} {:?} {:?} {:?}",
                update.event_id, update.market_id, update.affiliate_id, update.line, update.price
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
