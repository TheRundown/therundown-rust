//! Changes the retry and timeout settings, for the client and for one call.

use std::time::Duration;

use therundown::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder()
        .max_retries(4)
        .timeout(Duration::from_secs(10))
        .retry_initial_delay(Duration::from_millis(250))
        .retry_max_delay(Duration::from_secs(4))
        .build()?;

    // For one call:
    let response = client
        .sports()
        .dates(4)
        .max_retries(0)
        .timeout(Duration::from_secs(5))
        .send()
        .await?;
    println!("{}", response.meta.retries()); // how many retries this response took

    // tokio::time::timeout bounds the whole call, retries and waits included.
    let sports = tokio::time::timeout(Duration::from_secs(20), client.sports().list().send()).await??;
    println!("{} sports", sports.data.sports.len());
    Ok(())
}
