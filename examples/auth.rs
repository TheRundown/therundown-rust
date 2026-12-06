//! Shows the ways to give the client an API key.

use therundown::Client;

#[tokio::main]
async fn main() -> therundown::Result<()> {
    // Pass the key yourself, for example from your own secret store.
    let key = std::env::var("MY_RUNDOWN_KEY")
        .or_else(|_| std::env::var("THERUNDOWN_API_KEY"))
        .unwrap_or_else(|_| "your-api-key".to_string());
    let client = Client::with_api_key(key)?;
    println!("{}", client.has_api_key()); // true; the key itself is never exposed

    // Send the key as the key query parameter, not as a header.
    let client = Client::builder().query_auth(true).build()?;
    let sports = client.sports().list().send().await?;
    println!("{} sports", sports.data.sports.len());
    Ok(())
}
