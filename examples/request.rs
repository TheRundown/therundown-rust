//! Calls an API path directly, with the same authentication, retries and errors as the typed
//! methods.

use serde::Deserialize;
use therundown::Client;

#[derive(Deserialize)]
struct SportsOut {
    sports: Vec<SportRow>,
}

#[derive(Deserialize)]
struct SportRow {
    #[allow(dead_code)]
    sport_id: i64,
    #[allow(dead_code)]
    sport_name: String,
}

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    let response = client
        .request("GET", "/api/v2/sports")
        .send::<SportsOut>()
        .await?;
    println!(
        "{} sports, {} bytes",
        response.data.sports.len(),
        response.meta.body().len()
    );
    Ok(())
}
