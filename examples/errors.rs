//! Shows how to tell the errors of a call apart.

use therundown::{Client, Error};

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?;

    match client.events().get("not-a-real-event-id").send().await {
        Ok(_) => println!("no error"),
        Err(err) if err.is_authentication() => println!("Check the API key"),
        Err(Error::Api(api)) if api.status == 429 => {
            println!(
                "Limit reached ({:?}); retry after {:?}",
                api.limit_type, api.retry_after
            );
        }
        Err(Error::Api(api)) => {
            // An unknown event id answers 400 with a message that says so.
            println!("{} {} {:?}", api.status, api.message, api.request_id);
        }
        Err(Error::Connection(conn)) => {
            println!("No response arrived; timed out: {}", conn.timeout);
        }
        Err(err) => println!("{err}"),
    }
    Ok(())
}
