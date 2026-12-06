//! Official Rust SDK for [TheRundown](https://therundown.io) sports data API: real-time odds
//! from 25+ sportsbooks, scores, schedules, player props and live WebSocket streams.
//!
//! # Getting started
//!
//! ```no_run
//! # async fn run() -> therundown::Result<()> {
//! // Reads the API key from the THERUNDOWN_API_KEY environment variable.
//! let client = therundown::Client::new()?;
//!
//! let sports = client.sports().list().send().await?;
//! for sport in &sports.data.sports {
//!     println!("{:?} {:?}", sport.sport_id, sport.sport_name);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Calls
//!
//! Endpoints are grouped on the client: `client.events()`, `client.markets()`, `client.odds()`
//! and so on. A method takes the required arguments and returns a request. Optional parameters
//! are methods on the request, and `send` makes the call:
//!
//! ```no_run
//! # async fn run(client: therundown::Client) -> therundown::Result<()> {
//! let events = client
//!     .events()
//!     .list(4, "2026-12-06")
//!     .market_ids([1, 2, 3])
//!     .affiliate_ids([19, 23])
//!     .main_line(true)
//!     .send()
//!     .await?;
//! println!("{} events", events.data.events.len());
//! # Ok(())
//! # }
//! ```
//!
//! # Responses
//!
//! `send` returns a [`Response`]: the decoded `data`, and `meta` with the status, the headers,
//! the request id, the usage figures and the raw body. Response fields are `Option`s, because
//! the API leaves fields out. Lists and maps are empty when the API leaves them out.
//!
//! # Errors
//!
//! Every call returns [`Result`]. An [`Error`] says what went wrong: an error status from the
//! API ([`ApiError`], with the status, the message and the request id), no response at all
//! ([`ConnectionError`]), or an answer that is not the expected JSON. Helper methods such as
//! [`Error::is_rate_limit`] and [`Error::is_not_found`] answer the common questions.
//!
//! # Retries and timeouts
//!
//! Connection errors, timeouts, 408, 429 and 5xx responses are retried with exponential
//! backoff and jitter, and `Retry-After` is honored. The defaults are 2 retries and a 30 second
//! timeout for each attempt. Change them on the [`ClientBuilder`], or for one call with the
//! `timeout` and `max_retries` methods of the request.
//!
//! # Streams
//!
//! [`Client::stream`] opens the WebSocket streams, with typed messages, heartbeat monitoring,
//! automatic reconnect and resubscribe. See the [`stream`] module.
//!
//! # API keys
//!
//! The key is sent in the `X-TheRundown-Key` header. It never appears in an error message, in
//! `Debug` output or in a URL the crate reports. Get a key at <https://therundown.io>.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[macro_use]
mod macros;

mod client;
pub mod enums;
mod error;
pub mod models;
mod pagination;
mod query;
pub mod resources;
mod response;
pub mod stream;
mod transport;
mod values;

pub use client::{Client, ClientBuilder, RawRequest};
pub use enums::*;
pub use error::{
    ApiError, ConnectionError, Error, RateLimitType, Result, StreamActionError, StreamEndedError,
    UnexpectedResponseError,
};
pub use pagination::Paginator;
pub use response::{Response, ResponseMeta};
pub use values::{IntOrString, NumberOrString};

/// The version of this crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
