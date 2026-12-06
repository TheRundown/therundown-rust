//! Helpers shared by the integration tests: a local HTTP server, a local WebSocket server, the
//! contract checks and a JSON comparison. No test touches the network.

#![allow(dead_code)]

pub mod contract;
pub mod json;
pub mod server;
pub mod ws;

/// The API key the tests use. It is not a real key.
pub const TEST_KEY: &str = "test-key-123";

/// A client that talks to a local test server with the test key and no retries.
pub fn client(base_url: &str) -> therundown::Client {
    therundown::Client::builder()
        .api_key(TEST_KEY)
        .base_url(base_url)
        .max_retries(0)
        .build()
        .expect("a valid test client")
}
