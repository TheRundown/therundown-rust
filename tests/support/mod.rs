//! Helpers shared by the integration tests: a local HTTP server, a local WebSocket server, the
//! contract checks and a JSON comparison. No test touches the network.

#![allow(dead_code)]

pub mod contract;
pub mod json;
pub mod server;
pub mod ws;

use therundown::{Client, ClientBuilder, Error, Result};

/// The API key the tests use. It is not a real key.
pub const TEST_KEY: &str = "test-key-123";

/// A builder for a client that talks to a local test server with the test key and no retries.
pub fn builder(base_url: &str) -> ClientBuilder {
    Client::builder()
        .api_key(TEST_KEY)
        .base_url(base_url)
        .max_retries(0)
}

pub fn client(base_url: &str) -> Client {
    builder(base_url).build().expect("a valid test client")
}

/// The text of an invalid argument error. Any other result fails the test.
#[track_caller]
pub fn invalid<T>(result: Result<T>) -> String {
    match result {
        Err(Error::InvalidArgument(text)) => text,
        Err(err) => panic!("want an invalid argument, got {err:?}"),
        Ok(_) => panic!("want an invalid argument, but the call worked"),
    }
}
