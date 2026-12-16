//! Helpers shared by the integration tests: a local HTTP server, a local WebSocket server, the
//! contract checks and a JSON comparison. No test touches the network.

#![allow(dead_code)]

pub mod contract;
pub mod json;
pub mod server;
pub mod ws;

use std::future::Future;
use std::panic::Location;
use std::time::Duration;

use therundown::{Client, ClientBuilder, Error, Result};
use tokio::time::{advance, pause, resume, sleep, timeout};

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

/// What a future gives. It fails the test when that takes far longer than it should.
#[track_caller]
pub fn within<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let caller = Location::caller();
    async move {
        match timeout(Duration::from_secs(10), future).await {
            Ok(value) => value,
            Err(_) => panic!("nothing happened in time at {caller}"),
        }
    }
}

/// Waits until something is so.
#[track_caller]
pub fn until(is_so: impl Fn() -> bool) -> impl Future<Output = ()> {
    within(async move {
        while !is_so() {
            sleep(Duration::from_millis(2)).await;
        }
    })
}

/// Lets this much time pass at once for every timer that is running.
pub async fn pass(time: Duration) {
    pause();
    advance(time).await;
    resume();
}
