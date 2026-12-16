//! The checks behind `tests/contract.rs`: one sample call for every operation must send exactly
//! the request the API documents, and decode the documented answer without losing a value.

use std::future::Future;
use std::path::Path;

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use therundown::{Client, Response, Result, VERSION};

use super::server::{Reply, TestServer, KEY_HEADER};
use super::{client, json, TEST_KEY};

/// A request body, from its JSON.
pub fn body<T: DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).expect("a request body")
}

/// Makes the call against a server that gives the documented answer of the operation `id`.
/// `request` is what the call must send: `GET /path?name=value`, then a space and the JSON body
/// if it has one. The values in the query are decoded.
pub async fn check<T, Fut>(id: &str, request: &str, call: impl FnOnce(Client) -> Fut)
where
    T: Serialize,
    Fut: Future<Output = Result<Response<T>>>,
{
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/data/fixtures/{id}.json"));
    let answer = std::fs::read(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    let server = TestServer::always(Reply::json(200, answer.clone())).await;
    let response = call(client(&server.url)).await.expect("the call works");

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let got = &seen[0];
    let json: fn(&[u8]) -> Value = |bytes| serde_json::from_slice(bytes).expect("a JSON body");
    let query: Vec<_> = got
        .query()
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    let mut sent = format!("{} {}", got.method, got.path);
    if !query.is_empty() {
        sent += &format!("?{}", query.join("&"));
    }
    if !got.body.is_empty() {
        sent += &format!(" {}", json(&got.body));
    }
    assert_eq!(sent, request);
    for (name, value) in [
        (KEY_HEADER, Some(TEST_KEY)),
        ("accept", Some("application/json")),
        (
            "content-type",
            (!got.body.is_empty()).then_some("application/json"),
        ),
        ("user-agent", Some(format!("therundown-rust/{VERSION}").as_str())),
    ] {
        assert_eq!(got.header(name), value, "{name}");
    }

    assert_eq!((response.meta.status(), response.meta.retries()), (200, 0));
    assert_eq!(response.meta.body(), answer);
    let data = serde_json::to_value(&response.data).expect("a model encodes as JSON");
    let lost = json::lost(&json(&answer), &data);
    assert!(lost.is_empty(), "lost in decoding:\n{}", lost.join("\n"));
}
