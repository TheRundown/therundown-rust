//! The checks behind `tests/contract.rs`: one sample call for every operation must produce
//! exactly the request the API documents, and decode the documented answer without losing a
//! value.

use std::future::Future;
use std::path::Path;

use serde::Serialize;
use serde_json::Value;
use therundown::{Client, Response, Result, VERSION};

use super::server::{Reply, TestServer, KEY_HEADER};
use super::{client, json, TEST_KEY};

/// The request a sample call must produce, and the answer to it.
pub struct Case {
    pub method: &'static str,
    pub path: &'static str,
    pub query: &'static [(&'static str, &'static str)],
    pub body: Option<&'static str>,
    pub answer: Vec<u8>,
}

/// The documented answer of an operation.
pub fn fixture(id: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/data/fixtures/{id}.json"));
    std::fs::read(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

/// Turns the data back into plain JSON, so every operation has one type.
pub fn erase<T: Serialize>(response: Response<T>) -> Response<Value> {
    response.map(|data| serde_json::to_value(data).expect("a model encodes as JSON"))
}

pub async fn check<F, Fut>(case: Case, call: F)
where
    F: FnOnce(Client) -> Fut,
    Fut: Future<Output = Result<Response<Value>>>,
{
    let server = TestServer::always(Reply::json(200, case.answer.clone())).await;
    let response = call(client(&server.url)).await.expect("the call works");

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let got = &seen[0];
    assert_eq!((got.method.as_str(), got.path.as_str()), (case.method, case.path));
    let query = got.query();
    let query: Vec<_> = query.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
    assert_eq!(query, case.query);
    let json: fn(&[u8]) -> Value = |bytes| serde_json::from_slice(bytes).expect("a JSON body");
    let sent = (!got.body.is_empty()).then(|| json(&got.body));
    assert_eq!(sent, case.body.map(|body| json(body.as_bytes())));
    for (name, value) in [
        (KEY_HEADER, Some(TEST_KEY)),
        ("accept", Some("application/json")),
        ("content-type", case.body.map(|_| "application/json")),
        ("user-agent", Some(format!("therundown-rust/{VERSION}").as_str())),
    ] {
        assert_eq!(got.header(name), value, "{name}");
    }

    assert_eq!((response.meta.status(), response.meta.retries()), (200, 0));
    assert_eq!(response.meta.body(), case.answer);
    let lost = json::lost(&json(&case.answer), &response.data);
    assert!(lost.is_empty(), "lost in decoding:\n{}", lost.join("\n"));
}
