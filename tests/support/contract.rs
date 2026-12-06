//! The checks behind `tests/contract.rs`: one sample call for every operation must produce
//! exactly the request the API documents, and decode the documented answer without losing a
//! value.

use std::future::Future;
use std::path::Path;

use serde::Serialize;
use serde_json::Value;
use therundown::{Client, Response};

use super::server::{Reply, TestServer};
use super::{json, TEST_KEY};

/// One sample call and the request it must produce.
pub struct Case {
    pub id: &'static str,
    pub name: &'static str,
    pub method: &'static str,
    pub path: &'static str,
    pub query: &'static [(&'static str, &'static str)],
    pub keyless: bool,
    pub has_fixture: bool,
    /// The body the server sends when the operation has no example: `{}` or `[]`.
    pub empty: &'static str,
    pub body: Option<&'static str>,
}

/// A response whose data went back to plain JSON, so every operation has one type.
pub type Erased = Response<Value>;

pub fn erase<T: Serialize>(response: Response<T>) -> Erased {
    response.map(|data| serde_json::to_value(data).expect("a model encodes as JSON"))
}

pub fn fixture(id: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/fixtures")
        .join(format!("{id}.json"));
    std::fs::read(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

pub async fn check<F, Fut>(case: Case, call: F)
where
    F: Fn(Client) -> Fut,
    Fut: Future<Output = therundown::Result<Erased>>,
{
    let payload = if case.has_fixture {
        fixture(case.id)
    } else {
        case.empty.as_bytes().to_vec()
    };
    let server = TestServer::always(Reply::json(200, payload.clone()).header("X-Tier", "ultra")).await;
    let client = super::client(&server.url);

    let response = call(client)
        .await
        .unwrap_or_else(|err| panic!("{}: {err}", case.name));

    let seen = server.seen();
    assert_eq!(
        seen.len(),
        1,
        "{}: the server saw {} requests, want 1",
        case.name,
        seen.len()
    );
    let got = &seen[0];
    assert_eq!(
        (got.method.as_str(), got.path.as_str()),
        (case.method, case.path),
        "{}: request line",
        case.name
    );
    let query: Vec<(&str, &str)> = Vec::from_iter(case.query.iter().copied());
    let got_query = got.query();
    let got_query: Vec<(&str, &str)> = got_query.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
    assert_eq!(got_query, query, "{}: query", case.name);
    assert_eq!(
        got.header("x-therundown-key"),
        Some(TEST_KEY),
        "{}: key header",
        case.name
    );
    assert_eq!(
        got.header("accept"),
        Some("application/json"),
        "{}: accept header",
        case.name
    );
    assert!(
        got.header("user-agent")
            .is_some_and(|ua| ua.starts_with("therundown-rust/")),
        "{}: user agent",
        case.name
    );
    match case.body {
        Some(want) => {
            let sent: Value = serde_json::from_slice(&got.body)
                .unwrap_or_else(|err| panic!("{}: the body is not JSON: {err}", case.name));
            let want: Value = serde_json::from_str(want).unwrap();
            assert_eq!(sent, want, "{}: request body", case.name);
            assert_eq!(
                got.header("content-type"),
                Some("application/json"),
                "{}: content type",
                case.name
            );
        }
        None => assert!(got.body.is_empty(), "{}: unexpected request body", case.name),
    }

    assert_eq!(response.meta.status(), 200, "{}: status", case.name);
    assert_eq!(response.meta.tier(), Some("ultra"), "{}: tier header", case.name);
    assert_eq!(
        response.meta.body(),
        payload.as_slice(),
        "{}: raw body",
        case.name
    );
    assert_eq!(response.meta.retries(), 0, "{}: retries", case.name);
    if case.has_fixture {
        let want: Value = serde_json::from_slice(&payload).unwrap();
        let problems = json::lost(&want, &response.data);
        assert!(
            problems.is_empty(),
            "{}: values lost in decoding:\n{}",
            case.name,
            problems.join("\n")
        );
    }
    if let Ok(dir) = std::env::var("THERUNDOWN_CORPUS_DIR") {
        check_corpus(&dir, &case, &call).await;
    }
    let _ = case.keyless;
}

async fn check_corpus<F, Fut>(dir: &str, case: &Case, call: &F)
where
    F: Fn(Client) -> Fut,
    Fut: Future<Output = therundown::Result<Erased>>,
{
    let exact = format!("{}.json", case.id);
    let prefix = format!("{}-", case.id);
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("corpus dir {dir}: {e}"))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == exact || (n.starts_with(&prefix) && n.ends_with(".json")))
        })
        .collect();
    files.sort();
    for path in files {
        let name = path.file_name().unwrap().to_string_lossy();
        let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
        let server = TestServer::always(Reply::json(200, bytes.clone())).await;
        let client = super::client(&server.url);
        let response = call(client)
            .await
            .unwrap_or_else(|err| panic!("corpus {name}: {err}"));
        let want: Value = serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
        let problems = json::lost(&want, &response.data);
        assert!(
            problems.is_empty(),
            "corpus {name} ({}): values lost in decoding:\n{}",
            case.name,
            problems.join("\n")
        );
    }
}
