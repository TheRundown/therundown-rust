//! The paginators, against a local server that answers by cursor.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use futures_util::StreamExt;
use support::server::{Reply, TestServer};
use support::{client, pass, until};
use therundown::models::FuturesEvent;
use therundown::Paginator;

type Page = (&'static str, Reply);

/// A server that answers each cursor with its page. The cursor "" is a request without one. A
/// cursor that has no page gets a 404.
async fn paged(param: &'static str, pages: impl IntoIterator<Item = Page>) -> TestServer {
    let pages = HashMap::<_, _>::from_iter(pages);
    TestServer::start(move |seen, _| {
        let cursor = seen.query_values(param).concat();
        pages.get(cursor.as_str()).cloned().unwrap_or(Reply::status(404))
    })
    .await
}

/// A page of futures: the ids of its events, and the cursor of the next page.
fn page(ids: &[&str], next: &str) -> Reply {
    let events: Vec<_> = ids.iter().map(|id| format!(r#"{{"event_id":"{id}"}}"#)).collect();
    let events = events.join(",");
    Reply::json(
        200,
        format!(r#"{{"meta":{{"next_cursor":"{next}"}},"events":[{events}]}}"#),
    )
}

/// The query of every request so far.
fn queries(server: &TestServer) -> Vec<String> {
    server.seen().into_iter().map(|seen| seen.raw_query).collect()
}

/// Reads futures to the end: the id of each event, and `error` for an error.
async fn ids(mut futures: Paginator<FuturesEvent>) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(item) = futures.next().await {
        out.push(item.map_or("error".to_string(), |event| event.event_id.unwrap()));
    }
    assert!(futures.next().await.is_none(), "the end is not the end");
    out
}

#[tokio::test]
async fn futures_follow_the_cursor_with_the_same_settings_on_every_page() {
    let server = paged(
        "cursor",
        [
            ("a", page(&["e1", "e2"], "b")),
            ("b", page(&["e3"], "c")),
            ("c", page(&["e4"], "")),
        ],
    )
    .await;
    let request = client(&server.url)
        .futures()
        .list(4)
        .market_ids([7])
        .cursor("a")
        .query("x", "1")
        .header("x-page", "yes");
    assert_eq!(ids(request.clone().items()).await, ["e1", "e2", "e3", "e4"]);
    // The request is unchanged, so a copy starts at the same place, here as a `Stream`.
    let again: Vec<_> = request.items().take(2).collect().await;
    assert_eq!(again.len(), 2);

    let query = |cursor| format!("cursor={cursor}&market_ids=7&x=1");
    assert_eq!(queries(&server), ["a", "b", "c", "a"].map(query));
    for seen in server.seen() {
        assert_eq!(seen.path, "/api/v2/sports/4/futures");
        assert_eq!(seen.header("x-page"), Some("yes"));
    }
}

#[tokio::test]
async fn a_walk_ends_at_a_page_without_a_next_cursor() {
    let json = |body: &str| Reply::json(200, body);
    for (last, walked) in [
        (page(&[], ""), vec!["e1"]),
        (json(r#"{"events":[{"event_id":"e2"}]}"#), vec!["e1", "e2"]),
        (
            json(r#"{"meta":{"next_cursor":null},"events":[{"event_id":"e2"}]}"#),
            vec!["e1", "e2"],
        ),
    ] {
        let server = paged("cursor", [("", page(&["e1"], "a")), ("a", last)]).await;
        let futures = client(&server.url).futures().list(4).items();
        assert_eq!(ids(futures).await, walked);
        assert_eq!(server.count(), 2);
    }
}

#[tokio::test]
async fn a_walk_reads_past_an_empty_page_that_has_a_next_cursor() {
    // The API can leave `events` out of a page or send it empty.
    for empty in [
        page(&[], "b"),
        Reply::json(200, r#"{"meta":{"next_cursor":"b"}}"#),
    ] {
        let pages = [("", page(&["e1"], "a")), ("a", empty), ("b", page(&["e2"], ""))];
        let server = paged("cursor", pages).await;
        let futures = client(&server.url).futures().list(4).items();
        assert_eq!(ids(futures).await, ["e1", "e2"]);
        assert_eq!(queries(&server), ["", "cursor=a", "cursor=b"]);
    }
}

#[tokio::test]
async fn a_walk_of_empty_pages_ends_at_a_cursor_it_has_used() {
    // The one just used, an older one, and the one it started from.
    for (start, cursors) in [
        ("", vec!["", "a", "b", "b"]),
        ("", vec!["", "a", "b", "a"]),
        ("a", vec!["a", "b", "a"]),
        ("a", vec!["a", "a"]),
    ] {
        let pages = cursors.windows(2).map(|pair| (pair[0], page(&[], pair[1])));
        let server = paged("cursor", pages).await;
        let futures = client(&server.url).futures().list(4).cursor(start).items();
        assert!(ids(futures).await.is_empty());
        assert_eq!(server.count(), cursors.len() - 1);
    }
}

#[tokio::test]
async fn a_walk_ends_at_a_cursor_it_has_used() {
    // The one just used, an older one, and the one it started from.
    for (start, cursors) in [
        ("", vec!["", "a", "a"]),
        ("", vec!["", "a", "b", "a"]),
        ("a", vec!["a", "b", "a"]),
    ] {
        let pages = cursors.windows(2).map(|pair| (pair[0], page(&["e"], pair[1])));
        let server = paged("cursor", pages).await;
        let futures = client(&server.url).futures().list(4).cursor(start).items();
        assert_eq!(ids(futures).await.len(), cursors.len() - 1);
        assert_eq!(server.count(), cursors.len() - 1);
    }
}

#[tokio::test]
async fn an_error_comes_once_and_ends_the_walk() {
    for (first, walked) in [
        (Reply::status(404), vec!["error"]),
        (page(&["e1"], "gone"), vec!["e1", "error"]),
    ] {
        let server = paged("cursor", [("", first)]).await;
        assert_eq!(ids(client(&server.url).futures().list(4).items()).await, walked);
        assert_eq!(server.count(), walked.len());
    }
}

#[tokio::test]
async fn a_page_is_asked_for_when_it_is_needed_and_only_once() {
    let slow = page(&["e3"], "").after(Duration::from_secs(20));
    let server = paged("cursor", [("", page(&["e1", "e2"], "a")), ("a", slow)]).await;
    let mut futures = client(&server.url).futures().list(4).items();
    assert_eq!(server.count(), 0);
    futures.next().await.unwrap().unwrap();
    futures.next().await.unwrap().unwrap();
    assert_eq!(server.count(), 1);
    // A caller that stops waiting loses nothing: the next call waits for the same page.
    tokio::select! {
        _ = futures.next() => panic!("the page is not there yet"),
        () = until(|| server.count() == 2) => pass(Duration::from_secs(20)).await,
    }
    let third = futures.next().await.unwrap().unwrap();
    assert_eq!(third.event_id.as_deref(), Some("e3"));
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn an_events_price_history_is_read_page_by_page() {
    let first = r#"{"meta":{"next_cursor":"c2"},"history":[{"id":3},{"id":2}]}"#;
    let last = r#"{"meta":{"has_more":false},"history":[{"id":1}]}"#;
    let pages = [("", Reply::json(200, first)), ("c2", Reply::json(200, last))];
    let server = paged("cursor", pages).await;
    let request = client(&server.url).markets().history("e1").limit(2);
    let ids: Vec<_> = request
        .items()
        .map(|item| item.unwrap().id.unwrap())
        .collect()
        .await;
    assert_eq!(ids, [3, 2, 1]);
    assert_eq!(queries(&server), ["limit=2", "limit=2&cursor=c2"]);
}

#[tokio::test]
async fn an_events_price_history_goes_on_past_an_empty_page() {
    // The API pages the history first and then drops the rows the plan may not see.
    for empty in [
        r#"{"meta":{"has_more":true,"next_cursor":"c3"},"history":[]}"#,
        r#"{"meta":{"has_more":true,"next_cursor":"c3"}}"#,
    ] {
        let first = r#"{"meta":{"has_more":true,"next_cursor":"c2"},"history":[{"id":2}]}"#;
        let last = r#"{"meta":{"has_more":false},"history":[{"id":1}]}"#;
        let pages = [
            ("", Reply::json(200, first)),
            ("c2", Reply::json(200, empty)),
            ("c3", Reply::json(200, last)),
        ];
        let server = paged("cursor", pages).await;
        let request = client(&server.url).markets().history("e1").limit(2);
        let ids: Vec<_> = request
            .items()
            .map(|item| item.unwrap().id.unwrap())
            .collect()
            .await;
        assert_eq!(ids, [2, 1]);
        assert_eq!(
            queries(&server),
            ["limit=2", "limit=2&cursor=c2", "limit=2&cursor=c3"]
        );
    }
}

#[tokio::test]
async fn promotions_follow_the_cursor_beside_their_list() {
    let first = r#"{"promotions":[{"promo_id":"a"},{"promo_id":"b"}],"next_cursor":"p2"}"#;
    let last = r#"{"promotions":[{"promo_id":"c"}],"next_cursor":null}"#;
    let pages = [("p1", Reply::json(200, first)), ("p2", Reply::json(200, last))];
    let server = paged("cursor", pages).await;
    let request = client(&server.url).promotions().list().limit(2).cursor("p1");
    let ids: Vec<_> = request
        .items()
        .map(|item| item.unwrap().promo_id.unwrap())
        .collect()
        .await;
    assert_eq!(ids, ["a", "b", "c"]);
    assert_eq!(
        queries(&server),
        ["p1", "p2"].map(|cursor| format!("limit=2&cursor={cursor}"))
    );
}

#[tokio::test]
async fn the_v1_schedule_follows_the_id_of_its_last_event() {
    let first = r#"{"schedules":[{"event_uuid":"u1"},{"event_uuid":"u2"}]}"#;
    let last = r#"{"schedules":[{"event_uuid":"u3"},{"event_id":"no uuid"}]}"#;
    let pages = [("u0", Reply::json(200, first)), ("u2", Reply::json(200, last))];
    let server = paged("last_event_uuid", pages).await;
    let request = client(&server.url)
        .v1()
        .sports()
        .schedule(4)
        .limit(2)
        .last_event_uuid("u0");
    let items: Vec<_> = request.items().collect().await;
    assert_eq!(items.len(), 4);
    assert!(items.iter().all(|item| item.is_ok()), "{items:?}");
    assert_eq!(
        queries(&server),
        ["u0", "u2"].map(|id| format!("limit=2&last_event_uuid={id}"))
    );
}
