//! The paginators of the paged endpoints, against a local server that answers by cursor.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use futures_util::StreamExt;
use support::client;
use support::server::{dead_url, Reply, Seen, TestServer};
use therundown::{Error, Paginator};

/// A server that answers by the value of one query parameter (the cursor). The key "" is the
/// page for a request without it. An unknown cursor gets a 500 so a test notices.
async fn paged(param: &'static str, pages: Vec<(&str, Reply)>) -> TestServer {
    let pages: HashMap<String, Reply> = pages
        .into_iter()
        .map(|(cursor, reply)| (cursor.to_string(), reply))
        .collect();
    TestServer::start(move |seen, _| {
        let cursor = cursor_of(seen, param).unwrap_or_default();
        match pages.get(&cursor) {
            Some(reply) => reply.clone(),
            None => Reply::json(500, format!(r#"{{"message":"no page for cursor {cursor:?}"}}"#)),
        }
    })
    .await
}

fn cursor_of(seen: &Seen, param: &str) -> Option<String> {
    seen.query()
        .into_iter()
        .find(|(name, _)| name == param)
        .map(|(_, value)| value)
}

/// The cursor each request carried, in order. A request without one shows as "<none>".
fn cursors(server: &TestServer, param: &str) -> Vec<String> {
    server
        .seen()
        .iter()
        .map(|seen| cursor_of(seen, param).unwrap_or_else(|| "<none>".to_string()))
        .collect()
}

/// Every value a request carried for one parameter.
fn values(seen: &Seen, name: &str) -> Vec<String> {
    seen.query()
        .into_iter()
        .filter(|(n, _)| n == name)
        .map(|(_, v)| v)
        .collect()
}

fn futures_page(next: &str, ids: &[&str]) -> Reply {
    let events: Vec<String> = ids.iter().map(|id| format!(r#"{{"event_id":"{id}"}}"#)).collect();
    let meta = if next.is_empty() {
        "{}".to_string()
    } else {
        format!(r#"{{"next_cursor":"{next}"}}"#)
    };
    Reply::json(
        200,
        format!(r#"{{"meta":{meta},"events":[{}]}}"#, events.join(",")),
    )
}

fn promotions_page(next: &str, ids: &[&str]) -> Reply {
    let items: Vec<String> = ids.iter().map(|id| format!(r#"{{"promo_id":"{id}"}}"#)).collect();
    let tail = if next.is_empty() {
        String::new()
    } else {
        format!(r#","next_cursor":"{next}""#)
    };
    Reply::json(200, format!(r#"{{"promotions":[{}]{tail}}}"#, items.join(",")))
}

fn schedule_page(uuids: &[&str]) -> Reply {
    let items: Vec<String> = uuids
        .iter()
        .map(|id| format!(r#"{{"event_uuid":"{id}"}}"#))
        .collect();
    Reply::json(200, format!(r#"{{"schedules":[{}]}}"#, items.join(",")))
}

/// What a walk produced: the items, the errors and how many results came out in all.
struct Collected<T> {
    items: Vec<T>,
    errs: Vec<Error>,
    results: usize,
}

/// Reads a paginator to its end with `next`. After the end it checks that `next` keeps
/// answering `None`.
async fn collect<T>(mut paginator: Paginator<T>) -> Collected<T> {
    let mut out = Collected {
        items: Vec::new(),
        errs: Vec::new(),
        results: 0,
    };
    while let Some(item) = paginator.next().await {
        out.results += 1;
        match item {
            Ok(item) => out.items.push(item),
            Err(err) => out.errs.push(err),
        }
    }
    assert!(
        paginator.next().await.is_none(),
        "a finished paginator must stay finished"
    );
    out
}

fn future_ids(items: &[therundown::models::FuturesEvent]) -> Vec<String> {
    items
        .iter()
        .map(|e| e.event_id.clone().expect("an event id"))
        .collect()
}

fn promo_ids(items: &[therundown::models::Promotion]) -> Vec<String> {
    items
        .iter()
        .map(|p| p.promo_id.clone().expect("a promo id"))
        .collect()
}

fn schedule_uuids(items: &[therundown::models::ScheduledEvent]) -> Vec<String> {
    items
        .iter()
        .map(|e| e.event_uuid.clone().expect("an event uuid"))
        .collect()
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

// ---------------------------------------------------------------------------------------
// Futures
// ---------------------------------------------------------------------------------------

// Go: TestFuturesListAll (follows meta.next_cursor from page to page)
#[tokio::test]
async fn futures_follows_the_meta_next_cursor_from_page_to_page() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2"])),
            ("c2", futures_page("c3", &["e3"])),
            ("c3", futures_page("", &["e4", "e5"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert!(got.errs.is_empty(), "{:?}", got.errs);
    assert_eq!(future_ids(&got.items), strings(&["e1", "e2", "e3", "e4", "e5"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "c2", "c3"]));
    for seen in server.seen() {
        assert_eq!(
            (seen.method.as_str(), seen.path.as_str()),
            ("GET", "/api/v2/sports/4/futures")
        );
    }
    // A request without filters sends no query at all on the first page.
    assert_eq!(server.seen()[0].raw_query, "");
}

// Go: TestFuturesListAll (the same walk read as a futures_util Stream)
#[tokio::test]
async fn futures_can_be_read_as_a_stream() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2"])),
            ("c2", futures_page("c3", &["e3"])),
            ("c3", futures_page("", &["e4", "e5"])),
        ],
    )
    .await;
    let results: Vec<_> = client(&server.url).futures().list(4).items().collect().await;
    let ids: Vec<String> = results
        .into_iter()
        .map(|item| item.expect("no error").event_id.expect("an event id"))
        .collect();
    assert_eq!(ids, strings(&["e1", "e2", "e3", "e4", "e5"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "c2", "c3"]));

    // The stream also stops at the first error, and then ends.
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", Reply::json(500, r#"{"message":"boom"}"#)),
        ],
    )
    .await;
    let mut stream = client(&server.url).futures().list(4).items();
    assert!(StreamExt::next(&mut stream).await.expect("an item").is_ok());
    assert!(StreamExt::next(&mut stream).await.expect("an error").is_err());
    assert!(StreamExt::next(&mut stream).await.is_none());
    assert_eq!(server.count(), 2);
}

// Go: TestFuturesListAll (a start cursor in the params goes with the first request)
#[tokio::test]
async fn futures_a_start_cursor_goes_with_the_first_request() {
    let server = paged(
        "cursor",
        vec![
            ("begin", futures_page("next", &["e1"])),
            ("next", futures_page("", &["e2"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).cursor("begin").items()).await;
    assert!(got.errs.is_empty());
    assert_eq!(future_ids(&got.items), strings(&["e1", "e2"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["begin", "next"]));
}

// Go: TestFuturesListAll (the caller's params are not modified, and are repeated on every page)
#[tokio::test]
async fn futures_repeats_the_callers_filters_on_every_page_and_leaves_the_request_alone() {
    let server = paged(
        "cursor",
        vec![
            ("begin", futures_page("next", &["e1"])),
            ("next", futures_page("", &["e2"])),
        ],
    )
    .await;
    let request = client(&server.url)
        .futures()
        .list(4)
        .cursor("begin")
        .limit(1)
        .market_ids([7]);

    // Walking a clone leaves the original request as it was: sending it still starts at "begin".
    let got = collect(request.clone().items()).await;
    assert_eq!(future_ids(&got.items), strings(&["e1", "e2"]));
    assert_eq!(server.count(), 2);
    for seen in server.seen() {
        assert_eq!(values(&seen, "limit"), strings(&["1"]), "limit on a page");
        assert_eq!(
            values(&seen, "market_ids"),
            strings(&["7"]),
            "market_ids on a page"
        );
    }
    request.send().await.expect("the original request still works");
    assert_eq!(cursors(&server, "cursor"), strings(&["begin", "next", "begin"]));
}

// Go: TestFuturesListAll (it is lazy: no request until the loop starts)
#[tokio::test]
async fn futures_is_lazy_and_makes_no_request_until_asked_for_an_item() {
    let server = paged("cursor", vec![("", futures_page("", &["e1"]))]).await;
    let mut paginator = client(&server.url).futures().list(4).items();
    tokio::task::yield_now().await;
    assert_eq!(server.count(), 0, "requests before the first item was asked for");
    assert!(paginator.next().await.expect("an item").is_ok());
    assert_eq!(server.count(), 1);
}

// Go: TestFuturesListAll (it can be run twice: a Rust Paginator is read once, so a clone of the
// request gives a second walk)
#[tokio::test]
async fn futures_the_same_request_can_be_walked_twice() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", futures_page("", &["e2"])),
        ],
    )
    .await;
    let request = client(&server.url).futures().list(4);
    let first = collect(request.clone().items()).await;
    let second = collect(request.items()).await;
    assert_eq!((first.items.len(), second.items.len()), (2, 2));
    assert_eq!(server.count(), 4);
}

// Go: TestFuturesListAll (per-call options reach every page)
#[tokio::test]
async fn futures_per_call_options_reach_every_page() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", futures_page("", &["e2"])),
        ],
    )
    .await;
    let request = client(&server.url)
        .futures()
        .list(4)
        .query("extra", "1")
        .header("x-page", "yes")
        .max_retries(0);
    let got = collect(request.items()).await;
    assert_eq!(got.items.len(), 2);
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for (i, page) in seen.iter().enumerate() {
        assert_eq!(values(page, "extra"), strings(&["1"]), "page {}: extra", i + 1);
        assert_eq!(page.header("x-page"), Some("yes"), "page {}: header", i + 1);
    }
}

// Go: TestFuturesListAll (per-call options reach every page: the retry setting of the request
// wins over the client's on a later page)
#[tokio::test]
async fn futures_a_per_call_max_retries_applies_to_every_page() {
    let build = |url: &str| {
        therundown::Client::builder()
            .api_key(support::TEST_KEY)
            .base_url(url)
            .max_retries(3)
            .retry_initial_delay(Duration::from_millis(5))
            .retry_max_delay(Duration::from_millis(10))
            .build()
            .expect("a valid client")
    };
    let pages = || {
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", Reply::json(503, r#"{"message":"later"}"#)),
        ]
    };

    // Control: with the client's setting the failing second page is tried 1 + 3 times.
    let server = paged("cursor", pages()).await;
    let got = collect(build(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), got.errs.len()), (1, 1));
    assert_eq!(server.count(), 1 + 4);

    // With max_retries(0) on the request, the second page is asked for once.
    let server = paged("cursor", pages()).await;
    let got = collect(build(&server.url).futures().list(4).max_retries(0).items()).await;
    assert_eq!((got.items.len(), got.errs.len()), (1, 1));
    assert_eq!(server.count(), 2);
}

// ---------------------------------------------------------------------------------------
// Stop conditions
// ---------------------------------------------------------------------------------------

// Go: TestPaginationStopConditions (an empty next cursor stops the loop)
#[tokio::test]
async fn stop_an_empty_next_cursor_stops_the_walk() {
    let server = paged("cursor", vec![("", futures_page("", &["e1", "e2"]))]).await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (2, 1));
}

// Go: TestPaginationStopConditions (a null or empty next_cursor stops the loop)
#[tokio::test]
async fn stop_a_null_or_empty_next_cursor_stops_the_walk() {
    for meta in [r#"{"next_cursor":null}"#, r#"{"next_cursor":""}"#, "{}", "null"] {
        let body = format!(r#"{{"meta":{meta},"events":[{{"event_id":"e1"}}]}}"#);
        let server = paged("cursor", vec![("", Reply::json(200, body))]).await;
        let got = collect(client(&server.url).futures().list(4).items()).await;
        assert_eq!(
            (got.items.len(), server.count(), got.errs.len()),
            (1, 1, 0),
            "meta {meta}: items, requests, errors"
        );
    }
}

// Go: TestPaginationStopConditions (a page with no meta at all stops the loop)
#[tokio::test]
async fn stop_a_page_with_no_meta_stops_the_walk() {
    let server = paged(
        "cursor",
        vec![("", Reply::json(200, r#"{"events":[{"event_id":"e1"}]}"#))],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (1, 1));
}

// Go: TestPaginationStopConditions (an empty page stops the loop even when it names a cursor)
#[tokio::test]
async fn stop_an_empty_page_stops_the_walk_even_when_it_names_a_cursor() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", futures_page("c3", &[])),
            ("c3", futures_page("", &["never"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!(future_ids(&got.items), strings(&["e1"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "c2"]));
}

// Go: TestPaginationStopConditions (a page without an events field stops the loop)
#[tokio::test]
async fn stop_a_page_without_an_events_field_stops_the_walk() {
    let server = paged(
        "cursor",
        vec![
            ("", Reply::json(200, r#"{"meta":{"next_cursor":"c2"}}"#)),
            ("c2", futures_page("", &["never"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (0, 1));
}

// Go: TestPaginationStopConditions (a cursor that repeats stops the loop)
#[tokio::test]
async fn stop_a_cursor_that_repeats_stops_the_walk() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c1", &["a"])),
            ("c1", futures_page("c1", &["b"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!(future_ids(&got.items), strings(&["a", "b"]));
    assert_eq!(server.count(), 2);
}

// Go: TestPaginationStopConditions (cursors that loop back to an earlier one stop the loop)
#[tokio::test]
async fn stop_cursors_that_loop_back_to_an_earlier_one_stop_the_walk() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c1", &["a"])),
            ("c1", futures_page("c2", &["b"])),
            ("c2", futures_page("c1", &["c"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (3, 3), "items and requests");
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "c1", "c2"]));
}

// ---------------------------------------------------------------------------------------
// Errors and stopping early
// ---------------------------------------------------------------------------------------

// Go: TestPaginationErrorsAndBreak (an error on a later page comes once, after the earlier items)
#[tokio::test]
async fn errors_an_error_on_a_later_page_comes_once_after_the_earlier_items() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2"])),
            ("c2", Reply::json(500, r#"{"message":"boom"}"#)),
        ],
    )
    .await;
    let mut paginator = client(&server.url).futures().list(4).items();
    let mut order = Vec::new();
    let mut error = None;
    while let Some(item) = paginator.next().await {
        match item {
            Ok(event) => order.push(event.event_id.expect("an event id")),
            Err(err) => {
                order.push("error".to_string());
                error = Some(err);
            }
        }
    }
    assert_eq!(order, strings(&["e1", "e2", "error"]));
    let error = error.expect("an error");
    let api = error.as_api().expect("an API error");
    assert_eq!((api.status, api.message.as_str()), (500, "boom"));
    assert_eq!(server.count(), 2, "the walk must end after the error");
    // Asking again does not ask the server again.
    assert!(paginator.next().await.is_none());
    assert_eq!(server.count(), 2);
}

// Go: TestPaginationErrorsAndBreak (an error on the first page is the only iteration)
#[tokio::test]
async fn errors_an_error_on_the_first_page_is_the_only_result() {
    let server = paged("cursor", vec![("", Reply::json(401, "{}"))]).await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.results, got.errs.len()), (1, 1));
    assert!(got.errs[0].is_authentication(), "{:?}", got.errs[0]);
    assert_eq!(server.count(), 1);
}

// Go: TestPaginationErrorsAndBreak (an invalid argument is yielded as an error)
#[tokio::test]
async fn errors_an_invalid_argument_is_yielded_as_an_error() {
    let url = dead_url().await;
    let request = client(&url).futures().list(4).timeout(Duration::ZERO);
    let got = collect(request.items()).await;
    assert_eq!((got.results, got.errs.len()), (1, 1));
    assert!(
        matches!(got.errs[0], Error::InvalidArgument(_)),
        "{:?}",
        got.errs[0]
    );
}

// Go: TestPaginationErrorsAndBreak (a body that is not JSON on a later page is yielded as an error)
#[tokio::test]
async fn errors_a_body_that_is_not_json_on_a_later_page_is_yielded_as_an_error() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", Reply::json(200, "<html>")),
        ],
    )
    .await;
    let got = collect(client(&server.url).futures().list(4).items()).await;
    assert_eq!((got.items.len(), got.errs.len()), (1, 1));
    assert!(
        matches!(got.errs[0], Error::UnexpectedResponse(_)),
        "{:?}",
        got.errs[0]
    );
}

// Go: TestPaginationErrorsAndBreak (a cancelled context is yielded as the context's error)
// In Rust a call is cancelled by dropping its future: `tokio::time::timeout` does that.
#[tokio::test]
async fn errors_a_cancelled_page_request_ends_cleanly_when_its_future_is_dropped() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1"])),
            ("c2", futures_page("", &["e2"]).after(Duration::from_secs(30))),
        ],
    )
    .await;
    let mut paginator = client(&server.url).futures().list(4).items();
    assert!(paginator.next().await.expect("an item").is_ok());
    // The second page is slow: give up on it by dropping the future.
    let waited = tokio::time::timeout(Duration::from_millis(200), paginator.next()).await;
    assert!(waited.is_err(), "the slow page should not have answered");
    assert_eq!(server.count(), 2);
    drop(paginator);
}

// Go: TestPaginationErrorsAndBreak (breaking inside the first page makes no second request)
#[tokio::test]
async fn break_inside_the_first_page_makes_no_second_request() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2", "e3"])),
            ("c2", futures_page("", &["e4"])),
        ],
    )
    .await;
    let mut paginator = client(&server.url).futures().list(4).items();
    let mut ids = Vec::new();
    while let Some(item) = paginator.next().await {
        ids.push(item.expect("no error").event_id.expect("an event id"));
        if ids.len() == 2 {
            break;
        }
    }
    drop(paginator);
    assert_eq!(ids, strings(&["e1", "e2"]));
    assert_eq!(server.count(), 1);
}

// Go: TestPaginationErrorsAndBreak (breaking after the last item of a page stops before the next page)
#[tokio::test]
async fn break_after_the_last_item_of_a_page_stops_before_the_next_page() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2"])),
            ("c2", futures_page("", &["e3"])),
        ],
    )
    .await;
    let mut paginator = client(&server.url).futures().list(4).items();
    let mut count = 0;
    while let Some(item) = paginator.next().await {
        item.expect("no error");
        count += 1;
        if count == 2 {
            break;
        }
    }
    drop(paginator);
    assert_eq!(server.count(), 1);
}

// Go: TestPaginationErrorsAndBreak (stopping early through the Stream trait)
#[tokio::test]
async fn break_a_stream_taken_in_part_makes_no_further_request() {
    let server = paged(
        "cursor",
        vec![
            ("", futures_page("c2", &["e1", "e2", "e3"])),
            ("c2", futures_page("", &["e4"])),
        ],
    )
    .await;
    let taken: Vec<_> = client(&server.url)
        .futures()
        .list(4)
        .items()
        .take(2)
        .collect()
        .await;
    assert_eq!(taken.len(), 2);
    assert_eq!(server.count(), 1);
}

// ---------------------------------------------------------------------------------------
// Promotions
// ---------------------------------------------------------------------------------------

// Go: TestPromotionsListAll (follows the top-level next_cursor)
#[tokio::test]
async fn promotions_follows_the_top_level_next_cursor() {
    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("p2", &["a", "b"])),
            ("p2", promotions_page("p3", &["c"])),
            ("p3", promotions_page("", &["d"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).promotions().list().items()).await;
    assert!(got.errs.is_empty(), "{:?}", got.errs);
    assert_eq!(promo_ids(&got.items), strings(&["a", "b", "c", "d"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "p2", "p3"]));
    for seen in server.seen() {
        assert_eq!(
            (seen.method.as_str(), seen.path.as_str()),
            ("GET", "/api/v2/promotions")
        );
    }
}

// Go: TestPromotionsListAll (read as a futures_util Stream)
#[tokio::test]
async fn promotions_can_be_read_as_a_stream() {
    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("p2", &["a", "b"])),
            ("p2", promotions_page("", &["c"])),
        ],
    )
    .await;
    let results: Vec<_> = client(&server.url).promotions().list().items().collect().await;
    let ids: Vec<String> = results
        .into_iter()
        .map(|item| item.expect("no error").promo_id.expect("a promo id"))
        .collect();
    assert_eq!(ids, strings(&["a", "b", "c"]));
    assert_eq!(cursors(&server, "cursor"), strings(&["<none>", "p2"]));
}

// Go: TestPromotionsListAll (starts from the cursor in params and keeps the other params)
#[tokio::test]
async fn promotions_starts_from_the_given_cursor_and_keeps_the_other_filters() {
    let server = paged(
        "cursor",
        vec![
            ("start", promotions_page("p2", &["a"])),
            ("p2", promotions_page("", &["b"])),
        ],
    )
    .await;
    let request = client(&server.url)
        .promotions()
        .list()
        .cursor("start")
        .affiliate_ids([19, 23])
        .limit(1);
    let got = collect(request.clone().items()).await;
    assert_eq!(got.items.len(), 2);
    assert_eq!(cursors(&server, "cursor"), strings(&["start", "p2"]));
    for seen in server.seen() {
        assert_eq!(
            values(&seen, "affiliate_ids"),
            strings(&["19,23"]),
            "{:?}",
            seen.query()
        );
        assert_eq!(values(&seen, "limit"), strings(&["1"]), "{:?}", seen.query());
    }
    // The request the walk started from is unchanged.
    request.send().await.expect("the original request still works");
    assert_eq!(cursors(&server, "cursor"), strings(&["start", "p2", "start"]));
}

// Go: TestPromotionsListAll (stops on null, absent and empty next_cursor)
#[tokio::test]
async fn promotions_stops_on_a_null_absent_or_empty_next_cursor() {
    for tail in [r#","next_cursor":null"#, "", r#","next_cursor":"""#] {
        let body = format!(r#"{{"promotions":[{{"promo_id":"a"}}]{tail}}}"#);
        let server = paged("cursor", vec![("", Reply::json(200, body))]).await;
        let got = collect(client(&server.url).promotions().list().items()).await;
        assert_eq!(
            (got.items.len(), server.count()),
            (1, 1),
            "tail {tail:?}: items, requests"
        );
    }
}

// Go: TestPromotionsListAll (stops on a repeated cursor and on an empty page)
#[tokio::test]
async fn promotions_stops_on_a_repeated_cursor_and_on_an_empty_page() {
    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("x", &["a"])),
            ("x", promotions_page("x", &["b"])),
        ],
    )
    .await;
    let got = collect(client(&server.url).promotions().list().items()).await;
    assert_eq!(
        (got.items.len(), server.count()),
        (2, 2),
        "repeat: items, requests"
    );

    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("x", &["a"])),
            ("x", promotions_page("y", &[])),
        ],
    )
    .await;
    let got = collect(client(&server.url).promotions().list().items()).await;
    assert_eq!(
        (got.items.len(), server.count()),
        (1, 2),
        "empty: items, requests"
    );
}

// Go: TestPromotionsListAll (an error on a later page and a break)
#[tokio::test]
async fn promotions_an_error_on_a_later_page_and_stopping_early() {
    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("p2", &["a"])),
            ("p2", Reply::json(403, r#"{"message":"no"}"#)),
        ],
    )
    .await;
    let got = collect(client(&server.url).promotions().list().items()).await;
    assert_eq!((got.items.len(), got.errs.len()), (1, 1));
    assert!(got.errs[0].is_permission_denied(), "{:?}", got.errs[0]);
    assert_eq!(server.count(), 2);

    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("p2", &["a", "b"])),
            ("p2", promotions_page("", &["c"])),
        ],
    )
    .await;
    let mut paginator = client(&server.url).promotions().list().items();
    assert!(paginator.next().await.expect("an item").is_ok());
    drop(paginator);
    assert_eq!(server.count(), 1, "requests after stopping early");
}

// Go: TestPromotionsListAll (per-call options reach every page)
#[tokio::test]
async fn promotions_per_call_options_reach_every_page() {
    let server = paged(
        "cursor",
        vec![
            ("", promotions_page("p2", &["a"])),
            ("p2", promotions_page("", &["b"])),
        ],
    )
    .await;
    let request = client(&server.url)
        .promotions()
        .list()
        .header("x-test", "1")
        .query("extra", "yes")
        .max_retries(0);
    let got = collect(request.items()).await;
    assert_eq!(got.items.len(), 2);
    for seen in server.seen() {
        assert_eq!(seen.header("x-test"), Some("1"));
        assert_eq!(values(&seen, "extra"), strings(&["yes"]));
    }
}

// ---------------------------------------------------------------------------------------
// V1 schedule
// ---------------------------------------------------------------------------------------

// Go: TestV1ScheduleAll (pages by the last item's event_uuid, sent as last_event_uuid)
#[tokio::test]
async fn v1_schedule_pages_by_the_last_event_uuid() {
    let server = paged(
        "last_event_uuid",
        vec![
            ("", schedule_page(&["u1", "u2"])),
            ("u2", schedule_page(&["u3", "u4"])),
            ("u4", schedule_page(&[])),
        ],
    )
    .await;
    let got = collect(client(&server.url).v1().sports().schedule(4).items()).await;
    assert!(got.errs.is_empty(), "{:?}", got.errs);
    assert_eq!(schedule_uuids(&got.items), strings(&["u1", "u2", "u3", "u4"]));
    assert_eq!(
        cursors(&server, "last_event_uuid"),
        strings(&["<none>", "u2", "u4"])
    );
    let first = &server.seen()[0];
    assert_eq!(
        (first.method.as_str(), first.path.as_str()),
        ("GET", "/api/v1/sports/4/schedule")
    );
}

// Go: TestV1ScheduleAll (read as a futures_util Stream)
#[tokio::test]
async fn v1_schedule_can_be_read_as_a_stream() {
    let server = paged(
        "last_event_uuid",
        vec![
            ("", schedule_page(&["u1", "u2"])),
            ("u2", schedule_page(&["u3"])),
            ("u3", schedule_page(&[])),
        ],
    )
    .await;
    let results: Vec<_> = client(&server.url)
        .v1()
        .sports()
        .schedule(4)
        .items()
        .collect()
        .await;
    let ids: Vec<String> = results
        .into_iter()
        .map(|item| item.expect("no error").event_uuid.expect("a uuid"))
        .collect();
    assert_eq!(ids, strings(&["u1", "u2", "u3"]));
    assert_eq!(
        cursors(&server, "last_event_uuid"),
        strings(&["<none>", "u2", "u3"])
    );
}

// Go: TestV1ScheduleAll (starts from last_event_uuid in params and leaves the params alone)
#[tokio::test]
async fn v1_schedule_starts_from_the_given_uuid_and_repeats_the_filters() {
    let server = paged(
        "last_event_uuid",
        vec![("seed", schedule_page(&["u1"])), ("u1", schedule_page(&[]))],
    )
    .await;
    let request = client(&server.url)
        .v1()
        .sports()
        .schedule(4)
        .last_event_uuid("seed")
        .limit(2)
        .include([]);
    let got = collect(request.clone().items()).await;
    assert_eq!(got.items.len(), 1);
    assert_eq!(cursors(&server, "last_event_uuid"), strings(&["seed", "u1"]));
    for seen in server.seen() {
        assert_eq!(values(&seen, "limit"), strings(&["2"]), "{:?}", seen.query());
        // An empty include list sends nothing.
        assert!(values(&seen, "include").is_empty());
    }
    request.send().await.expect("the original request still works");
    assert_eq!(
        cursors(&server, "last_event_uuid"),
        strings(&["seed", "u1", "seed"])
    );
}

// Go: TestV1ScheduleAll (stops on a page with no schedules)
#[tokio::test]
async fn v1_schedule_stops_on_a_page_with_no_schedules() {
    let server = paged("last_event_uuid", vec![("", schedule_page(&[]))]).await;
    let got = collect(client(&server.url).v1().sports().schedule(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (0, 1));
}

// Go: TestV1ScheduleAll (stops when the last item has no event_uuid)
#[tokio::test]
async fn v1_schedule_stops_when_the_last_item_has_no_event_uuid() {
    let server = paged(
        "last_event_uuid",
        vec![(
            "",
            Reply::json(
                200,
                r#"{"schedules":[{"event_uuid":"u1"},{"event_id":"no-uuid"}]}"#,
            ),
        )],
    )
    .await;
    let got = collect(client(&server.url).v1().sports().schedule(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (2, 1));
}

// Go: TestV1ScheduleAll (stops when a page repeats the same last uuid)
#[tokio::test]
async fn v1_schedule_stops_when_a_page_repeats_the_same_last_uuid() {
    let server = paged(
        "last_event_uuid",
        vec![("", schedule_page(&["u1"])), ("u1", schedule_page(&["u1"]))],
    )
    .await;
    let got = collect(client(&server.url).v1().sports().schedule(4).items()).await;
    assert_eq!((got.items.len(), server.count()), (2, 2), "items and requests");
}

// Go: TestV1ScheduleAll (an error on a later page and a break)
#[tokio::test]
async fn v1_schedule_an_error_on_a_later_page_and_stopping_early() {
    let server = paged(
        "last_event_uuid",
        vec![("", schedule_page(&["u1"])), ("u1", Reply::json(404, "{}"))],
    )
    .await;
    let got = collect(client(&server.url).v1().sports().schedule(4).items()).await;
    assert_eq!((got.items.len(), got.errs.len()), (1, 1));
    assert!(got.errs[0].is_not_found(), "{:?}", got.errs[0]);
    assert_eq!(server.count(), 2);

    let server = paged(
        "last_event_uuid",
        vec![("", schedule_page(&["u1", "u2"])), ("u2", schedule_page(&["u3"]))],
    )
    .await;
    let mut paginator = client(&server.url).v1().sports().schedule(4).items();
    assert!(paginator.next().await.expect("an item").is_ok());
    drop(paginator);
    assert_eq!(server.count(), 1, "requests after stopping early");
}

// Go: TestV1ScheduleAll (per-call options reach every page)
#[tokio::test]
async fn v1_schedule_per_call_options_reach_every_page() {
    let server = paged(
        "last_event_uuid",
        vec![("", schedule_page(&["u1"])), ("u1", schedule_page(&[]))],
    )
    .await;
    let request = client(&server.url)
        .v1()
        .sports()
        .schedule(4)
        .header("x-test", "1")
        .max_retries(0);
    let got = collect(request.items()).await;
    assert_eq!(got.items.len(), 1);
    assert_eq!(server.count(), 2);
    for seen in server.seen() {
        assert_eq!(seen.header("x-test"), Some("1"));
    }
}
