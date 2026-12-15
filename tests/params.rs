//! Query parameters, path arguments and required arguments, as a local server sees them, and
//! prices that arrive as a number or as text.

mod support;

use support::server::{sports_server, Reply, TestServer};
use support::{client, invalid};
use therundown::models::MarketLinePriceResponse;
use therundown::{AffiliateInclude, EventInclude};

const DAY: &str = "2026-12-06";

/// The request that a call sends.
macro_rules! sent {
    (|$client:ident| $call:expr) => {{
        let server = TestServer::always(Reply::json(200, "{}")).await;
        let $client = client(&server.url);
        $call.send().await.expect("the call works");
        server.seen().remove(0)
    }};
}

#[tokio::test]
async fn optional_parameters() {
    for (seen, query) in [
        (sent!(|c| c.events().list(4, DAY)), ""),
        // The order is always the same. A list is one value, and a list of names is repeated.
        (
            sent!(|c| c
                .events()
                .list(4, DAY)
                .include([EventInclude::Teams, EventInclude::AllPeriods])
                .main_line(true)
                .market_ids([9007199254740993, -1])
                .offset(-300)),
            "offset=-300&market_ids=9007199254740993%2C-1&main_line=true&include=teams&include=all_periods",
        ),
        (
            sent!(|c| c
                .events()
                .list(4, DAY)
                .event_status(["STATUS_FINAL", "STATUS_SCHEDULED"])),
            "event_status=STATUS_FINAL%2CSTATUS_SCHEDULED",
        ),
        (
            sent!(|c| c
                .reference()
                .affiliates()
                .include([AffiliateInclude::Sports, AffiliateInclude::Regions])),
            "include=sports%2Cregions",
        ),
        // Zero and false are sent. An empty list and an empty text are not.
        (
            sent!(|c| c
                .events()
                .list(4, DAY)
                .offset(0)
                .hide_closed(false)
                .market_ids([])
                .event_status(Vec::<String>::new())
                .include([])),
            "offset=0&hide_closed=false",
        ),
        (
            sent!(|c| c.promotions().list().cursor("").event_id("e1")),
            "event_id=e1",
        ),
        // Two endpoints have flags of their own: 1 or 0, and true or nothing.
        (
            sent!(|c| c
                .markets()
                .available(4, DAY)
                .hide_closed_markets(true)
                .include_counts(false)),
            "hide_closed_markets=1&include_counts=0",
        ),
        (
            sent!(|c| c.sports().dates_for_sports([4, 2]).exclude_canceled(true)),
            "sport_ids=4%2C2&exclude_canceled=true",
        ),
        (
            sent!(|c| c.sports().dates_for_sports([4]).exclude_canceled(false)),
            "sport_ids=4",
        ),
        (
            sent!(|c| c.odds().dislocations("e1").min_liquidity_usd(2.5)),
            "event_id=e1&min_liquidity_usd=2.5",
        ),
        // Parameters of the call come last, and a name can be sent twice.
        (
            sent!(|c| c.events().list(4, DAY).query("x", "1").query("x", "").offset(5)),
            "offset=5&x=1&x=",
        ),
    ] {
        assert_eq!(seen.raw_query, query);
    }
}

#[tokio::test]
async fn text_is_escaped_in_paths_names_and_values() {
    let text = "AZaz09-._~ a+b/c?d=e&f#g%41;h\\caf\u{e9}\n../";
    let escaped = "AZaz09-._~%20a%2Bb%2Fc%3Fd%3De%26f%23g%2541%3Bh%5Ccaf%C3%A9%0A..%2F";
    let seen = sent!(|c| c.events().get(text).query(text, text));
    assert_eq!(seen.path, format!("/api/v2/events/{escaped}"));
    assert_eq!(seen.raw_query, format!("{escaped}={escaped}"));
}

#[tokio::test]
async fn a_required_argument_that_is_missing_is_refused_by_name_and_nothing_is_sent() {
    let server = sports_server().await;
    let c = client(&server.url);
    for (problem, want) in [
        (
            invalid(c.events().get("").send().await),
            "event_id must not be empty",
        ),
        (
            invalid(c.events().list(4, " ").send().await),
            "date must not be empty",
        ),
        (
            invalid(c.events().delta("").send().await),
            "last_id must not be empty",
        ),
        (
            invalid(c.sports().dates_for_sports([]).send().await),
            "sport_ids must not be empty",
        ),
        // A URL reads these as "here" and "up one level", also when they are escaped.
        (
            invalid(c.events().get(".").send().await),
            "event_id must not be \".\" or \"..\"",
        ),
        (
            invalid(c.events().get("..").send().await),
            "event_id must not be \".\" or \"..\"",
        ),
    ] {
        assert_eq!(problem, want);
    }
    assert_eq!(server.count(), 0);
}

#[test]
fn a_price_keeps_its_kind_and_one_of_another_type_is_refused() {
    for text in [
        r#"{"price":-110}"#,
        r#"{"price":1.91}"#,
        r#"{"price":"10/11"}"#,
        "{}",
    ] {
        let line: MarketLinePriceResponse = serde_json::from_str(text).unwrap();
        assert_eq!(serde_json::to_string(&line).unwrap(), text);
    }
    assert!(serde_json::from_str::<MarketLinePriceResponse>(r#"{"price":true}"#).is_err());
}
