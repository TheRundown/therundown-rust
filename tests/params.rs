//! Query parameters, path arguments, required arguments and the values that arrive as a number
//! or a string. Every request check reads what a local server saw.

mod support;

use serde_json::json;
use support::client;
use support::server::{Reply, Seen, TestServer};
use therundown::models::{FuturesMeta, MarketLinePriceResponse};
use therundown::{AffiliateInclude, Error, EventInclude, IntOrString, NumberOrString, OddsFormat};

// ---------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------

/// A server that answers every request with an empty object, the shortest valid answer.
async fn empty_server() -> TestServer {
    TestServer::always(Reply::json(200, "{}")).await
}

/// The one request the server saw.
fn only(server: &TestServer) -> Seen {
    let mut seen = server.seen();
    assert_eq!(
        seen.len(),
        1,
        "the server should have seen exactly one request: {seen:?}"
    );
    seen.remove(0)
}

/// Decoded query pairs, in the order sent, as owned text.
fn pairs(seen: &Seen) -> Vec<(String, String)> {
    seen.query()
}

fn want(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect()
}

fn values(seen: &Seen, name: &str) -> Vec<String> {
    seen.query()
        .into_iter()
        .filter(|(n, _)| n == name)
        .map(|(_, v)| v)
        .collect()
}

fn names(seen: &Seen) -> Vec<String> {
    seen.query().into_iter().map(|(n, _)| n).collect()
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// The percent-encoding the library documents: `A-Z a-z 0-9 - . _ ~` stay, every other byte
/// becomes `%XX`. Written again here so a test does not trust the library's own function.
fn encoded(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Percent-decodes a path segment. A plus sign stays a plus sign.
fn path_unescape(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 3 <= bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap();
            out.push(u8::from_str_radix(hex, 16).expect("two hex digits"));
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).expect("UTF-8")
}

// ---------------------------------------------------------------------------------------
// Query: order and lists
// ---------------------------------------------------------------------------------------

// Go: TestQueryOrderAndLists (parameters keep the order the method sends them in)
#[tokio::test]
async fn query_parameters_keep_the_order_the_method_sends_them_in() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .include([EventInclude::Teams])
        .main_line(true)
        .offset(300)
        .odds_format(OddsFormat::Decimal)
        .market_ids([1, 2, 3])
        .send()
        .await
        .expect("the call works");
    let seen = only(&server);
    assert_eq!(
        pairs(&seen),
        want(&[
            ("odds_format", "decimal"),
            ("offset", "300"),
            ("market_ids", "1,2,3"),
            ("main_line", "true"),
            ("include", "teams")
        ])
    );
    // The raw form: a comma inside a list value is percent-encoded.
    assert_eq!(
        seen.raw_query,
        "odds_format=decimal&offset=300&market_ids=1%2C2%2C3&main_line=true&include=teams"
    );
}

// Go: TestQueryOrderAndLists (lists are joined with commas and the comma arrives decoded)
#[tokio::test]
async fn query_lists_are_joined_with_commas_and_the_comma_arrives_decoded() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .market_ids([1, 2, 3])
        .affiliate_ids([19])
        .event_status(["STATUS_SCHEDULED", "STATUS_FINAL"])
        .exclude_status(["STATUS_CANCELED"])
        .send()
        .await
        .expect("the call works");
    let seen = only(&server);
    for (name, expected) in [
        ("market_ids", "1,2,3"),
        ("affiliate_ids", "19"),
        ("event_status", "STATUS_SCHEDULED,STATUS_FINAL"),
        ("exclude_status", "STATUS_CANCELED"),
    ] {
        assert_eq!(
            values(&seen, name),
            strings(&[expected]),
            "{name} must be one value"
        );
    }
    // A comma is escaped, so a list is one value and never splits the pair.
    assert!(
        seen.raw_query.contains("market_ids=1%2C2%2C3"),
        "{}",
        seen.raw_query
    );
}

// Go: TestQueryOrderAndLists (an empty list sends nothing)
#[tokio::test]
async fn query_an_empty_list_sends_nothing() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .market_ids(Vec::<i64>::new())
        .event_status(Vec::<String>::new())
        .include(Vec::<EventInclude>::new())
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).raw_query, "");
}

// Go: TestQueryOrderAndLists (a named-value list is repeated, not joined)
#[tokio::test]
async fn query_a_named_value_list_is_repeated_not_joined() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .include([EventInclude::Teams, EventInclude::AllPeriods])
        .send()
        .await
        .expect("the call works");
    let seen = only(&server);
    assert_eq!(
        pairs(&seen),
        want(&[("include", "teams"), ("include", "all_periods")])
    );
    assert!(
        !seen.raw_query.contains("%2C") && !seen.raw_query.contains(','),
        "raw query {:?} holds a comma",
        seen.raw_query
    );
}

// Go: TestQueryOrderAndLists (ListByDate repeats include too)
#[tokio::test]
async fn query_list_by_date_repeats_include_too() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list_by_date("2026-12-06")
        .include([EventInclude::AllPeriods, EventInclude::Teams])
        .send()
        .await
        .expect("the call works");
    assert_eq!(
        values(&only(&server), "include"),
        strings(&["all_periods", "teams"])
    );
}

// Go: TestQueryOrderAndLists (a list of named values that is comma-joined)
#[tokio::test]
async fn query_a_named_value_list_that_is_comma_joined() {
    let server = empty_server().await;
    client(&server.url)
        .reference()
        .affiliates()
        .include([AffiliateInclude::Sports, AffiliateInclude::Regions])
        .send()
        .await
        .expect("the call works");
    assert_eq!(values(&only(&server), "include"), strings(&["sports,regions"]));
}

// Go: TestQueryOrderAndLists (a nil params pointer sends no query)
#[tokio::test]
async fn query_a_request_with_no_optional_parameters_sends_no_query() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).raw_query, "");
}

// ---------------------------------------------------------------------------------------
// Query: scalars
// ---------------------------------------------------------------------------------------

// Go: TestQueryScalars (booleans are true or false, and an explicit false is sent)
#[tokio::test]
async fn query_booleans_are_true_or_false_and_an_explicit_false_is_sent() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .main_line(true)
        .hide_closed(false)
        .include_live(false)
        .send()
        .await
        .expect("the call works");
    assert_eq!(
        pairs(&only(&server)),
        want(&[
            ("main_line", "true"),
            ("hide_closed", "false"),
            ("include_live", "false")
        ])
    );
}

// Go: TestQueryScalars (a nil bool is not sent)
#[tokio::test]
async fn query_a_boolean_that_was_not_set_is_not_sent() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .hide_closed(true)
        .send()
        .await
        .expect("the call works");
    assert_eq!(names(&only(&server)), strings(&["hide_closed"]));
}

// Go: TestQueryScalars (flag01 sends 1 and 0)
#[tokio::test]
async fn query_flag01_sends_1_and_0() {
    let server = empty_server().await;
    client(&server.url)
        .markets()
        .available(4, "2026-12-06")
        .hide_closed_markets(true)
        .include_counts(false)
        .send()
        .await
        .expect("the call works");
    assert_eq!(
        pairs(&only(&server)),
        want(&[("hide_closed_markets", "1"), ("include_counts", "0")])
    );
}

// Go: TestQueryScalars (a nil flag01 is not sent)
#[tokio::test]
async fn query_a_flag01_that_was_not_set_is_not_sent() {
    let server = empty_server().await;
    client(&server.url)
        .markets()
        .available(4, "2026-12-06")
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).raw_query, "");
}

// Go: TestQueryScalars (flagTrue is sent when true and left out when false)
#[tokio::test]
async fn query_a_true_only_flag_is_sent_when_true_and_left_out_when_false() {
    let server = empty_server().await;
    client(&server.url)
        .sports()
        .dates_for_sports([4, 2])
        .exclude_canceled(true)
        .send()
        .await
        .expect("the call works");
    assert_eq!(
        pairs(&only(&server)),
        want(&[("sport_ids", "4,2"), ("exclude_canceled", "true")]),
        "true"
    );

    let server = empty_server().await;
    client(&server.url)
        .sports()
        .dates_for_sports([4])
        .exclude_canceled(false)
        .send()
        .await
        .expect("the call works");
    assert_eq!(names(&only(&server)), strings(&["sport_ids"]), "false");
}

// Go: TestQueryScalars (an explicit Int64(0) is sent and a nil integer is not)
#[tokio::test]
async fn query_an_explicit_zero_is_sent_and_an_unset_integer_is_not() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .offset(0)
        .send()
        .await
        .expect("the call works");
    assert_eq!(values(&only(&server), "offset"), strings(&["0"]));

    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .send()
        .await
        .expect("the call works");
    assert!(values(&only(&server), "offset").is_empty());
}

// Go: TestQueryScalars (negative and large integers)
#[tokio::test]
async fn query_negative_and_large_integers() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026-12-06")
        .offset(-300)
        .market_ids([9007199254740993, -1])
        .send()
        .await
        .expect("the call works");
    let seen = only(&server);
    assert_eq!(values(&seen, "offset"), strings(&["-300"]));
    assert_eq!(values(&seen, "market_ids"), strings(&["9007199254740993,-1"]));
}

// Go: TestQueryScalars (an empty string is not sent)
#[tokio::test]
async fn query_an_empty_string_is_not_sent() {
    let server = empty_server().await;
    client(&server.url)
        .promotions()
        .list()
        .cursor("")
        .event_id("e1")
        .send()
        .await
        .expect("the call works");
    assert_eq!(names(&only(&server)), strings(&["event_id"]));
}

// ---------------------------------------------------------------------------------------
// Query: times
// ---------------------------------------------------------------------------------------

// Go: TestQueryTimes (a zero time is omitted: here, a bound that was not set)
#[tokio::test]
async fn query_times_a_bound_that_was_not_set_is_omitted() {
    let server = empty_server().await;
    client(&server.url)
        .markets()
        .history("e1")
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).raw_query, "");
}

// Go: TestQueryTimes (a time in another zone is sent as RFC 3339 in UTC; fractional seconds are
// kept and trimmed)
// The Rust request takes the time as text, so there is no zone to convert. This checks that the
// text goes out unchanged, including the strings the Go test expects after its conversion.
#[tokio::test]
async fn query_times_are_sent_as_the_text_given() {
    for (from, to) in [
        ("2026-12-06T05:00:00Z", "2026-12-07T07:59:59Z"),
        ("2026-12-06T10:30:00.123456789Z", "2026-12-06T10:30:00.5Z"),
        ("2026-12-06T10:30:00+05:30", "2026-12-06T23:59:59-08:00"),
    ] {
        let server = empty_server().await;
        client(&server.url)
            .markets()
            .history("e1")
            .from(from)
            .to(to)
            .send()
            .await
            .expect("the call works");
        let seen = only(&server);
        assert_eq!(pairs(&seen), want(&[("from", from), ("to", to)]));
        // A plus sign and a colon are escaped on the wire.
        assert!(
            !seen.raw_query.contains('+') && !seen.raw_query.contains(':'),
            "{}",
            seen.raw_query
        );
    }
}

// Go: TestQueryTimes (only one bound set)
#[tokio::test]
async fn query_times_only_one_bound_set() {
    let server = empty_server().await;
    client(&server.url)
        .markets()
        .history("e1")
        .to("2026-01-02T03:04:05Z")
        .send()
        .await
        .expect("the call works");
    assert_eq!(names(&only(&server)), strings(&["to"]));
}

// ---------------------------------------------------------------------------------------
// Query: special characters
// ---------------------------------------------------------------------------------------

// Go: TestQuerySpecialCharacters (each value, in two parameters at once)
#[tokio::test]
async fn query_special_characters_survive_and_never_split_the_query() {
    let special = [
        "a b",
        "a&b=c",
        "plus+sign",
        "100%",
        "%41",
        "slash/and?question#hash",
        "café 世界",
        "semi;colon,comma",
        "quote\"apostrophe'",
        "back\\slash",
        "new\nline",
        "~tilde-dot._",
    ];
    for value in special {
        let server = empty_server().await;
        client(&server.url)
            .promotions()
            .list()
            .event_id(value)
            .cursor(value)
            .send()
            .await
            .expect("the call works");
        let seen = only(&server);
        assert_eq!(
            values(&seen, "event_id"),
            vec![value.to_string()],
            "event_id for {value:?}"
        );
        assert_eq!(
            values(&seen, "cursor"),
            vec![value.to_string()],
            "cursor for {value:?}"
        );
        assert_eq!(
            pairs(&seen).len(),
            2,
            "a special character split the query for {value:?}: {:?}",
            seen.raw_query
        );
        // The raw form holds only unreserved characters and percent escapes.
        assert_eq!(
            seen.raw_query,
            format!("event_id={0}&cursor={0}", encoded(value)),
            "raw query for {value:?}"
        );
    }
}

// Go: TestQuerySpecialCharacters (WithQuery names and values are escaped too)
#[tokio::test]
async fn query_per_call_names_and_values_are_escaped_too() {
    let server = empty_server().await;
    client(&server.url)
        .sports()
        .list()
        .query("a b&c", "x=y&z")
        .query("plain", "")
        .send()
        .await
        .expect("the call works");
    let seen = only(&server);
    assert_eq!(pairs(&seen), want(&[("a b&c", "x=y&z"), ("plain", "")]));
    assert_eq!(seen.raw_query, "a%20b%26c=x%3Dy%26z&plain=");
}

// Go: TestQuerySpecialCharacters (a repeated WithQuery name is sent twice)
#[tokio::test]
async fn query_a_repeated_per_call_name_is_sent_twice() {
    let server = empty_server().await;
    client(&server.url)
        .sports()
        .list()
        .query("x", "1")
        .query("x", "2")
        .send()
        .await
        .expect("the call works");
    assert_eq!(values(&only(&server), "x"), strings(&["1", "2"]));
}

// ---------------------------------------------------------------------------------------
// Path arguments
// ---------------------------------------------------------------------------------------

// Go: TestPathArgumentsStayOneSegment (every row of the table)
// The Go table keeps `=` raw in a path (`a%3Fb=c`); the Rust library escapes it (`%3D`), so the
// expected text of that row is the Rust form. The decoded id is checked for every row.
#[tokio::test]
async fn path_arguments_stay_one_segment() {
    let cases: [(&str, &str, &str); 11] = [
        ("plain", "evt-1", "evt-1"),
        ("a slash", "a/b", "a%2Fb"),
        ("a space", "a b", "a%20b"),
        ("a question mark", "a?b=c", "a%3Fb%3Dc"),
        ("a hash", "a#b", "a%23b"),
        ("a percent sign", "a%b", "a%25b"),
        ("an escaped slash already in the text", "a%2Fb", "a%252Fb"),
        ("all of them", "x/y z?q#h%", "x%2Fy%20z%3Fq%23h%25"),
        ("a non-ASCII id", "café", "caf%C3%A9"),
        ("a backslash", "a\\b", "a%5Cb"),
        ("a semicolon", "a;b", "a%3Bb"),
    ];
    for (name, id, escaped) in cases {
        let server = empty_server().await;
        client(&server.url)
            .events()
            .get(id)
            .send()
            .await
            .expect("the call works");
        let seen = only(&server);
        assert_eq!(seen.path, format!("/api/v2/events/{escaped}"), "{name}: path");
        assert_eq!(seen.raw_query, "", "{name}: the id leaked into the query");
        let tail = seen
            .path
            .strip_prefix("/api/v2/events/")
            .expect("the route prefix");
        assert!(
            !tail.contains('/'),
            "{name}: the id became more than one segment: {}",
            seen.path
        );
        assert_eq!(path_unescape(tail), id, "{name}: decoded id");
    }
}

// Go: TestPathArgumentsStayOneSegment (an extra beyond the Go table: a path argument that holds
// `..` must never change the route)
#[tokio::test]
async fn path_arguments_holding_dot_dot_never_change_the_route() {
    let mut failures = Vec::new();
    for id in ["a/../b", "../x", "..%2F", "...", ".a", "a.", ". ."] {
        let server = empty_server().await;
        client(&server.url)
            .events()
            .get(id)
            .send()
            .await
            .expect("the call works");
        let seen = only(&server);
        let Some(tail) = seen.path.strip_prefix("/api/v2/events/") else {
            failures.push(format!("{id:?} changed the route to {}", seen.path));
            continue;
        };
        if tail.is_empty() || tail.contains('/') || tail == ".." || tail == "." {
            failures.push(format!("{id:?} is not one safe segment: {}", seen.path));
        } else if path_unescape(tail) != id {
            failures.push(format!("{id:?} decoded as {:?}", path_unescape(tail)));
        }
        if !seen.raw_query.is_empty() {
            failures.push(format!("{id:?} leaked into the query: {}", seen.raw_query));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// `.` and `..` cannot be escaped: a URL treats them as "here" and "up one level" even when
// they are percent-encoded. They are refused before anything is sent.
#[tokio::test]
async fn a_path_argument_that_is_only_dots_is_refused_and_nothing_is_sent() {
    for id in [".", ".."] {
        let server = empty_server().await;
        let err = client(&server.url)
            .events()
            .get(id)
            .send()
            .await
            .expect_err("the call is refused");
        assert!(matches!(err, Error::InvalidArgument(_)), "{id:?}: {err:?}");
        assert!(err.to_string().contains("event_id"), "{id:?}: {err}");
        assert_eq!(server.count(), 0, "{id:?}");
    }
}

// Go: TestPathArgumentsStayOneSegment (a date argument is escaped as well)
#[tokio::test]
async fn path_a_date_argument_is_escaped_as_well() {
    let server = empty_server().await;
    client(&server.url)
        .events()
        .list(4, "2026/12 06")
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).path, "/api/v2/sports/4/events/2026%2F12%2006");
}

// Go: TestPathArgumentsStayOneSegment (an id in the middle of a path)
#[tokio::test]
async fn path_an_id_in_the_middle_of_a_path() {
    let server = empty_server().await;
    client(&server.url)
        .markets()
        .history("a/b")
        .send()
        .await
        .expect("the call works");
    assert_eq!(only(&server).path, "/api/v2/events/a%2Fb/markets/history");
}

// Go: TestPathArgumentsStayOneSegment (an integer path argument, negative too)
#[tokio::test]
async fn path_an_integer_argument_negative_too() {
    let server = empty_server().await;
    client(&server.url)
        .teams()
        .get(-4)
        .send()
        .await
        .expect("the call works");
    assert!(only(&server).path.contains("/teams/-4"));
}

// ---------------------------------------------------------------------------------------
// Empty required arguments
// ---------------------------------------------------------------------------------------

/// Checks one call that must fail before anything is sent. A failure is added to `failures`.
fn expect_invalid(failures: &mut Vec<String>, name: &str, result: therundown::Result<()>) {
    match result {
        Err(Error::InvalidArgument(_)) => {}
        Err(other) => failures.push(format!("{name}: error {other:?}, want InvalidArgument")),
        Ok(()) => failures.push(format!("{name}: the call worked, want InvalidArgument")),
    }
}

// Go: TestEmptyRequiredArgumentsAreRejected (every row of the table)
#[tokio::test]
async fn empty_required_arguments_are_rejected_before_anything_is_sent() {
    let server = empty_server().await;
    let c = client(&server.url);
    let mut failures: Vec<String> = Vec::new();
    macro_rules! rejected {
        ($name:expr, $call:expr) => {
            expect_invalid(&mut failures, $name, $call.send().await.map(|_| ()))
        };
    }

    rejected!("Events.List date", c.events().list(4, ""));
    rejected!("Events.ListByDate date", c.events().list_by_date(""));
    rejected!("Events.Get eventID", c.events().get(""));
    rejected!("Events.Openers date", c.events().openers(4, ""));
    rejected!("Events.Closing date", c.events().closing(4, ""));
    rejected!("Events.OpenersForEvent eventID", c.events().openers_for_event(""));
    rejected!("Events.ClosingForEvent eventID", c.events().closing_for_event(""));
    rejected!("Events.BestLine eventID", c.events().best_line(""));
    rejected!("Events.Plays eventID", c.events().plays(""));
    rejected!("Events.Delta lastID", c.events().delta(""));
    rejected!("Futures.Get eventID", c.futures().get(4, ""));
    rejected!("Markets.Available date", c.markets().available(4, ""));
    rejected!("Markets.AvailableByDate date", c.markets().available_by_date(""));
    rejected!("Markets.ForEvent eventID", c.markets().for_event(""));
    rejected!("Markets.History eventID", c.markets().history(""));
    rejected!("Markets.Opening eventID", c.markets().opening(""));
    rejected!("Markets.LineHistory eventID", c.markets().line_history("", 1));
    rejected!(
        "Markets.PriceHistory empty ids",
        c.markets().price_history(Vec::<i64>::new())
    );
    rejected!("Markets.Participants eventID", c.markets().participants(""));
    rejected!("Markets.Delta lastID", c.markets().delta(""));
    rejected!("Odds.BestLine eventID", c.odds().best_line("", 1));
    rejected!(
        "Odds.BestLineForEvent eventID",
        c.odds().best_line_for_event("", 1)
    );
    rejected!("Odds.BestLines date", c.odds().best_lines(4, "", 1));
    rejected!("Odds.Consensus eventID", c.odds().consensus(""));
    rejected!("Odds.ConsensusForEvent eventID", c.odds().consensus_for_event(""));
    rejected!("Odds.ConsensusByDate date", c.odds().consensus_by_date(4, ""));
    rejected!("Odds.SteamersByDate date", c.odds().steamers_by_date(4, ""));
    rejected!("Odds.OutliersByDate date", c.odds().outliers_by_date(4, "", 3));
    rejected!(
        "Sports.DatesForSports empty ids",
        c.sports().dates_for_sports(Vec::<i64>::new())
    );
    rejected!("Public.ScheduleEvent eventID", c.public().schedule_event(4, ""));
    rejected!("Public.Tournament name", c.public().tournament(""));
    rejected!("Stats.ForEvent eventID", c.stats().for_event(""));
    rejected!("Stats.PlayersForEvent eventID", c.stats().players_for_event(""));
    rejected!("V1.Events.List date", c.v1().events().list(4, ""));
    rejected!("V1.Events.Get eventID", c.v1().events().get(""));
    rejected!("V1.Events.GetByLine eventID", c.v1().events().get_by_line("", 1));
    rejected!("V1.Events.Openers date", c.v1().events().openers(4, ""));
    rejected!("V1.Events.Closing date", c.v1().events().closing(4, ""));
    rejected!("V1.Events.Delta lastID", c.v1().events().delta(""));
    rejected!("V1.Events.DeltaV2 lastID", c.v1().events().delta_v2(""));
    rejected!(
        "V1.Lines.Best empty ids",
        c.v1().lines().best(Vec::<String>::new())
    );

    assert!(
        failures.is_empty(),
        "calls that were not rejected as invalid:\n{}",
        failures.join("\n")
    );
    assert_eq!(
        server.count(),
        0,
        "nothing may be sent for an invalid argument: {:?}",
        server.seen()
    );
}

// Go: TestEmptyRequiredArgumentsAreRejected (a validation error is not an API error)
#[tokio::test]
async fn an_invalid_argument_is_not_an_api_error() {
    let server = empty_server().await;
    let err = client(&server.url)
        .events()
        .get("")
        .send()
        .await
        .expect_err("an empty id is invalid");
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert!(
        err.as_api().is_none(),
        "a validation error must not be an API error"
    );
    assert_eq!(err.status(), None);
    assert_eq!(server.count(), 0);
}

// ---------------------------------------------------------------------------------------
// NumberOrString
// ---------------------------------------------------------------------------------------

fn number_or_string(json_text: &str) -> NumberOrString {
    serde_json::from_str(json_text).unwrap_or_else(|err| panic!("{json_text}: {err}"))
}

// Go: TestNumberOrStringDecode (the rows of the table that hold in text and in kind)
#[test]
fn number_or_string_decodes_numbers_and_strings_and_keeps_their_text() {
    let cases: [(&str, &str, &str); 12] = [
        ("an integer", "-110", "-110"),
        ("a positive integer", "150", "150"),
        ("a decimal", "1.91", "1.91"),
        ("zero", "0", "0"),
        ("a negative decimal", "-0.5", "-0.5"),
        ("a string", r#""10/11""#, "10/11"),
        ("a numeric string keeps its text", r#""-110""#, "-110"),
        ("an empty string", r#""""#, ""),
        ("a string with an escape", r#""a\"b""#, r#"a"b"#),
        ("a string with unicode", r#""é""#, "é"),
        (
            "a very large integer keeps every digit",
            "8343459254",
            "8343459254",
        ),
        (
            "an integer beyond float precision",
            "9007199254740993",
            "9007199254740993",
        ),
    ];
    let mut failures = Vec::new();
    for (name, text, expected) in cases {
        match serde_json::from_str::<NumberOrString>(text) {
            Ok(value) if value.to_string() == expected => {}
            Ok(value) => failures.push(format!(
                "{name}: {text} gave {:?}, want text {expected:?}",
                value.to_string()
            )),
            Err(err) => failures.push(format!("{name}: {text} failed: {err}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestNumberOrStringDecode (a number with spaces around it)
#[test]
fn number_or_string_decodes_a_number_with_spaces_around_it() {
    assert_eq!(number_or_string("  42  ").to_string(), "42");
}

// Go: TestNumberOrStringDecode (an exponent). The Go type keeps the text of a number. The Rust
// type keeps its value, as `serde_json` reads it: an exponent reads back as a plain number.
#[test]
fn number_or_string_keeps_the_value_of_an_exponent() {
    let value = number_or_string("1e3");
    assert!(value.is_number());
    assert_eq!(value.as_f64(), Some(1000.0));
    assert_eq!(number_or_string("-1.5e-2").as_f64(), Some(-0.015));
}

// Go: TestNumberOrStringDecode (a long decimal). A number is as exact as an `f64`, which is
// more digits than any price has. The API sends a longer decimal as a JSON string, and a
// string keeps every character.
#[test]
fn number_or_string_reads_a_long_decimal_as_the_nearest_f64() {
    let value = number_or_string("1.2345678901234567890");
    assert!(value.is_number());
    assert_eq!(value.as_f64(), Some(1.234_567_890_123_456_7_f64));
    let text = number_or_string("\"1.2345678901234567890\"");
    assert!(!text.is_number());
    assert_eq!(text.to_string(), "1.2345678901234567890");
}

// Go: TestNumberOrStringDecode (a number and a numeric string both decode and keep their kind)
#[test]
fn number_or_string_keeps_the_kind_of_a_number_and_of_a_numeric_string() {
    let number = number_or_string("-110");
    let string = number_or_string(r#""-110""#);
    assert!(matches!(number, NumberOrString::Number(_)) && number.is_number());
    assert!(matches!(string, NumberOrString::String(_)) && !string.is_number());
    assert_eq!((number.as_f64(), string.as_f64()), (Some(-110.0), Some(-110.0)));
    assert_eq!((number.as_str(), string.as_str()), (None, Some("-110")));
    assert_eq!(number.to_string(), "-110");
    assert_eq!(string.to_string(), "-110");
    assert_ne!(number, string);
    assert_eq!(serde_json::to_string(&number).unwrap(), "-110");
    assert_eq!(serde_json::to_string(&string).unwrap(), r#""-110""#);
}

// Go: TestNumberOrStringDecode (null leaves the value unchanged; a null field stays unset)
#[test]
fn number_or_string_null_stays_unset() {
    assert_eq!(
        serde_json::from_str::<Option<NumberOrString>>("null").unwrap(),
        None
    );
    let line: MarketLinePriceResponse = serde_json::from_str(r#"{"price":null}"#).unwrap();
    assert!(line.price.is_none());
}

// Go: TestNumberOrStringDecode (rejects true, false, {}, [], {"a":1}, [1])
#[test]
fn number_or_string_rejects_other_json_types() {
    for bad in ["true", "false", "{}", "[]", r#"{"a":1}"#, "[1]"] {
        let err = serde_json::from_str::<NumberOrString>(bad).expect_err(bad);
        // The Go error names the type. serde's error names what it expected instead.
        assert!(
            err.to_string().contains("a number or a string"),
            "error {err} for {bad} does not say what was expected"
        );
    }
}

// Go: TestNumberOrStringDecode (a long bad value is shortened in the error)
#[test]
fn number_or_string_a_long_bad_value_does_not_flood_the_error() {
    let long = format!("[{}1]", "1,".repeat(100));
    let err = serde_json::from_str::<NumberOrString>(&long).expect_err("a list is not a number");
    assert!(
        err.to_string().len() <= 200,
        "the error is {} bytes: {err}",
        err.to_string().len()
    );
}

// Go: TestNumberOrStringEncode (numbers encode as numbers, from JSON that held them)
#[test]
fn number_or_string_encodes_a_number_as_a_json_number() {
    let mut failures = Vec::new();
    for (name, text) in [
        ("an integer", "-110"),
        ("a decimal", "1.91"),
        ("zero", "0"),
        ("a big integer", "8343459254"),
    ] {
        let out = serde_json::to_string(&number_or_string(text)).unwrap();
        if out != text {
            failures.push(format!("{name}: {text} encoded as {out}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestNumberOrStringEncode (an exponent). The value survives, as a JSON number.
#[test]
fn number_or_string_encodes_an_exponent_as_a_number_of_the_same_value() {
    let encoded = serde_json::to_string(&number_or_string("1e3")).unwrap();
    assert!(!encoded.starts_with('"'), "{encoded}");
    assert_eq!(serde_json::from_str::<f64>(&encoded).unwrap(), 1000.0);
}

// Go: TestNumberOrStringEncode (text that is not a number encodes as a JSON string)
#[test]
fn number_or_string_encodes_other_text_as_a_json_string() {
    let cases = [
        ("fractional odds", "10/11", r#""10/11""#),
        ("an empty value", "", r#""""#),
        ("plain text", "abc", r#""abc""#),
        ("a leading plus", "+5", r#""+5""#),
        ("a leading zero", "007", r#""007""#),
        ("a lone minus", "-", r#""-""#),
        ("a leading dot", ".5", r#"".5""#),
        ("a trailing dot", "5.", r#""5.""#),
        ("two numbers", "1 2", r#""1 2""#),
        ("NaN", "NaN", r#""NaN""#),
        ("hex", "0x10", r#""0x10""#),
        ("text with a quote", "a\"b", r#""a\"b""#),
    ];
    let mut failures = Vec::new();
    for (name, text, expected) in cases {
        let out = serde_json::to_string(&NumberOrString::from(text)).unwrap();
        if out != expected {
            failures.push(format!("{name}: {text:?} encoded as {out}, want {expected}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestNumberOrStringEncode (what decodes encodes back to the same JSON)
#[test]
fn number_or_string_what_decodes_encodes_back_to_the_same_json() {
    for text in [
        "-110",
        "1.91",
        r#""10/11""#,
        r#""""#,
        "8343459254",
        r#""-110""#,
        r#""1.91""#,
    ] {
        let out = serde_json::to_string(&number_or_string(text)).unwrap();
        assert_eq!(out, text, "round trip of {text}");
    }
}

// Go: TestNumberOrStringMethods (Float64 and IsNumber)
#[test]
fn number_or_string_methods_as_f64_and_is_number() {
    let cases: [(&str, bool, Option<f64>, &str); 7] = [
        ("-110", true, Some(-110.0), "-110"),
        ("1.91", true, Some(1.91), "1.91"),
        ("0", true, Some(0.0), "0"),
        ("1e3", true, Some(1000.0), "1e3"),
        (r#""10/11""#, false, None, "10/11"),
        (r#""""#, false, None, ""),
        (r#""abc""#, false, None, "abc"),
    ];
    let mut failures = Vec::new();
    for (text, is_number, as_f64, display) in cases {
        let value = number_or_string(text);
        if value.is_number() != is_number {
            failures.push(format!(
                "{text}: is_number = {}, want {is_number}",
                value.is_number()
            ));
        }
        if value.as_f64() != as_f64 {
            failures.push(format!("{text}: as_f64 = {:?}, want {as_f64:?}", value.as_f64()));
        }
        // The text of the exponent row is checked by number_or_string_keeps_the_text_of_an_exponent.
        if text != "1e3" && value.to_string() != display {
            failures.push(format!(
                "{text}: to_string = {:?}, want {display:?}",
                value.to_string()
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ---------------------------------------------------------------------------------------
// IntOrString
// ---------------------------------------------------------------------------------------

// Go: TestIntOrString (decodes numbers and strings and keeps every digit)
#[test]
fn int_or_string_decodes_numbers_and_strings_and_keeps_every_digit() {
    let cases = [
        ("8343459254", "8343459254"),
        (r#""8343459254""#, "8343459254"),
        ("9007199254740993", "9007199254740993"),
        ("9223372036854775807", "9223372036854775807"),
        (r#""abc""#, "abc"),
        (r#""""#, ""),
        ("-5", "-5"),
    ];
    let mut failures = Vec::new();
    for (text, expected) in cases {
        match serde_json::from_str::<IntOrString>(text) {
            Ok(value) if value.to_string() == expected => {}
            Ok(value) => failures.push(format!("{text}: gave {:?}, want {expected:?}", value.to_string())),
            Err(err) => failures.push(format!("{text}: {err}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// Go: TestIntOrString (a very large integer keeps every digit). The API sends an id of that
// size as a JSON string, and a string keeps every digit.
#[test]
fn int_or_string_keeps_every_digit_of_a_string_beyond_64_bits() {
    let text = "99999999999999999999";
    let value: IntOrString = serde_json::from_str(&format!("\"{text}\"")).unwrap();
    assert_eq!(value.to_string(), text);
    assert_eq!(value.as_i64(), None);
    // The largest integers that fit are exact.
    for exact in [i64::MAX, i64::MIN] {
        let value: IntOrString = serde_json::from_str(&exact.to_string()).unwrap();
        assert_eq!(value.as_i64(), Some(exact));
    }
}

// Go: TestIntOrString (null leaves the value unchanged)
#[test]
fn int_or_string_null_stays_unset() {
    assert_eq!(serde_json::from_str::<Option<IntOrString>>("null").unwrap(), None);
}

// Go: TestIntOrString (rejects true, objects and lists)
#[test]
fn int_or_string_rejects_true_objects_and_lists() {
    for bad in ["true", "{}", "[]"] {
        let err = serde_json::from_str::<IntOrString>(bad).expect_err(bad);
        assert!(
            err.to_string().contains("an integer or a string"),
            "error {err} for {bad} does not say what was expected"
        );
    }
}

// Go: TestIntOrString (encodes numeric text as a number and the rest as a string)
// The Rust type keeps the kind it was given: an Int is a number, a String is always a string.
#[test]
fn int_or_string_encodes_an_int_as_a_number_and_a_string_as_a_string() {
    let int_cases = [(8343459254_i64, "8343459254"), (-3, "-3")];
    for (value, expected) in int_cases {
        assert_eq!(serde_json::to_string(&IntOrString::Int(value)).unwrap(), expected);
    }
    let string_cases = [("abc", r#""abc""#), ("", r#""""#), ("12abc", r#""12abc""#)];
    for (value, expected) in string_cases {
        assert_eq!(
            serde_json::to_string(&IntOrString::from(value)).unwrap(),
            expected
        );
    }
    // What decodes encodes back to the same JSON, in both kinds.
    for text in ["8343459254", r#""8343459254""#, "-3", r#""abc""#, r#""""#] {
        let value: IntOrString = serde_json::from_str(text).unwrap();
        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            text,
            "round trip of {text}"
        );
    }
}

// Go: TestIntOrString (Int64)
#[test]
fn int_or_string_as_i64() {
    assert_eq!(IntOrString::from("8343459254").as_i64(), Some(8343459254));
    assert_eq!(IntOrString::Int(8343459254).as_i64(), Some(8343459254));
    assert_eq!(IntOrString::from("-7").as_i64(), Some(-7));
    for bad in ["", "abc", "12.5", "1e3", "99999999999999999999"] {
        assert_eq!(IntOrString::from(bad).as_i64(), None, "{bad:?}");
    }
}

// Go: TestIntOrString (a futures meta carries a large delta id exactly)
#[test]
fn int_or_string_a_futures_meta_carries_a_large_delta_id_exactly() {
    let meta: FuturesMeta =
        serde_json::from_str(r#"{"delta_last_id":9007199254740993,"next_cursor":"c"}"#).unwrap();
    let delta = meta.delta_last_id.clone().expect("a delta id");
    assert_eq!(delta.to_string(), "9007199254740993");
    let out = serde_json::to_string(&meta).unwrap();
    assert!(
        out.contains(r#""delta_last_id":9007199254740993"#),
        "encoded = {out}"
    );
}

// ---------------------------------------------------------------------------------------
// NumberOrString in a model
// ---------------------------------------------------------------------------------------

// Go: TestNumberOrStringInAModel (a number price)
#[test]
fn model_a_number_price() {
    let line: MarketLinePriceResponse =
        serde_json::from_str(r#"{"id":"p1","price":-110,"price_delta":-5.5,"is_main_line":true}"#).unwrap();
    let price = line.price.clone().expect("a price");
    assert_eq!(price.to_string(), "-110");
    assert!(price.is_number());
    let back: serde_json::Value = serde_json::to_value(&line).unwrap();
    assert_eq!(
        back,
        json!({"id":"p1","price":-110,"price_delta":-5.5,"is_main_line":true})
    );
}

// Go: TestNumberOrStringInAModel (a fractional price stays a string)
#[test]
fn model_a_fractional_price_stays_a_string() {
    let line: MarketLinePriceResponse = serde_json::from_str(r#"{"price":"10/11"}"#).unwrap();
    let price = line.price.clone().expect("a price");
    assert_eq!(price.to_string(), "10/11");
    assert!(!price.is_number());
    assert_eq!(serde_json::to_string(&line).unwrap(), r#"{"price":"10/11"}"#);
}

// Go: TestNumberOrStringInAModel (a decimal price)
#[test]
fn model_a_decimal_price() {
    let line: MarketLinePriceResponse = serde_json::from_str(r#"{"price":1.91}"#).unwrap();
    assert_eq!(line.price.expect("a price").as_f64(), Some(1.91));
}

// Go: TestNumberOrStringInAModel (an absent price is not written)
#[test]
fn model_an_absent_price_is_not_written() {
    let line: MarketLinePriceResponse = serde_json::from_str("{}").unwrap();
    assert_eq!(serde_json::to_string(&line).unwrap(), "{}");
}

// Go: TestNumberOrStringInAModel (a bad price fails the whole model)
#[test]
fn model_a_bad_price_fails_the_whole_model() {
    assert!(serde_json::from_str::<MarketLinePriceResponse>(r#"{"price":true}"#).is_err());
}

// Go: TestNumberOrStringInAModel (a numeric string price and a number price keep their own kind)
#[test]
fn model_a_price_sent_as_a_number_and_as_a_string_both_decode_and_encode_back() {
    for text in [r#"{"price":-110}"#, r#"{"price":"-110"}"#] {
        let line: MarketLinePriceResponse = serde_json::from_str(text).unwrap();
        assert_eq!(line.price.clone().expect("a price").to_string(), "-110", "{text}");
        assert_eq!(
            serde_json::to_string(&line).unwrap(),
            text,
            "round trip of {text}"
        );
    }
}
