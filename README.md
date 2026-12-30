# TheRundown Rust SDK

[![CI](https://github.com/TheRundown/therundown-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/TheRundown/therundown-rust/actions/workflows/ci.yml)
[![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](https://www.rust-lang.org)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

The official Rust SDK for [TheRundown](https://therundown.io) sports data API: real-time odds from 30+ books, scores, schedules, player props, futures and live WebSocket streams.

- Every REST endpoint of the API, V2 and legacy V1, with typed request builders and `serde` models
- Idiomatic async Rust (`tokio`, `reqwest`, `rustls`, `#![forbid(unsafe_code)]`, `thiserror` errors, `futures_util::Stream` support for pagination and WebSockets)
- Live WebSocket streams with typed `StreamMessage` variants, heartbeat watchdog, automatic reconnect and resubscribe
- Retries with exponential backoff and jitter, timeouts, and typed errors
- Usage and rate-limit headers on every response
- Pure Rust TLS (`rustls`), no OpenSSL required. Rust 1.88 and later

Full API documentation: [docs.therundown.io](https://docs.therundown.io)

## Install

Add the crate to your `Cargo.toml`:

```toml
[dependencies]
therundown = "2.0.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Or run `cargo add therundown` to add the [crate from crates.io](https://crates.io/crates/therundown).

## Quickstart

1. Get an API key at [therundown.io/api](https://therundown.io/api).
2. Put it in the `THERUNDOWN_API_KEY` environment variable.
3. Make your first call:

```rust
use std::time::{SystemTime, UNIX_EPOCH};

use therundown::Client;

const OFFSET: i64 = 300; // minutes behind UTC: US Eastern standard time

#[tokio::main]
async fn main() -> therundown::Result<()> {
    let client = Client::new()?; // reads THERUNDOWN_API_KEY

    // Today's NBA games with moneyline, spread and total main lines from two sportsbooks.
    let response = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1, 2, 3])
        .affiliate_ids([19, 23])
        .main_line(true)
        .send()
        .await?;

    for event in &response.data.events {
        let mut away = "";
        let mut home = "";
        for team in &event.teams {
            if team.is_away == Some(true) {
                away = team.name.as_deref().unwrap_or("");
            }
            if team.is_home == Some(true) {
                home = team.name.as_deref().unwrap_or("");
            }
        }
        println!("{away} at {home}, {}", event.event_date.as_deref().unwrap_or(""));

        for market in &event.markets {
            let market_name = market.name.as_deref().unwrap_or("");
            for participant in &market.participants {
                let participant_name = participant.name.as_deref().unwrap_or("");
                for line in &participant.lines {
                    let selection = format!("{participant_name} {}", line.value.as_deref().unwrap_or(""));
                    for (affiliate_id, price) in &line.prices {
                        if let Some(value) = &price.price {
                            println!(
                                "  {market_name} | {} | book {affiliate_id}: {value}",
                                selection.trim()
                            );
                        }
                    }
                }
            }
        }
    }

    if let Some(used) = response.meta.data_points() {
        println!("Data points used by this call: {used}");
    }
    Ok(())
}

/// Today's date at that offset, as YYYY-MM-DD.
fn today() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let z = (now.as_secs() as i64 - OFFSET * 60) / 86_400 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}
```

`offset` is in minutes behind UTC. With 300 the day starts at 05:00 UTC, which is midnight Eastern standard time. Without it the day starts at midnight UTC, and an evening game in the United States is usually on the next date. Take the date with the same minutes subtracted, as `today` does above.

Sport IDs, sportsbook (affiliate) IDs and market IDs are listed in the [reference tables](https://docs.therundown.io/reference/sports), and the SDK can fetch them too: `client.sports().list()`, `client.reference().affiliates()` and `client.markets().list()`.

Every snippet below is taken from a complete program in [`examples/`](examples), which you can run with `cargo run --example quickstart` and so on.

## Calls

The client groups the endpoints by resource: `client.sports()`, `client.events()`, `client.markets()`, `client.odds()`, `client.futures()`, `client.promotions()`, `client.teams()`, `client.players()`, `client.stats()`, `client.reference()` and `client.public()`. The legacy V1 endpoints are under `client.v1()`, and the WebSocket streams under `client.stream()`.

Every method has the same shape:

- Required arguments go on the method itself (`client.events().list(4, date)`).
- Optional parameters and per-call overrides (`.timeout(...)`, `.max_retries(...)`, `.header(...)`, `.query(...)`) are chained on the request builder.
- `.send().await` makes the call and returns `therundown::Result<Response<T>>`.

Create one `Client` and clone it cheaply across tasks. `Client` is `Clone + Send + Sync` and shares its connection pool.

## Authentication

The client reads the key from `Client::with_api_key`, `Client::builder().api_key(...)` or, when that is left out, from the `THERUNDOWN_API_KEY` environment variable.

```rust
    // Pass the key yourself, for example from your own secret store.
    let key = std::env::var("MY_RUNDOWN_KEY")
        .or_else(|_| std::env::var("THERUNDOWN_API_KEY"))
        .unwrap_or_else(|_| "your-api-key".to_string());
    let client = Client::with_api_key(key)?;
    println!("{}", client.has_api_key()); // true; the key itself is never exposed
```

By default the key travels in the `X-TheRundown-Key` request header. The API also accepts it as a `key` query parameter, which you can select with `.query_auth(true)`:

```rust
    // Send the key as the key query parameter, not as a header.
    let client = Client::builder().query_auth(true).build()?;
    let sports = client.sports().list().send().await?;
    println!("{} sports", sports.data.sports.len());
```

Keep the key on your server. Do not ship it in client-side code, and do not commit it. The SDK never logs the key and removes it from error messages, `Debug` output and URLs. A few endpoints, such as `client.sports().list()` and the `client.public()` resource, need no key at all.

## Responses

Every call returns a `Response<T>`: the decoded `data`, and `meta` (`ResponseMeta`) describing the HTTP exchange and usage headers:

```rust
    let response = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1])
        .main_line(true)
        .send()
        .await?;

    println!("{} events", response.data.events.len());
    println!("{}", response.meta.status()); // 200
    println!("{:?}", response.meta.request_id()); // an id to quote to support
    println!("{:?}", response.meta.tier()); // your plan
    if let Some(used) = response.meta.data_points() {
        println!("{used}"); // data points this call used
    }
    println!(
        "{:?} of {:?} left this {:?}",
        response.meta.data_points_remaining(),
        response.meta.data_points_limit(),
        response.meta.data_points_period()
    );
    if let Some(per_second) = response.meta.rate_limit() {
        println!("{per_second}"); // requests per second for your key
    }
    println!("{:?}", response.meta.header("content-type")); // every header is available
    println!("{} bytes of JSON", response.meta.body().len()); // the response body as it arrived
```

Response fields are `Option`s because the API leaves out fields that have no value, and a missing score is not a score of 0. Lists and maps decode to empty `Vec` and `HashMap` values when omitted or `null`:

```rust
    // Response fields are Options because the API leaves out fields that have no value.
    for event in &response.data.events {
        let id = event.event_id.as_deref().unwrap_or("");
        if let Some(score) = &event.score {
            println!(
                "{id} {:?} {:?} {:?}",
                score.event_status, score.score_away, score.score_home
            );
            if score.score_home.is_none() {
                println!("  no home score yet");
            }
        }
    }
```

A field this version of the SDK does not know yet is ignored during deserialization and stays in `response.meta.body()`, so an API addition never breaks your code. Prices are a `therundown::NumberOrString`, because the `odds_format` parameter decides whether the API sends a number or a string. Its `to_string()`, `as_f64()` and `as_str()` methods give you either form.

## +EV (positive expected value)

Compare a prematch price with fair odds estimated from independent sportsbooks. These calls require an Ultra plan or higher.

- Use `client.odds().dislocations` for an event ID in the query.
- Use `client.odds().dislocations_for_event` for an event ID in the path.
- Use `client.odds().dislocations_by_date` to scan a sport on one date.

The API returns the estimated percentage return in `ev_pct` and the difference between fair and implied probability in `dislocation_bps` (basis points). The method names and the `dislocations` response field stay the same.

## Pagination

Endpoints that page have an `.items()` method that returns a `Paginator<T>` and fetches pages as you go (it also implements `futures_util::Stream`):

```rust
    // Every NFL futures competition, fetched 25 at a time.
    let mut competitions = client.futures().list(2).limit(25).items();
    while let Some(competition) = competitions.next().await {
        let competition = competition?;
        println!(
            "{} {} {} markets",
            competition.event_id.as_deref().unwrap_or(""),
            competition.event_date.as_deref().unwrap_or(""),
            competition.markets.len()
        );
    }
```

Price history (`client.markets().history(event_id).items()`), promotions and the V1 schedule work the same way. `.send().await` returns one page and its cursor if you would sooner page by hand.

## Polling for changes

Load prices once, then ask only for what changed since. The first call hands you a cursor and each later call hands you the next one:

```rust
    // Load today's NBA moneylines, spreads and totals once, and keep the cursor that comes with
    // them.
    let snapshot = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1, 2, 3])
        .send()
        .await?;
    let meta = snapshot.data.meta.as_ref().ok_or("this response has no meta")?;
    let cursor = meta.delta_last_id.as_ref().ok_or("this response has no cursor")?;

    // Later: what changed since the snapshot. This call takes market IDs as written, so 41, 42
    // and 43 add the live versions of the three markets.
    let mut request = client
        .markets()
        .delta(cursor)
        .sport_id(4)
        .market_ids([1, 2, 3, 41, 42, 43]);
    if let Some(token) = &meta.affiliate_visibility_token {
        request = request.affiliate_visibility_token(token);
    }
    let changes = request.send().await?;

    for change in changes.data.deltas.iter().take(10) {
        let shown = if change.closed_at.is_some() {
            "closed" // a closed line keeps its last price
        } else {
            change.price.as_deref().unwrap_or("-")
        };
        println!(
            "{} {:?} {:?} -> {}",
            change.participant_name.as_deref().unwrap_or(""),
            change.line,
            change.previous_price,
            shown
        );
    }
    println!(
        "more waiting: {}",
        changes
            .data
            .meta
            .as_ref()
            .and_then(|m| m.has_more)
            .unwrap_or(false)
    );
```

A row with `closed_at` reports a line that closed. It still carries the last price.

For the next call pass `delta_last_id` and `affiliate_visibility_token` from `changes.data.meta`. While `has_more` is `Some(true)`, more rows are waiting. If `reset_required` is `Some(true)`, load a fresh snapshot and start from its cursor. Start polling from a snapshot only when `snapshot.meta.data_delay_seconds()` is `Some(0)`. To have changes pushed to you instead, use the [WebSocket streams](#websocket-streams).

## Errors

Every call returns `therundown::Result<T>` (`std::result::Result<T, therundown::Error>`). An error status from the API is `Error::Api(Box<ApiError>)` carrying the status, message, code, request id and `ResponseMeta`. Helper methods answer the common checks without a `match`:

| Method or variant | When |
| --- | --- |
| `err.is_bad_request()` | 400: a parameter is invalid |
| `err.is_authentication()` | 401: the key is missing or not valid |
| `err.is_permission_denied()` | 403: the plan does not include the request |
| `err.is_not_found()` | 404: no such resource |
| `err.is_rate_limit()` | 429: a rate limit or data point limit was reached |
| `err.is_server()` | 500 and above |
| `Error::Connection(ConnectionError)` | no response arrived (network, DNS, TLS); `err.is_timeout()` says whether the attempt timed out |
| `Error::UnexpectedResponse(...)` | the response is not what the API documents, for example not JSON |
| `Error::MissingApiKey` | the call needs a key and the client has none |
| `Error::InvalidArgument(String)` | an argument or option failed validation before any request |

```rust
    match client.events().get("not-a-real-event-id").send().await {
        Ok(_) => println!("no error"),
        Err(err) if err.is_authentication() => println!("Check the API key"),
        Err(Error::Api(api)) if api.status == 429 => {
            println!(
                "Limit reached ({:?}); retry after {:?}",
                api.limit_type, api.retry_after
            );
        }
        Err(Error::Api(api)) => {
            // An unknown event id answers 400 with a message that says so.
            println!("{} {} {:?}", api.status, api.message, api.request_id);
        }
        Err(Error::Connection(conn)) => {
            println!("No response arrived; timed out: {}", conn.timeout);
        }
        Err(err) => println!("{err}"),
    }
```

A 403 also tells you what would unlock the request: `api.feature`, `api.required_tier` and `api.upgrade_url`.

## Retries and timeouts

The client retries a failed call up to 2 times, with exponential backoff and jitter. It retries connection errors, timeouts, 408, 500, 502, 503, 504 and rate-limit 429 responses, and it honors `Retry-After`. It does not retry other 4xx responses or a 429 that reports a daily or monthly data point limit.

Each attempt times out after 30 seconds. Both settings can be changed on `ClientBuilder` or for one call:

```rust
    let client = Client::builder()
        .max_retries(4)
        .timeout(Duration::from_secs(10))
        .retry_initial_delay(Duration::from_millis(250))
        .retry_max_delay(Duration::from_secs(4))
        .build()?;

    // For one call:
    let response = client
        .sports()
        .dates(4)
        .max_retries(0)
        .timeout(Duration::from_secs(5))
        .send()
        .await?;
    println!("{}", response.meta.retries()); // how many retries this response took

    // tokio::time::timeout bounds the whole call, retries and waits included.
    let sports = tokio::time::timeout(Duration::from_secs(20), client.sports().list().send()).await??;
    println!("{} sports", sports.data.sports.len());
```

To customize proxy, TLS or connection pool settings for REST calls, pass a `reqwest::ClientBuilder` to `Client::builder().http_client(...)`.

## WebSocket streams

Streams deliver price changes in real time, with sub-second odds updates. WebSocket access needs an Ultra plan or higher; see [plans](https://therundown.io/pricing/api).

Open a stream, read messages with `stream.next().await` (or `futures_util::StreamExt`) and call `stream.close().await` when you are done. The SDK keeps it connected: it watches for heartbeats, reconnects with backoff after a dropped connection and subscribes again.

### Markets stream

One message per price change, filtered by sport, event, market and sportsbook:

```rust
    let stream = client
        .stream()
        .markets()
        .sport_ids([2, 4])
        .market_ids([1, 2, 3])
        .main_line(true)
        .connect()
        .await?;

    let mut count = 0;
    while let Some(message) = stream.next().await {
        if let StreamMessage::MarketPrice(price) = message? {
            let update = &price.data;
            let shown = if update.closed_at.is_some() {
                "closed" // a closed line keeps its last price
            } else {
                update.price.as_deref().unwrap_or("-")
            };
            println!(
                "{:?} {:?} {:?} {:?} {}",
                update.event_id, update.market_id, update.affiliate_id, update.line, shown
            );
            count += 1;
            if count == 10 {
                break;
            }
        }
    }
    stream.close().await;
```

A closed line keeps its last price, so check `closed_at` first.

When the server may have missed some price updates, this stream delivers a `StreamMessage::MarketsResyncHint` and stays open. Load the current prices over REST. To get every change you missed, read `client.markets().delta(...)` from your checkpoint (see [Catch up on every change](#catch-up-on-every-change)). This stream carries no cursor, so start your checkpoint from a REST events snapshot.

### Multiplexed stream

One connection that carries several subscriptions: `Channel::Markets`, `Channel::Scores`, `Channel::Plays`, `Channel::Stats`, `Channel::Live` and `Channel::Futures`. Ask for a snapshot to receive the current state first, then live updates:

```rust
    let stream = client.stream().multiplexed().connect().await?;

    stream
        .subscribe(
            Channel::Scores,
            SubscriptionParams::new()
                .sport_ids([4])
                .date(today())
                .offset(OFFSET)
                .snapshot(true),
        )
        .await?;
    stream
        .subscribe(
            Channel::Markets,
            SubscriptionParams::new()
                .sport_ids([4])
                .market_ids([1, 2, 3])
                .main_line(true),
        )
        .await?;

    let mut updates = 0;
    while let Some(message) = stream.next().await {
        match message? {
            StreamMessage::EventsSnapshot(snapshot) => {
                println!("snapshot: {} events", snapshot.data.events.len());
            }
            StreamMessage::ScoreDelta(delta) => {
                println!(
                    "score: {:?} {:?} {:?} {:?}",
                    delta.data.event_id,
                    delta.data.score_away,
                    delta.data.score_home,
                    delta.data.display_clock
                );
            }
            StreamMessage::MarketPriceDelta(delta) => {
                let shown = if delta.data.closed_at.is_some() {
                    "closed" // a closed line keeps its last price
                } else {
                    delta.data.price.as_deref().unwrap_or("-")
                };
                println!(
                    "price: {:?} {:?} {:?} {}",
                    delta.data.event_id, delta.data.market_id, delta.data.line, shown
                );
                updates += 1;
                if updates == 10 {
                    break;
                }
            }
            _ => {}
        }
    }
    stream.close().await;
```

`subscribe` returns when the server accepts the subscription and returns `Error::StreamAction` when it refuses, for example because the plan allows no more subscriptions. The returned `Subscription` handle can call `unsubscribe()`, `snapshot()`, `snapshot_with(...)`, `resync()` and `resync_with(...)`.

Good to know:

- **Cancel safety.** `stream.next()` is cancel safe, so you can use it inside `tokio::select!` or `tokio::time::timeout` without losing a message. Dropping a `connect()` or `subscribe()` future cleans up automatically.
- **Reconnects.** After a reconnect the stream sends every subscription again. A `Channel::Plays` subscription resumes from the last play it delivered for each of its events (`event_ids`, or the events of the `resume_plays` you passed). The server sends the plays above that position in their current form; corrections made while you were away are not sent. When the server cannot replay them, it closes the stream with `resume_failed:reconnect_and_retry`, but that reason does not always reach the client. So when two connections in a row end before the subscription's `resume_complete` with no replayed play, except closes the server plans (`server_draining`, `server_shutdown`, `…:reconnect_normally`), the stream subscribes it again without `resume`, with its events in `event_ids`. Once that subscription's `subscribed` arrives, it calls the `on_resume_failed` callback with its `id` and `cursors`: read the plays you missed then, as [When a plays resume fails](https://docs.therundown.io/api-reference/v2/websocket#when-a-plays-resume-fails) describes. A resume needs a position for each event of the subscription, 256 events at most: the later of the one you passed with `resume_plays` and the last play delivered. Until the stream has one for each (before every event has had a play, after a give-up until each event has a new play, and always for a subscription by `sport_ids` only), a reconnect subscribes without `resume`. The plays missed during that disconnect are then not sent, and nothing reports it: read them from REST after such a reconnect. For prices, read `client.markets().delta(...)` from your checkpoint (see [Catch up on every change](#catch-up-on-every-change)).
- **Missed updates.** When the server may have missed some price updates, a `Channel::Markets` or `Channel::Futures` subscription gets a `StreamMessage::ResyncHint` with its `id`, and the connection stays open. Call `stream.resync(&id)` for its current prices; if the server refuses with `resync_cooldown`, load them over REST. Either way you get the current prices, not the changes in between. To get those, read `client.markets().delta(...)` from your checkpoint. `.on_gap(...)` reports a skipped `sub_sequence`, which is a different signal.
- **When a stream ends.** `stream.next().await` yields `Some(Err(..))` once when the stream cannot go on (an `ApiError` for a refused key or plan, `Error::StreamEnded` when the server says not to reconnect, `Error::Connection` when reconnect attempts run out, or `Error::StreamBufferOverflow`), then `None`. A lost connection is not an error: the stream reconnects and `next` keeps waiting.
- **Slow consumers.** Messages wait in a buffer while your loop is busy. If more than 65,536 pile up (`.buffer(...)` changes the limit), the stream ends with `Error::StreamBufferOverflow`. Until then, your prices are late without an error. To check, compare `meta.timestamp_ms`, the time the server published an update in Unix milliseconds, with your clock. See [Check That You Keep Up](https://docs.therundown.io/guides/websocket-streaming#check-that-you-keep-up).
- **Usage.** Pass `.usage_interval(Duration::from_secs(60))` to receive a usage message with your data point totals every 60 seconds.
- **Closing.** `stream.close().await` ends the connection cleanly with close code 1000 and wakes any waiting `next()`. Dropping the stream closes it too. Both `Stream` and `MultiplexedStream` are `Send + Sync` and can be shared across tasks behind an `Arc`.
- **Legacy V1.** `client.stream().v1()` opens the V1 stream for existing integrations.

#### Catch up on every change

A `resync_hint` carries no cursor. The `delta_last_id` on deltas, `resume_complete` and `server_draining` messages, and so `stream.last_delta_id()`, is only a recent position in the feed, and it can be past changes you never received. So keep your own checkpoint, a cursor up to which you have applied every change:

- **To start:** the `meta.delta_last_id` of an events snapshot that reports `X-Data-Delay-Seconds: 0`, or on the multiplexed stream the `delta_last_id` of a `snapshot_complete` once you have applied the whole snapshot.
- **After that:** the `meta.delta_last_id` of the last `client.markets().delta(...)` page you have fully applied. Read on while `meta.has_more` is true, and save each page's changes and its cursor together (see [Polling for changes](#polling-for-changes)).

After a reconnect or a `resync_hint`, read `client.markets().delta(...)` from your checkpoint. Send the [visibility token](https://docs.therundown.io/guides/efficient-polling#send-the-visibility-token) of the snapshot you started from: on the multiplexed stream it is the `affiliate_visibility_token` in the snapshot's `data.meta`. The streams add in-play IDs to the market IDs you subscribe with (for example `41,42,43` to `1,2,3`) unless `include_live` is `false`, but `client.markets().delta(...)` filters market IDs literally. So list the [in-play IDs](https://docs.therundown.io/reference/markets) too, or the read leaves out in-play changes. It also takes at most one sport ID and one event ID. A page's cursor moves past rows that its filters leave out, so keep one checkpoint for each set of filters. Market-delta reads need a plan with zero data delay.

Live updates never move your checkpoint: only a delta page or a whole snapshot that you have applied does. Move it forward with regular delta reads, or the next catch-up has to read through every change since. Not every missed update gets its own hint, so if you need every change, also read from your checkpoint at a steady interval that fits your rate limit, not only when a hint arrives.

If a `resync_hint` arrives while you are already reading from your checkpoint, do not drop it: read on until `meta.has_more` is `false`, then read once more from the cursor of the last page you applied. Do this even if your prices already match, because matching prices do not show that you have every change. If a read fails, the catch-up is still due, so try again later from the same checkpoint.

If you need only the current prices, a fresh snapshot is enough: `resync` or `snapshot` on the multiplexed stream, or a REST snapshot. It does not include the changes in between. See [Catch up on every change](https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change) in the API docs.

The [WebSocket guide](https://docs.therundown.io/guides/websocket-streaming) and the [WebSocket reference](https://docs.therundown.io/api-reference/v2/websocket) describe the protocol, channels and per-plan limits.

## More examples

Best available moneyline price on the home team of an upcoming game, across sportsbooks:

```rust
    let schedule = client
        .events()
        .list(4, today())
        .offset(OFFSET)
        .market_ids([1])
        .main_line(true)
        .event_status(["STATUS_SCHEDULED"])
        .send()
        .await?;
    let Some(event) = schedule.data.events.first() else {
        println!("no upcoming games today");
        return Ok(());
    };
    let event_id = event.event_id.as_deref().unwrap_or_default();
    let home = event.teams.iter().find(|team| team.is_home == Some(true));

    // Without participant_id both teams are ranked together.
    let best = client
        .odds()
        .best_line_for_event(event_id, 1)
        .participant_id(home.and_then(|team| team.team_id).unwrap_or_default())
        .send()
        .await?;
    if let Some(top) = &best.data.best {
        println!(
            "best on {:?}: {:?} at {:?}",
            home.and_then(|team| team.name.as_deref()),
            top.price,
            top.affiliate_name
        );
    }
    for price in &best.data.all {
        println!(
            "{:?} {:?} {:?}",
            price.affiliate_name, price.price, price.updated_at
        );
    }
```

Price history for an event:

```rust
    let history = client
        .markets()
        .history(event_id)
        .market_ids([1])
        .affiliate_ids([19])
        .limit(20)
        .send()
        .await?;
    for change in &history.data.history {
        println!("{:?} {:?} {:?}", change.updated_at, change.line, change.price);
    }
```

Anything the SDK has no method for yet can go through `client.request(method, path)`, which applies the same auth, retries and errors:

```rust
    let response = client
        .request("GET", "/api/v2/sports")
        .send::<SportsOut>()
        .await?;
    println!(
        "{} sports, {} bytes",
        response.data.sports.len(),
        response.meta.body().len()
    );
```

## Requirements

- Rust 1.88 or later. The SDK is tested on Rust 1.88 and on stable.
- `tokio` async runtime. Pure Rust TLS via `rustls` (no OpenSSL dependency).

## Links

- [API documentation](https://docs.therundown.io)
- [Quickstart](https://docs.therundown.io/quickstart)
- [API reference](https://docs.therundown.io/api-reference)
- [Plans and pricing](https://therundown.io/pricing/api)
- [API status](https://therundown.instatus.com)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

Questions about the API or your account: support@therundown.io. Bugs in this SDK: [open an issue](https://github.com/TheRundown/therundown-rust/issues).

## License

[MIT](LICENSE)
