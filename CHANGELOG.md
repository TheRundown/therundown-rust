# Changelog

All notable changes to this crate are recorded in this file. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 2.0.0 - 2026-12-24

The number is 2 because a public field is gone. Every other public name of the crate 1.0.0 from crates.io is still there with the same type. If you use a plays subscription on the multiplexed stream, please upgrade: 1.0.0 can ask for a failed replay again and again, without end (see Fixed). Cargo does not go from 1.0.0 to 2.0.0 by itself, so change the version in your `Cargo.toml`.

### Upgrade from 1.0.0

- `MarketHistoryMeta`, the `meta` of `client.markets().history`, has no `market_id`. The API never sent it.
- A `resync_hint` from a stream arrives as `StreamMessage::ResyncHint` or `StreamMessage::MarketsResyncHint`, no longer as `StreamMessage::Unknown`. If your code looks for it there, add an arm for the new variants. Otherwise it misses the hint without an error.

If you use the tag `v1.0.0` from GitHub, there is more. The crate on crates.io was built one commit after the tag and already had these changes:

- `client.odds().dislocations`, `client.odds().dislocations_for_event` and `client.odds().dislocations_by_date` for the cross-venue dislocations endpoints, with `VenueType` and `DislocationSort` parameter enums and `DislocationRow` / `DislocationsResponse` models.
- `client.odds().sample` for the fixed `GET /api/v2/odds/sample` showcase (`OddsSampleResponse`, zero data points).
- Public odds, schedule and tournament events use the shared types. Every field is still there. If your code names one of the old types, use the new one:

  | Tag `v1.0.0` | Crate 1.0.0 and 2.0.0 |
  |---|---|
  | `PublicOddsScore`, `PublicTournamentScore`, `PublicScheduleEventScore`, `PublicScheduleFinalEventScore`, `PublicScheduleUpcomingEventScore` | `Score` |
  | `PublicOddsSchedule`, `PublicTournamentSchedule`, `PublicScheduleEventSchedule`, `PublicScheduleFinalEventSchedule`, `PublicScheduleUpcomingEventSchedule` | `Schedule` |
  | `PublicOddsTeam`, `PublicOddsNormalizedTeam`, `PublicTournamentTeam`, `PublicTournamentNormalizedTeam`, `PublicScheduleNormalizedTeam`, `PublicScheduleEventNormalizedTeam` | `TeamNormalized` |
  | `PublicOddsConference`, `PublicScheduleConference`, `PublicScheduleEventConference` | `Conference` |
  | `PublicOddsDivision`, `PublicScheduleDivision`, `PublicScheduleEventDivision` | `Division` |

### Added

- `MultiplexedStreamRequest::on_resume_failed` and `ResumeFailure`: the multiplexed stream tells you when it gave up on replaying the plays a plays subscription missed, with the subscription's id and the positions the replay started from. The callback runs once the subscription is live again, so a catch-up from REST can start then.
- `client.markets().history(event_id)` takes a `cursor`, and its `.items()` reads an event's whole price history page by page.
- `client.v1().lines().moneyline(line_id)`, `spread` and `total` read a line's history page by page: they take `.limit()` and `.cursor()`, and the responses have `meta`. While `meta.has_more` is `Some(true)`, send the request again with `.cursor()` set to `meta.next_cursor`.
- `AvailableMarket` has `book_count`: with `.include_counts(true)`, the number of sportsbooks that price the market, from `client.markets().available` and `available_by_date`.
- `resync_hint` is now typed on both streams: `StreamMessage::ResyncHint` (`ResyncHintFrame`) on a multiplexed subscription and `StreamMessage::MarketsResyncHint` (`ResyncHintMessage`) on the markets stream. Before, it arrived as `StreamMessage::Unknown`. It means the server may have missed some price updates, and the connection stays open.
- `DeltaMeta` has `has_more`: while it is `Some(true)` on `client.events().delta`, `client.v1().events().delta` or `client.v1().events().delta_v2`, more changes are waiting. Send the next request right away.
- `StreamMeta` has `timestamp_ms`: when the server published the message, in Unix milliseconds. Compare it with your clock to see whether your program keeps up.

### Changed

- The docs of `last_delta_id()` and of `delta_last_id` on deltas and snapshots no longer suggest resuming the markets delta from a socket cursor. Keep your own checkpoint, as in [Catch up on every change](https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change).
- The descriptions of `offset` say which way it counts: minutes behind UTC, so 300 for US Eastern standard time.
- The `Debug` form of `ResponseMeta` counts the response headers instead of printing them, so an error that `main` returns prints in about 430 characters instead of 1,500. `headers()` still returns them.
- About 450 descriptions of fields and parameters changed. They are the published ones at docs `b64f1aa`. Among them: `line_scope=main` has spreads and totals only for games from September 8, 2026 on, responses that use no data points have no `X-Datapoints` header, a V1 line history page can hold fewer rows than the limit and still have more, and `moneyline` and `spread` of a V1 line can be `None` in college basketball games at a neutral site. The texts of `side_a_dislocation_bps` and `side_b_dislocation_bps` on a consensus exchange were the wrong way round: the fields are the fair probability minus the probability of the exchange's price, so above zero the exchange pays more than the fair price. The text of `client.markets().delta(last_id)` now says to read on while `meta.has_more` is true, even after an empty answer.

### Fixed

- When the server cannot replay the plays a plays subscription missed, it closes the stream with `resume_failed:reconnect_and_retry`. The stream asked for the same replay on every reconnect, without end, and each time it sent the other subscriptions again, whose snapshots cost their data points again. It now gives up when two connections in a row end before the subscription's `resume_complete` with no replayed play, whatever the close reason, because that reason does not always arrive; closes the server plans do not count. It then subscribes again without `resume`, with the events in `event_ids`, and calls the `on_resume_failed` callback.
- A plays subscription made with `resume_plays` asked again for the positions you passed after a reconnect until it had a play of every event, so plays came again, and a replay cut short after some of its plays could repeat without end. It now resumes from the later of your position and the last play delivered, event by event.
- The stream samples and the polling sample in the README, in `examples/` and in the doc comments print `closed` for a line with `closed_at`. A closed line keeps its last price, and the samples printed it as if the line were open. If you copied one, check `closed_at` before you use `price`.
- `.items()` of `client.markets().history(event_id)`, `client.futures().list(sport_id)` and `client.promotions().list()` reads on after an empty page that gives a next cursor. The API can leave a page of an event's price history empty while older rows follow, when your key may see none of that page's rows. The walk ended there and left the older rows out, without an error. It now ends when a page gives no next cursor, or a cursor it already used.

## 1.0.0 - 2026-12-06

First release.

### Added

- `therundown::Client` with a typed async method for every REST endpoint of the API: V2 (`sports`, `events`, `markets`, `odds`, `futures`, `promotions`, `teams`, `players`, `stats`, `reference`, `public`) and legacy V1 (`client.v1()`).
- Typed request builders and typed `serde` response models for every operation, generated from the API's OpenAPI description and checked against live responses. Response fields are `Option`s and unknown fields are ignored so API additions never break callers.
- `Paginator<T>` (reached via `.items()` on cursor-paged requests) implementing both `.next().await` and `futures_util::Stream`.
- API key from `Client::builder().api_key(...)`, `Client::with_api_key(...)` or the `THERUNDOWN_API_KEY` environment variable, sent in the `X-TheRundown-Key` header or, with `query_auth(true)`, as the `key` query parameter. The key is removed from error messages, `Debug` output and URLs.
- Retries with exponential backoff and jitter for connection errors, timeouts, 408, 429 and 5xx responses, honoring `Retry-After`. Configurable for the client and for one call.
- Timeouts for the client and for one call.
- Typed errors (`thiserror::Error`): `Error::Api(Box<ApiError>)` with status, code, message, request id, plan upgrade details and `ResponseMeta`; helper predicates (`is_bad_request`, `is_authentication`, `is_permission_denied`, `is_not_found`, `is_rate_limit`, `is_server`, `is_connection`, `is_timeout`); plus `ConnectionError`, `UnexpectedResponseError`, `Error::MissingApiKey`, `Error::InvalidArgument` and WebSocket stream errors.
- Usage and rate-limit headers on every `Response<T>` (`response.meta.data_points()`, `data_points_remaining()`, `rate_limit()`, `tier()`, `request_id()` and more).
- WebSocket streams: `client.stream().markets()`, `client.stream().multiplexed()` and `client.stream().v1()`, with typed `StreamMessage` variants, heartbeat monitoring, automatic reconnect with backoff, resubscribe after reconnect, play-by-play resume, gap detection and a clean close.
- `client.request(method, path)` for API paths this version of the crate has no method for yet.
- `#![forbid(unsafe_code)]`, Rust 1.88 and later, `tokio` + `reqwest` + `rustls` (no OpenSSL required).
