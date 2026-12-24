# Contributing

Thanks for helping improve the TheRundown Rust SDK.

## Where to report what

- A bug in this SDK, or a missing or wrong type: [open an issue](https://github.com/TheRundown/therundown-rust/issues) with the SDK version, your Rust version (`rustc --version`) and a short program that shows the problem.
- A question about the API, your plan or your account: support@therundown.io.
- A security problem: email support@therundown.io. Please do not open a public issue for it.

Never put an API key in an issue, a pull request, a test or a log. If a key was exposed, rotate it in your [dashboard](https://therundown.io/api).

## Setup

You need Rust 1.88 or later. To change generated code you also need Python 3.9 or later with PyYAML.

```sh
git clone https://github.com/TheRundown/therundown-rust.git
cd therundown-rust
cargo test
```

## Everyday commands

```sh
cargo test                                 # unit, integration and doc tests (no network)
cargo clippy --all-targets -- -D warnings  # static checks
cargo fmt --check                          # formatting check
cargo doc --no-deps                        # rustdoc check
```

The default test suite uses fixtures and local HTTP and WebSocket servers. It never calls the API and needs no key.

### Live checks

The live smoke test and the examples call the real API. They read data and use a small number of data points. The stream checks need a plan with WebSocket access and open one connection at a time.

```sh
THERUNDOWN_API_KEY=... cargo test --test smoke -- --ignored
THERUNDOWN_API_KEY=... cargo run --example quickstart
```

## Project layout

| Path | What it holds |
| --- | --- |
| `src/client.rs`, `src/transport.rs`, `src/error.rs`, `src/response.rs`, `src/pagination.rs`, `src/query.rs`, `src/values.rs`, `src/macros.rs` | The client: builder, requests, retries, errors, pagination. Written by hand. |
| `src/stream/mod.rs`, `src/stream/connection.rs`, `src/stream/messages.rs`, `src/stream/multiplexed.rs` | The WebSocket streams. Written by hand. |
| `src/models.rs`, `src/enums.rs`, `src/stream/payloads.rs`, `src/resources/` | Generated from the OpenAPI description. Do not edit by hand. Each starts with a "Code generated" line. |
| `tests/contract.rs`, `tests/data/` | Generated test data: one sample call per operation, response fixtures and captured stream frames. |
| `examples/` | Complete programs. Every Rust block in the README is taken from one of them, and `tests/readme.rs` checks that. |
| `tests/smoke.rs` | The live smoke test (`#[ignore]` by default). |
| `codegen/` | The generator: the pinned OpenAPI description (`codegen/spec/openapi.yaml`), naming rules and the Rust emitter. See `codegen/README.md`. |

## Changing generated code

Models, enums, parameter builders and resource methods come from `codegen/spec/openapi.yaml`. To change them, change the generator or its inputs in `codegen/`, then run:

```sh
scripts/generate.sh
cargo test
```

When the API returns a field the OpenAPI description lacks, add it to `codegen/patches.yaml` with a note on how it was confirmed. The generator fails when a patch is no longer needed, so patches do not go stale.

## Pull requests

- Keep each pull request to one change, with tests that fail without it.
- Run `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check` and `cargo doc --no-deps` before you push.
- Add a line to `CHANGELOG.md` under an `Unreleased` heading for anything a user would notice.
- Response fields stay `Option`s and unknown fields stay ignored, so an API addition never breaks an existing integration.
- Public enums and structs stay `#[non_exhaustive]` where appropriate so adding fields or variants is non-breaking.
- The crate supports Rust 1.88, so keep new language and library features within what Rust 1.88 supports.
- Keep `#![forbid(unsafe_code)]` and `#![warn(missing_docs)]` intact.
- When you change a README example, change the program in `examples/` that it comes from.

## Releases

Maintainers release by updating `version` in `Cargo.toml`, `CHANGELOG.md` and the install lines in the README, tagging `vX.Y.Z` on `main` and publishing a GitHub release for that tag. The `Publish` workflow tests the crate and publishes it to crates.io. A published tag is never moved or deleted.
