# prediction-market-engine

A latency-sensitive cross-venue trading engine in Rust for **Kalshi** and **Polymarket US** prediction markets. It reads both venues' WebSocket market-data feeds directly, matches equivalent markets in-process, and runs two strategies on the same books:

- **Taker-taker arbitrage**: when the combined cost of opposite outcomes across the two venues is below \$1.00 after fees, buy both legs (leg 1 fill-or-kill, leg 2 immediate-or-cancel hedge) and unwind if the hedge misses.
- **Maker-taker quoting**: rest passive `post_only` quotes on Polymarket US and hedge any fill immediately with a Kalshi fill-or-kill order.

The engine is a Rust port of an earlier Python trader and is checked against that implementation with parity fixtures (order requests, signed headers, Discord payloads, daily rollups, and replayed trade streams).

> This repository is a systems-engineering showcase. It is not financial advice, and it is not a turnkey trading system: live order sending requires your own venue accounts, API keys, and configuration.

## Architecture

The hot path is single-threaded: each WebSocket frame is parsed and applied to the local books, then the matcher and decision engine run inline on the same thread, with no queues or locks between feed and decision (`src/feeds.rs`). Slower work (order HTTP posts and cancels, market discovery, prewarm reads, Discord posts, optional wire capture) runs on dedicated worker threads so it never blocks the decision loop.

```
Kalshi WS ─┐                                   ┌─ live/kalshi.rs  (FOK / IOC, Ed25519 or RSA-PSS)
           ├─ kbook / pmbook ─ matcher ─ engine ┤
PM US WS ──┘        │             │            └─ live/pm.rs      (IOC only, Ed25519)
                    └──────── maker.rs (quote state machine) ── live/maker_worker.rs (off-loop post/cancel)
```

### Modules

| Module | Responsibility |
|---|---|
| `src/main.rs` (`pmr`) | Process entry point. Modes: `paper` (simulated fills), `dry` (every live pre-trade check plus the exact signed request bytes, nothing sent), `live` (real orders). |
| `src/feeds.rs` | Read-only venue WebSocket connections, reconnect with exponential backoff, sequence-gap recovery, and the Polymarket US private order-stream loop (25 s pings, 60 s silence watchdog, fail-closed disconnect notification). |
| `src/kbook.rs`, `src/pmbook.rs` | Local Kalshi and Polymarket US order books. Kalshi frames are parsed with `sonic-rs` into typed structs and prices are kept as integer 1/10000 dollars. `KBook::depth_up_to` sums hedge depth across levels up to the break-even price. `PmBooks` tracks per-connection liveness. |
| `src/matcher.rs`, `src/row.rs` | Pairs equivalent markets from a matches file and builds best-pair observations ("rows") in-process. |
| `src/engine.rs` | Decision engine for taker entries, hedges, chases, and live exits/unwinds. Uses row time as its clock so replay and live behave the same. |
| `src/maker.rs` | Maker-taker quote state machine. Consumes book snapshots and private order events and emits `MakerAction` commands (`PostOrder`, `CancelOrder`, `CancelAll`, `HedgeFill`, `UnwindSublot`, `VerifyOrder`) without blocking the event loop. |
| `src/fees.rs`, `src/pyfmt.rs` | Venue fee models with the venues' rounding rules (Kalshi taker fee rounded up to \$0.0001; Polymarket US taker fee banker's-rounded to the cent), plus Python-compatible number formatting for parity. |
| `src/risk.rs` | Venue risk limits as pure functions over explicit state: leg caps, unwind loss cap, shared daily loss and unhedged exposure across both venues, 1 order/s slot, daily order caps, price collars, kill-file rule. |
| `src/orders.rs`, `src/sign.rs` | Pre-built order request templates and request signing (Kalshi Ed25519 or RSA-PSS; Polymarket US Ed25519). Keys are read once, never printed, and hidden from `Debug`. |
| `src/live/` | Live order clients and transport: keep-alive HTTP/1.1 over TLS with `TCP_NODELAY` and hard per-request deadlines (`http.rs`), Kalshi and Polymarket US clients (`kalshi.rs`, `pm.rs`), venue executor (`liveexec.rs`), persisted state and write-ahead pending journal (`pstate.rs`), off-loop maker post/cancel workers (`maker_worker.rs`), PM market-metadata prewarm (`prewarm.rs`), read-only private order-stream observer (`pm_priv_obs.rs`), fake clock (`clock.rs`), and loopback mock venues (`mock.rs`). |
| `src/discovery.rs`, `src/lifecycle.rs` | Mid-run market discovery off the hot path, including Kalshi `market_lifecycle_v2` events on their own connection and thread. |
| `src/notify.rs` | Discord alerts for live mode only, posted from a worker thread through a bounded queue so enqueueing never blocks trading. Webhook URLs are read from files at runtime and redacted from logs. |
| `src/exec.rs`, `src/ipc.rs`, `src/streamcsv.rs`, `src/bookidx.rs` | Dry-run executor, JSON-lines event sinks, and replay-only CSV/book readers. |
| `src/wire_capture.rs` | Optional diagnostic capture, off by default, with recursive redaction of sensitive fields and a bounded non-blocking channel. |

### Binaries

| Binary | Purpose |
|---|---|
| `pmr` | The trading engine (paper / dry / live). |
| `pmr-replay` | Replays the engine over recorded stream CSVs (plain or gzip) and writes trades and skip counters. |
| `pmr-bench` | Offline hot-path benchmark from Kalshi WS frame to signed order bytes, using synthetic frames and throwaway keys. |
| `pmr-disc-bench` | Offline A/B microbenchmark of discovery off vs on. |
| `pmr-maker-shadow` | Passive maker-taker shadow engine with no order capability and no network sockets. |
| `pmr-demo-check` | Kalshi DEMO environment validation, hard-coded to the demo host. |
| `pmr-flat-check`, `pmr-open-orders`, `pmr-order-info` | Read-only account/order inspection tools (live feature). |
| `pmr-sell-once` | Manual one-off close of a single Kalshi position (live feature). |
| `pmr-discord-test` | Sends one test Discord post through the live notifier. |

## Key engineering highlights

- **Single-threaded hot path.** Feed parsing, book updates, matching, and decisions happen inline on one thread; order HTTP, cancels, discovery, and notifications are moved to worker threads.
- **Fee-aware maker pricing.** `target_pm_maker_px` solves for the highest Polymarket US bid that keeps the pair edge after the Kalshi taker fee, using the true per-contract fee (rounded up to \$0.0001) rather than the whole-cent maximum fee, which avoids a hidden double-rounding loss of up to 1 cent.
- **1-tick spread join alignment.** `entry_quote_px` penny-improves the best bid up to the target price, but joins the best bid instead when a 1-tick spread means improving would touch the ask. Entry, outbid repricing, and the Kalshi depth limit share this function so they price the same quote.
- **Outbid reprice/evict with anti-churn pacing.** A resting quote that is strictly outbid is repriced if stepping up still clears the minimum edge, otherwise evicted. Repricing waits for a minimum rest time (4 s), uses a short 1 s re-quote cooldown, allows at most 3 reprices per market per 60 s, and allows at most one outbid cancel per second across all markets so repricing never crowds out adverse cancels.
- **Connection-level WebSocket liveness.** Book freshness for maker quotes is judged per connection rather than per market, so a quiet market on a healthy connection is not treated as stale. On disconnect, `PmBooks::on_disconnect` clears every top that arrived on that connection, and a reconnect requires fresh tops.
- **CancelAll-first emergency cancels.** Circuit-breaker and private-WebSocket-disconnect handling emit `CancelAll` before per-order cancels, with the per-order cancels kept as a fallback.
- **One in-flight quote.** At most one maker quote may be in `Submitting` (or `Unknown`) state at a time.
- **Dedicated cancel path.** `pm-maker-cancel` uses its own thread and keep-alive TLS connection so urgent cancels never wait behind a slow order post; the post worker enforces the 1/s entry limit and drops stale queued posts.
- **Fail-closed order handling.** Ambiguous order outcomes are never resent: the clients look up evidence (open orders, recent trades, order status) and adopt the order or trip the kill file and stop. A pending journal is written before order bytes leave the process. Fill-or-kill on Polymarket US is refused before any request.
- **Ambiguous IOC reply verification.** An unclear Polymarket US IOC create reply is treated as a clean zero fill only with positive proof of a terminal state with zero filled, from `GET /v1/order/{id}` or a separate read-only private order-stream observer thread; every other case stays fail-closed.
- **Layered live gates.** Order sending requires a build with the `live` cargo feature (the TLS order path does not exist otherwise), the `--live` flag, live mode in config, arm files, loaded keys, no kill file, and no unresolved journal entries.
- **Risk limits shared across venues.** Daily losses and unhedged exposure are tracked jointly for Kalshi and Polymarket US, with per-leg caps including fees, an unwind loss cap, a stepped maker unwind ladder (1/3/6/10 cents), and hard maker ceilings (15 open orders, \$30 open).
- **Deterministic simulation and parity tests.** Timing rules sit behind a clock trait with a fake clock; loopback mock venues verify request signatures and script failures, timeouts, and dropped connections; parity fixtures compare results, request bytes, signed headers, and notification payloads against the reference Python implementation; replay fixtures drive the engine over recorded streams.

## Configuration

The engine is configured with a JSON file (`--config`). `spec-py-snapshot/config.json` is the reference configuration used by the tests; its paths are neutral placeholders such as `C:\pm-engine\pm-shadow\...`. Unknown keys are ignored and missing keys take defaults.

Main groups:

- Engine: `mode`, `min_edge`, `leg_cap_usd`, `unwind_cap_usd`, `daily_loss_limit_usd`, `entry_cutoff_min`, `live_max_row_age_s`, `feed_gate`, `kfeed_*`.
- Venues (`kalshi`, `pm_us`): `live_enabled`, `arm_file`, `state_dir`, `kill_file`, key file paths (`key_id_path`, `private_key_path` / `secret_key_path`), `orders_per_s`, `max_orders_per_day`, `collar_ticks`, `http_timeout_s`.
- Maker (`maker`): `enabled`, `dry_run` (default `true`), `min_edge_pct`, `max_order_usd`, `max_open_orders`, `max_open_usd`, `min_kalshi_depth_mult`, `cancel_before_expiry_s`.
- Alerts: `live_discord_webhook_file`, `miss_discord_webhook_file`, `live_ping_user_id` (placeholder `000000000000000000` in the reference config).

Secrets are never stored in the repository. API keys and webhook URLs are read at runtime from files named in the config.

Environment variables (all optional):

| Variable | Purpose |
|---|---|
| `PMR_WIRE_CAPTURE_PATH=/tmp/pm-engine/wire-capture.jsonl` | Enables the redacted diagnostic wire capture; unset means disabled. |
| `PMR_BENCH_QAGE=<ms>` | `pmr-bench`: enable the PM quote-age check with the given limit. |
| `PMR_LAT_K_MS`, `PMR_LAT_P_MS`, `PMR_LAT_READ_MS` | Mock-venue latency benchmark: simulated venue time per request. |

Run the engine:

```
pmr --config config.json --matches stream-matches.json --mode paper
pmr --config config.json --matches stream-matches.json --mode dry
cargo build --release --features live
pmr --config config.json --matches stream-matches.json --mode live --live
```

## Building and testing

Requires Rust 1.85 or newer.

```
cargo build --release
cargo test                  # default features
cargo test --features live  # includes the live order path
cargo test --features "live mock"
```

The test suite covers risk limits, fee rounding, books and liveness, discovery and lifecycle, the maker state machine, live order clients against scripted responses and loopback mock servers, engine behavior on fixture streams, and notification parity. Tests use only loopback servers and synthetic keys; no venue or Discord endpoint is contacted.

Benchmarks (offline, synthetic data):

```
cargo run --release --bin pmr-bench
cargo run --release --example maker_tick_bench
```

## Repository layout

```
src/                 engine, books, strategies, live clients
src/bin/             pmr and helper tools
examples/            maker tick latency benchmark
tests/               integration tests and parity fixtures
realdata/            public market catalog snapshots used by discovery tests
spec-py-snapshot/    reference configuration used by tests
```

## Disclaimer

This project is published as a systems-engineering portfolio piece. Nothing here is financial, investment, or trading advice. Trading prediction markets involves risk of loss, and anyone running this code is responsible for complying with the venues' terms and applicable regulations.
