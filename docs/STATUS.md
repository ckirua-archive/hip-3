# HIP-3 implementation status

**Status date:** 2026-07-19  
**Branch:** `feat/clickhouse-schema`  
**Commit:** `c7aad33`  
**Pull request:** [#2](https://github.com/arathi-mercat/hip-3/pull/2)

## What is implemented

The repository currently provides the public market-data and persistence slice of the HIP-3 engine:

- Rust crates for shared types, feed runtime, public WebSocket handling, journaling, and ClickHouse persistence.
- Metadata discovery for HYPE perpetual, HYPE spot, and non-delisted HIP-3 perpetual markets.
- Normalized subscriptions for `allMids`, `allDexsAssetCtxs`, `activeAssetCtx`, `l2Book`, and `trades`.
- Length-prefixed MessagePack TCP delivery of normalized feed events.
- Per-session subscription ownership, acknowledgement tracking, rejection handling, reconnect backoff, and desired-set replay.
- Pacing and burst controls for subscription traffic.
- Interleaved initial subscription writes and inbound WebSocket servicing, preventing reader starvation during large batches.
- HIP-3 identity normalization. Metadata such as `hyna:BASED` is stored internally as `dex = hyna`, `coin = BASED` and emitted on the wire as `coin = hyna:BASED`.
- Bounded append-only journals with timed/size-based flushing.
- Bounded asynchronous ClickHouse JSONEachRow persistence with retries, raw/typed projections, stable `event_id` correlation, checkpoints, and dead-letter structures.
- Deterministic local tests using fixture metadata, in-memory transports, and a loopback ClickHouse HTTP mock.

## Verification completed

The repository's verification record includes:

- `cargo test --workspace` — 78 passed, 1 ignored.
- `cargo clippy --workspace --all-targets -- -D warnings` — passed.
- Isolated deterministic ClickHouse acceptance:
  - `cargo test -p hip3-clickhouse --test writer_integration` — 6 passed.
  - Covers raw/typed projections, shared `event_id` joins, raw-only symbols, replay checkpoints, dead letters, retries, shutdown drain, queue drops, and unaccounted-event reconciliation.
- Journal acceptance: `cargo test -p hip3-journal --test journal_behavior` — 6 passed.
- Live all-channel smoke against Hyperliquid mainnet:
  - 353 subscriptions sent.
  - 1,874 inbound frames serviced during the isolated acceptance run.
  - No reset at the previously failing HIP-3 `hyna:BASED` request.
- Fresh ClickHouse database `hyperliquid_acceptance_20260719`:
  - 213 raw events and 207 mids rows.
  - 0 missing raw-to-mids `event_id` joins.
  - 0 checkpoints and 0 dead letters, as expected for a live-only run.

The local test suite is not a substitute for a production connectivity or durability proof. See [`FEED_RUNTIME.md`](FEED_RUNTIME.md) for the external acceptance queries and operational rules.

## Missing before production readiness

### Merge and deployment

- Merge the open pull request and publish a release artifact.
- Replace deployment placeholders with the target service, filesystem, user, permissions, and secret-management configuration.
- Document rollback and upgrade procedures.

### Long-duration live validation

- Run a multi-hour feed session.
- Force and observe WebSocket reconnects.
- Confirm complete desired-subscription replay after reconnect.
- Validate metadata refresh while live.
- Exercise rejected or unavailable subscriptions without losing healthy channels.

### ClickHouse acceptance

The deterministic persistence gate is isolated from the feed and from external
ClickHouse. Run it with a loopback HTTP mock and serialized test execution:

```sh
cargo test -p hip3-clickhouse --test writer_integration -- --test-threads=1 --nocapture
```

Its exact evidence matrix covers one raw row and the expected typed rows for
every normalized `FeedEvent` projection, including raw-only
`SymbolsSnapshot`/`SymbolsDiff`, and verifies shared `event_id` joins.
It also covers replay checkpoint advancement/resume, malformed replay
dead-lettering, transient retry, permanent failure/dead-letter behavior,
shutdown draining, queue overflow/drop statistics, and no-unaccounted-event
reconciliation. Durable replay dead-lettering advances the replay checkpoint;
live failures are accounted as dead letters without journal checkpoints.

This mock command is not a real ClickHouse smoke test. Production acceptance
still requires running the feed against the authorized ClickHouse endpoint and
executing the raw/typed count, `event_id` join, checkpoint, dead-letter, and
reconciliation queries in [`FEED_RUNTIME.md`](FEED_RUNTIME.md).

### Operations

- Add production metrics export and alerting for stale data, reconnects, subscription rejects, queue saturation, journal drops, and ClickHouse failures.
- Define readiness/health behavior for the deployed service.
- Define journal and ClickHouse retention, partition TTL, and schema migration policies.

### Outside the current scope

This repository does not currently include a private OMS, signing, account state, strategy process, or live order execution. Those components must remain separate from the public feed if added later. No live order submission is enabled by this implementation.

## Runtime entry points

- Runtime configuration: [`FEED_RUNTIME.md`](FEED_RUNTIME.md)
- Feed environment example: [`../deploy/hip3-feed.env.example`](../deploy/hip3-feed.env.example)
- Feed service placeholder: [`../deploy/hip3-feed.service`](../deploy/hip3-feed.service)
