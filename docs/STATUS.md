# HIP-3 implementation status

**Status date:** 2026-07-20
**Branch:** `phase/production-validation`
**Merged PR:** [#3](https://github.com/arathi-mercat/hip-3/pull/3)
**Merge commit:** `8ae9590b8bb442663480ca36d378e5b849fb8b56`

## Current scope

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
- Health/readiness endpoints, Prometheus metrics, structured lifecycle logs, and a production systemd template.
- Bounded 30-second metadata and ClickHouse HTTP requests, including persistence shutdown protection.

## Verification completed

- `cargo test --workspace` — **82 passed, 1 ignored**.
- `cargo clippy --workspace --all-targets -- -D warnings` — passed.
- `cargo test -p hip3-clickhouse --test writer_integration -- --test-threads=1 --nocapture` — **6 passed**.
- `cargo test -p hip3-journal --test journal_behavior -- --test-threads=1 --nocapture` — **6 passed**.
- Live reliability validation:
  - 353 desired channels.
  - Metadata refresh observed across the configured cadence.
  - Forced Global and Market WebSocket interruption.
  - Reconnect observed for both sessions.
  - Desired-set replay observed at 6 Global and 347 Market subscriptions.
  - No rejects, unknown markets, duplicate indicators, journal failures, or ClickHouse failures.
- Fresh ClickHouse acceptance database `hyperliquid_acceptance_20260720b`:
  - 1,310 raw events and 1,310 unique raw event IDs.
  - 1,310 joined typed event IDs.
  - 0 untyped event IDs.
  - 0 unexpected raw-only events.
  - 0 checkpoints and 0 dead letters, as expected for a live-only run.
- The existing `hyperliquid` database was intentionally cleaned and is currently empty. Feed startup bootstraps its schema when production persistence is enabled.

The parent branch contains staging hardening and documentation updates. A 14-minute local no-persistence soak passed startup, health polling, and forced reconnect/replay; the deployment-scale soak remains blocked on an authorized staging host, credentials, and the selected soak duration.

The deterministic tests prove persistence behavior against a loopback ClickHouse mock. The live acceptance proves connectivity and projection integrity against the local ClickHouse service. Staging soak and operational deployment validation remain separate activities.

## Phased roadmap

### Phase 1 — Staging deployment

**Goal:** run the merged system outside the development shell.

- Build and install the feed binary.
- Apply the systemd service and environment configuration.
- Configure the staging ClickHouse database and journal directory.
- Verify service-user ownership, filesystem permissions, and schema bootstrap.
- Confirm `/readyz`, `/metrics`, TCP feed delivery, structured logs, and ClickHouse writes.

**Decision:** choose systemd host deployment or container/Kubernetes deployment first.

### Phase 2 — Long-duration reliability

**Goal:** prove deployment-scale operation.

- Run a several-hour or overnight soak.
- Observe multiple metadata refresh cycles.
- Force WebSocket interruption and verify Global/Market reconnects.
- Verify complete desired-set replay after reconnect.
- Monitor memory, CPU, queue depth, event lag, journal growth, and ClickHouse growth.
- Treat rejects, unknown markets, duplicate subscriptions, journal drops, and ClickHouse failures as acceptance failures.

**Decision:** define the staging acceptance duration: 4, 12, or 24 hours.

### Phase 3 — Observability and operations

**Goal:** make production failures visible and recoverable.

- Connect Prometheus to `/metrics`.
- Add alerts for readiness loss, stale metadata, reconnect loops, rejects, unknown markets, journal drops, queue saturation, dead letters, ClickHouse failures, and disk pressure.
- Define journal retention and ClickHouse partition/TTL policies.
- Define backup/restore and rollback procedures.
- Run a service rollback drill.

**Decision:** choose the metrics, logs, and alerting destination.

### Phase 4 — Production feed rollout

**Goal:** operate the public feed in production.

- Provision the production ClickHouse database.
- Apply production secrets and service configuration.
- Deploy the feed service.
- Run a controlled production soak.
- Establish the on-call runbook and consumer reconnect expectations.

The feed remains credential-free and does not submit orders.

### Phase 5 — Private OMS

**Goal:** add private trading connectivity without coupling it to the public feed.

- Keep OMS as a separate process.
- Add private WebSocket sessions, signing, nonce management, account/order state, rate limits, and audit journaling.
- Add the OMS TCP protocol and HTTP exchange fallback.
- Start with dry-run-only integration.

Architecture lock: the public feed never receives agent keys; the OMS is the sole private egress.

### Phase 6 — Strategy process

**Goal:** consume normalized events and produce safe decisions.

- Add a reconnecting feed client.
- Maintain local top-of-book state.
- Configure the HYPE/HIP-3 instrument universe.
- Add event-driven strategy iteration, risk limits, dry-run order intents, and latency metrics.
- Replay decisions against journaled data.

**Decision:** use a Rust-only strategy process or a Rust engine with Python research tooling.

### Phase 7 — Controlled execution

**Goal:** enable execution only after dry-run evidence is stable.

- Use a testnet or isolated account.
- Test placement, cancellation, replacement, partial fills, restart reconciliation, and OMS audit records.
- Enforce kill switches, exposure limits, notional limits, and explicit live-order approval.

No automated live trading is enabled before this phase is separately approved.

### Phase 8 — Historical analytics

Optional follow-up after the live path is stable:

- Journal replay tooling.
- Parquet export.
- Historical books/trades datasets.
- Feature generation and backtesting.
- Data-quality reports and ClickHouse retention optimization.

## Runtime entry points

- Runtime configuration: [`FEED_RUNTIME.md`](FEED_RUNTIME.md)
- Observability contract: [`OBSERVABILITY.md`](OBSERVABILITY.md)
- Reliability harness: [`RELIABILITY.md`](RELIABILITY.md)
- Deployment procedure: [`PRODUCTION_DEPLOYMENT.md`](PRODUCTION_DEPLOYMENT.md)
- Feed environment example: [`../deploy/hip3-feed.env.example`](../deploy/hip3-feed.env.example)
- Feed service: [`../deploy/hip3-feed.service`](../deploy/hip3-feed.service)

## Explicit non-goals

This repository does not currently include a private OMS, signing, account state, strategy process, or live order execution. Those components must remain separate from the public feed if added later. No live order submission is enabled by this implementation.
