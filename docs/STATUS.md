# HIP-3 implementation status

**Status date:** 2026-07-21
**Branch:** `main`
**Validation baseline:** `a3dd774` (replay batching and reconnect acknowledgement retry merged)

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

## Public data status

The public market-data feed is functionally complete for its declared scope:

- HYPE perpetual, HYPE spot, and HIP-3 perpetual metadata.
- `allMids`, `allDexsAssetCtxs`, `activeAssetCtx`, `l2Book`, and `trades`.
- Length-prefixed MessagePack TCP delivery on port `6002`.
- WebSocket reconnect, desired-set replay, and retry of missing subscription
  acknowledgements every five seconds on a live connection.
- Bounded local journaling and ClickHouse raw/typed persistence.
- Stable `event_id` correlation, checkpoints, dead letters, readiness, metrics,
  and structured lifecycle logs.

The following acceptance evidence is currently observed:

- Service active under systemd.
- `/readyz`: `status=ready`, `metadata_ready=true`,
  `subscriptions_ready=true`.
- `unknown_symbols_total=0`.
- `journal_queue_drops_total=0`.
- Current raw/typed reconciliation: `1,865` intentional raw-only symbol
  snapshot IDs and `0` unexpected raw-only IDs.
- ClickHouse checkpoints: `6`; dead letters: `0`.
- Clean restart persistence result: `written=19,511,389`, `failed=0`,
  `dropped=0`.

### Remaining public-data validation

The implementation is deployed and operationally healthy. The remaining
validation item is to observe a natural WebSocket expiry after the reconnect
acknowledgement retry fix and confirm that `subscription_pending` returns to
zero without a service restart. Then retain a longer uninterrupted post-fix
soak and final clean-shutdown reconciliation.

Production alerts must cover readiness loss, nonzero pending subscriptions after
the reconnect recovery window, unknown symbols, journal queue drops, dead
letters, persistence failures, journal growth, and stale event age.

### Public-data universe

- Depth and trades are subscribed for every active market in the discovered
  registry; there is no instrument allowlist.
- The discovered universe includes HYPE perpetual, HYPE spot, and every
  non-delisted HIP-3 perpetual returned by metadata.
- Global `allMids` and `allDexsAssetCtxs` remain enabled for broad coverage.
- No full-universe *beyond the discovered active registry* is intended; the
  service does not subscribe to unsupported or delisted markets.
- Private OMS, signing, strategy, and live execution are separate scope.

## Persistence hygiene

The export-then-purge cleanup was completed on 2026-07-21:

- Retained canonical ClickHouse database:
  `hyperliquid_deploy_soak_20260720`.
- Retained live journal:
  `/var/lib/hip3-feed/journal`.
- Retained final evidence:
  `/var/lib/hip3-feed/final-evidence-20260721.json`.
- Purged disposable acceptance databases, stale journal archives, generated
  build output, and temporary soak/replay artifacts.
- Final verification after cleanup: systemd active, `/readyz` ready, and the
  repository clean and synchronized with `origin/main`.

## Verification status

The corrected deployment fixes are merged to `main`. Earlier pre-fix failures
remain documented below as historical evidence and must not be confused with
the current deployment state.

### Pre-fix systemd finding (not a pass)

The local systemd deployment reached `/readyz`, but it failed acceptance:

- `hip3_feed_unknown_symbols_total` rose from approximately 40,000 to 59,000
  within minutes. The configured registry had 116 symbols, while global
  channels legitimately carried out-of-universe symbols. These are deliberate
  `Normalized::Ignored` filtering outcomes and must be observable through
  `hip3_feed_filtered_events_total`, not counted as unknown-symbol failures.
- On SIGINT, shutdown exceeded `TimeoutStopSec=45s` and systemd sent SIGKILL.
  This is a failed stop/drain result, not a successful persistence flush.
- ClickHouse shutdown drained accepted work one row/event at a time and final
  reconciliation showed 3,007 raw IDs versus 3,006 typed IDs. The missing ID
  was not durably accounted, so the result is an unexplained reconciliation
  gap and fails acceptance.

This finding is retained as the pre-fix baseline at `f234302`; it MUST NOT be
reported as a successful deployment, soak, or persistence proof.

### Required acceptance evidence

The corrected run must retain `/readyz` and `/metrics` evidence, structured
shutdown logs, final journal and `ClickHouseStats`, systemd stop/exit status,
and raw/typed/checkpoint/dead-letter reconciliation. It must show separate
filtered-event and true-failure counters, grouped ClickHouse batching, no
unaccounted accepted rows, and a clean `process_exit` before the 45-second stop
deadline. A timeout, SIGKILL, non-zero unexplained gap, or missing final
accounting is a failure.

## Phased roadmap

### Phase 1 — Staging deployment

**Goal:** run the corrected system outside the development shell.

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
- Treat expected out-of-universe filtering as observable
  `hip3_feed_filtered_events_total`; treat true unknown-symbol failures,
  rejects, duplicate subscriptions, journal drops, and ClickHouse failures as
  acceptance failures.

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
