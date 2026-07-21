# HIP-3 feed runtime

`hip3-feed` is the public market-data process. It discovers the complete supported HYPE, HYPE spot, and non-delisted HIP-3 universe from Hyperliquid metadata, subscribes to `allMids`, `allDexsAssetCtxs`, `l2Book`, and `trades`, and serves normalized events over length-prefixed MessagePack TCP.

## Configuration

Load configuration from the process environment with `FeedConfig::from_env()`.

| Variable | Default | Purpose |
|---|---:|---|
| `HL_NETWORK` | `mainnet` | `mainnet` or `testnet` |
| `HL_FEED_WS_URL` | network WS URL | Public Hyperliquid WebSocket endpoint |
| `HL_INFO_URL` | network info URL | Metadata endpoint |
| `HL_FEED_HOST` | `127.0.0.1` | TCP listen address |
| `HL_FEED_PORT` | `6002` | TCP listen port |
| `HL_META_REFRESH_SECS` | `60` | Metadata refresh interval |
| `HL_JOURNAL_DIR` | unset | Optional append-only journal directory |
| `HL_JOURNAL_QUEUE_CAPACITY` | `16384` | Bounded journal queue size |
| `HL_JOURNAL_FLUSH_INTERVAL_MS` | `250` | Timed journal flush interval |
| `HL_JOURNAL_FLUSH_BYTES` | `1048576` | Flush threshold |
| `HL_TRADE_RING_CAPACITY` | `256` | Per-market retained trade count |
| `HL_FANOUT_QUEUE_CAPACITY` | `4096` | Per-client TCP fanout queue depth |
| `HL_HEARTBEAT_TIMEOUT_SECS` | `15` | Stale-event health threshold |
| `HL_MAX_EVENT_AGE_SECS` | `30` | Maximum accepted event age |
| `HL_RECONNECT_BACKOFF_MS` | `250` | Initial reconnect delay |
| `HL_RECONNECT_BACKOFF_MAX_MS` | `30000` | Maximum reconnect delay |
| `HL_WS_REQUEST_INTERVAL_MS` | `50` | Minimum delay between WebSocket subscribe/unsubscribe requests |
| `HL_WS_REQUEST_BURST` | `1` | Initial WebSocket request burst per connection |
| `HL_FEED_LIVE` | `false` | Enable live WebSocket/runtime execution |

### Security guardrails

| Variable | Default | Purpose |
|---|---:|---|
| `HL_ALLOW_NON_LOOPBACK` | unset | Required `true` to bind `HL_FEED_HOST` or `HL_HEALTH_HOST` outside loopback (`0.0.0.0`, `::`, and non-loopback IPs are rejected otherwise) |
| `HL_FEED_MAX_CONNECTIONS` | `256` | Maximum simultaneous feed TCP clients |
| `HL_HEALTH_MAX_CONNECTIONS` | `32` | Maximum simultaneous health HTTP clients |
| `HL_TCP_MAX_READ_FRAME_BYTES` | `1048576` | Inbound TCP request frame limit (`FeedServer` read path) |
| `HL_TCP_MAX_WRITE_FRAME_BYTES` | `4194304` | Outbound TCP event frame limit (fanout / writer path) |
| `HL_HTTP_MAX_RESPONSE_BYTES` | `16777216` | Maximum metadata and ClickHouse HTTP response bodies |
| `HL_ALLOW_PRIVATE_EGRESS` | unset | Required `true` to use private/link-local literal IPs in live upstream or ClickHouse URLs |
| `HL_DEBUG_WS_FRAMES` | unset | Set `true` to log truncated raw websocket frames on errors (default redacts) |

When `HL_FEED_LIVE=true`, `HL_INFO_URL` must use `https://` and `HL_FEED_WS_URL`
must use `wss://`. Upstream URLs must not embed credentials.

| `CLICKHOUSE_HOST` | unset | Enables ClickHouse persistence; host or URL |
| `CLICKHOUSE_PORT` | `8123` | ClickHouse port; `9000` automatically uses HTTP port `8123` |
| `CLICKHOUSE_USER` | `default` | ClickHouse HTTP user |
| `CLICKHOUSE_PASSWORD` | empty | ClickHouse HTTP password |
| `CLICKHOUSE_DATABASE` | `hyperliquid` | Target database |
| `CLICKHOUSE_QUEUE_CAPACITY` | `16384` | Bounded event queue |
| `CLICKHOUSE_BATCH_SIZE` | `256` | Maximum queued events per flush |
| `CLICKHOUSE_FLUSH_INTERVAL_MS` | `250` | Maximum batch wait |

When enabled, startup creates `feed_events` and the other persistence tables in
the configured `CLICKHOUSE_DATABASE` if needed. Each accepted event contributes
one raw row plus zero or more typed projection rows. The writer drains events
in bounded groups and groups rows by destination table before issuing
JSONEachRow inserts; `CLICKHOUSE_BATCH_SIZE` limits events per group and
`CLICKHOUSE_FLUSH_INTERVAL_MS` bounds wait time for a partial group. Rows are
counted individually in `ClickHouseStats`, while one event can produce multiple
rows. Grouping does not weaken event identity: every typed row repeats the
source event's exact non-empty `event_id`.

The queue is bounded and enqueue is non-blocking. Overflow is visible as
`dropped` accounting; insert failures are retried and then represented by
`failed` and durable dead-letter accounting. On shutdown, intake closes and the
writer drains accepted queued events with a bounded internal drain timeout
(10s). If that timeout expires, every queued row left behind is explicitly
added to `dropped` and a warning is emitted; it is never silently treated as
written. A clean deployment therefore requires no timeout drops, while any
bounded drop must remain visible and reconciled.

The `HIP3_*` and legacy `HL_*` aliases accepted by `FeedConfig` remain available for deployment compatibility. The feed has no private credentials and must not submit OMS orders.

## Operational retention, pressure, and disk policy

The current ClickHouse schema is the source of the following event-retention
expectations:

| Tables | Effective TTL from `received_at_ms` |
|---|---:|
| `feed_events` | 180 days |
| `mids`, `asset_contexts`, `trades` | 365 days |
| `book_snapshots` | 90 days |
| `subscription_events`, `feed_status` | 180 days |

`instruments`, `journal_checkpoints`, and `journal_dead_letters` have no
application TTL. Checkpoints use `ReplacingMergeTree(updated_at_ms)` and are
normally one current row per stream. Retain checkpoint rows at least as long as
any journal day they govern and through the recorded replay horizon; do not add
a checkpoint TTL without a coordinated journal-pruning and replay plan. Dead
letters are append-only and require an operator retention/triage policy. The
local journal writes one file per stream beneath a UTC-day directory and does
not delete old days. Before staging/production, record the replay horizon,
retain journal days through that horizon, and retain dead letters until their
events are reconciled or an incident-retention decision is recorded. Never
remove a journal day merely because the corresponding event table has expired.

TTL merges are asynchronous. `CREATE TABLE IF NOT EXISTS` does not alter an
existing table, so a staging proof MUST capture `SHOW CREATE TABLE` (or
`system.tables.create_table_query`) for all event tables and confirm the
effective TTLs. Include the database volume, journal filesystem usage, oldest
journal day, dead-letter count/oldest failure, and last cleanup/reconciliation
timestamp in the acceptance record. Warn at 70% disk usage, page at 85%, and
page immediately on a write error or less than 10% free space.

The default journal and ClickHouse queue capacities are each `16384`. Queue
depth is not exported by `/metrics`; until a sidecar exposes it, alert on any
non-zero journal/ClickHouse drop or failure and on each new untriaged
dead-letter row. If queue depth is separately exported, warn at 70% of
capacity for 5 minutes and page at 85% for 2 minutes. A missing queue series
or a zero synthesized failure field is not evidence of healthy headroom.


## Local deterministic validation

The acceptance binary is isolated from the feed and from external services. It
uses fixture `JournalRecord`s, a loopback HTTP ClickHouse protocol mock, fresh
in-memory request state, and a fresh temporary journal root for replay cases.
It never contacts Hyperliquid or a ClickHouse server. Run the persistence
acceptance by itself (rather than relying on a workspace aggregate):

```sh
cargo test -p hip3-clickhouse --test writer_integration -- --test-threads=1 --nocapture
```

To run each acceptance scenario in isolation, use the exact integration-test
names:

```sh
for test in \
  every_normalized_projection_has_raw_rows_and_event_id_joins \
  writer_uses_url_json_each_row_and_shared_event_id_with_retry \
  replay_advances_checkpoint_only_after_success_or_dead_letter_and_resumes \
  transient_exhaustion_and_permanent_failure_are_dead_lettered_without_unaccounted_events \
  bounded_queue_reports_dropped_rows_and_shutdown_drains_accepted_rows \
  shutdown_drains_without_checkpoint_or_unaccounted_rows
do
  cargo test -p hip3-clickhouse --test writer_integration -- --exact "$test" --nocapture
done
```

The full local fixture checks can still be run separately:

```sh
cargo test -p hip3-feed-ws --test session_behavior
cargo test -p hip3-feed --test runtime_integration
```

The ClickHouse acceptance asserts the exact captured HTTP request query,
database namespace, JSONEachRow body, and response status. Its evidence covers
all normalized event variants, including raw-only `SymbolsSnapshot` and
`SymbolsDiff`; raw and typed row counts; `event_id` joins; replay checkpoint
advancement and resume; malformed-frame dead letters; transient retries and
permanent-failure dead letters; shutdown draining; bounded-queue drops; and
zero unaccounted events. A passing mock test proves writer behavior and
accounting only. It does not prove Hyperliquid reachability, TLS/DNS,
ClickHouse engine behavior, effective table TTLs, disk headroom, alert
delivery, or production/staging duration. Those claims require the external
and staging evidence described below.

### Deterministic acceptance evidence matrix

For each input `FeedEvent`, the mock must capture one `feed_events` row with
the expected `event_id`. The typed row count is the number of projection rows,
not necessarily the number of input events (a `Trades` batch can produce
multiple rows). Every typed row for one input repeats that input's `event_id`.

| Normalized event | Raw table | Typed table and expected rows | Required evidence |
|---|---|---|---|
| `SymbolsSnapshot` | `feed_events` | none (raw-only) | raw count `1`, typed count `0`, no missing-accounting failure |
| `SymbolsDiff` | `feed_events` | none (raw-only) | raw count `1`, typed count `0`, no missing-accounting failure |
| `Mids` | `feed_events` | `mids`, exactly `1` | raw/typed counts and raw-to-typed `event_id` join |
| `AssetCtx` | `feed_events` | `asset_contexts`, exactly `1` | raw/typed counts and `event_id` join |
| `L2BookSnapshot` | `feed_events` | `book_snapshots`, exactly `1` | raw/typed counts and `event_id` join |
| `L2BookDiff` | `feed_events` | `book_snapshots`, exactly `1` | raw/typed counts and `event_id` join |
| `Trades` | `feed_events` | `trades`, one per trade in the batch | raw count `1`, typed batch count, and every row's `event_id` join |
| `SubscriptionStatus` | `feed_events` | `subscription_events`, exactly `1` | raw/typed counts and `event_id` join |
| `WsStatus` | `feed_events` | `feed_status`, exactly `1` | raw/typed counts and `event_id` join |
| `Heartbeat` | `feed_events` | `feed_status`, exactly `1` | raw/typed counts and `event_id` join |

The canonical projection fixture contains ten input events and must produce
exactly `feed_events=10`, `mids=1`, `asset_contexts=1`, `trades=1`,
`book_snapshots=2`, `subscription_events=1`, and `feed_status=2` typed rows.
Thus the successful scenario has `18` enqueued and `18` written rows, with
zero dropped or failed rows. The two symbol events account for the typed-row
difference.

The same isolated run must show: a replay checkpoint is written only after
the event's typed/raw inserts succeed; a subsequent replay starts after that
checkpoint; a malformed replay frame is dead-lettered and then *does* advance
the replay checkpoint; a transient insert failure increments retry evidence
and succeeds; a permanent insert failure is dead-lettered; `shutdown()` drains
accepted queue entries before returning; queue overflow increments drop
accounting; and each fixture event is represented by a raw/typed row, a
replay checkpoint, a dead-letter record, or (only in the intentional overflow
case) explicit queue-drop accounting. A live enqueue failure has no journal
checkpoint: it is accounted by a live dead-letter row (with no source cursor)
and failure/dead-letter statistics.

The scenario-level evidence is exact about units: writer statistics count
JSONEachRow rows, while replay outcomes count journal frames. The acceptance
must satisfy this matrix:

| Scenario | Exact observable evidence | Pass condition |
|---|---|---|
| Raw/typed persistence | Captured `INSERT` table names and JSONEachRow bodies | One raw `feed_events` row per input; typed rows equal the projection matrix above |
| `event_id` correlation | Raw and typed JSON values plus computed `event_id_for_record` | Every typed row joins its raw row on the exact same non-empty ID; raw-only symbol events have no typed row |
| Replay checkpoint/resume | `SELECT journal_checkpoints` response, checkpoint `INSERT` body, and `ReplayBatchOutcome` | No checkpoint before durable success; next frame cursor is stored; a resumed batch starts after it |
| Malformed replay | `journal_dead_letters` body followed by checkpoint body | Error, raw payload, source cursor, and event ID are stored; durable dead-lettering advances the checkpoint |
| Retry/permanent failure | Per-query response sequence, request count, `retried`, `failed`, and `dead_lettered` | A transient failure is retried then written; an exhausted/permanent failure is dead-lettered and never acknowledged as a successful sink write |
| Shutdown drain | Requests captured after `shutdown()` and returned `ClickHouseStats` | Every accepted queued row is either written or explicitly failed/dead-lettered before shutdown returns; no accepted row remains only in memory |
| Reconciliation | Fixture event IDs, raw/typed captured rows, checkpoints, dead letters, and queue-drop stats | Each event has its expected raw/typed result, or a durable replay checkpoint/dead letter; an intentional overflow may instead have explicit drop accounting; the unaccounted set is empty |

The scenario tests use these exact assertions:

| Test scenario | Exact expected stats/request evidence |
|---|---|
| Replay with malformed then valid frame | `accepted=1`, `rejected=1`; resumed replay `accepted=0`, `rejected=0`; `written=2`, `failed=1`, `dead_lettered=1`, `checkpoints_advanced=2`; one raw row, one `mids` row, one dead letter, and two checkpoint rows |
| Two permanent live failures after `503` retries | `enqueued=4`, `failed=4`, `retried=2`, `dead_lettered=2`; two raw rows, zero `mids` rows, and two dead letters |
| Bounded queue overflow | For `accepted` events and `dropped` events, `enqueued=accepted*2`, `dropped=dropped*2`, and `dead_lettered=accepted`; each unit is one raw plus one typed row |
| Clean shutdown of one accepted event | `enqueued=2`, `written=2`, `failed=0`; one raw row, one `mids` row, no checkpoint, and no dead letter |


## External smoke validation

Run external smoke checks only from an environment that is authorized to
contact the selected network. Set the feed endpoint and persistence settings
explicitly; do not enable live mode for fixture runs:

```sh
export HL_NETWORK=mainnet
export HL_FEED_LIVE=true
export HL_INFO_URL=https://api.hyperliquid.xyz/info
export HL_FEED_WS_URL=wss://api.hyperliquid.xyz/ws
export HL_FEED_HOST=127.0.0.1
export HL_FEED_PORT=6002
export HL_JOURNAL_DIR=/var/lib/hip3/journal
export CLICKHOUSE_HOST=http://clickhouse.example.internal
export CLICKHOUSE_PORT=8123
export CLICKHOUSE_DATABASE=hyperliquid
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD='...'
cargo run -p hip3-feed --bin hip3-feed
```

The external proof requires observing a connected feed, successful metadata
refresh, subscription acknowledgements for every discovered key, and a
non-stale health report while the process is running. Global channels can
legitimately contain symbols outside the configured registry: those items are
expected filtering and must be reported as
`hip3_feed_filtered_events_total`, not as unknown-symbol failures. Treat any
non-zero `hip3_feed_unknown_symbols_total`, malformed payloads, subscription
rejects, journal drops, or ClickHouse failures as failures to investigate.

After events have arrived, run the following against the configured database.
These are real-ClickHouse smoke queries; they are deliberately separate from
the deterministic mock acceptance above. Replace `hyperliquid` if
`CLICKHOUSE_DATABASE` names another database.

```sh
curl --fail --silent --show-error \
  --user "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" \
  --data-binary @- \
  "$CLICKHOUSE_HOST:$CLICKHOUSE_PORT/?database=$CLICKHOUSE_DATABASE" <<'SQL'
SELECT 'feed_events' AS projection, count() AS rows, uniqExact(event_id) AS event_ids
FROM hyperliquid.feed_events
UNION ALL
SELECT 'mids' AS projection, count() AS rows, uniqExact(event_id) AS event_ids
FROM hyperliquid.mids
UNION ALL
SELECT 'asset_contexts', count(), uniqExact(event_id)
FROM hyperliquid.asset_contexts
UNION ALL
SELECT 'trades', count(), uniqExact(event_id)
FROM hyperliquid.trades
UNION ALL
SELECT 'book_snapshots', count(), uniqExact(event_id)
FROM hyperliquid.book_snapshots
UNION ALL
SELECT 'subscription_events', count(), uniqExact(event_id)
FROM hyperliquid.subscription_events
UNION ALL
SELECT 'feed_status', count(), uniqExact(event_id)
FROM hyperliquid.feed_status
ORDER BY projection;
SQL
```

The following join counts each logical raw event once even when a trade batch
produces multiple typed rows. A zero `untyped_event_ids` result is required
for projected variants; raw-only symbol snapshots/diffs are checked by the
next query.

```sql
WITH typed AS
(
    SELECT event_id FROM hyperliquid.mids
    UNION ALL SELECT event_id FROM hyperliquid.asset_contexts
    UNION ALL SELECT event_id FROM hyperliquid.trades
    UNION ALL SELECT event_id FROM hyperliquid.book_snapshots
    UNION ALL SELECT event_id FROM hyperliquid.subscription_events
    UNION ALL SELECT event_id FROM hyperliquid.feed_status
)
SELECT
    uniqExact(raw.event_id) AS raw_event_ids,
    uniqExactIf(raw.event_id, coalesce(typed.event_id, '') != '') AS joined_event_ids,
    uniqExactIf(raw.event_id, coalesce(typed.event_id, '') = '') AS untyped_event_ids
FROM hyperliquid.feed_events AS raw
LEFT JOIN typed ON typed.event_id = raw.event_id;
```

Raw-only registry events are intentional. This query must return zero:

```sql
WITH typed AS
(
    SELECT event_id FROM hyperliquid.mids
    UNION ALL SELECT event_id FROM hyperliquid.asset_contexts
    UNION ALL SELECT event_id FROM hyperliquid.trades
    UNION ALL SELECT event_id FROM hyperliquid.book_snapshots
    UNION ALL SELECT event_id FROM hyperliquid.subscription_events
    UNION ALL SELECT event_id FROM hyperliquid.feed_status
)
SELECT raw.event_id, raw.source, raw.received_at_ms
FROM hyperliquid.feed_events AS raw
LEFT JOIN typed ON typed.event_id = raw.event_id
WHERE coalesce(typed.event_id, '') = ''
  AND JSONExtractString(raw.payload, 'type') NOT IN ('SymbolsSnapshot', 'SymbolsDiff')
ORDER BY raw.received_at_ms DESC
LIMIT 100;
```

Replay durability and failure accounting are checked independently:

```sql
SELECT stream, day, offset, event_id, updated_at_ms
FROM hyperliquid.journal_checkpoints FINAL
ORDER BY stream, day, offset;

SELECT stream, day, offset, event_id, error, failed_at_ms
FROM hyperliquid.journal_dead_letters
ORDER BY failed_at_ms DESC
LIMIT 100;
```

A replay checkpoint is the next frame cursor and is written only after the
raw/typed batch succeeds. A malformed replay frame is durably dead-lettered
and then advances the checkpoint, so it will not be retried forever. A live
insert failure has no journal cursor/checkpoint; it is accounted by a live
dead-letter row and failure/dead-letter statistics instead. Queue overflow,
retry counts, permanent failures, and shutdown draining are observable in the
isolated test's exact `ClickHouseStats` and captured requests, not inferred
from these aggregate production queries. Any normalized event absent from its
expected raw/typed result and absent from durable replay checkpoint or
dead-letter accounting is a failed acceptance. In the isolated overflow
scenario, explicit queue-drop statistics are the required additional
accounting; a production smoke run must investigate any nonzero queue drop.

The live writer flushes bounded groups, grouping raw and projection rows by
destination table into JSONEachRow requests. A successful request accounts its
rows in `written`; an exhausted retry accounts the event in `failed` and, when
possible, `dead_lettered`. A shutdown acceptance record MUST include the final
`ClickHouseStats`, journal statistics, and raw/typed reconciliation. Every
accepted row must be written or explicitly accounted before the process exits.
The systemd service allows `TimeoutStopSec=45s`; a clean `process_exit` before
that deadline is required. A timeout, SIGKILL, or unexplained reconciliation gap
fails persistence acceptance.


For staging retention proof, capture the effective definitions (not only the
checked-in schema file):

```sql
SELECT name, engine, create_table_query
FROM system.tables
WHERE database = 'hyperliquid'
  AND name IN (
    'feed_events', 'mids', 'asset_contexts', 'trades', 'book_snapshots',
    'subscription_events', 'feed_status', 'instruments',
    'journal_checkpoints', 'journal_dead_letters'
  )
ORDER BY name;
```

The record must show the expected TTL expressions, journal filesystem usage
and oldest UTC-day directory, ClickHouse disk usage, and dead-letter count and
oldest `failed_at_ms`. Alert at 70%/85% disk as described above; alert on any
new untriaged dead letter or non-zero drop/failure. These checks are not
represented by the current `/metrics` series, so a zero or absent series must
not be used as a false-zero clearance.

The external command above is a live network/endpoint smoke, not a production
deployment or soak result. Mark staging retention, disk, alert-delivery, and
duration evidence separately, and leave them unperformed rather than inferring
them from deterministic tests.

## Runtime safety

- Keep `hl-oms` and `hip3-feed` as separate processes.
- Use `HL_FEED_LIVE=true` only in the deployed feed service; fixture and local runs stay dry by default.
- Treat `hip3_feed_filtered_events_total` as expected out-of-universe
  filtering. Treat `hip3_feed_unknown_symbols_total`, malformed payloads,
  journal drops, and ClickHouse failures as operational failures requiring
  inspection.
- The journal is bounded and non-blocking; ClickHouse persistence is bounded
  too, and every failed or dropped batch must remain visible in its metrics or
  durable replay/dead-letter accounting.
