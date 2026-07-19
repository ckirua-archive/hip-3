# Persistence schema

## ClickHouse system of record

The default database is `hyperliquid`; `CLICKHOUSE_DATABASE` may select an
isolated database namespace. The schema is bootstrapped by `hip3-clickhouse`
from [`crates/hip3-clickhouse/schema.sql`](../crates/hip3-clickhouse/schema.sql).

- `instruments` is the durable metadata registry. It uses `ReplacingMergeTree(observed_at_ms)` and is keyed by `instrument_key`; consumers should use `FINAL` when they require the latest row after a refresh.
- `feed_events` is the immutable raw normalized-event landing table.
- `mids`, `asset_contexts`, `trades`, and `book_snapshots` are typed analytical projections populated asynchronously from normalized events.
- `subscription_events` and `feed_status` retain operational state.
- Every event and typed projection row carries an `event_id`. For journal data, this is the stable identity derived from the stream, UTC day, and frame-header offset (`stream:day:offset`); replaying a frame therefore does not create a new logical event identity.
- Market event tables are partitioned by event day and have bounded TTLs. `instruments` has no TTL.

### Normalized event projection contract

`feed_events` receives exactly one raw row per normalized event. The typed
projection contract is:

| `FeedEvent` variant | Typed destination | Cardinality |
|---|---|---:|
| `SymbolsSnapshot` | none (raw-only) | 0 |
| `SymbolsDiff` | none (raw-only) | 0 |
| `Mids` | `mids` | 1 |
| `AssetCtx` | `asset_contexts` | 1 |
| `L2BookSnapshot` | `book_snapshots` | 1 |
| `L2BookDiff` | `book_snapshots` | 1 |
| `Trades` | `trades` | one row per trade in the batch |
| `SubscriptionStatus` | `subscription_events` | 1 |
| `WsStatus` | `feed_status` | 1 |
| `Heartbeat` | `feed_status` | 1 |

Every raw and typed row for an input event carries the same `event_id`.
`SymbolsSnapshot` and `SymbolsDiff` are intentionally valid raw-only events;
they must not be reported as missing typed projections. The executable
mock-based evidence matrix and isolated command are documented in
[`FEED_RUNTIME.md`](FEED_RUNTIME.md).

## Journal replay and delivery state

The local journal is an append-only MessagePack log with one file per stream and UTC
day. `JournalCursor` identifies a frame by stream, day, and byte offset at the
four-byte frame header. `JournalReplay::open(...).next_batch(cursor, limit)` scans
complete frames in deterministic day/offset order, returns at most `limit` frames,
and exposes each frame's `event_id`. A torn final header or payload is treated as
end-of-log and is not returned or acknowledged.

Replay consumers persist their position in `journal_checkpoints`. A checkpoint
contains the stream, day, frame-header offset, event ID, and update time; it is
advanced only after the corresponding sink batch has been accepted. A consumer
may therefore restart from the last checkpoint and receive an already accepted
frame again, but it will not skip a frame whose checkpoint was not advanced.
Sinks must use the event ID when handling such redelivery.

Frames that cannot be decoded or accepted after the configured bounded retry
policy are retained in `journal_dead_letters` with the event ID, source cursor,
error, raw payload, and failure time. Durable dead-letter insertion is an
acknowledgement point: after the dead-letter row is accepted, the replay
checkpoint advances past that frame. This prevents an irrecoverable malformed
or permanently failing frame from blocking the stream forever while preserving
the failure for reprocessing and audit. The checkpoint is never advanced before
either the sink batch or its dead-letter row is durable.

Live events do not have a journal cursor. If a live ClickHouse insert fails,
the writer accounts for the event with a live dead-letter row and failure/
dead-letter statistics; it does not create or advance a journal checkpoint.

`JournalWriter::flush` only flushes userspace buffers. Replay consumers must call
`JournalWriter::sync` before treating newly appended frames as durable; `sync`
flushes buffers and synchronizes active append files. `shutdown` closes the
bounded queue, drains accepted frames, flushes files, and joins the writer.
Queue overflow remains observable as a dropped enqueue rather than an implicit
delivery guarantee.

The journal is a source of replayable normalized records, not an automatic
startup replay loop. A deployment must run the replay consumer against each
stream and checkpoint it before or alongside live ingestion.

## Raw and typed-row identity

The raw and typed tables use MergeTree engines, so event IDs are queryable
identifiers rather than a database-level uniqueness constraint. Replaying the
same frame is consequently at-least-once at the sink boundary: consumers should
deduplicate by `event_id` if exactly-once analytical results are required.
Rows still retain their original received and exchange timestamps.

The feed subscription registry remains intentionally narrow for runtime fan-out (HYPE perpetual, HYPE/USDC spot, and configured HIP-3 markets). ClickHouse instrument synchronization uses the complete metadata universe instead: every primary perpetual, every spot universe entry, and every HIP-3 entry, including delisted/non-tradeable rows. This separates database completeness from the feed's active subscription policy.
The instrument registry is synchronized at startup and after successful metadata refreshes. This lets readers reconstruct the active market universe from ClickHouse without requiring a fresh `/info` request on every process start.

## QuestDB later

QuestDB is a planned low-latency serving path, not a replacement for ClickHouse in this phase.

The storage boundary should remain a sink interface receiving normalized `FeedEvent`/instrument snapshots. A future QuestDB sink can selectively write high-rate time-series streams—initially mids and trades—using ILP, while ClickHouse remains the historical/audit store and instrument authority.

Constraints for that future work:

- Do not make feed normalization depend on either database.
- Do not send raw JSON to QuestDB; use typed ILP columns and symbol tags.
- Keep instrument identity compatible with the ClickHouse `instrument_key`.
- Define retention, deduplication, reconnect buffering, and timestamp precision before enabling live writes.
- Add QuestDB only behind an explicit deployment setting; ClickHouse persistence remains independently usable.
