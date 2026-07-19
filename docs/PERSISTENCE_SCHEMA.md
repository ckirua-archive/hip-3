# Persistence schema

## ClickHouse system of record

The database is `hyperliquid`. The schema is bootstrapped by `hip3-clickhouse` from [`crates/hip3-clickhouse/schema.sql`](../crates/hip3-clickhouse/schema.sql).

- `instruments` is the durable metadata registry. It uses `ReplacingMergeTree(observed_at_ms)` and is keyed by `instrument_key`; consumers should use `FINAL` when they require the latest row after a refresh.
- `feed_events` is the immutable raw normalized-event landing table.
- `mids`, `asset_contexts`, `trades`, and `book_snapshots` are typed analytical projections populated asynchronously from normalized events.
- `subscription_events` and `feed_status` retain operational state.
- Market event tables are partitioned by event day and have bounded TTLs. `instruments` has no TTL.

 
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
