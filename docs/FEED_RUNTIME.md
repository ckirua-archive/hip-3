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
| `HL_HEARTBEAT_TIMEOUT_SECS` | `15` | Stale-event health threshold |
| `HL_MAX_EVENT_AGE_SECS` | `30` | Maximum accepted event age |
| `HL_RECONNECT_BACKOFF_MS` | `250` | Initial reconnect delay |
| `HL_RECONNECT_BACKOFF_MAX_MS` | `30000` | Maximum reconnect delay |
| `HL_WS_REQUEST_INTERVAL_MS` | `50` | Minimum delay between WebSocket subscribe/unsubscribe requests |
| `HL_WS_REQUEST_BURST` | `1` | Initial WebSocket request burst per connection |
| `HL_FEED_LIVE` | `false` | Enable live WebSocket/runtime execution |

| `CLICKHOUSE_HOST` | unset | Enables ClickHouse persistence; host or URL |
| `CLICKHOUSE_PORT` | `8123` | ClickHouse port; `9000` automatically uses HTTP port `8123` |
| `CLICKHOUSE_USER` | `default` | ClickHouse HTTP user |
| `CLICKHOUSE_PASSWORD` | empty | ClickHouse HTTP password |
| `CLICKHOUSE_DATABASE` | `hyperliquid` | Target database |
| `CLICKHOUSE_QUEUE_CAPACITY` | `16384` | Bounded event queue |
| `CLICKHOUSE_BATCH_SIZE` | `256` | JSONEachRow batch size |
| `CLICKHOUSE_FLUSH_INTERVAL_MS` | `250` | Maximum batch wait |

When enabled, startup creates `hyperliquid.feed_events` if needed. Events are written as append-only JSONEachRow rows with queryable source, market, and timestamp columns plus the exact normalized event payload. The writer is asynchronous and bounded; dropped or failed rows are reported during shutdown.

The `HIP3_*` and legacy `HL_*` aliases accepted by `FeedConfig` remain available for deployment compatibility. The feed has no private credentials and must not submit OMS orders.

## Local deterministic validation

The local validation suite uses fixture metadata, in-memory transports, and a
loopback HTTP ClickHouse protocol mock. It does not contact Hyperliquid or
require a ClickHouse server:

```sh
cargo test -p hip3-feed-ws --test session_behavior
cargo test -p hip3-feed --test runtime_integration
cargo test -p hip3-clickhouse --test writer_integration
```

These tests prove desired subscription cardinality, disjoint global/market
slot ownership, acknowledgement and rejection handling, reconnect and
in-flight removal behavior, journal/runtime normalization, and ClickHouse
request URL/query, JSONEachRow bodies, shared `event_id` values, and
transient HTTP retry behavior. A passing local suite is not proof that a
deployment can reach the public WebSocket or a real ClickHouse cluster.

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
non-stale health report while the process is running. Treat reconnects,
subscription rejects, journal drops, unknown-market counts, and ClickHouse
failures as failures to investigate rather than expected output.

After events have arrived, run these acceptance queries against the configured
database. They intentionally check raw/typed coverage and the stable
`event_id` join rather than only row counts:

```sql
SELECT count() AS raw_rows,
       uniqExact(event_id) AS raw_event_ids
FROM hyperliquid.feed_events;

SELECT count() AS typed_rows,
       uniqExact(event_id) AS typed_event_ids
FROM hyperliquid.mids
WHERE received_at_ms >= now64(3) - INTERVAL 10 MINUTE;

SELECT raw.event_id, raw.source, typed.instrument_key, raw.received_at_ms
FROM hyperliquid.feed_events AS raw
INNER JOIN hyperliquid.mids AS typed USING (event_id)
ORDER BY raw.received_at_ms DESC
LIMIT 20;

SELECT stream, day, offset, event_id, updated_at_ms
FROM hyperliquid.journal_checkpoints FINAL
ORDER BY stream;

SELECT stream, day, offset, event_id, error, failed_at_ms
FROM hyperliquid.journal_dead_letters
ORDER BY failed_at_ms DESC
LIMIT 20;
```

For a complete typed-row check, repeat the second query for
`asset_contexts`, `trades`, `book_snapshots`, `subscription_events`, and
`feed_status` as applicable to the observed channels. Every normalized event
must have either a raw/typed persistence result or a corresponding durable
checkpoint and dead-letter record; a missing row without accounting is not
accepted.

## Runtime safety

- Keep `hl-oms` and `hip3-feed` as separate processes.
- Use `HL_FEED_LIVE=true` only in the deployed feed service; fixture and local runs stay dry by default.
- Treat journal drops, reconnects, stale-event health, and unknown-market counts as operational failures requiring inspection.
- The journal is bounded and non-blocking; ClickHouse persistence is bounded too, and every failed or dropped batch must remain visible in its metrics or durable replay/dead-letter accounting.
