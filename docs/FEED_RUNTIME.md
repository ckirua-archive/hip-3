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

## Runtime safety

- Keep `hl-oms` and `hip3-feed` as separate processes.
- Use `HL_FEED_LIVE=true` only in the deployed feed service; fixture and local runs stay dry by default.
- Treat journal drops, reconnects, stale-event health, and unknown-market counts as operational failures requiring inspection.
- The journal is bounded and non-blocking. Persistent storage backends beyond the current MessagePack journal are intentionally deferred.
