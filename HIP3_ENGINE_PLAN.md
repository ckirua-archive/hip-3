# HIP-3 Trading Engine Plan

## 1. Product scope

`hip-3` is a low-latency trading engine for a deliberately narrow universe:

1. **HYPE markets**
   - HYPE perpetual.
   - HYPE/USDC spot inventory market, if spot inventory is enabled.
2. **HIP-3 markets**
   - Every currently listed, non-delisted HIP-3 perpetual discovered from exchange metadata.
   - The complete HIP-3 universe remains active because it is intentionally small.

The engine should treat the complete validated HYPE + HIP-3 metadata universe as the product boundary, not as a filter applied after building a general-purpose Hyperliquid engine.

## 2. Goals

- Receive and normalize low-latency public market data for the complete active HYPE + HIP-3 universe.
- Maintain local top-of-book and, where required, bounded L2 depth state for the discovered active registry.
- Provide deterministic symbol and asset-ID resolution for primary HYPE and HIP-3 DEX markets.
- Support strategy processes without exposing private credentials to market-data components.
- Provide a private OMS path for account state and order execution.
- Make dry-run operation the default for all examples and local development.
- Preserve enough telemetry and append-only journaling to diagnose data gaps, reconnects, and order decisions.

## 3. Non-goals

- Full-universe market-data coverage outside HYPE and HIP-3.
- Automatic subscribe-all HIP-3 depth is in scope; unbounded or malformed metadata is not.
- Deployer, `perpDeploy`, oracle-control, or market-creation APIs.
- Combining public feed and private OMS into one process.
- Sending live orders from test fixtures, examples, or automation.
- Live Parquet, QuestDB, ClickHouse, or other analytics writes on the hot path.
- Replacing the exchange as the source of truth for account/order state after restart.

## 4. Instrument model

Every instrument must have an explicit internal identity and a resolved Hyperliquid asset ID.

### 4.1 HYPE

- Primary Hyperliquid perp coin: `HYPE`.
- Optional spot pair: `HYPE/USDC` using the exchange's spot coin identifier.
- HYPE is included in the complete discovered public-data universe; depth is not restricted to HYPE when live feed operation is enabled.

### 4.2 HIP-3

- Perpetual coin format: `<dex>:<coin>`, for example `xyz:TSLA`.
- Every currently listed, non-delisted HIP-3 perpetual is included automatically from `perpDexs` and per-DEX metadata.
- The feed keeps `l2Book` and `trades` active for every eligible HIP-3 instrument.
- The engine must resolve the DEX metadata before subscribing or generating an order.
- Asset-ID calculation must use the DEX index and market index returned by metadata; it must not infer IDs from the coin string alone.

### 4.3 Universe and metadata invariant

The effective public-data universe is:

```text
HYPE perp
+ HYPE/USDC spot
+ all eligible HIP-3 perps from a complete valid metadata snapshot
```

Depth and trades are subscribed for every active market in that discovered
registry. There is no manually maintained instrument allowlist.

Unknown, delisted, malformed, or metadata-inconsistent instruments are rejected
or pruned before they can stall the public WebSocket or reach the OMS. A partial
metadata response must not clear a previously valid universe.


## 5. Process architecture

Keep two independently deployable processes:

```mermaid
flowchart LR
  WS1[Public Hyperliquid WS] --> Feed[hip-3 feed]
  Feed --> Strategy[Strategy process]
  Feed --> Recorder[Optional recorder]
  WS2[Private Hyperliquid WS] --> OMS[hip-3 OMS]
  Strategy --> OMS
  OMS --> Exchange[Private exchange API]
  Recorder --> Journal[Append-only journal]
  OMS --> Journal
```

### Feed process

Responsibilities:

- Fetch and refresh primary/HIP-3 metadata.
- Build the narrow symbol registry.
- Subscribe to the complete discovered active HYPE and HIP-3 channel universe.
- Decode mids, asset contexts, L2 books, and trades.
- Maintain bounded local state.
- Fan out normalized events to strategy clients.
- Expose connection, drop, lag, and subscription metrics.

The feed must not load or handle agent private keys.

### OMS process

Responsibilities:

- Load and validate agent credentials.
- Maintain account and order books from private events and `/info` reconciliation.
- Enforce rate limits and action priorities.
- Sign and dispatch place, cancel, cancel-by-cloid, and modify actions.
- Prefer private WebSocket posts, with HTTP fallback only when configured.
- Emit sanitized audit records.

The OMS is the only component permitted to submit private exchange actions.

### Strategy process

Responsibilities:

- Connect to feed and optionally OMS.
- Consume only the configured HYPE/HIP-3 universe.
- Maintain strategy-local state and risk limits.
- Produce order intents.
- Default to dry-run and require an explicit live-mode gate for execution.

## 6. Initial interfaces

Use the legacy wire convention unless a measured requirement justifies changing it:

- TCP transport.
- `u32` big-endian length prefix.
- Named MessagePack payload.
- Correlation IDs for request/response operations.
- Unsolicited feed events for market-data updates.

Initial feed operations:

- `Ping`
- `GetSymbols`
- `GetMids`
- `GetAssetCtxs`
- `GetBook`
- `GetStats`
- `Subscribe`
- `Unsubscribe`

Initial OMS operations:

- `Ping`
- `GetOrders`
- `GetAccount`
- `GetBudgets`
- `Place`
- `Cancel`
- `CancelByCloid`
- `Modify`

## 7. State and data-flow rules

- Store prices, sizes, funding, and related numeric values in fixed-point representations for hot-path calculations.
- Preserve exchange decimal-string conventions at wire boundaries.
- Keep the feed book cache bounded by the discovered active registry.
- Prefer full book snapshots for correctness; emit diffs only when cheaper and sequence-safe.
- Reconnect and resubscribe from the authoritative local subscription map.
- Refresh metadata periodically and reconcile the complete desired set after every successful refresh.
- Treat a missing or invalid HIP-3 metadata entry as unavailable, not as a generic primary-market instrument.
- Keep journaling asynchronous and bounded; disk pressure must not block feed fan-out or order submission.

## 8. Configuration baseline

Suggested environment variables:

| Variable | Default | Purpose |
|---|---:|---|
| `HL_NETWORK` | `mainnet` | Exchange network |
| `PORT_HIP3_FEED` | `6002` | Feed TCP port |
| `PORT_HIP3_OMS` | `7000` | OMS TCP port |
| `HL_FEED_LIVE` | disabled | Enable live public connectivity |
| `HL_META_REFRESH_SECS` | `60` | Metadata refresh interval |
| `HL_AGENT_KEY` | unset | OMS signing key |
| `HL_AGENT_ADDRESS` | unset | Optional derived-address check |
| `HL_JOURNAL_DIR` | unset | Optional journal directory |
| `HL_STRATEGY_DRY_RUN` | enabled | Prevent live actions by default |

The feed must discover the complete active HIP-3 universe from metadata rather than rely on a manually maintained allowlist.

## 9. Delivery phases

### Phase 0 — Skeleton and contracts

- Establish the Rust workspace and crate boundaries.
- Define instrument, symbol, asset-ID, fixed-point, and wire-envelope types.
- Add deterministic MessagePack framing and round-trip tests.
- Add configuration parsing with safe defaults.

### Phase 1 — HYPE feed

- Implement public metadata loading.
- Implement HYPE mids, contexts, trades, and bounded L2 subscriptions.
- Implement feed TCP server and a minimal client.
- Add offline/mock WS behavior for tests.
- Add feed stats and reconnect handling.

### Phase 2 — HIP-3 registry and feed

- Load `perpDexs` and per-DEX metadata.
- Resolve `<dex>:<coin>` into an internal symbol and asset ID.
- Include all eligible HIP-3 mids and contexts from the complete metadata universe; do not apply a manually configured allowlist.
- Subscribe and persist `l2Book` and `trades` for every eligible HIP-3 instrument.
- Add tests for multiple DEX indices, unknown symbols, delistings, and reconnect resubscription.

### Phase 3 — OMS

- Implement signer and nonce clock.
- Implement account/order reconciliation.
- Implement rate limiting and action priority.
- Implement private WS session with HTTP fallback.
- Keep live ordering disabled in examples and test paths.

### Phase 4 — Strategy and risk boundary

- Add event-driven strategy client.
- Maintain local top-of-book for HYPE/HIP-3 only.
- Add intent generation, dry-run output, and explicit execution gating.
- Add basic per-instrument and aggregate risk checks before OMS submission.

### Phase 5 — Persistence and operations

- Add asynchronous feed recorder and OMS audit journal.
- Use append-only length-prefixed MessagePack day files.
- Add bounded queue, drop/write counters, timed flush, and journal inspection tooling.
- Add systemd examples and retention guidance.
- Validate live feed and recorder smoke paths without placing live orders.

## 10. Verification requirements

Each phase must have observable checks:

- Unit tests for wire compatibility, fixed-point conversion, symbol filtering, and HIP-3 asset-ID resolution.
- Mock feed tests for reconnects, unknown instruments, stale metadata, and subscription caps.
- Mock OMS tests for signing, rate limits, action priority, reconciliation, and dry-run behavior.
- Smoke test that starts feed and client, requests HYPE/HIP-3 symbols, receives market events, and reports stats.
- Optional live public-feed smoke test that does not require OMS credentials or send orders.
- Journal smoke test proving files grow and frames can be decoded after a feed run.

## 11. Decisions to make during implementation

1. Whether HYPE spot is enabled in the first executable milestone or added after HYPE perp.
2. Whether HIP-3 L2 depth is required for every configured instrument or only selected instruments.
3. The first strategy/risk policy beyond dry-run quote generation.
4. Final environment-variable names and binary/package names.
5. Whether the first strategy client is Rust-only or Rust plus Python.

Until explicitly changed, preserve the legacy safety and architecture constraints above.
