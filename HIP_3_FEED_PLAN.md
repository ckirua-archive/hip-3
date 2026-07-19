# HIP-3 Feed Plan

## 1. Decision

The feed will keep active market-data channels for the complete supported universe:

- HYPE perpetual.
- HYPE/USDC spot.
- Every currently listed, non-delisted HIP-3 perpetual returned by exchange metadata.

This is intentionally different from a general Hyperliquid feed. We do not subscribe to unrelated primary perps, unrelated spot pairs, or a partial HIP-3 allowlist. The HIP-3 universe is expected to remain small enough that full coverage, in-memory state, and persistence are practical.

The feed should still retain defensive limits and observability. “Subscribe all supported symbols” does not mean “accept unbounded symbols from configuration or a broken metadata response.”

## 2. Feed responsibilities

The feed owns the complete public-data lifecycle:

1. Discover supported HYPE and HIP-3 instruments from metadata.
2. Assign stable internal identities and exchange asset IDs.
3. Maintain one authoritative desired subscription set.
4. Keep public channels alive across reconnects and metadata refreshes.
5. Normalize mids, contexts, books, trades, and WebSocket status.
6. Maintain current in-memory state for low-latency consumers.
7. Persist all accepted feed events asynchronously.
8. Expose enough counters to prove that discovery, subscription, decoding, fan-out, and persistence are healthy.

The feed never loads agent keys and never submits private exchange actions.

## 3. Supported universe

### 3.1 Primary HYPE markets

The first supported primary markets are fixed by product scope:

| Instrument | Exchange identity | Required data |
|---|---|---|
| HYPE perpetual | `HYPE` on primary perp DEX | mids, asset context, L2 book, trades |
| HYPE/USDC spot | `@<spot_universe_index>` from `spotMeta` (currently `@107` on mainnet) | mid, asset context when available, L2 book, trades |

The spot identifier must come from `spotMeta.universe`; it must not be constructed from the token name. The spot order asset ID is `10_000 + spot_universe_index`, which is distinct from the token index.

### 3.2 HIP-3 markets

Every non-delisted HIP-3 perpetual in the exchange metadata is supported:

```text
<dex>:<coin>
```

Examples:

```text
xyz:TSLA
xyz:NVDA
otherdex:COIN
```

The feed must discover these from `perpDexs` plus the corresponding per-DEX metadata. It must not maintain a manually copied list of HIP-3 symbols as the source of truth.

A metadata entry is eligible only when all required identity fields are valid:

- DEX name is present for HIP-3 markets.
- Coin name is non-empty and unique within the effective universe.
- DEX index is known.
- Market index within that DEX is known.
- The market is not delisted.
- Size decimals and other required trading metadata parse successfully.

Malformed or ambiguous entries are excluded, logged, counted, and never subscribed.

### 3.3 Universe snapshot

The registry publishes a complete snapshot:

```text
HYPE perp
+ HYPE/USDC spot
+ all eligible HIP-3 perps
```

Each entry includes at least:

- stable internal `SymbolId`;
- market kind: perp or spot;
- canonical exchange coin;
- DEX name and DEX index for HIP-3 perps;
- index within the relevant metadata universe;
- exchange `AssetId`;
- size and price precision;
- delisted/tradeable status;
- latest asset context, when available.

A refresh produces a snapshot and a diff. Consumers must not infer an instrument's asset ID from its display name.

## 4. Channels

### 4.1 Required channels per instrument

For every eligible symbol, maintain:

- `l2Book` for current depth.
- `trades` for public trade flow.

For global channels, maintain the relevant upstream subscriptions and filter/normalize their events against the complete registry:

- `allMids` for primary HYPE and spot mids.
- `allDexsAssetCtxs` for primary and HIP-3 perp contexts.
- Any spot context channel required by the exchange's public protocol.

The upstream subscription details are:

- `allMids` with no `dex` for primary perps plus spot mids.
- `allMids` with `dex: "<dex>"` for each HIP-3 DEX when per-DEX mids are required.
- One `allDexsAssetCtxs` subscription for perp contexts across DEXes.
- One `l2Book` and one `trades` subscription per supported exchange coin.

The public API documents `l2Book` as a snapshot-style feed and `trades` as an array of trade updates. Subscription acknowledgements must be tracked; an open socket without a successful acknowledgement is not an active channel.

The downstream feed may publish one normalized event type per update, but persistence must retain enough identity to distinguish DEX, market kind, and symbol.

### 4.2 Desired subscription map

The feed maintains one authoritative map:

```text
MarketKey -> { L2Book, Trades }
```

The map is derived only from the current validated registry. It is used for:

- initial connection subscriptions;
- reconnect resubscription;
- metadata-refresh reconciliation;
- metrics and diagnostics;
- persistence metadata.

No component should maintain a second independent list of active symbols.

### 4.3 Refresh reconciliation

Metadata refresh must be monotonic from the consumer's perspective:

1. Fetch and validate all relevant metadata.
2. Build the candidate complete registry off to the side.
3. Reject malformed entries without replacing valid current state.
4. Publish a registry snapshot/diff.
5. Compute `desired - active` subscriptions.
6. Subscribe newly eligible symbols.
7. Compute `active - desired`.
8. Unsubscribe removed or delisted symbols.
9. Retain active subscriptions that are still valid.
10. Record the resulting desired and acknowledged sets.

If a refresh fails, retain the previous registry and subscription set. An empty or partial metadata response must not silently unsubscribe the entire universe.

### 4.4 Reconnect behavior

On WebSocket disconnect:

1. Mark feed status disconnected.
2. Keep the desired subscription map and local registry.
3. Clear only transport-level acknowledged state.
4. Reconnect with bounded backoff.
5. Resubscribe all desired global and per-symbol channels.
6. Wait for expected acknowledgements or timeout per subscription batch.
7. Publish a connected status only after the session is usable.

The feed should treat missing acknowledgements, invalid subscription responses, and an unexpectedly silent socket as connection-health failures, not as successful subscriptions.

## 5. In-memory state

Maintain bounded state for every supported symbol:

- latest mid;
- latest perp/spot asset context;
- latest complete L2 book;
- last book sequence or update timestamp, when supplied;
- recent trades ring buffer;
- last event and receive timestamps;
- subscription state;
- decode/apply/publish error counters.

The state is keyed by a stable `MarketKey`, not by a vector position or display-only coin string.

For L2 books:

- accept only valid snapshots/updates for the intended symbol;
- detect sequence gaps or invalid transitions when sequence data exists;
- invalidate and request a replacement snapshot after a gap;
- never publish a diff against an unknown or stale base;
- expose book age and last-update time.

## 6. Event model and fan-out

The public feed should expose normalized events with explicit instrument identity:

- `SymbolsSnapshot` and `SymbolsDiff`;
- `AllMids` or normalized per-market mid updates;
- `AssetCtx` updates;
- full `L2Book` snapshots;
- `L2BookDiff` only when sequence-safe;
- `Trades` batches;
- `WsStatus`;
- periodic heartbeat and health metrics.

TCP fan-out remains bounded and non-blocking for the upstream processing loop:

- slow clients may drop queued events;
- drops and lag are counted per client and globally;
- a client must request fresh snapshots after detecting a gap;
- feed state remains available through `GetSymbols`, `GetMids`, `GetAssetCtxs`, and `GetBook`.

## 7. Persistence

Because the supported universe is intentionally small, persist all accepted normalized feed events rather than only a strategy-selected subset.

### 7.1 Persistence boundary

Persistence occurs after:

1. successful protocol decode;
2. instrument resolution or explicit global-event classification;
3. validation and state application;
4. event timestamping.

Invalid frames are counted and logged as decode/validation errors but are not written as valid market events.

For diagnostics, transport status, subscription acknowledgements, metadata snapshots/diffs, and validation failures should be written to a separate operational stream or structured log.

### 7.2 Journal streams

Recommended streams:

```text
feed-symbols.msgpack
feed-mids.msgpack
feed-contexts.msgpack
feed-books.msgpack
feed-trades.msgpack
feed-status.msgpack
```

Each file contains repeated frames:

```text
u32 big-endian length + named MessagePack body
```

Every market event record should contain:

- receive timestamp in Unix milliseconds or microseconds;
- exchange timestamp when supplied;
- `MarketKey` / canonical coin;
- DEX and asset ID when applicable;
- source channel;
- sequence/update identifier when applicable;
- normalized payload.

Retain exchange timestamps and local receive timestamps separately. Local timestamps are required for latency and stall diagnosis.

### 7.3 Queue and flush policy

Persistence must not block WebSocket decode, state application, fan-out, or OMS communication:

- encode and enqueue in the feed task;
- drain through a background writer;
- use a bounded drop-oldest queue as a last-resort overload guard;
- expose `enqueued`, `written`, `dropped`, and `write_errors`;
- buffer userspace writes;
- flush on a byte threshold and on a short timed interval;
- flush and drain on orderly shutdown;
- rotate by UTC day.

Drops are an operational fault for this product because the goal is to persist the complete small universe. They must be visible in health status and logs, even though the queue remains bounded to protect the live path.

### 7.4 Persistence guarantees

The initial journal is an append log, not a restart source of truth:

- after restart, metadata and live WebSocket state are authoritative;
- journals are for audit, replay, diagnostics, and offline analytics;
- a partially written final frame must be detectable and safely ignored by readers;
- journal readers must validate frame lengths and stop at the first incomplete/corrupt tail;
- files must be written without credentials or private order secrets.

## 8. Health model

Expose at least:

### Universe

- eligible symbol count;
- rejected metadata count;
- HYPE perp present;
- HYPE spot present;
- HIP-3 count by DEX;
- delisted/removed count.

### Subscriptions

- desired symbol/channel count;
- acknowledged symbol/channel count;
- pending subscribe/unsubscribe count;
- subscription acknowledgement failures;
- resubscription count;
- stale channel count.

### Data

- latest event timestamp per symbol/channel;
- book age per symbol;
- decoded events by channel;
- validation failures;
- sequence gaps and snapshot recoveries;
- feed-to-publish latency.

### Persistence

- queue depth;
- enqueued/written/dropped/write-error totals;
- oldest queued event age;
- last successful flush timestamp;
- bytes written per stream.

A feed is healthy only when the desired and acknowledged sets converge and every eligible symbol has fresh data within a configured age threshold. A connected TCP/WebSocket socket alone is not sufficient.

## 9. Failure handling

- **Metadata HTTP failure:** retain the last valid registry and subscriptions; retry with backoff.
- **Partial metadata:** reject the refresh unless it can be proven complete; never clear valid state from an incomplete response.
- **Unknown symbol event:** count and log it; do not add it implicitly to the supported universe.
- **Subscription rejection:** mark the channel unhealthy, retry with bounded backoff, and expose the exact symbol/channel error.
- **Socket stalls:** detect by heartbeat/event-age thresholds; reconnect even if the TCP socket remains open.
- **Book gap:** invalidate the affected book and recover with a full snapshot.
- **Journal overload:** raise health failure and counters; preserve live feed responsiveness.
- **Process restart:** rebuild from metadata and live subscriptions; do not assume journal replay restores exchange state.

## 10. Feasibility check

The official API documentation confirms:

- `perpDexs` returns the primary DEX at index `0` plus named builder DEXes.
- `metaAndAssetCtxs` accepts an optional `dex` and returns `[meta, assetCtxs]`.
- `spotMetaAndAssetCtxs` returns `[spotMeta, assetCtxs]`.
- `l2Book` subscriptions use `{ "type": "l2Book", "coin": "<coin>" }`.
- `trades` subscriptions use `{ "type": "trades", "coin": "<coin>" }`.
- `allMids` can be subscribed per DEX with an optional `dex`.
- `allDexsAssetCtxs` provides contexts across DEXes.
- HYPE spot is represented by the metadata-derived spot coin (`@107` on mainnet at the time of this check).
- Spot order asset IDs are `10_000 + spot universe index`.
- HIP-3 order asset IDs are `100_000 + perp_dex_index * 10_000 + index_in_meta`.

The legacy `MAX_DEPTH_COINS = 32` limit is not suitable for this product: the live check observed 116 supported markets and 232 per-symbol channels. Feed 0 must not encode that legacy cap. Any replacement guard should be a clearly documented operational safety limit above the complete metadata-derived universe and must fail closed rather than silently dropping symbols.

Metadata shape observed in the same check:

```text
primary meta universe: 232 perps; HYPE at index_in_meta 159
spot meta universe: 313 pairs; HYPE spot coin @107; spot index 107; asset ID 10107
```
Live public smoke check performed on 2026-07-19:

```text
perp DEX entries: 10 total (primary + 9 named DEXes)
eligible HIP-3 symbols: 114
supported markets including HYPE perp and HYPE spot: 116
per-symbol channels: 232 (116 l2Book + 116 trades)
subscription acknowledgements: 232 / 232
subscription errors: 0
observed l2Book updates: 381
observed trades updates: 177
```

This is a point-in-time mainnet observation, not a hardcoded capacity assumption. The implementation must recalculate the universe and channel count from each complete metadata refresh.

Official references:

- https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint.md
- https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions.md
- https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/asset-ids.md

## 11. Implementation phases

### Feed 0 — Contracts

- Define `MarketKey`, `SymbolId`, `AssetId`, registry snapshots/diffs, feed events, and subscription state.
- Define MessagePack framing and journal record envelopes.
- Define configuration and health counters.

### Feed 1 — Complete discovery

- Load primary perp metadata, `perpDexs`, per-DEX perp metadata, and spot metadata.
- Resolve HYPE perp, HYPE/USDC spot, and all eligible HIP-3 perps.
- Add tests for DEX-indexed asset IDs, duplicate coins, malformed metadata, and delistings.

### Feed 2 — Complete subscriptions

- Implement initial full subscription set.
- Implement acknowledgement tracking.
- Implement refresh reconciliation.
- Implement reconnect/resubscribe of the entire desired map.
- Add stall detection and channel-health reporting.

### Feed 3 — State and client API

- Add per-symbol mids, contexts, books, trades, and timestamps.
- Add snapshot and event APIs.
- Add bounded TCP fan-out with gap recovery semantics.

### Feed 4 — Persist everything

- Add per-stream append journals.
- Add async queue, buffered writer, timed flush, daily rotation, and counters.
- Add journal reader validation and inspection command.
- Add an end-to-end test proving every accepted instrument/channel event reaches a journal stream.

### Feed 5 — Live public smoke

- Start the feed in public-live mode.
- Verify the complete registry contains HYPE perp, HYPE spot, and all eligible HIP-3 markets.
- Verify desired subscriptions converge to acknowledged subscriptions.
- Verify each symbol receives fresh events.
- Verify all journal streams grow and can be decoded.
- Do not require OMS credentials or submit orders.

## 12. Acceptance criteria

The feed plan is complete when:

- all eligible HIP-3 symbols from a valid metadata snapshot are represented;
- HYPE perp and HYPE/USDC spot are present or produce an explicit, actionable metadata error;
- every supported symbol has active `l2Book` and `trades` channels where the exchange supports them;
- reconnects restore the complete desired subscription set;
- refreshes add newly listed symbols and remove delisted symbols without losing valid state;
- malformed or partial metadata cannot wipe the active universe;
- normalized events are available through the client API for every supported symbol;
- all accepted market events are persisted asynchronously;
- journal drops, gaps, stale symbols, and subscription failures are visible;
- live public-feed validation passes without private credentials or live orders.
