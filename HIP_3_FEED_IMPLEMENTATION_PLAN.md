# HIP-3 Feed 0 Implementation Plan

## Objective

Build the first executable feed contracts for the complete HYPE + HIP-3 universe. This phase does not connect to the live exchange yet. It establishes types, deterministic identity resolution, subscription state, event envelopes, and journal envelopes so later feed work has stable interfaces.

## Target workspace

Create a Rust workspace in this repository with a shared types crate first:

```text
Cargo.toml
crates/
  hip3-types/
    Cargo.toml
    src/
      lib.rs
      fixed.rs
      identity.rs
      registry.rs
      subscription.rs
      feed_event.rs
      journal.rs
```

Crate/package names can follow repository conventions, but the contracts must remain small and reusable by feed, recorder, strategy, and OMS crates.

## Required contracts

### `MarketKind`

```rust
pub enum MarketKind {
    Perp,
    Spot,
}
```

### `MarketKey`

A stable, serializable identity that distinguishes primary HYPE, HYPE spot, and HIP-3 markets. It must not depend on a vector position.

Required properties:

- hashable and orderable;
- serializable/deserializable;
- explicit market kind;
- canonical exchange coin;
- DEX identity for HIP-3 perps;
- no ambiguity between a perp named `HYPE` and a spot coin such as `@107`.

A reasonable shape is:

```rust
pub struct MarketKey {
    pub kind: MarketKind,
    pub dex: String,
    pub coin: String,
}
```

Use an empty DEX only for the primary perp DEX and spot. Validate that HIP-3 perps have a non-empty DEX.

### `AssetId`

A newtype around the exchange integer asset ID:

```rust
pub struct AssetId(pub u32);
```

Required deterministic rules:

- primary perp: `index_in_meta`;
- HIP-3 perp: `100_000 + perp_dex_index * 10_000 + index_in_meta`;
- spot: `10_000 + spot_universe_index`.

These rules must be unit-tested, including HYPE spot's metadata-derived index. Token index must not be used as spot asset ID.

### `Symbol`

A registry entry containing:

- `MarketKey`;
- `SymbolId` stable within a registry snapshot lineage;
- `AssetId`;
- DEX index when applicable;
- metadata index;
- size decimals;
- tradeable/delisted state;
- optional latest context.

Do not add live JSON parsing in Feed 0 unless required for fixtures. The contract should accept already normalized metadata inputs so parsing can be tested separately.

### `SymbolRegistry`

Provide:

- complete snapshot retrieval;
- lookup by `MarketKey`;
- lookup by canonical coin plus market kind/DEX;
- asset-ID lookup;
- `snapshot()`;
- `diff(previous, current)`;
- validation that HYPE perp and HYPE spot are present;
- validation that all HIP-3 entries have DEX/index/asset identity;
- deterministic ordering for serialized snapshots and tests.

The registry must support the complete metadata-discovered HIP-3 set. It must not require a manually configured HIP-3 allowlist.

### `SubscriptionState`

Represent desired, pending, and acknowledged channels separately:

```rust
pub enum FeedChannel {
    AllMids { dex: Option<String> },
    AllDexsAssetCtxs,
    L2Book,
    Trades,
}

pub struct SubscriptionKey {
    pub market: Option<MarketKey>,
    pub channel: FeedChannel,
}
```

Required operations:

- construct desired state from a complete registry;
- compute subscribe delta;
- compute unsubscribe delta;
- mark acknowledged/rejected;
- clear transport acknowledgements on disconnect while retaining desired state;
- report pending and missing acknowledgements;
- deterministic ordering for batch operations.

For each supported market, desired state must include `L2Book` and `Trades`. Global channels must include primary mids, per-HIP-3-Dex mids as needed, and all-Dex contexts.

### `FeedEvent`

Define normalized, serializable event envelopes for:

- symbol snapshot;
- symbol diff;
- mids;
- perp/spot asset context;
- L2 book snapshot;
- L2 book diff placeholder with sequence/base identity;
- trade batch;
- subscription status;
- WebSocket status;
- heartbeat.

Every market-specific event must carry `MarketKey` or an equivalent unambiguous identity. Preserve both exchange timestamp and local receive timestamp where available.

### `JournalRecord`

Define a persistence envelope that wraps accepted normalized events:

```rust
pub struct JournalRecord<T> {
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
    pub source: JournalSource,
    pub market: Option<MarketKey>,
    pub payload: T,
}
```

Define stream/source values for symbols, mids, contexts, books, trades, and status. Keep credentials and private order data out of these contracts.

## Implementation sequence

1. Scaffold workspace and `hip3-types` crate.
2. Implement `MarketKind`, `MarketKey`, `AssetId`, and fixed-point placeholder/newtype only if needed by event types.
3. Implement symbol and registry snapshots with validation and deterministic ordering.
4. Implement subscription state and delta calculations.
5. Implement feed event and journal envelopes.
6. Add serde + named MessagePack round-trip tests.
7. Add boundary tests for HYPE, HYPE spot `@107`, one primary perp, and multiple HIP-3 DEXes.
8. Add failure tests for duplicate identities, missing DEX, missing index, delisted symbols, and partial required universe.

## Acceptance criteria

- `cargo test --workspace` passes.
- Registry builds the complete supported universe from normalized fixture entries.
- HYPE perp, HYPE spot, and all eligible HIP-3 fixtures resolve to deterministic identities and asset IDs.
- Spot asset ID uses `10_000 + spot universe index`.
- HIP-3 asset ID uses DEX index and per-DEX metadata index.
- Subscription deltas correctly add all new symbols, remove delisted symbols, and preserve unchanged acknowledgements.
- Disconnect clears acknowledged state but does not clear desired state.
- Feed and journal events round-trip through named MessagePack.
- No live network access, private keys, order submission, or placeholder TODO implementation is introduced in Feed 0.

## Explicit non-goals

- HTTP `/info` client implementation.
- Live public WebSocket session.
- L2 sequence recovery.
- TCP fan-out server.
- Journal file writer.
- OMS or strategy behavior.
