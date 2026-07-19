use hip3_types::{
    AssetContextData, FeedEvent, L2BookDiff, L2BookSnapshot, MarketKey, Price, RegistryDiff,
    RegistryError, RegistrySnapshot, SubscriptionAckStatus, SubscriptionKey, SubscriptionState,
    Symbol, SymbolRegistry, Trade, TradeBatch,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use thiserror::Error;

/// The default number of trades retained for each market.
pub const DEFAULT_TRADE_CAPACITY: usize = 256;

/// A complete in-memory book and its recovery state.
#[derive(Clone, Debug, PartialEq)]
pub struct BookState {
    pub bids: Vec<hip3_types::BookLevel>,
    pub asks: Vec<hip3_types::BookLevel>,
    pub sequence: Option<u64>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
    /// False after a sequence gap until a complete snapshot is received.
    pub valid: bool,
    /// True when the consumer must request a complete snapshot before applying diffs.
    pub needs_snapshot: bool,
}

impl BookState {
    fn from_snapshot(snapshot: &L2BookSnapshot) -> Self {
        let mut book = Self {
            bids: snapshot.bids.clone(),
            asks: snapshot.asks.clone(),
            sequence: snapshot.sequence,
            exchange_ts_ms: snapshot.exchange_ts_ms,
            received_at_ms: snapshot.received_at_ms,
            valid: true,
            needs_snapshot: false,
        };
        normalize_levels(&mut book.bids, true);
        normalize_levels(&mut book.asks, false);
        book
    }

    /// Whether this book can safely accept a sequence-qualified diff.
    pub fn ready_for_diffs(&self) -> bool {
        self.valid && !self.needs_snapshot && self.sequence.is_some()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MarketTimestamps {
    pub latest_received_at_ms: u64,
    pub latest_exchange_ts_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedHealth {
    pub event_count: u64,
    pub unknown_market_events: u64,
    pub sequence_gaps: u64,
    /// Number of markets whose book currently requires a recovery snapshot.
    pub stale_symbols: usize,
    /// Number of stale/gap diffs observed over the lifetime of this core.
    pub stale_book_events: u64,
    pub book_count: usize,
    pub trade_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyResult {
    Applied,
    RegistryReplaced,
    RegistryUpdated,
    /// The event named a market not present in the current registry.
    IgnoredUnknownMarket { market: MarketKey },
    /// The current book was invalidated and a complete snapshot is required.
    StaleBook {
        market: MarketKey,
        expected_sequence: Option<u64>,
        base_sequence: u64,
        received_sequence: u64,
    },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum FeedCoreError {
    #[error("registry rejected feed update: {0}")]
    Registry(#[from] RegistryError),
}

/// Bounded, synchronous state for the complete normalized public feed.
///
/// FeedCore deliberately has no transport or persistence concerns. It accepts
/// already-normalized `hip3_types::FeedEvent` values and applies them in call
/// order while retaining only bounded per-market state.
pub struct FeedCore {
    registry: SymbolRegistry,
    subscriptions: SubscriptionState,
    mids: BTreeMap<MarketKey, Price>,
    asset_contexts: BTreeMap<MarketKey, AssetContextData>,
    /// Exchange timestamps for context updates are tracked separately from
    /// market activity: a newer book/mid must not make an older context win.
    context_exchange_timestamps: BTreeMap<MarketKey, Option<u64>>,
    books: BTreeMap<MarketKey, BookState>,
    trades: BTreeMap<MarketKey, VecDeque<Trade>>,
    timestamps: BTreeMap<MarketKey, MarketTimestamps>,
    trade_capacity: usize,
    event_count: u64,
    unknown_market_events: u64,
    sequence_gaps: u64,
    stale_book_events: u64,
    latest_received_at_ms: Option<u64>,
    latest_exchange_ts_ms: Option<u64>,
}

impl FeedCore {
    /// Construct a core from a normalized registry snapshot.
    pub fn new(snapshot: RegistrySnapshot) -> Result<Self, FeedCoreError> {
        Self::with_trade_capacity(snapshot, DEFAULT_TRADE_CAPACITY)
    }

    /// Construct a core from a normalized registry snapshot.
    pub fn from_snapshot(snapshot: RegistrySnapshot) -> Result<Self, FeedCoreError> {
        Self::new(snapshot)
    }

    /// Construct a core while selecting the bounded per-market trade ring size.
    pub fn with_trade_capacity(
        snapshot: RegistrySnapshot,
        trade_capacity: usize,
    ) -> Result<Self, FeedCoreError> {
        let registry = SymbolRegistry::new(snapshot.symbols)?;
        let subscriptions = SubscriptionState::from_registry(&registry);
        let mut asset_contexts = BTreeMap::new();
        for symbol in registry.symbols() {
            if let Some(context) = &symbol.latest_context {
                asset_contexts.insert(symbol.key.clone(), context.clone());
            }
        }
        Ok(Self {
            registry,
            subscriptions,
            mids: BTreeMap::new(),
            asset_contexts,
            context_exchange_timestamps: BTreeMap::new(),
            books: BTreeMap::new(),
            trades: BTreeMap::new(),
            timestamps: BTreeMap::new(),
            trade_capacity,
            event_count: 0,
            unknown_market_events: 0,
            sequence_gaps: 0,
            stale_book_events: 0,
            latest_received_at_ms: None,
            latest_exchange_ts_ms: None,
        })
    }

    pub fn registry(&self) -> &SymbolRegistry {
        &self.registry
    }

    pub fn registry_snapshot(&self) -> RegistrySnapshot {
        self.registry.snapshot()
    }

    pub fn subscriptions(&self) -> &SubscriptionState {
        &self.subscriptions
    }

    pub fn subscription_state(&self) -> &SubscriptionState {
        &self.subscriptions
    }

    pub fn desired_subscriptions(&self) -> &BTreeSet<SubscriptionKey> {
        self.subscriptions.desired()
    }

    pub fn mids(&self) -> &BTreeMap<MarketKey, Price> {
        &self.mids
    }

    pub fn mid(&self, market: &MarketKey) -> Option<Price> {
        self.mids.get(market).copied()
    }

    pub fn asset_contexts(&self) -> &BTreeMap<MarketKey, AssetContextData> {
        &self.asset_contexts
    }

    pub fn asset_context(&self, market: &MarketKey) -> Option<&AssetContextData> {
        self.asset_contexts.get(market)
    }

    pub fn books(&self) -> &BTreeMap<MarketKey, BookState> {
        &self.books
    }

    pub fn book(&self, market: &MarketKey) -> Option<&BookState> {
        self.books.get(market)
    }

    pub fn trades(&self, market: &MarketKey) -> Option<&VecDeque<Trade>> {
        self.trades.get(market)
    }

    pub fn trade_count(&self, market: &MarketKey) -> usize {
        self.trades.get(market).map_or(0, VecDeque::len)
    }

    pub fn trade_capacity(&self) -> usize {
        self.trade_capacity
    }

    pub fn timestamps(&self, market: &MarketKey) -> Option<MarketTimestamps> {
        self.timestamps.get(market).copied()
    }

    pub fn latest_received_at_ms(&self) -> Option<u64> {
        self.latest_received_at_ms
    }

    pub fn latest_exchange_ts_ms(&self) -> Option<u64> {
        self.latest_exchange_ts_ms
    }

    pub fn health(&self) -> FeedHealth {
        FeedHealth {
            event_count: self.event_count,
            unknown_market_events: self.unknown_market_events,
            sequence_gaps: self.sequence_gaps,
            stale_symbols: self
                .books
                .values()
                .filter(|book| book.needs_snapshot)
                .count(),
            stale_book_events: self.stale_book_events,
            book_count: self.books.len(),
            trade_count: self.trades.values().map(VecDeque::len).sum(),
        }
    }

    pub fn health_counters(&self) -> FeedHealth {
        self.health()
    }

    pub fn stale_symbols(&self) -> BTreeSet<MarketKey> {
        self.books
            .iter()
            .filter(|(_, book)| book.needs_snapshot)
            .map(|(market, _)| market.clone())
            .collect()
    }

    /// Apply one normalized event synchronously.
    pub fn apply(&mut self, event: FeedEvent) -> Result<ApplyResult, FeedCoreError> {
        self.event_count = self.event_count.saturating_add(1);
        self.latest_received_at_ms = Some(
            self.latest_received_at_ms
                .map_or(event.received_at_ms(), |value| value.max(event.received_at_ms())),
        );
        match event {
            FeedEvent::SymbolsSnapshot {
                snapshot,
                received_at_ms: _,
            } => {
                self.replace_registry(SymbolRegistry::new(snapshot.symbols)?)?;
                Ok(ApplyResult::RegistryReplaced)
            }
            FeedEvent::SymbolsDiff {
                diff,
                received_at_ms: _,
            } => {
                self.apply_registry_diff(diff)?;
                Ok(ApplyResult::RegistryUpdated)
            }
            FeedEvent::Mids(update) => {
                if !self.is_known(&update.market) {
                    return Ok(self.unknown_market(update.market));
                }
                self.mids.insert(update.market.clone(), update.mid);
                self.touch(&update.market, update.received_at_ms, update.exchange_ts_ms);
                Ok(ApplyResult::Applied)
            }
            FeedEvent::AssetCtx(update) => {
                if !self.is_known(&update.market) {
                    return Ok(self.unknown_market(update.market));
                }
                let market = update.market.clone();
                let previous_ts = self.context_exchange_timestamps.get(&market).copied().flatten();
                let stale = match (update.exchange_ts_ms, previous_ts) {
                    (Some(incoming), Some(previous)) => incoming < previous,
                    _ => false,
                };
                if !stale {
                    let mut context = self.asset_contexts.get(&market).cloned().unwrap_or_default();
                    context.mark_price = update.context.mark_price.or(context.mark_price);
                    context.oracle_price = update.context.oracle_price.or(context.oracle_price);
                    context.funding = update.context.funding.or(context.funding);
                    self.asset_contexts.insert(market.clone(), context);
                    if update.exchange_ts_ms.is_some() || previous_ts.is_none() {
                        self.context_exchange_timestamps.insert(market.clone(), update.exchange_ts_ms.or(previous_ts));
                    }
                    self.touch(&market, update.received_at_ms, update.exchange_ts_ms);
                }
                Ok(ApplyResult::Applied)
            }
            FeedEvent::L2BookSnapshot(snapshot) => {
                if !self.is_known(&snapshot.market) {
                    return Ok(self.unknown_market(snapshot.market));
                }
                let market = snapshot.market.clone();
                let book = BookState::from_snapshot(&snapshot);
                self.touch(&market, snapshot.received_at_ms, snapshot.exchange_ts_ms);
                self.books.insert(market, book);
                Ok(ApplyResult::Applied)
            }
            FeedEvent::L2BookDiff(diff) => self.apply_book_diff(diff),
            FeedEvent::Trades(batch) => self.apply_trades(batch),
            FeedEvent::SubscriptionStatus(status) => {
                if let Some(market) = status.key.market.as_ref() {
                    if !self.is_known(market) {
                        return Ok(self.unknown_market(market.clone()));
                    }
                }
                match status.status {
                    SubscriptionAckStatus::Subscribed => {
                        self.subscriptions.acknowledge(status.key)
                    }
                    SubscriptionAckStatus::Unsubscribed => {
                        self.subscriptions.mark_unsubscribed([status.key])
                    }
                    SubscriptionAckStatus::Rejected => self.subscriptions.reject(status.key),
                }
                Ok(ApplyResult::Applied)
            }
            FeedEvent::WsStatus(status) => {
                self.latest_received_at_ms = Some(
                    self.latest_received_at_ms
                        .map_or(status.received_at_ms, |value| value.max(status.received_at_ms)),
                );
                Ok(ApplyResult::Applied)
            }
            FeedEvent::Heartbeat(heartbeat) => {
                self.latest_received_at_ms = Some(
                    self.latest_received_at_ms.map_or(heartbeat.received_at_ms, |value| {
                        value.max(heartbeat.received_at_ms)
                    }),
                );
                if let Some(exchange_ts_ms) = heartbeat.exchange_ts_ms {
                    self.latest_exchange_ts_ms = Some(
                        self.latest_exchange_ts_ms
                            .map_or(exchange_ts_ms, |value| value.max(exchange_ts_ms)),
                    );
                }
                Ok(ApplyResult::Applied)
            }
        }
    }

    pub fn apply_event(&mut self, event: FeedEvent) -> Result<ApplyResult, FeedCoreError> {
        self.apply(event)
    }

    fn apply_book_diff(&mut self, diff: L2BookDiff) -> Result<ApplyResult, FeedCoreError> {
        if !self.is_known(&diff.market) {
            return Ok(self.unknown_market(diff.market));
        }
        let market = diff.market.clone();
        let expected_sequence = self.books.get(&market).and_then(|book| book.sequence);
        let ready = self
            .books
            .get(&market)
            .is_some_and(BookState::ready_for_diffs);
        if !ready || expected_sequence != Some(diff.base_sequence) || diff.sequence <= diff.base_sequence {
            if let Some(book) = self.books.get_mut(&market) {
                book.valid = false;
                book.needs_snapshot = true;
                book.sequence = None;
            } else {
                self.books.insert(
                    market.clone(),
                    BookState {
                        bids: Vec::new(),
                        asks: Vec::new(),
                        sequence: None,
                        exchange_ts_ms: None,
                        received_at_ms: diff.received_at_ms,
                        valid: false,
                        needs_snapshot: true,
                    },
                );
            }
            self.sequence_gaps = self.sequence_gaps.saturating_add(1);
            self.stale_book_events = self.stale_book_events.saturating_add(1);
            self.touch(&market, diff.received_at_ms, diff.exchange_ts_ms);
            return Ok(ApplyResult::StaleBook {
                market,
                expected_sequence,
                base_sequence: diff.base_sequence,
                received_sequence: diff.sequence,
            });
        }
        {
            let book = self.books.get_mut(&market).expect("ready book exists");
            apply_levels(&mut book.bids, &diff.bids, true);
            apply_levels(&mut book.asks, &diff.asks, false);
            book.sequence = Some(diff.sequence);
            book.exchange_ts_ms = diff.exchange_ts_ms.or(book.exchange_ts_ms);
            book.received_at_ms = diff.received_at_ms;
        }
        self.touch(&market, diff.received_at_ms, diff.exchange_ts_ms);
        Ok(ApplyResult::Applied)
    }

    fn apply_trades(&mut self, batch: TradeBatch) -> Result<ApplyResult, FeedCoreError> {
        if !self.is_known(&batch.market) {
            return Ok(self.unknown_market(batch.market));
        }
        if self.trade_capacity > 0 {
            let ring = self.trades.entry(batch.market.clone()).or_default();
            ring.extend(batch.trades);
            while ring.len() > self.trade_capacity {
                ring.pop_front();
            }
        }
        self.touch(&batch.market, batch.received_at_ms, batch.exchange_ts_ms);
        Ok(ApplyResult::Applied)
    }

    fn apply_registry_diff(&mut self, diff: RegistryDiff) -> Result<(), FeedCoreError> {
        let mut symbols: BTreeMap<MarketKey, Symbol> = self
            .registry
            .symbols()
            .iter()
            .cloned()
            .map(|symbol| (symbol.key.clone(), symbol))
            .collect();
        for symbol in diff.removed {
            symbols.remove(&symbol.key);
        }
        for symbol in diff.added {
            symbols.insert(symbol.key.clone(), symbol);
        }
        for change in diff.changed {
            symbols.insert(change.after.key.clone(), change.after);
        }
        self.replace_registry(SymbolRegistry::new(symbols.into_values().collect())?)
    }

    fn replace_registry(&mut self, registry: SymbolRegistry) -> Result<(), FeedCoreError> {
        self.registry = registry;
        self.subscriptions.set_registry(&self.registry);
        self.prune_unknown_state();
        Ok(())
    }

    fn prune_unknown_state(&mut self) {
        let known = |market: &MarketKey| self.registry.lookup(market).is_some();
        self.mids.retain(|market, _| known(market));
        self.asset_contexts.retain(|market, _| known(market));
        self.context_exchange_timestamps.retain(|market, _| known(market));
        self.books.retain(|market, _| known(market));
        self.trades.retain(|market, _| known(market));
        self.timestamps.retain(|market, _| known(market));
    }

    fn is_known(&self, market: &MarketKey) -> bool {
        self.registry.lookup(market).is_some()
    }

    fn unknown_market(&mut self, market: MarketKey) -> ApplyResult {
        self.unknown_market_events = self.unknown_market_events.saturating_add(1);
        ApplyResult::IgnoredUnknownMarket { market }
    }

    fn touch(&mut self, market: &MarketKey, received_at_ms: u64, exchange_ts_ms: Option<u64>) {
        let timestamps = self.timestamps.entry(market.clone()).or_default();
        timestamps.latest_received_at_ms = timestamps.latest_received_at_ms.max(received_at_ms);
        if let Some(value) = exchange_ts_ms {
            timestamps.latest_exchange_ts_ms = Some(
                timestamps
                    .latest_exchange_ts_ms
                    .map_or(value, |previous| previous.max(value)),
            );
            self.latest_exchange_ts_ms = Some(
                self.latest_exchange_ts_ms
                    .map_or(value, |previous| previous.max(value)),
            );
        }
        self.latest_received_at_ms = Some(
            self.latest_received_at_ms
                .map_or(received_at_ms, |previous| previous.max(received_at_ms)),
        );
    }
}

fn normalize_levels(levels: &mut [hip3_types::BookLevel], bids: bool) {
    levels.sort_by(|a, b| {
        if bids {
            b.price.cmp(&a.price)
        } else {
            a.price.cmp(&b.price)
        }
    });
}

fn apply_levels(
    current: &mut Vec<hip3_types::BookLevel>,
    updates: &[hip3_types::BookLevel],
    bids: bool,
) {
    for update in updates {
        if let Some(existing) = current.iter_mut().find(|level| level.price == update.price) {
            if update.size.value == 0 {
                existing.size = hip3_types::Quantity::zero();
            } else {
                existing.size = update.size;
            }
        } else if update.size.value != 0 {
            current.push(update.clone());
        }
    }
    current.retain(|level| level.size.value != 0);
    normalize_levels(current, bids);
}
