use crate::{MarketKey, MarketKind, SymbolRegistry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FeedChannel {
    AllMids { dex: Option<String> },
    AllDexsAssetCtxs,
    /// A per-market asset context stream.  The market is carried by
    /// [`SubscriptionKey::market`], and is therefore never valid globally.
    ActiveAssetCtx,
    L2Book,
    Trades,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct SubscriptionKey {
    pub market: Option<MarketKey>,
    pub channel: FeedChannel,
}

impl SubscriptionKey {
    pub fn global(channel: FeedChannel) -> Self { Self { market: None, channel } }
    pub fn market(market: MarketKey, channel: FeedChannel) -> Self { Self { market: Some(market), channel } }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionState {
    desired: BTreeSet<SubscriptionKey>,
    acknowledged: BTreeSet<SubscriptionKey>,
    #[serde(skip)]
    pending_subscribe: BTreeSet<SubscriptionKey>,
    #[serde(skip)]
    pending_unsubscribe: BTreeSet<SubscriptionKey>,
}

impl SubscriptionState {
    pub fn new() -> Self { Self::default() }

    pub fn from_registry(registry: &SymbolRegistry) -> Self {
        let mut state = Self::new();
        state.set_registry(registry);
        state
    }

    pub fn from_complete_registry(registry: &SymbolRegistry) -> Self { Self::from_registry(registry) }

    pub fn set_registry(&mut self, registry: &SymbolRegistry) {
        let next = desired_for_registry(registry);
        self.pending_unsubscribe = self.acknowledged.difference(&next).cloned().collect();
        self.pending_subscribe = next.difference(&self.acknowledged).cloned().collect();
        self.desired = next;
    }

    pub fn reconcile(&mut self, registry: &SymbolRegistry) { self.set_registry(registry); }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { &self.acknowledged }
    pub fn pending_subscribe(&self) -> &BTreeSet<SubscriptionKey> { &self.pending_subscribe }
    pub fn pending_unsubscribe(&self) -> &BTreeSet<SubscriptionKey> { &self.pending_unsubscribe }
    pub fn pending(&self) -> BTreeSet<SubscriptionKey> { self.pending_subscribe.union(&self.pending_unsubscribe).cloned().collect() }
    pub fn missing_acknowledgements(&self) -> BTreeSet<SubscriptionKey> { self.desired.difference(&self.acknowledged).cloned().collect() }
    pub fn subscribe_delta(&self) -> Vec<SubscriptionKey> { self.pending_subscribe.iter().cloned().collect() }
    pub fn unsubscribe_delta(&self) -> Vec<SubscriptionKey> { self.pending_unsubscribe.iter().cloned().collect() }

    pub fn mark_acknowledged<I>(&mut self, keys: I)
    where I: IntoIterator<Item = SubscriptionKey> {
        for key in keys {
            if self.desired.contains(&key) {
                self.acknowledged.insert(key.clone());
                self.pending_subscribe.remove(&key);
            }
        }
    }
    pub fn acknowledge(&mut self, key: SubscriptionKey) { self.mark_acknowledged([key]); }

    pub fn mark_rejected<I>(&mut self, keys: I)
    where I: IntoIterator<Item = SubscriptionKey> {
        for key in keys { self.acknowledged.remove(&key); if self.desired.contains(&key) { self.pending_subscribe.insert(key); } }
    }
    pub fn reject(&mut self, key: SubscriptionKey) { self.mark_rejected([key]); }

    pub fn mark_unacknowledged<I>(&mut self, keys: I)
    where I: IntoIterator<Item = SubscriptionKey> {
        for key in keys { self.acknowledged.remove(&key); self.pending_unsubscribe.remove(&key); if self.desired.contains(&key) { self.pending_subscribe.insert(key); } }
    }

    pub fn mark_unsubscribed<I>(&mut self, keys: I)
    where I: IntoIterator<Item = SubscriptionKey> {
        for key in keys { self.acknowledged.remove(&key); self.pending_unsubscribe.remove(&key); }
    }

    /// Transport acknowledgements are ephemeral; desired subscriptions survive reconnect.
    pub fn clear_transport_acknowledgements(&mut self) {
        self.acknowledged.clear();
        self.pending_unsubscribe.clear();
        self.pending_subscribe = self.desired.clone();
    }
    pub fn on_disconnect(&mut self) { self.clear_transport_acknowledgements(); }
}

fn desired_for_registry(registry: &SymbolRegistry) -> BTreeSet<SubscriptionKey> {
    let mut desired = BTreeSet::new();
    desired.insert(SubscriptionKey::global(FeedChannel::AllMids { dex: None }));
    desired.insert(SubscriptionKey::global(FeedChannel::AllDexsAssetCtxs));
    let mut dexes = BTreeSet::new();
    for symbol in registry.symbols().iter().filter(|symbol| symbol.is_active()) {
        if symbol.key.kind == MarketKind::Perp {
            desired.insert(SubscriptionKey::market(symbol.key.clone(), FeedChannel::ActiveAssetCtx));
        }
        desired.insert(SubscriptionKey::market(symbol.key.clone(), FeedChannel::L2Book));
        desired.insert(SubscriptionKey::market(symbol.key.clone(), FeedChannel::Trades));
        if symbol.key.is_hip3() { dexes.insert(symbol.key.dex.clone()); }
    }
    for dex in dexes { desired.insert(SubscriptionKey::global(FeedChannel::AllMids { dex: Some(dex) })); }
    desired
}
