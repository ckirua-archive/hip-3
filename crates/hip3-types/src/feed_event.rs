use crate::fixed::{Price, Quantity};
use crate::registry::{AssetContextData, RegistryDiff, RegistrySnapshot};
use crate::subscription::SubscriptionKey;
use crate::MarketKey;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MidsUpdate {
    pub market: MarketKey,
    pub mid: Price,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetCtxUpdate {
    pub market: MarketKey,
    pub context: AssetContextData,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookLevel { pub price: Price, pub size: Quantity }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct L2BookSnapshot {
    pub market: MarketKey,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub sequence: Option<u64>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

/// A sequence-qualified update. Consumers must reject it unless `base_sequence`
/// matches their current complete snapshot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct L2BookDiff {
    pub market: MarketKey,
    pub base_sequence: u64,
    pub sequence: u64,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum TradeSide { Buy, Sell, Unknown }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub trade_id: Option<String>,
    pub price: Price,
    pub size: Quantity,
    pub side: TradeSide,
    pub exchange_ts_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeBatch {
    pub market: MarketKey,
    pub trades: Vec<Trade>,
    pub exchange_ts_ms: Option<u64>,
    pub received_at_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum SubscriptionAckStatus { Subscribed, Unsubscribed, Rejected }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionStatus {
    pub key: SubscriptionKey,
    pub status: SubscriptionAckStatus,
    pub received_at_ms: u64,
    pub detail: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum WsConnectionStatus { Connecting, Connected, Disconnected, Failed }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WsStatus {
    pub status: WsConnectionStatus,
    pub received_at_ms: u64,
    pub detail: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Heartbeat {
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
}

/// Normalized public event model. The serde tag gives named MessagePack variants.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum FeedEvent {
    SymbolsSnapshot { snapshot: RegistrySnapshot, received_at_ms: u64 },
    SymbolsDiff { diff: RegistryDiff, received_at_ms: u64 },
    Mids(MidsUpdate),
    AssetCtx(AssetCtxUpdate),
    L2BookSnapshot(L2BookSnapshot),
    L2BookDiff(L2BookDiff),
    Trades(TradeBatch),
    SubscriptionStatus(SubscriptionStatus),
    WsStatus(WsStatus),
    Heartbeat(Heartbeat),
}

impl FeedEvent {
    pub fn market(&self) -> Option<&MarketKey> {
        match self {
            Self::Mids(v) => Some(&v.market),
            Self::AssetCtx(v) => Some(&v.market),
            Self::L2BookSnapshot(v) => Some(&v.market),
            Self::L2BookDiff(v) => Some(&v.market),
            Self::Trades(v) => Some(&v.market),
            Self::SubscriptionStatus(v) => v.key.market.as_ref(),
            Self::SymbolsSnapshot { .. } | Self::SymbolsDiff { .. } | Self::WsStatus(_) | Self::Heartbeat(_) => None,
        }
    }
    pub fn received_at_ms(&self) -> u64 {
        match self {
            Self::SymbolsSnapshot { received_at_ms, .. } | Self::SymbolsDiff { received_at_ms, .. } => *received_at_ms,
            Self::Mids(v) => v.received_at_ms,
            Self::AssetCtx(v) => v.received_at_ms,
            Self::L2BookSnapshot(v) => v.received_at_ms,
            Self::L2BookDiff(v) => v.received_at_ms,
            Self::Trades(v) => v.received_at_ms,
            Self::SubscriptionStatus(v) => v.received_at_ms,
            Self::WsStatus(v) => v.received_at_ms,
            Self::Heartbeat(v) => v.received_at_ms,
        }
    }
}

pub type AllMids = MidsUpdate;
pub type AssetCtx = AssetCtxUpdate;
