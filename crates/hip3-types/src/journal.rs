use crate::feed_event::FeedEvent;
use crate::MarketKey;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum JournalSource {
    Symbols,
    Mids,
    Contexts,
    Books,
    Trades,
    Status,
}

impl JournalSource {
    pub const fn stream_name(self) -> &'static str {
        match self {
            Self::Symbols => "feed-symbols",
            Self::Mids => "feed-mids",
            Self::Contexts => "feed-contexts",
            Self::Books => "feed-books",
            Self::Trades => "feed-trades",
            Self::Status => "feed-status",
        }
    }

    pub fn for_event(event: &FeedEvent) -> Self {
        match event {
            FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } => Self::Symbols,
            FeedEvent::Mids(_) => Self::Mids,
            FeedEvent::AssetCtx(_) => Self::Contexts,
            FeedEvent::L2BookSnapshot(_) | FeedEvent::L2BookDiff(_) => Self::Books,
            FeedEvent::Trades(_) => Self::Trades,
            FeedEvent::SubscriptionStatus(_) | FeedEvent::WsStatus(_) | FeedEvent::Heartbeat(_) => Self::Status,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JournalRecord<T> {
    pub received_at_ms: u64,
    pub exchange_ts_ms: Option<u64>,
    pub source: JournalSource,
    pub market: Option<MarketKey>,
    pub payload: T,
}

impl<T> JournalRecord<T> {
    pub fn new(received_at_ms: u64, exchange_ts_ms: Option<u64>, source: JournalSource, market: Option<MarketKey>, payload: T) -> Self {
        Self { received_at_ms, exchange_ts_ms, source, market, payload }
    }
}

impl JournalRecord<FeedEvent> {
    pub fn from_event(event: FeedEvent) -> Self {
        let received_at_ms = event.received_at_ms();
        let market = event.market().cloned();
        let exchange_ts_ms = match &event {
            FeedEvent::Mids(v) => v.exchange_ts_ms,
            FeedEvent::AssetCtx(v) => v.exchange_ts_ms,
            FeedEvent::L2BookSnapshot(v) => v.exchange_ts_ms,
            FeedEvent::L2BookDiff(v) => v.exchange_ts_ms,
            FeedEvent::Trades(v) => v.exchange_ts_ms,
            FeedEvent::Heartbeat(v) => v.exchange_ts_ms,
            FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } | FeedEvent::SubscriptionStatus(_) | FeedEvent::WsStatus(_) => None,
        };
        Self::new(received_at_ms, exchange_ts_ms, JournalSource::for_event(&event), market, event)
    }
}
