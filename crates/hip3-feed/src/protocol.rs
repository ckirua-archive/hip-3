//! Public TCP feed protocol.
//!
//! The transport in [`crate::tcp`] supplies the four-byte length prefix and
//! named MessagePack encoding.  This module only defines the values carried in
//! those frames; it deliberately has no listener, socket, or feed-core
//! dependencies.

use hip3_types::{
    AssetCtxUpdate, FeedChannel, FeedEvent, L2BookSnapshot, MarketKey, MidsUpdate,
    RegistryDiff, RegistryError, RegistrySnapshot, SubscriptionKey, SymbolRegistry,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

/// Correlates a response with the request that caused it.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RequestId(pub u64);

impl From<u64> for RequestId {
    fn from(value: u64) -> Self { Self(value) }
}

impl From<RequestId> for u64 {
    fn from(value: RequestId) -> Self { value.0 }
}

/// Operations accepted by the feed TCP endpoint.
///
/// The enum is internally tagged to retain the legacy public-feed convention:
/// for example, a ping is `{ "type": "ping" }` and a book request is
/// `{ "type": "getBook", "market": ... }`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FeedRequest {
    Ping,
    GetSymbols,
    GetMids,
    GetAssetCtxs,
    GetBook { market: MarketKey },
    GetStats,
    Subscribe { subscription: SubscriptionKey },
    Unsubscribe { subscription: SubscriptionKey },
}

impl FeedRequest {
    pub fn ping() -> Self { Self::Ping }
    pub fn get_symbols() -> Self { Self::GetSymbols }
    pub fn get_mids() -> Self { Self::GetMids }
    pub fn get_asset_ctxs() -> Self { Self::GetAssetCtxs }
    pub fn get_book(market: MarketKey) -> Self { Self::GetBook { market } }
    pub fn get_stats() -> Self { Self::GetStats }
    pub fn subscribe(subscription: SubscriptionKey) -> Self { Self::Subscribe { subscription } }
    pub fn unsubscribe(subscription: SubscriptionKey) -> Self { Self::Unsubscribe { subscription } }

    /// Validates every market-bearing operation against the complete registry.
    ///
    /// Validation is intentionally performed before any request is applied. In
    /// particular, this API never turns a display coin into a new `MarketKey`
    /// and never permits a caller to subscribe to a market absent from the
    /// authoritative registry.
    pub fn validate(&self, registry: &SymbolRegistry) -> Result<(), RequestValidationError> {
        registry.validate().map_err(RequestValidationError::InvalidRegistry)?;
        match self {
            Self::GetBook { market } => validate_market(registry, market),
            Self::Subscribe { subscription } | Self::Unsubscribe { subscription } => {
                validate_subscription(registry, subscription)
            }
            Self::Ping | Self::GetSymbols | Self::GetMids | Self::GetAssetCtxs | Self::GetStats => Ok(()),
        }
    }

    pub fn subscription(&self) -> Option<&SubscriptionKey> {
        match self {
            Self::Subscribe { subscription } | Self::Unsubscribe { subscription } => Some(subscription),
            _ => None,
        }
    }
}

/// A request together with its correlation ID.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeedRequestEnvelope {
    pub id: RequestId,
    #[serde(flatten)]
    pub request: FeedRequest,
}

impl FeedRequestEnvelope {
    pub fn new(id: impl Into<RequestId>, request: FeedRequest) -> Self {
        Self { id: id.into(), request }
    }

    pub fn validate(&self, registry: &SymbolRegistry) -> Result<(), RequestValidationError> {
        self.request.validate(registry)
    }
}

/// Snapshot/diff and state query payloads returned by the feed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MidsSnapshot {
    pub updates: Vec<MidsUpdate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AssetCtxsSnapshot {
    pub updates: Vec<AssetCtxUpdate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BookResponse {
    pub book: L2BookSnapshot,
}

/// Operational counters exposed by `GetStats`.
///
/// The original fields retain their historical meanings. Persistence counters
/// are additive and count sink outcomes, not feed events or fanout drops.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FeedStats {
    pub symbols: u64,
    pub active_symbols: u64,
    pub subscriptions: u64,
    pub events: u64,
    pub dropped_events: u64,
    pub decode_errors: u64,
    pub last_event_at_ms: Option<u64>,
    pub persistence_accepted: u64,
    pub persistence_dropped: u64,
    pub persistence_failed: u64,
}

/// A protocol-level error returned for one correlated request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FeedError {
    pub code: FeedErrorCode,
    pub message: String,
}

impl FeedError {
    pub fn new(code: FeedErrorCode, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }
}

/// Stable machine-readable errors for clients. The message remains available
/// for diagnostics while clients can branch on the code.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FeedErrorCode {
    InvalidRequest,
    InvalidRegistry,
    UnsupportedMarket,
    InactiveMarket,
    InvalidSubscription,
    Internal,
}

/// Responses to [`FeedRequest`] operations.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FeedResponse {
    Pong,
    SymbolsSnapshot { snapshot: RegistrySnapshot },
    SymbolsDiff { diff: RegistryDiff },
    Mids { snapshot: MidsSnapshot },
    AssetCtxs { snapshot: AssetCtxsSnapshot },
    Book(BookResponse),
    Stats { stats: FeedStats },
    Subscribed { subscription: SubscriptionKey },
    Unsubscribed { subscription: SubscriptionKey },
    Error { error: FeedError },
}

impl FeedResponse {
    pub fn pong() -> Self { Self::Pong }
    pub fn symbols_snapshot(snapshot: RegistrySnapshot) -> Self { Self::SymbolsSnapshot { snapshot } }
    pub fn symbols_diff(diff: RegistryDiff) -> Self { Self::SymbolsDiff { diff } }
    pub fn mids(updates: Vec<MidsUpdate>) -> Self { Self::Mids { snapshot: MidsSnapshot { updates } } }
    pub fn asset_ctxs(updates: Vec<AssetCtxUpdate>) -> Self {
        Self::AssetCtxs { snapshot: AssetCtxsSnapshot { updates } }
    }
    pub fn book(book: L2BookSnapshot) -> Self { Self::Book(BookResponse { book }) }
    pub fn stats(stats: FeedStats) -> Self { Self::Stats { stats } }
    pub fn subscribed(subscription: SubscriptionKey) -> Self { Self::Subscribed { subscription } }
    pub fn unsubscribed(subscription: SubscriptionKey) -> Self { Self::Unsubscribed { subscription } }
    pub fn error(error: FeedError) -> Self { Self::Error { error } }

    pub fn is_error(&self) -> bool { matches!(self, Self::Error { .. }) }
}

/// A response together with the request correlation ID.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeedResponseEnvelope {
    pub id: RequestId,
    #[serde(flatten)]
    pub response: FeedResponse,
}

impl FeedResponseEnvelope {
    pub fn new(id: impl Into<RequestId>, response: FeedResponse) -> Self {
        Self { id: id.into(), response }
    }
}

/// The explicit outer discriminator on every TCP frame.
///
/// Event frames are unsolicited and therefore have no request ID. Their
/// payload is the normalized `hip3_types::FeedEvent`, retaining its own
/// `type`/`data` event discriminator.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "camelCase")]
pub enum FeedFrame {
    Request(FeedRequestEnvelope),
    Response(FeedResponseEnvelope),
    Event(FeedEvent),
}

impl FeedFrame {
    pub fn request(id: impl Into<RequestId>, request: FeedRequest) -> Self {
        Self::Request(FeedRequestEnvelope::new(id, request))
    }

    pub fn response(id: impl Into<RequestId>, response: FeedResponse) -> Self {
        Self::Response(FeedResponseEnvelope::new(id, response))
    }

    pub fn event(event: FeedEvent) -> Self { Self::Event(event) }

    pub fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Request(envelope) => Some(envelope.id),
            Self::Response(envelope) => Some(envelope.id),
            Self::Event(_) => None,
        }
    }

    pub fn as_request(&self) -> Option<&FeedRequestEnvelope> {
        match self { Self::Request(value) => Some(value), _ => None }
    }

    pub fn as_response(&self) -> Option<&FeedResponseEnvelope> {
        match self { Self::Response(value) => Some(value), _ => None }
    }

    pub fn as_event(&self) -> Option<&FeedEvent> {
        match self { Self::Event(value) => Some(value), _ => None }
    }
}

/// Short aliases useful to stream code and clients.
pub type RequestFrame = FeedRequestEnvelope;
pub type ResponseFrame = FeedResponseEnvelope;
pub type EventFrame = FeedFrame;

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum RequestValidationError {
    #[error("registry is not complete: {0}")]
    InvalidRegistry(RegistryError),
    #[error("market is not supported: {0}")]
    UnsupportedMarket(MarketKey),
    #[error("market is inactive: {0}")]
    InactiveMarket(MarketKey),
    #[error("subscription channel does not match its market scope")]
    InvalidSubscriptionScope,
    #[error("duplicate subscription in request: {0:?}")]
    DuplicateSubscription(SubscriptionKey),
}

fn validate_market(registry: &SymbolRegistry, market: &MarketKey) -> Result<(), RequestValidationError> {
    let Some(symbol) = registry.lookup(market) else {
        return Err(RequestValidationError::UnsupportedMarket(market.clone()));
    };
    if !symbol.is_active() { return Err(RequestValidationError::InactiveMarket(market.clone())); }
    Ok(())
}

fn validate_subscription(registry: &SymbolRegistry, subscription: &SubscriptionKey) -> Result<(), RequestValidationError> {
    match (&subscription.market, &subscription.channel) {
        (None, FeedChannel::AllMids { dex }) => {
            if dex.as_deref().is_some_and(str::is_empty) { return Err(RequestValidationError::InvalidSubscriptionScope); }
            if let Some(dex) = dex {
                let supported = registry
                    .symbols()
                    .iter()
                    .any(|symbol| symbol.is_active() && symbol.key.is_hip3() && symbol.key.dex == *dex);
                if !supported {
                    return Err(RequestValidationError::UnsupportedMarket(MarketKey::hip3_perp(dex.clone(), "*")));
                }
            }
            Ok(())
        }
        (None, FeedChannel::AllDexsAssetCtxs) => Ok(()),
        (Some(market), FeedChannel::L2Book | FeedChannel::Trades) => validate_market(registry, market),
        _ => Err(RequestValidationError::InvalidSubscriptionScope),
    }
}

/// Validates a set before it is installed as a client's desired subscription
/// set. This helper makes duplicate/unsupported subscriptions fail closed.
pub fn validate_subscriptions<I>(registry: &SymbolRegistry, subscriptions: I) -> Result<(), RequestValidationError>
where
    I: IntoIterator<Item = SubscriptionKey>,
{
    registry.validate().map_err(RequestValidationError::InvalidRegistry)?;
    let mut seen = BTreeSet::new();
    for subscription in subscriptions {
        validate_subscription(registry, &subscription)?;
        if !seen.insert(subscription.clone()) {
            return Err(RequestValidationError::DuplicateSubscription(subscription));
        }
    }
    Ok(())
}

// Keep the normalized event in this module's public surface without defining
// a second event model or introducing a feed-core dependency.
pub type NormalizedFeedEvent = FeedEvent;
