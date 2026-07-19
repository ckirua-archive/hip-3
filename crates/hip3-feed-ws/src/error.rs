use hip3_types::SubscriptionKey;
use thiserror::Error;

/// Errors reported by an injected websocket transport.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum TransportError {
    #[error("websocket transport is closed")]
    Closed,
    #[error("websocket transport failed: {0}")]
    Failed(String),
}

/// Errors raised while constructing or driving a subscription session.
#[derive(Debug, Error)]
pub enum SessionError {
    #[error("cannot encode subscription {0:?}: {1}")]
    InvalidSubscription(SubscriptionKey, String),
    #[error("invalid websocket message: {0}")]
    InvalidMessage(#[from] serde_json::Error),
    #[error("websocket transport failed: {0}")]
    Transport(#[from] TransportError),
}
