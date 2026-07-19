use crate::decode::canonicalize_subscription;
use crate::error::{SessionError, TransportError};
use hip3_types::{FeedChannel, MarketKey, SymbolRegistry, SubscriptionKey, SubscriptionState};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Transport boundary for complete text websocket messages.
pub trait SubscriptionTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError>;
}

/// Capture-only transport for deterministic callers/tests; it never connects or acknowledges.
#[derive(Clone, Debug, Default)]
pub struct MockTransport {
    messages: Vec<String>,
    next_error: Option<TransportError>,
}
impl MockTransport {
    pub fn new() -> Self { Self::default() }
    pub fn messages(&self) -> &[String] { &self.messages }
    pub fn take_messages(&mut self) -> Vec<String> { std::mem::take(&mut self.messages) }
    pub fn sent_messages(&self) -> &[String] { self.messages() }
    pub fn drain_messages(&mut self) -> Vec<String> { self.take_messages() }
    pub fn fail_next(&mut self, error: TransportError) { self.next_error = Some(error); }
}
impl SubscriptionTransport for MockTransport {
    fn send_text(&mut self, text: &str) -> Result<(), TransportError> {
        if let Some(error) = self.next_error.take() { return Err(error); }
        self.messages.push(text.to_owned());
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RefreshReport {
    pub subscribed: Vec<SubscriptionKey>,
    pub unsubscribed: Vec<SubscriptionKey>,
}
impl RefreshReport {
    pub fn is_empty(&self) -> bool { self.subscribed.is_empty() && self.unsubscribed.is_empty() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionEvent {
    Acknowledged(SubscriptionKey),
    Unsubscribed(SubscriptionKey),
    Rejected { key: SubscriptionKey, reason: String },
    Ignored,
}

#[derive(Clone, Debug, Deserialize)]
struct SubscriptionResponse {
    #[serde(default)] method: Option<String>,
    #[serde(default)] subscription: Option<Value>,
    #[serde(default)] status: Option<String>,
    #[serde(default)] success: Option<bool>,
    #[serde(default)] ok: Option<bool>,
    #[serde(default)] error: Option<Value>,
}

/// Desired and transport-acknowledged subscriptions for one websocket.
pub struct SubscriptionSession<T> {
    transport: T,
    state: SubscriptionState,
    in_flight_subscribe: BTreeSet<SubscriptionKey>,
    in_flight_unsubscribe: BTreeSet<SubscriptionKey>,
    /// Keys whose subscribe request was sent but were removed before the
    /// exchange acknowledged them. They still need an unsubscribe on this
    /// connection so a late server-side subscribe cannot leave stale state.
    removed_in_flight: BTreeSet<SubscriptionKey>,
    rejected: BTreeMap<SubscriptionKey, String>,
}

impl<T: SubscriptionTransport> SubscriptionSession<T> {
    pub fn new(transport: T) -> Self { Self::with_state(transport, SubscriptionState::new()) }
    pub fn from_registry(transport: T, registry: &SymbolRegistry) -> Self {
        Self::with_state(transport, SubscriptionState::from_complete_registry(registry))
    }
    pub fn with_state(transport: T, state: SubscriptionState) -> Self {
        Self {
            transport,
            state,
            in_flight_subscribe: BTreeSet::new(),
            in_flight_unsubscribe: BTreeSet::new(),
            removed_in_flight: BTreeSet::new(),
            rejected: BTreeMap::new(),
        }
    }
    pub fn transport(&self) -> &T { &self.transport }
    pub fn transport_mut(&mut self) -> &mut T { &mut self.transport }
    pub fn state(&self) -> &SubscriptionState { &self.state }
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { self.state.desired() }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { self.state.acknowledged() }
    pub fn pending(&self) -> BTreeSet<SubscriptionKey> {
        self.state
            .pending()
            .into_iter()
            .chain(self.removed_in_flight.iter().cloned())
            .collect()
    }
    pub fn missing_acknowledgements(&self) -> BTreeSet<SubscriptionKey> { self.state.missing_acknowledgements() }
    pub fn missing(&self) -> BTreeSet<SubscriptionKey> { self.missing_acknowledgements() }
    pub fn pending_subscriptions(&self) -> BTreeSet<SubscriptionKey> {
        self.state.pending_subscribe().iter().cloned().collect()
    }
    pub fn pending_unsubscriptions(&self) -> BTreeSet<SubscriptionKey> {
        self.state
            .pending_unsubscribe()
            .iter()
            .chain(self.removed_in_flight.iter())
            .cloned()
            .collect()
    }
    pub fn rejected(&self) -> &BTreeMap<SubscriptionKey, String> { &self.rejected }
    pub fn rejected_keys(&self) -> BTreeSet<SubscriptionKey> {
        self.rejected.keys().cloned().collect()
    }
    pub fn rejected_reason(&self, key: &SubscriptionKey) -> Option<&str> {
        self.rejected.get(key).map(String::as_str)
    }
    pub fn initial_full_subscribe(&mut self) -> Result<RefreshReport, SessionError> {
        self.refresh()
    }
    pub fn reconcile(&mut self, registry: &SymbolRegistry) {
        let previous_desired = self.state.desired().clone();
        self.state.reconcile(registry);
        let desired = self.state.desired().clone();

        // `SubscriptionState` only derives unsubscribe deltas from
        // acknowledged keys. A request can be in flight before its
        // acknowledgement arrives, so explicitly retain that identity for a
        // compensating unsubscribe when metadata removes it.
        for key in previous_desired.difference(&desired) {
            if self.in_flight_subscribe.remove(key) {
                self.removed_in_flight.insert(key.clone());
            }
        }
        self.removed_in_flight.retain(|key| !desired.contains(key));
        self.prune_tracking();
    }
    pub fn refresh(&mut self) -> Result<RefreshReport, SessionError> {
        let mut report = RefreshReport::default();
        let subscribe = self.state.subscribe_delta().into_iter().filter(|key| {
            !self.in_flight_subscribe.contains(key) && !self.rejected.contains_key(key)
        }).collect::<Vec<_>>();
        for key in subscribe {
            self.send(key.clone(), true)?;
            report.subscribed.push(key);
        }

        let mut unsubscribe = self.state.unsubscribe_delta();
        unsubscribe.extend(self.removed_in_flight.iter().cloned());
        let unsubscribe = unsubscribe
            .into_iter()
            .filter(|key| !self.in_flight_unsubscribe.contains(key))
            .collect::<Vec<_>>();
        for key in unsubscribe {
            self.send(key.clone(), false)?;
            report.unsubscribed.push(key);
        }
        Ok(report)
    }

    /// Clear only ephemeral transport state; desired subscriptions survive.
    pub fn prepare_reconnect(&mut self) {
        self.state.on_disconnect();
        self.in_flight_subscribe.clear();
        self.in_flight_unsubscribe.clear();
        self.removed_in_flight.clear();
        self.rejected.clear();
    }
    pub fn prepare_resubscribe(&mut self) { self.prepare_reconnect(); }
    pub fn on_disconnect(&mut self) { self.prepare_reconnect(); }
    pub fn disconnect(&mut self) { self.prepare_reconnect(); }
    pub fn resubscribe(&mut self) -> Result<RefreshReport, SessionError> {
        self.prepare_reconnect();
        self.refresh()
    }
    pub fn retry_rejected(&mut self, key: &SubscriptionKey) -> bool { self.rejected.remove(key).is_some() }
    pub fn mark_rejected(&mut self, key: SubscriptionKey, reason: impl Into<String>) {
        self.in_flight_subscribe.remove(&key);
        self.rejected.insert(key.clone(), reason.into());
        self.state.reject(key);
    }

    /// Handle one inbound frame; only an exact in-flight identity changes state.
    pub fn handle_message(&mut self, text: &str) -> Result<SessionEvent, SessionError> {
        let value: Value = serde_json::from_str(text)?;
        if value.get("channel").and_then(Value::as_str) != Some("subscriptionResponse") { return Ok(SessionEvent::Ignored); }
        let Some(data) = value.get("data") else { return Ok(SessionEvent::Ignored); };
        let response: SubscriptionResponse = serde_json::from_value(data.clone())?;
        let Some(method) = response.method.as_deref() else { return Ok(SessionEvent::Ignored); };
        let Some(subscription) = response.subscription.as_ref() else { return Ok(SessionEvent::Ignored); };
        let Ok(subscription) = canonicalize_subscription(subscription.clone()) else { return Ok(SessionEvent::Ignored); };
        let rejected = response.success == Some(false) || response.ok == Some(false) || response.status.as_deref().is_some_and(|s| matches!(s.to_ascii_lowercase().as_str(), "error" | "rejected" | "failed"));
        let Some(key) = decode_subscription(&subscription) else { return Ok(SessionEvent::Ignored); };
        if rejected {
            let reason = response.error.as_ref().map(value_reason).or_else(|| response.status.clone()).unwrap_or_else(|| "subscription rejected".to_owned());
            if method == "subscribe" {
                if !self.in_flight_subscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_subscribe.remove(&key);
                self.state.reject(key.clone());
                self.rejected.insert(key.clone(), reason.clone());
                return Ok(SessionEvent::Rejected { key, reason });
            }
            if method == "unsubscribe" {
                if !self.in_flight_unsubscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_unsubscribe.remove(&key);
            }
            return Ok(SessionEvent::Ignored);
        }
        match method {
            "subscribe" => {
                if !self.state.desired().contains(&key) || !self.in_flight_subscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_subscribe.remove(&key);
                self.state.acknowledge(key.clone());
                self.rejected.remove(&key);
                Ok(SessionEvent::Acknowledged(key))
            }
            "unsubscribe" => {
                if !self.in_flight_unsubscribe.contains(&key) { return Ok(SessionEvent::Ignored); }
                self.in_flight_unsubscribe.remove(&key);
                self.removed_in_flight.remove(&key);
                self.state.mark_unsubscribed([key.clone()]);
                Ok(SessionEvent::Unsubscribed(key))
            }
            _ => Ok(SessionEvent::Ignored),
        }
    }
    pub fn handle_subscription_response(&mut self, text: &str) -> Result<SessionEvent, SessionError> { self.handle_message(text) }

    fn send(&mut self, key: SubscriptionKey, subscribe: bool) -> Result<(), SessionError> {
        let message = encode_request(&key, subscribe).map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason))?;
        self.transport.send_text(&message)?;
        if subscribe { self.in_flight_subscribe.insert(key); } else { self.in_flight_unsubscribe.insert(key); }
        Ok(())
    }
    fn prune_tracking(&mut self) {
        self.in_flight_subscribe.retain(|key| self.state.pending_subscribe().contains(key));
        self.in_flight_unsubscribe.retain(|key| {
            self.state.pending_unsubscribe().contains(key) || self.removed_in_flight.contains(key)
        });
        self.removed_in_flight.retain(|key| !self.state.desired().contains(key));
        self.rejected.retain(|key, _| self.state.desired().contains(key));
    }
}

pub type WebSocketSession<T> = SubscriptionSession<T>;
pub type Session<T> = SubscriptionSession<T>;

fn encode_request(key: &SubscriptionKey, subscribe: bool) -> Result<String, String> {
    let subscription = encode_subscription(key)?;
    let method = if subscribe { "subscribe" } else { "unsubscribe" };
    serde_json::to_string(&json!({ "method": method, "subscription": subscription })).map_err(|e| e.to_string())
}
pub fn encode_subscription_request(key: &SubscriptionKey) -> Result<String, SessionError> { encode_request(key, true).map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason)) }
pub fn encode_unsubscribe_request(key: &SubscriptionKey) -> Result<String, SessionError> { encode_request(key, false).map_err(|reason| SessionError::InvalidSubscription(key.clone(), reason)) }

fn encode_subscription(key: &SubscriptionKey) -> Result<Value, String> {
    match (&key.market, &key.channel) {
        (None, FeedChannel::AllMids { dex }) => {
            let mut value = json!({ "type": "allMids" });
            if let Some(dex) = dex {
                if dex.trim().is_empty() || dex.contains(':') { return Err("allMids DEX is malformed".to_owned()); }
                value["dex"] = Value::String(dex.clone());
            }
            Ok(value)
        }
        (None, FeedChannel::AllDexsAssetCtxs) => Ok(json!({ "type": "allDexsAssetCtxs" })),
        (Some(market), FeedChannel::ActiveAssetCtx) => {
            market.validate().map_err(|e| e.to_string())?;
            if !market.is_primary_perp() && !market.is_hip3() {
                return Err("activeAssetCtx requires an active perpetual market".to_owned());
            }
            let coin = if market.is_hip3() { market.canonical_name() } else { market.coin.clone() };
            Ok(json!({ "type": "activeAssetCtx", "coin": coin }))
        }
        (Some(market), FeedChannel::L2Book) | (Some(market), FeedChannel::Trades) => {
            market.validate().map_err(|e| e.to_string())?;
            let channel = if matches!(key.channel, FeedChannel::L2Book) { "l2Book" } else { "trades" };
            let coin = if market.is_hip3() { market.canonical_name() } else { market.coin.clone() };
            Ok(json!({ "type": channel, "coin": coin }))
        }
        _ => Err("market scope does not match channel".to_owned()),
    }
}

fn decode_subscription(value: &Value) -> Option<SubscriptionKey> {
    let object = value.as_object()?;
    match object.get("type")?.as_str()? {
        "allMids" => {
            let dex = match object.get("dex") {
                None => None,
                Some(Value::String(value)) if !value.trim().is_empty() && !value.contains(':') => Some(value.clone()),
                _ => return None,
            };
            if object.len() != if dex.is_some() { 2 } else { 1 } { return None; }
            Some(SubscriptionKey::global(FeedChannel::AllMids { dex }))
        }
        "allDexsAssetCtxs" if object.len() == 1 => Some(SubscriptionKey::global(FeedChannel::AllDexsAssetCtxs)),
        "activeAssetCtx" => decode_market(object, FeedChannel::ActiveAssetCtx),
        "l2Book" => decode_market(object, FeedChannel::L2Book),
        "trades" => decode_market(object, FeedChannel::Trades),
        _ => None,
    }
}

fn decode_market(object: &serde_json::Map<String, Value>, channel: FeedChannel) -> Option<SubscriptionKey> {
    if object.len() != 2 { return None; }
    let coin = object.get("coin")?.as_str()?;
    let market = decode_market_name(coin, matches!(channel, FeedChannel::ActiveAssetCtx))?;
    Some(SubscriptionKey::market(market, channel))
}

/// Parse the canonical wire identity.  In particular, a HIP-3 market must
/// always carry `dex:coin`; accepting a bare coin here would silently map a
/// HIP-3 acknowledgement to the primary perp with the same symbol.
fn decode_market_name(coin: &str, active_context: bool) -> Option<MarketKey> {
    if coin.trim() != coin || coin.is_empty() || coin.chars().any(char::is_whitespace) { return None; }
    let market = match coin.split_once(':') {
        Some((dex, name)) if !dex.is_empty() && !name.is_empty() && !name.contains(':') => {
            MarketKey::hip3_perp(dex.to_owned(), name.to_owned())
        }
        Some(_) => return None,
        None if !active_context && coin.starts_with('@') => MarketKey::spot(coin.to_owned()),
        None if !coin.starts_with('@') => MarketKey::primary_perp(coin.to_owned()),
        None => return None,
    };
    if active_context && !market.is_primary_perp() && !market.is_hip3() { return None; }
    market.validate().ok().filter(|_| market.canonical_name() == coin).map(|_| market)
}

fn value_reason(value: &Value) -> String { value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use hip3_types::MetadataSymbol;

    fn registry(include_hip3: bool) -> SymbolRegistry {
        let mut symbols = vec![
            MetadataSymbol::hype_perp(0, 2),
            MetadataSymbol::spot("@107", 107, 2),
        ];
        if include_hip3 {
            symbols.push(MetadataSymbol::hip3_perp("test", "ABC", 1, 1, 2));
        }
        SymbolRegistry::from_metadata(symbols).expect("valid test registry")
    }

    #[test]
    fn removed_in_flight_subscription_emits_compensating_unsubscribe() {
        let old = registry(true);
        let next = registry(false);
        let key = SubscriptionKey::market(MarketKey::hip3_perp("test", "ABC"), FeedChannel::Trades);
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &old);

        session.refresh().expect("initial requests");
        session.reconcile(&next);
        let report = session.refresh().expect("removal request");

        assert!(report.unsubscribed.contains(&key));
        assert!(session.transport().messages().iter().any(|message| {
            let Ok(message) = serde_json::from_str::<Value>(message) else {
                return false;
            };
            message == json!({
                "method": "unsubscribe",
                "subscription": {
                    "type": "trades",
                    "coin": "test:ABC",
                },
            })
        }));
    }

    #[test]
    fn rejected_subscription_can_be_retried_without_stale_in_flight_state() {
        let registry = registry(false);
        let key = SubscriptionKey::global(FeedChannel::AllMids { dex: None });
        let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
        session.refresh().expect("initial requests");

        let rejected = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"allMids"},"success":false,"error":"temporarily unavailable"}}"#;
        assert!(matches!(session.handle_message(rejected), Ok(SessionEvent::Rejected { key: ref rejected_key, .. }) if rejected_key == &key));
        assert!(session.retry_rejected(&key));
        let report = session.refresh().expect("retry request");
        assert!(report.subscribed.contains(&key));
        assert!(session.pending_subscriptions().contains(&key));
    }
}
