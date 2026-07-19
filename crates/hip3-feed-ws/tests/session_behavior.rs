use hip3_feed_ws::{MockTransport, SessionEvent, SubscriptionSession};
use hip3_types::{FeedChannel, MarketKey, MetadataSymbol, SubscriptionKey, SymbolRegistry};
use serde_json::json;

fn registry() -> SymbolRegistry {
    SymbolRegistry::complete_universe([
        MetadataSymbol::hype_perp(0, 1),
        MetadataSymbol::hype_spot(107, 1),
        MetadataSymbol::hip3_perp("dex", "coin", 1, 0, 1),
    ])
    .expect("complete test registry")
}

fn response(method: &str, subscription: serde_json::Value) -> String {
    json!({
        "channel": "subscriptionResponse",
        "data": {
            "method": method,
            "subscription": subscription,
            "status": "ok"
        }
    })
    .to_string()
}

fn assert_subscription_message(messages: &[String], expected_type: &str, expected_coin: &str) {
    let expected_subscription = json!({
        "type": expected_type,
        "coin": expected_coin,
    });
    let values: Vec<serde_json::Value> = messages
        .iter()
        .map(|message| {
            serde_json::from_str(message).expect("captured subscription message is valid JSON")
        })
        .collect();
    let found = values.iter().any(|value| {
        let Some(object) = value.as_object() else {
            return false;
        };
        object.get("method") == Some(&json!("subscribe"))
            && object.get("subscription") == Some(&expected_subscription)
    });
    assert!(
        found,
        "missing subscribe message for type {expected_type} and coin {expected_coin}"
    );
}

#[test]
fn session_emits_exact_l2book_and_trades_payloads() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    assert_subscription_message(session.transport().messages(), "l2Book", "@107");
    assert_subscription_message(session.transport().messages(), "trades", "@107");
    assert_subscription_message(session.transport().messages(), "l2Book", "dex:coin");
    assert_subscription_message(session.transport().messages(), "trades", "dex:coin");
}

#[test]
fn acknowledgement_requires_exact_market_and_channel_identity() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let spot_l2 = SubscriptionKey::market(MarketKey::hype_spot(107), FeedChannel::L2Book);
    let dex_l2 = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), FeedChannel::L2Book);
    let event = session
        .handle_message(&response("subscribe", json!({ "type": "l2Book", "coin": "@107" })))
        .expect("handle spot acknowledgement");
    assert_eq!(event, SessionEvent::Acknowledged(spot_l2.clone()));
    assert!(session.acknowledged().contains(&spot_l2));
    assert!(!session.acknowledged().contains(&dex_l2));

    let wrong_channel = session
        .handle_message(&response("subscribe", json!({ "type": "trades", "coin": "@107" })))
        .expect("handle trades acknowledgement");
    let spot_trades = SubscriptionKey::market(MarketKey::hype_spot(107), FeedChannel::Trades);
    assert_eq!(wrong_channel, SessionEvent::Acknowledged(spot_trades.clone()));
    assert!(session.acknowledged().contains(&spot_trades));
    assert!(!session.acknowledged().contains(&dex_l2));
}

#[test]
fn disconnect_clears_acknowledgements_but_resubscribe_retains_desired_state() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");
    let spot_l2 = SubscriptionKey::market(MarketKey::hype_spot(107), FeedChannel::L2Book);
    session
        .handle_message(&response("subscribe", json!({ "type": "l2Book", "coin": "@107" })))
        .expect("handle acknowledgement");
    let desired_before = session.desired().clone();
    assert!(session.acknowledged().contains(&spot_l2));

    session.prepare_reconnect();
    assert_eq!(session.desired(), &desired_before);
    assert!(session.acknowledged().is_empty());
    assert!(session.pending_subscriptions().contains(&spot_l2));

    session.transport_mut().take_messages();
    let report = session.resubscribe().expect("resubscribe after disconnect");
    assert!(report.subscribed.contains(&spot_l2));
    assert_eq!(report.unsubscribed.len(), 0);
    assert_subscription_message(session.transport().messages(), "l2Book", "@107");
    assert_eq!(session.desired(), &desired_before);
}
