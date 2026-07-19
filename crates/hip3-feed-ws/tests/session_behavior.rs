use hip3_feed_ws::{encode_subscription_request, MockTransport, SessionEvent, SubscriptionSession};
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
        "missing subscribe message for type {expected_type}, coin {expected_coin}"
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
fn hip3_active_and_market_acknowledgements_accept_canonical_identity() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    assert_subscription_message(session.transport().messages(), "activeAssetCtx", "dex:coin");

    for channel in [FeedChannel::ActiveAssetCtx, FeedChannel::L2Book, FeedChannel::Trades] {
        let key = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), channel.clone());
        let channel_name = match channel {
            FeedChannel::ActiveAssetCtx => "activeAssetCtx",
            FeedChannel::L2Book => "l2Book",
            FeedChannel::Trades => "trades",
            _ => unreachable!(),
        };
        let event = session
            .handle_message(&response(
                "subscribe",
                json!({ "type": channel_name, "coin": "dex:coin" }),
            ))
            .expect("canonical HIP-3 acknowledgement should decode");
        assert_eq!(event, SessionEvent::Acknowledged(key));
    }
}


#[test]
fn hyna_based_outbound_requests_use_canonical_colon_identity() {
    for (channel, expected_type) in [
        (FeedChannel::ActiveAssetCtx, "activeAssetCtx"),
        (FeedChannel::L2Book, "l2Book"),
        (FeedChannel::Trades, "trades"),
    ] {
        let key = SubscriptionKey::market(MarketKey::hip3_perp("hyna", "BASED"), channel);
        let request = encode_subscription_request(&key).expect("HIP-3 request should encode");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&request).expect("request is JSON"),
            json!({
                "method": "subscribe",
                "subscription": {
                    "type": expected_type,
                    "coin": "hyna:BASED",
                },
            })
        );
    }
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

#[test]
fn initial_desired_set_has_exact_cardinality_and_unique_wire_identities() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);

    let report = session
        .initial_full_subscribe()
        .expect("initial subscription set should send");
    assert_eq!(session.desired().len(), 11);
    assert_eq!(report.subscribed.len(), 11);
    assert_eq!(session.pending_subscriptions().len(), 11);

    let messages = session
        .transport()
        .messages()
        .iter()
        .map(|message| serde_json::from_str::<serde_json::Value>(message).expect("valid request"))
        .collect::<Vec<_>>();
    assert_eq!(messages.len(), 11);
    let unique = messages
        .iter()
        .map(|message| {
            (
                message["method"].to_string(),
                message["subscription"].to_string(),
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(unique.len(), 11, "a slot must not emit duplicate identities");
}

#[test]
fn rejection_is_observable_and_retry_is_explicit() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");
    let key = SubscriptionKey::market(MarketKey::hype_perp(), FeedChannel::ActiveAssetCtx);

    let rejected = session
        .handle_message(
            &json!({
                "channel": "subscriptionResponse",
                "data": {
                    "method": "subscribe",
                    "subscription": { "type": "activeAssetCtx", "coin": "HYPE" },
                    "status": "error",
                    "error": "quota exceeded"
                }
            })
            .to_string(),
        )
        .expect("rejection should decode");
    assert_eq!(
        rejected,
        SessionEvent::Rejected {
            key: key.clone(),
            reason: "quota exceeded".to_owned(),
        }
    );
    assert_eq!(session.rejected_reason(&key), Some("quota exceeded"));
    assert!(!session.acknowledged().contains(&key));

    let before = session.transport().messages().len();
    assert!(session.refresh().expect("refresh after rejection").is_empty());
    assert_eq!(session.transport().messages().len(), before);
    assert!(session.retry_rejected(&key));
    let report = session.refresh().expect("explicit retry should send");
    assert_eq!(report.subscribed, vec![key.clone()]);
    assert!(session.rejected_reason(&key).is_none());
}

#[test]
fn removing_in_flight_subscriptions_prunes_late_acknowledgements() {
    let full = registry();
    let reduced = SymbolRegistry::complete_universe([
        MetadataSymbol::hype_perp(0, 1),
        MetadataSymbol::hype_spot(107, 1),
    ])
    .expect("reduced registry");
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &full);
    session.initial_full_subscribe().expect("send full desired set");

    let removed = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), FeedChannel::L2Book);
    assert!(session.pending_subscriptions().contains(&removed));
    session.reconcile(&reduced);
    assert!(!session.desired().contains(&removed));
    assert!(!session.pending_subscriptions().contains(&removed));
    assert_eq!(
        session
            .handle_message(&response(
                "subscribe",
                json!({ "type": "l2Book", "coin": "dex:coin" }),
            ))
            .expect("late acknowledgement should decode"),
        SessionEvent::Ignored
    );
    assert!(!session.acknowledged().contains(&removed));
}

#[test]
fn restoring_a_market_before_unsubscribe_ack_prunes_in_flight_removal() {
    let full = registry();
    let reduced = SymbolRegistry::complete_universe([
        MetadataSymbol::hype_perp(0, 1),
        MetadataSymbol::hype_spot(107, 1),
    ])
    .expect("reduced registry");
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &full);
    session.initial_full_subscribe().expect("send full desired set");
    let removed = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), FeedChannel::Trades);
    session
        .handle_message(&response("subscribe", json!({ "type": "trades", "coin": "dex:coin" })))
        .expect("acknowledge removed market before refresh");
    assert!(session.acknowledged().contains(&removed));

    session.reconcile(&reduced);
    assert!(session.pending_unsubscriptions().contains(&removed));
    session.refresh().expect("send unsubscribe");
    session.reconcile(&full);
    assert!(!session.pending_unsubscriptions().contains(&removed));
    assert_eq!(
        session
            .handle_message(&response("unsubscribe", json!({ "type": "trades", "coin": "dex:coin" })))
            .expect("late unsubscribe acknowledgement should decode"),
        SessionEvent::Ignored
    );
    assert!(session.desired().contains(&removed));
}

#[test]
fn market_ack_accepts_consistent_dex_addition_and_global_null_dex() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let hip3 = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), FeedChannel::L2Book);
    assert_eq!(
        session
            .handle_message(&response(
                "subscribe",
                json!({ "type": "l2Book", "coin": "dex:coin", "dex": "dex" }),
            ))
            .expect("consistent market acknowledgement"),
        SessionEvent::Acknowledged(hip3.clone())
    );

    let mids = SubscriptionKey::global(FeedChannel::AllMids { dex: None });
    assert_eq!(
        session
            .handle_message(&response("subscribe", json!({ "type": "allMids", "dex": null })))
            .expect("null global DEX acknowledgement"),
        SessionEvent::Acknowledged(mids)
    );
}

#[test]
fn market_ack_rejects_conflicting_dex_and_unknown_fields() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let key = SubscriptionKey::market(MarketKey::hip3_perp("dex", "coin"), FeedChannel::Trades);
    for subscription in [
        json!({ "type": "trades", "coin": "dex:coin", "dex": "other" }),
        json!({ "type": "trades", "coin": "dex:coin", "unexpected": true }),
    ] {
        assert_eq!(
            session
                .handle_message(&response("subscribe", subscription))
                .expect("malformed acknowledgement should be ignored"),
            SessionEvent::Ignored
        );
    }
    assert!(!session.acknowledged().contains(&key));
    assert!(session.pending_subscriptions().contains(&key));
}
#[test]
fn captured_hype_l2book_ack_with_official_options_is_acknowledged() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");

    let key = SubscriptionKey::market(MarketKey::hype_perp(), FeedChannel::L2Book);
    assert_eq!(
        session
            .handle_message(&response(
                "subscribe",
                json!({
                    "type": "l2Book",
                    "coin": "HYPE",
                    "nSigFigs": null,
                    "mantissa": null,
                    "fast": false
                }),
            ))
            .expect("captured HYPE l2Book acknowledgement should decode"),
        SessionEvent::Acknowledged(key.clone())
    );
    assert!(session.acknowledged().contains(&key));
}

#[test]
fn l2book_ack_rejects_malformed_official_options() {
    let registry = registry();
    let mut session = SubscriptionSession::from_registry(MockTransport::new(), &registry);
    session.initial_full_subscribe().expect("send initial subscriptions");
    let key = SubscriptionKey::market(MarketKey::hype_perp(), FeedChannel::L2Book);

    for subscription in [
        json!({ "type": "l2Book", "coin": "HYPE", "nSigFigs": "5" }),
        json!({ "type": "l2Book", "coin": "HYPE", "mantissa": true }),
        json!({ "type": "l2Book", "coin": "HYPE", "fast": 0 }),
        json!({ "type": "l2Book", "coin": "HYPE", "extra": false }),
    ] {
        assert_eq!(
            session
                .handle_message(&response("subscribe", subscription))
                .expect("malformed acknowledgement should be ignored"),
            SessionEvent::Ignored
        );
    }
    assert!(!session.acknowledged().contains(&key));
    assert!(session.pending_subscriptions().contains(&key));
}
