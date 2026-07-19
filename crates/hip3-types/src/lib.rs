#![forbid(unsafe_code)]

pub mod feed_event;
pub mod fixed;
pub mod identity;
pub mod journal;
pub mod registry;
pub mod subscription;

pub use feed_event::*;
pub use fixed::{FixedPoint, Price, Quantity};
pub use identity::{AssetId, IdentityError, MarketKey, MarketKind, SymbolId};
pub use journal::{JournalRecord, JournalSource};
pub use registry::{AssetContextData, MetadataSymbol, RegistryDiff, RegistryError, RegistrySnapshot, Symbol, SymbolChange, SymbolRegistry};
pub use subscription::{FeedChannel, SubscriptionKey, SubscriptionState};

#[cfg(test)]
mod tests {
    use super::*;

    fn complete_entries() -> Vec<MetadataSymbol> {
        let mut entries = vec![
            MetadataSymbol::hype_perp(159, 3),
            // The spot universe index is explicit and intentionally differs from an array position.
            MetadataSymbol::hype_spot(107, 2),
            MetadataSymbol::hip3_perp("xyz", "TSLA", 1, 0, 3),
            MetadataSymbol::hip3_perp("xyz", "NVDA", 1, 3, 3),
            MetadataSymbol::hip3_perp("otherdex", "COIN", 2, 0, 2),
        ];
        entries.push(MetadataSymbol { key: MarketKey::hip3_perp("xyz", "DELISTED"), dex_index: Some(1), metadata_index: Some(4), spot_universe_index: None, size_decimals: Some(2), price_decimals: None, tradeable: false, delisted: true });
        entries
    }

    fn registry() -> SymbolRegistry { SymbolRegistry::complete_universe(complete_entries()).unwrap() }

    #[test]
    fn deterministic_asset_ids_and_required_markets() {
        let registry = registry();
        assert_eq!(registry.lookup(&MarketKey::hype_perp()).unwrap().asset_id, AssetId(159));
        assert_eq!(registry.lookup(&MarketKey::hype_spot(107)).unwrap().asset_id, AssetId(10_107));
        assert_eq!(registry.lookup(&MarketKey::hip3_perp("xyz", "TSLA")).unwrap().asset_id, AssetId(110_000));
        assert_eq!(registry.lookup(&MarketKey::hip3_perp("otherdex", "COIN")).unwrap().asset_id, AssetId(120_000));
        assert!(registry.lookup(&MarketKey::hip3_perp("xyz", "DELISTED")).is_none());
        assert_eq!(registry.len(), 5);
    }

    #[test]
    fn validation_rejects_duplicate_and_incomplete_identity() {
        let mut duplicate = complete_entries();
        duplicate.push(MetadataSymbol::hype_perp(159, 3));
        assert!(matches!(SymbolRegistry::from_metadata(duplicate), Err(RegistryError::DuplicateMarket(_))));

        let mut missing_dex = complete_entries();
        missing_dex.push(MetadataSymbol::hip3_perp("", "BROKEN", 4, 1, 2));
        assert!(matches!(SymbolRegistry::from_metadata(missing_dex), Err(RegistryError::InvalidIdentity { .. })));

        let mut missing_index = complete_entries();
        missing_index.push(MetadataSymbol { key: MarketKey::hip3_perp("newdex", "BAD"), dex_index: Some(4), metadata_index: None, spot_universe_index: None, size_decimals: Some(2), price_decimals: None, tradeable: true, delisted: false });
        assert!(matches!(SymbolRegistry::from_metadata(missing_index), Err(RegistryError::InvalidIdentity { .. })));

        let mut missing_dex_index = complete_entries();
        missing_dex_index.push(MetadataSymbol { key: MarketKey::hip3_perp("newdex", "BAD"), dex_index: None, metadata_index: Some(1), spot_universe_index: None, size_decimals: Some(2), price_decimals: None, tradeable: true, delisted: false });
        assert!(matches!(SymbolRegistry::from_metadata(missing_dex_index), Err(RegistryError::InvalidIdentity { .. })));
    }

    #[test]
    fn required_universe_validation_is_fail_closed() {
        assert_eq!(SymbolRegistry::from_metadata(vec![MetadataSymbol::hype_perp(159, 3)]), Err(RegistryError::MissingHypeSpot));
        assert_eq!(SymbolRegistry::from_metadata(vec![MetadataSymbol::hype_spot(107, 2)]), Err(RegistryError::MissingHypePerp));
    }

    #[test]
    fn subscription_reconcile_disconnect_and_preserve_ack() {
        let first = registry();
        let mut state = SubscriptionState::from_registry(&first);
        let initial = state.subscribe_delta();
        assert!(initial.iter().any(|key| key.channel == FeedChannel::AllMids { dex: None }));
        assert!(initial.iter().any(|key| key.channel == FeedChannel::AllMids { dex: Some("xyz".into()) }));
        state.mark_acknowledged(initial.clone());
        assert!(state.subscribe_delta().is_empty());

        let mut next_entries = complete_entries();
        next_entries.retain(|entry| entry.key != MarketKey::hip3_perp("xyz", "TSLA"));
        next_entries.push(MetadataSymbol::hip3_perp("newdex", "AAPL", 3, 5, 2));
        let next = SymbolRegistry::from_metadata(next_entries).unwrap();
        state.reconcile(&next);
        assert!(state.unsubscribe_delta().iter().any(|key| key.market.as_ref() == Some(&MarketKey::hip3_perp("xyz", "TSLA"))));
        assert!(state.subscribe_delta().iter().any(|key| key.market.as_ref() == Some(&MarketKey::hip3_perp("newdex", "AAPL"))));
        // Existing acknowledged channels remain acknowledged across metadata refresh.
        assert!(state.acknowledged().contains(&SubscriptionKey::market(MarketKey::hype_perp(), FeedChannel::L2Book)));
        state.on_disconnect();
        assert!(state.acknowledged().is_empty());
        assert_eq!(state.subscribe_delta().len(), state.desired().len());
    }

    #[test]
    fn named_msgpack_round_trips_event_and_journal() {
        let event = FeedEvent::Mids(MidsUpdate { market: MarketKey::hype_perp(), mid: FixedPoint::new(12345, 2), exchange_ts_ms: Some(42), received_at_ms: 43 });
        let encoded = rmp_serde::to_vec_named(&event).unwrap();
        let decoded: FeedEvent = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded, event);
        let record = JournalRecord::from_event(event);
        let encoded = rmp_serde::to_vec_named(&record).unwrap();
        let decoded: JournalRecord<FeedEvent> = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(decoded, record);
    }
}
