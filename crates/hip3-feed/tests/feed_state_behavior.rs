use hip3_feed::{ApplyResult, FeedCore};
use hip3_types::{
    BookLevel, FeedEvent, L2BookDiff, L2BookSnapshot, MarketKey, MetadataSymbol, MidsUpdate,
    Price, Quantity, RegistrySnapshot, SymbolRegistry, Trade, TradeBatch, TradeSide,
};

fn fixture_snapshot() -> RegistrySnapshot {
    SymbolRegistry::complete_universe([
        MetadataSymbol::primary_perp("HYPE", 159, 2),
        MetadataSymbol::hype_spot(107, 2),
        MetadataSymbol::hip3_perp("xyz", "TSLA", 1, 0, 2),
        MetadataSymbol::hip3_perp("otherdex", "COIN", 2, 0, 2),
    ])
    .expect("fixture registry must be complete")
    .snapshot()
}

fn core() -> FeedCore {
    FeedCore::new(fixture_snapshot()).expect("fixture registry must be accepted")
}

fn level(price: i128, size: i128) -> BookLevel {
    BookLevel {
        price: Price::new(price, 2),
        size: Quantity::new(size, 2),
    }
}

fn seed_book(core: &mut FeedCore, market: &MarketKey, sequence: u64) {
    let result = core
        .apply(FeedEvent::L2BookSnapshot(L2BookSnapshot {
            market: market.clone(),
            bids: vec![level(1_000, 5), level(990, 3)],
            asks: vec![level(1_010, 4), level(1_020, 2)],
            sequence: Some(sequence),
            exchange_ts_ms: Some(8_000),
            received_at_ms: 8_100,
        }))
        .expect("snapshot should apply");
    assert_eq!(result, ApplyResult::Applied);
}

#[test]
fn known_mids_update_is_retrievable() {
    let mut core = core();
    let market = MarketKey::hype_perp();
    let mid = Price::new(123_456, 2);

    let result = core
        .apply(FeedEvent::Mids(MidsUpdate {
            market: market.clone(),
            mid,
            exchange_ts_ms: Some(7_000),
            received_at_ms: 7_100,
        }))
        .expect("known mids update should apply");

    assert_eq!(result, ApplyResult::Applied);
    assert_eq!(core.mid(&market), Some(mid));
    assert_eq!(core.timestamps(&market).unwrap().latest_received_at_ms, 7_100);
}

#[test]
fn full_l2_snapshot_establishes_sequence_state() {
    let mut core = core();
    let market = MarketKey::hype_perp();

    seed_book(&mut core, &market, 42);

    let book = core.book(&market).expect("snapshot creates a book");
    assert_eq!(book.sequence, Some(42));
    assert!(book.valid);
    assert!(!book.needs_snapshot);
    assert!(book.ready_for_diffs());
    assert_eq!(book.bids, vec![level(1_000, 5), level(990, 3)]);
    assert_eq!(book.asks, vec![level(1_010, 4), level(1_020, 2)]);
}

#[test]
fn matching_l2_diff_updates_the_snapshot_book() {
    let mut core = core();
    let market = MarketKey::hype_perp();
    seed_book(&mut core, &market, 42);

    let result = core
        .apply(FeedEvent::L2BookDiff(L2BookDiff {
            market: market.clone(),
            base_sequence: 42,
            sequence: 43,
            bids: vec![level(1_000, 7)],
            asks: vec![level(1_010, 0), level(1_005, 6)],
            exchange_ts_ms: Some(8_200),
            received_at_ms: 8_300,
        }))
        .expect("matching diff should apply");

    assert_eq!(result, ApplyResult::Applied);
    let book = core.book(&market).unwrap();
    assert_eq!(book.sequence, Some(43));
    assert!(book.ready_for_diffs());
    assert_eq!(book.bids, vec![level(1_000, 7), level(990, 3)]);
    assert_eq!(book.asks, vec![level(1_005, 6), level(1_020, 2)]);
}

#[test]
fn mismatched_l2_base_sequence_marks_book_stale_and_requires_recovery() {
    let mut core = core();
    let market = MarketKey::hype_perp();
    seed_book(&mut core, &market, 42);

    let result = core
        .apply(FeedEvent::L2BookDiff(L2BookDiff {
            market: market.clone(),
            base_sequence: 41,
            sequence: 43,
            bids: Vec::new(),
            asks: Vec::new(),
            exchange_ts_ms: Some(8_400),
            received_at_ms: 8_500,
        }))
        .expect("stale diff is reported as an apply result");

    assert_eq!(
        result,
        ApplyResult::StaleBook {
            market: market.clone(),
            expected_sequence: Some(42),
            base_sequence: 41,
            received_sequence: 43,
        }
    );
    let book = core.book(&market).unwrap();
    assert_eq!(book.sequence, None);
    assert!(!book.valid);
    assert!(book.needs_snapshot);
    assert!(!book.ready_for_diffs());
    assert!(core.stale_symbols().contains(&market));
    let health = core.health();
    assert_eq!(health.sequence_gaps, 1);
    assert_eq!(health.stale_book_events, 1);
    assert_eq!(health.stale_symbols, 1);
}

#[test]
fn unknown_market_is_ignored_and_counted_in_health() {
    let mut core = core();
    let market = MarketKey::primary_perp("UNKNOWN");

    let result = core
        .apply(FeedEvent::Mids(MidsUpdate {
            market: market.clone(),
            mid: Price::new(1_000, 2),
            exchange_ts_ms: None,
            received_at_ms: 9_000,
        }))
        .expect("unknown markets are accounted for without failing the core");

    assert_eq!(result, ApplyResult::IgnoredUnknownMarket { market: market.clone() });
    assert_eq!(core.mid(&market), None);
    let health = core.health();
    assert_eq!(health.event_count, 1);
    assert_eq!(health.unknown_market_events, 1);
}

#[test]
fn trades_are_bounded_by_configured_capacity() {
    let market = MarketKey::hype_perp();
    let mut core = FeedCore::with_trade_capacity(fixture_snapshot(), 2)
        .expect("fixture registry must be accepted");

    let first_batch = (1..=3)
        .map(|id| Trade {
            trade_id: Some(id.to_string()),
            price: Price::new(1_000 + id, 2),
            size: Quantity::new(id, 2),
            side: TradeSide::Buy,
            exchange_ts_ms: Some(10_000 + id as u64),
        })
        .collect();
    assert_eq!(
        core.apply(FeedEvent::Trades(TradeBatch {
            market: market.clone(),
            trades: first_batch,
            exchange_ts_ms: Some(10_003),
            received_at_ms: 10_100,
        }))
        .unwrap(),
        ApplyResult::Applied
    );

    let second_batch = (4..=5)
        .map(|id| Trade {
            trade_id: Some(id.to_string()),
            price: Price::new(1_000 + id, 2),
            size: Quantity::new(id, 2),
            side: TradeSide::Sell,
            exchange_ts_ms: Some(10_000 + id as u64),
        })
        .collect();
    core.apply(FeedEvent::Trades(TradeBatch {
        market: market.clone(),
        trades: second_batch,
        exchange_ts_ms: Some(10_005),
        received_at_ms: 10_200,
    }))
    .unwrap();

    let trades = core.trades(&market).expect("known market has trades");
    assert_eq!(core.trade_capacity(), 2);
    assert_eq!(trades.len(), 2);
    assert_eq!(
        trades
            .iter()
            .map(|trade| trade.trade_id.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("4"), Some("5")]
    );
    assert_eq!(core.health().trade_count, 2);
}
