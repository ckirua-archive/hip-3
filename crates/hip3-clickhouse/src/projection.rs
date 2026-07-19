use hip3_types::{
    FeedChannel, FeedEvent, JournalRecord, L2BookDiff, L2BookSnapshot, SubscriptionAckStatus,
    SubscriptionKey, TradeSide, WsConnectionStatus,
};
use serde_json::{json, Value};

/// A JSONEachRow payload destined for one typed ClickHouse table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectionRow {
    pub table: &'static str,
    pub row: String,
}

/// Project a normalized event into rows for the typed feed tables.
///
/// Registry snapshots and diffs intentionally produce no typed row.  They are
/// still retained by the raw `feed_events` persistence path.
pub fn project_event(record: &JournalRecord<FeedEvent>, event_id: &str) -> Vec<ProjectionRow> {
    match &record.payload {
        FeedEvent::SymbolsSnapshot { .. } | FeedEvent::SymbolsDiff { .. } => Vec::new(),
        FeedEvent::Mids(update) => vec![row(
            "mids",
            event_id,
            json!({
                "received_at_ms": record.received_at_ms,
                "exchange_ts_ms": update.exchange_ts_ms,
                "instrument_key": update.market.to_string(),
                "mid": update.mid.to_string(),
            }),
        )],
        FeedEvent::AssetCtx(update) => vec![row(
            "asset_contexts",
            event_id,
            json!({
                "received_at_ms": record.received_at_ms,
                "exchange_ts_ms": update.exchange_ts_ms,
                "instrument_key": update.market.to_string(),
                "mark_price": decimal_or_null(update.context.mark_price),
                "oracle_price": decimal_or_null(update.context.oracle_price),
                "funding": decimal_or_null(update.context.funding),
            }),
        )],
        FeedEvent::L2BookSnapshot(snapshot) => vec![book_row(record, snapshot, event_id)],
        FeedEvent::L2BookDiff(diff) => vec![book_diff_row(record, diff, event_id)],
        FeedEvent::Trades(batch) => batch
            .trades
            .iter()
            .map(|trade| {
                row(
                    "trades",
                    event_id,
                    json!({
                        "received_at_ms": record.received_at_ms,
                        "exchange_ts_ms": trade.exchange_ts_ms.or(batch.exchange_ts_ms),
                        "instrument_key": batch.market.to_string(),
                        "trade_id": trade.trade_id.as_deref().unwrap_or_default(),
                        "price": trade.price.to_string(),
                        "size": trade.size.to_string(),
                        "side": trade_side_name(trade.side),
                    }),
                )
            })
            .collect(),
        FeedEvent::SubscriptionStatus(status) => vec![row(
            "subscription_events",
            event_id,
            json!({
                "received_at_ms": record.received_at_ms,
                "instrument_key": status.key.market.as_ref().map(ToString::to_string).unwrap_or_default(),
                "channel": channel_name(&status.key),
                "status": subscription_status_name(status.status),
                "detail": status.detail.as_deref().unwrap_or_default(),
            }),
        )],
        FeedEvent::WsStatus(status) => vec![row(
            "feed_status",
            event_id,
            json!({
                "received_at_ms": record.received_at_ms,
                "status": ws_status_name(status.status),
                "detail": status.detail.as_deref().unwrap_or_default(),
            }),
        )],
        FeedEvent::Heartbeat(_) => vec![row(
            "feed_status",
            event_id,
            json!({
                "received_at_ms": record.received_at_ms,
                "status": "heartbeat",
                "detail": "",
            }),
        )],
    }
}

fn row(table: &'static str, event_id: &str, mut value: Value) -> ProjectionRow {
    let event_id = if event_id.is_empty() {
        "event:invalid"
    } else {
        event_id
    };
    if let Value::Object(object) = &mut value {
        object.insert("event_id".to_owned(), Value::String(event_id.to_owned()));
    }
    ProjectionRow {
        table,
        row: serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned()),
    }
}

fn decimal_or_null(value: Option<hip3_types::Price>) -> Value {
    value.map_or(Value::Null, |value| Value::String(value.to_string()))
}

fn book_row(
    record: &JournalRecord<FeedEvent>,
    snapshot: &L2BookSnapshot,
    event_id: &str,
) -> ProjectionRow {
    row(
        "book_snapshots",
        event_id,
        json!({
            "received_at_ms": record.received_at_ms,
            "exchange_ts_ms": snapshot.exchange_ts_ms,
            "instrument_key": snapshot.market.to_string(),
            "sequence": snapshot.sequence.unwrap_or_default(),
            "bids_json": levels_json(&snapshot.bids),
            "asks_json": levels_json(&snapshot.asks),
        }),
    )
}

fn book_diff_row(
    record: &JournalRecord<FeedEvent>,
    diff: &L2BookDiff,
    event_id: &str,
) -> ProjectionRow {
    row(
        "book_snapshots",
        event_id,
        json!({
            "received_at_ms": record.received_at_ms,
            "exchange_ts_ms": diff.exchange_ts_ms,
            "instrument_key": diff.market.to_string(),
            "sequence": diff.sequence,
            "bids_json": levels_json(&diff.bids),
            "asks_json": levels_json(&diff.asks),
        }),
    )
}


fn levels_json(levels: &[hip3_types::BookLevel]) -> String {
    serde_json::to_string(levels).unwrap_or_else(|_| "[]".to_owned())
}

fn channel_name(key: &SubscriptionKey) -> &'static str {
    match &key.channel {
        FeedChannel::AllMids { .. } => "allMids",
        FeedChannel::AllDexsAssetCtxs => "allDexsAssetCtxs",
        FeedChannel::ActiveAssetCtx => "activeAssetCtx",
        FeedChannel::L2Book => "l2Book",
        FeedChannel::Trades => "trades",
    }
}

fn subscription_status_name(status: SubscriptionAckStatus) -> &'static str {
    match status {
        SubscriptionAckStatus::Subscribed => "subscribed",
        SubscriptionAckStatus::Unsubscribed => "unsubscribed",
        SubscriptionAckStatus::Rejected => "rejected",
    }
}

fn ws_status_name(status: WsConnectionStatus) -> &'static str {
    match status {
        WsConnectionStatus::Connecting => "connecting",
        WsConnectionStatus::Connected => "connected",
        WsConnectionStatus::Disconnected => "disconnected",
        WsConnectionStatus::Failed => "failed",
    }
}

fn trade_side_name(side: TradeSide) -> &'static str {
    match side {
        TradeSide::Buy => "buy",
        TradeSide::Sell => "sell",
        TradeSide::Unknown => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hip3_types::{
        AssetContextData, AssetCtxUpdate, FixedPoint, Heartbeat, L2BookSnapshot, MarketKey,
        MidsUpdate, Price, Quantity, SubscriptionStatus, Trade, WsStatus,
    };

    fn record(payload: FeedEvent) -> JournalRecord<FeedEvent> {
        JournalRecord::new(
            100,
            Some(90),
            hip3_types::JournalSource::for_event(&payload),
            payload.market().cloned(),
            payload,
        )
    }

    fn object(row: &ProjectionRow) -> Value {
        serde_json::from_str(&row.row).expect("projection row must be JSON")
    }

    #[test]
    fn projects_mid_with_display_key_and_decimal_string() {
        let rows = project_event(&record(FeedEvent::Mids(MidsUpdate {
            market: MarketKey::hip3_perp("dex", "COIN"),
            mid: Price::new(12345, 2),
            exchange_ts_ms: Some(90),
            received_at_ms: 100,
        })), "event:test");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].table, "mids");
        let value = object(&rows[0]);
        assert_eq!(value["event_id"], "event:test");
        assert_eq!(value["instrument_key"], "perp:dex:COIN");
        assert_eq!(value["mid"], "123.45");
        assert_eq!(value["exchange_ts_ms"], 90);
    }

    #[test]
    fn projects_context_optionals_as_null() {
        let rows = project_event(&record(FeedEvent::AssetCtx(AssetCtxUpdate {
            market: MarketKey::hype_perp(),
            context: AssetContextData {
                mark_price: Some(FixedPoint::new(10735, 2)),
                oracle_price: None,
                funding: Some(FixedPoint::new(-15, 4)),
            },
            exchange_ts_ms: None,
            received_at_ms: 100,
        })), "event:test");
        let value = object(&rows[0]);
        assert_eq!(value["mark_price"], "107.35");
        assert!(value["oracle_price"].is_null());
        assert_eq!(value["funding"], "-0.0015");
        assert!(value["exchange_ts_ms"].is_null());
    }

    #[test]
    fn projects_each_trade_and_preserves_trade_optionals() {
        let rows = project_event(&record(FeedEvent::Trades(hip3_types::TradeBatch {
            market: MarketKey::hype_perp(),
            trades: vec![
                Trade {
                    trade_id: None,
                    price: Price::new(10, 1),
                    size: Quantity::new(25, 1),
                    side: TradeSide::Unknown,
                    exchange_ts_ms: None,
                },
                Trade {
                    trade_id: Some("t-2".to_owned()),
                    price: Price::new(11, 1),
                    size: Quantity::new(30, 1),
                    side: TradeSide::Sell,
                    exchange_ts_ms: Some(91),
                },
            ],
            exchange_ts_ms: Some(90),
            received_at_ms: 100,
        })), "event:test");
        assert_eq!(rows.len(), 2);
        assert_eq!(object(&rows[0])["trade_id"], "");
        assert_eq!(object(&rows[0])["exchange_ts_ms"], 90);
        assert_eq!(object(&rows[0])["side"], "unknown");
        assert_eq!(object(&rows[1])["trade_id"], "t-2");
        assert_eq!(object(&rows[1])["exchange_ts_ms"], 91);
    }

    #[test]
    fn projects_empty_book_and_status_channels_without_panics() {
        let rows = project_event(&record(FeedEvent::L2BookSnapshot(L2BookSnapshot {
            market: MarketKey::hype_perp(),
            bids: Vec::new(),
            asks: Vec::new(),
            sequence: None,
            exchange_ts_ms: None,
            received_at_ms: 100,
        })), "event:test");
        let value = object(&rows[0]);
        assert_eq!(value["sequence"], 0);
        assert_eq!(value["bids_json"], "[]");
        assert_eq!(value["asks_json"], "[]");

        let status = FeedEvent::SubscriptionStatus(SubscriptionStatus {
            key: SubscriptionKey::global(FeedChannel::AllMids { dex: None }),
            status: SubscriptionAckStatus::Rejected,
            received_at_ms: 100,
            detail: None,
        });
        let status_value = object(&project_event(&record(status), "event:test")[0]);
        assert_eq!(status_value["instrument_key"], "");
        assert_eq!(status_value["channel"], "allMids");
        assert_eq!(status_value["detail"], "");

        let ws_value = object(
            &project_event(&record(FeedEvent::WsStatus(WsStatus {
                status: WsConnectionStatus::Disconnected,
                received_at_ms: 100,
                detail: Some("closed".to_owned()),
            })), "event:test")[0],
        );
        assert_eq!(ws_value["status"], "disconnected");

        let heartbeat_value = object(
            &project_event(&record(FeedEvent::Heartbeat(Heartbeat {
                received_at_ms: 100,
                exchange_ts_ms: Some(90),
            })), "event:test")[0],
        );
        assert_eq!(heartbeat_value["status"], "heartbeat");
    }

    #[test]
    fn symbols_remain_raw_only() {
        let snapshot = hip3_types::RegistrySnapshot::default();
        assert!(project_event(
            &record(FeedEvent::SymbolsSnapshot {
                snapshot,
                received_at_ms: 100,
            }),
            "event:test",
        )
        .is_empty());
    }
}
