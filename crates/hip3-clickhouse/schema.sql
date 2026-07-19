CREATE DATABASE IF NOT EXISTS `hyperliquid`;

CREATE TABLE IF NOT EXISTS `hyperliquid`.`instruments`
(
    instrument_key String,
    symbol_id UInt64,
    asset_id UInt32,
    market_kind LowCardinality(String),
    dex LowCardinality(String),
    coin LowCardinality(String),
    dex_index Nullable(UInt32),
    metadata_index UInt32,
    size_decimals UInt8,
    price_decimals Nullable(UInt8),
    tradeable Bool,
    delisted Bool,
    observed_at_ms UInt64
)
ENGINE = ReplacingMergeTree(observed_at_ms)
ORDER BY instrument_key;

CREATE TABLE IF NOT EXISTS `hyperliquid`.`feed_events`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    source LowCardinality(String),
    market_kind LowCardinality(String),
    dex LowCardinality(String),
    coin LowCardinality(String),
    payload String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (source, received_at_ms, coin, event_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;
CREATE TABLE IF NOT EXISTS `hyperliquid`.`mids`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    mid Decimal(38, 18)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;
CREATE TABLE IF NOT EXISTS `hyperliquid`.`asset_contexts`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    mark_price Nullable(Decimal(38, 18)),
    oracle_price Nullable(Decimal(38, 18)),
    funding Nullable(Decimal(38, 18))
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;

CREATE TABLE IF NOT EXISTS `hyperliquid`.`trades`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    trade_id String,
    price Decimal(38, 18),
    size Decimal(38, 18),
    side LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms, trade_id)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 365 DAY;


CREATE TABLE IF NOT EXISTS `hyperliquid`.`book_snapshots`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    exchange_ts_ms Nullable(UInt64),
    instrument_key String,
    sequence UInt64,
    bids_json String,
    asks_json String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (instrument_key, received_at_ms, sequence)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 90 DAY;
CREATE TABLE IF NOT EXISTS `hyperliquid`.`subscription_events`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    instrument_key String,
    channel LowCardinality(String),
    status LowCardinality(String),
    detail String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY (channel, instrument_key, received_at_ms)
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;

CREATE TABLE IF NOT EXISTS `hyperliquid`.`feed_status`
(
    event_id String DEFAULT '',
    received_at_ms UInt64,
    status LowCardinality(String),
    detail String
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(received_at_ms / 1000))
ORDER BY received_at_ms
TTL toDateTime(received_at_ms / 1000) + INTERVAL 180 DAY;


CREATE TABLE IF NOT EXISTS `hyperliquid`.`journal_checkpoints`
(
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    event_id String,
    updated_at_ms UInt64
)
ENGINE = ReplacingMergeTree(updated_at_ms)
ORDER BY stream;

CREATE TABLE IF NOT EXISTS `hyperliquid`.`journal_dead_letters`
(
    event_id String,
    stream LowCardinality(String),
    day UInt32,
    offset UInt64,
    error String,
    payload String,
    failed_at_ms UInt64
)
ENGINE = MergeTree
ORDER BY (stream, day, offset, event_id);
