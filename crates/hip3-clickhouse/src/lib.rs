#![forbid(unsafe_code)]

use hip3_types::{AssetId, FeedEvent, JournalRecord, MetadataSymbol, RegistrySnapshot};
use hip3_journal::{JournalCursor, JournalReplay, StreamId};
use reqwest::{Client, Url};
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::env;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
mod projection;
mod http_body;
const REPLAY_MAX_ATTEMPTS: usize = 3;
const REPLAY_RETRY_DELAY: Duration = Duration::from_millis(25);
use http_body::{http_max_response_bytes, preview_error_body, read_bounded_text, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES};
use projection::{project_event, ProjectionRow};

pub const DEFAULT_DATABASE: &str = "hyperliquid";
const TABLE: &str = "feed_events";
const EVENT_ID_TABLES: [&str; 7] = [
    "feed_events",
    "mids",
    "asset_contexts",
    "trades",
    "book_snapshots",
    "subscription_events",
    "feed_status",
];
const DEFAULT_BATCH_SIZE: usize = 256;
const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const CLICKHOUSE_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// Durable position recorded for a journal stream. Offsets are frame-header
/// offsets and are only advanced after the corresponding sink batch succeeds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplayCheckpoint {
    pub stream: String,
    pub day: u32,
    pub offset: u64,
    pub event_id: String,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReplayBatchOutcome {
    pub accepted: usize,
    pub rejected: usize,
    pub checkpoint_advanced: bool,
}


#[derive(Clone, Eq, PartialEq)]
pub struct ClickHouseConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub queue_capacity: usize,
    pub batch_size: usize,
    pub flush_interval: Duration,
}

impl fmt::Debug for ClickHouseConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClickHouseConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"[redacted]")
            .field("database", &self.database)
            .field("queue_capacity", &self.queue_capacity)
            .field("batch_size", &self.batch_size)
            .field("flush_interval", &self.flush_interval)
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum ClickHouseConfigError {
    #[error("invalid CLICKHOUSE_PORT: {0}")]
    InvalidPort(#[source] std::num::ParseIntError),
    #[error("invalid ClickHouse setting {0}: {1}")]
    InvalidSetting(&'static str, &'static str),
}

/// Parse a ClickHouse HTTP endpoint from a host, host:port, or full URL.
///
/// An explicit port in `host` always wins over the configured default port.
/// This keeps `CLICKHOUSE_HOST=http://127.0.0.1:8123` from becoming
/// `http://127.0.0.1:8123:8123`.
pub fn parse_clickhouse_endpoint(
    host: &str,
    port: u16,
) -> Result<String, ClickHouseConfigError> {
    let host = host.trim();
    if host.is_empty() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not be empty",
        ));
    }
    let candidate = if host.starts_with("http://") || host.starts_with("https://") {
        host.to_owned()
    } else {
        format!("http://{host}")
    };
    let mut endpoint = Url::parse(&candidate).map_err(|_| {
        ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must be a host, host:port, or HTTP(S) URL",
        )
    })?;
    if endpoint.scheme() != "http" && endpoint.scheme() != "https" || endpoint.host_str().is_none()
    {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must use HTTP or HTTPS and include a host",
        ));
    }
    if endpoint.query().is_some() || endpoint.fragment().is_some() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not contain a query or fragment",
        ));
    }
    if endpoint.port().is_none() {
        endpoint.set_port(Some(port)).map_err(|_| {
            ClickHouseConfigError::InvalidSetting("CLICKHOUSE_PORT", "is not valid for this host")
        })?;
    }
    if endpoint.path().is_empty() {
        endpoint.set_path("/");
    }
    validate_clickhouse_endpoint(&endpoint)?;
    Ok(endpoint.to_string())
}

fn allow_private_egress() -> bool {
    env::var("HL_ALLOW_PRIVATE_EGRESS")
        .ok()
        .is_some_and(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

fn validate_clickhouse_endpoint(endpoint: &Url) -> Result<(), ClickHouseConfigError> {
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err(ClickHouseConfigError::InvalidSetting(
            "CLICKHOUSE_HOST",
            "must not contain embedded credentials",
        ));
    }
    if allow_private_egress() {
        return Ok(());
    }
    if let Some(host) = endpoint.host_str() {
        if let Ok(ip) = host.parse::<IpAddr>() {
            if is_restricted_egress_ip(ip) {
                return Err(ClickHouseConfigError::InvalidSetting(
                    "CLICKHOUSE_HOST",
                    "must not target a private or link-local address unless HL_ALLOW_PRIVATE_EGRESS=true",
                ));
            }
        }
    }
    Ok(())
}

fn is_restricted_egress_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_loopback() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || (v6.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}

impl ClickHouseConfig {
    pub fn from_env() -> Result<Option<Self>, ClickHouseConfigError> {
        let Some(host) = env::var_os("CLICKHOUSE_HOST") else {
            return Ok(None);
        };
        let port = env::var("CLICKHOUSE_PORT")
            .unwrap_or_else(|_| "8123".to_owned())
            .parse()
            .map_err(ClickHouseConfigError::InvalidPort)?;
        let host = host.to_string_lossy().trim().to_owned();
        parse_clickhouse_endpoint(&host, port)?;
        let user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_owned());
        let password = env::var("CLICKHOUSE_PASSWORD").unwrap_or_default();
        let database =
            env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| DEFAULT_DATABASE.to_owned());
        if database.is_empty()
            || !database
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
        {
            return Err(ClickHouseConfigError::InvalidSetting(
                "CLICKHOUSE_DATABASE",
                "must contain only ASCII letters, digits, or underscores",
            ));
        }
        let queue_capacity = positive_env("CLICKHOUSE_QUEUE_CAPACITY", 16_384)?;
        let batch_size = positive_env("CLICKHOUSE_BATCH_SIZE", DEFAULT_BATCH_SIZE)?;
        let flush_ms = positive_env(
            "CLICKHOUSE_FLUSH_INTERVAL_MS",
            DEFAULT_FLUSH_INTERVAL.as_millis() as usize,
        )?;
        Ok(Some(Self {
            host,
            port,
            user,
            password,
            database,
            queue_capacity,
            batch_size,
            flush_interval: Duration::from_millis(flush_ms as u64),
        }))
    }

    fn base_url(&self) -> String {
        let http_port = if self.port == 9000 { 8123 } else { self.port };
        parse_clickhouse_endpoint(&self.host, http_port)
            .unwrap_or_else(|_| self.host.clone())
    }
}
fn positive_env(name: &'static str, default: usize) -> Result<usize, ClickHouseConfigError> {
    let value = env::var(name)
        .ok()
        .map(|v| v.parse::<usize>())
        .transpose()
        .map_err(|_| ClickHouseConfigError::InvalidSetting(name, "must be a positive integer"))?
        .unwrap_or(default);
    if value == 0 {
        Err(ClickHouseConfigError::InvalidSetting(
            name,
            "must be a positive integer",
        ))
    } else {
        Ok(value)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ClickHouseStats {
    pub enqueued: u64,
    pub written: u64,
    pub failed: u64,
    pub dropped: u64,
    pub retried: u64,
    pub dead_lettered: u64,
    pub checkpoints_advanced: u64,
}

struct SharedStats {
    enqueued: AtomicU64,
    written: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
    retried: AtomicU64,
    dead_lettered: AtomicU64,
    checkpoints_advanced: AtomicU64,
}

#[derive(Debug, Error)]
pub enum ClickHouseError {
    #[error("ClickHouse HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("ClickHouse HTTP response body failed: {0}")]
    HttpBody(String),
    #[error("ClickHouse returned HTTP {status}: {body}")]
    Server {
        status: reqwest::StatusCode,
        body: String,
    },
    #[error("journal replay decode failed: {0}")]
    ReplayDecode(String),
    #[error("journal replay checkpoint response was invalid: {0}")]
    ReplayCheckpoint(String),
    #[error("invalid metadata for instrument {instrument}: {reason}")]
    InvalidMetadata {
        instrument: String,
        reason: &'static str,
    },
    #[error("ClickHouse writer task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}


impl SharedStats {
    fn snapshot(&self) -> ClickHouseStats {
        ClickHouseStats {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            dead_lettered: self.dead_lettered.load(Ordering::Relaxed),
            checkpoints_advanced: self.checkpoints_advanced.load(Ordering::Relaxed),
        }
    }
}

struct QueuedRow {
    table: &'static str,
    row: String,
}

struct QueuedEvent {
    event_id: String,
    /// Number of raw plus typed rows accepted for this event.
    ///
    /// `flush` moves the row payloads into grouped requests, so this must
    /// remain independent of `rows` for both final accounting and timeout
    /// accounting.
    row_count: u64,
    rows: Vec<QueuedRow>,
    stream: String,
    payload: String,
}


pub struct ClickHouseWriter {
    tx: mpsc::Sender<QueuedEvent>,
    shutdown: Arc<Notify>,
    task: Option<JoinHandle<()>>,
    stats: Arc<SharedStats>,
    client: Client,
    config: ClickHouseConfig,
}

impl ClickHouseWriter {
    pub async fn connect(config: ClickHouseConfig) -> Result<Self, ClickHouseError> {
        let client = Client::builder()
            .timeout(CLICKHOUSE_HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let schema = include_str!("../schema.sql")
            .replace("`hyperliquid`", &format!("`{}`", config.database));
        for statement in schema
            .split(';')
            .map(str::trim)
            .filter(|statement| !statement.is_empty())
        {
            execute(&client, &config, statement).await?;
        }
        // `CREATE TABLE IF NOT EXISTS` does not migrate tables created by an
        // older schema.  The event identity is required on every event table,
        // so make that column available before JSONEachRow inserts.
        for table in EVENT_ID_TABLES {
            let statement = format!(
                "ALTER TABLE `{}`.`{}` ADD COLUMN IF NOT EXISTS `event_id` String DEFAULT ''",
                config.database, table
            );
            execute(&client, &config, &statement).await?;
        }

        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let shutdown = Arc::new(Notify::new());
        let stats = Arc::new(SharedStats {
            enqueued: AtomicU64::new(0),
            written: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            retried: AtomicU64::new(0),
            dead_lettered: AtomicU64::new(0),
            checkpoints_advanced: AtomicU64::new(0),
        });
        let worker_client = client.clone();
        let worker_config = config.clone();
        let task = tokio::spawn(run_writer(
            worker_client,
            worker_config,
            rx,
            shutdown.clone(),
            stats.clone(),
        ));
        Ok(Self {
            tx,
            shutdown,
            task: Some(task),
            stats,
            client,
            config,
        })
    }

    pub fn stats(&self) -> ClickHouseStats {
        self.stats.snapshot()
    }

    pub async fn sync_instruments(
        &self,
        snapshot: &RegistrySnapshot,
        observed_at_ms: u64,
    ) -> Result<(), ClickHouseError> {
        let rows = snapshot
            .symbols
            .iter()
            .map(|symbol| {
                serde_json::to_string(&InstrumentRow {
                    instrument_key: symbol.key.to_string(),
                    symbol_id: symbol.id.0,
                    asset_id: symbol.asset_id.0,
                    market_kind: symbol.key.kind.to_string(),
                    dex: symbol.key.dex.clone(),
                    coin: symbol.key.coin.clone(),
                    dex_index: symbol.dex_index,
                    metadata_index: symbol.metadata_index,
                    size_decimals: symbol.size_decimals,
                    price_decimals: symbol.price_decimals,
                    tradeable: symbol.tradeable,
                    delisted: symbol.delisted,
                    observed_at_ms,
                })
                .unwrap_or_else(|_| "{}".to_owned())
            })
            .collect::<Vec<_>>();
        insert_with_retry(
            &self.client,
            &self.config,
            "instruments",
            &rows,
            &self.stats,
        )
        .await
    }

    pub async fn sync_instruments_from_metadata(
        &self,
        symbols: &[MetadataSymbol],
        observed_at_ms: u64,
    ) -> Result<(), ClickHouseError> {
        let rows = symbols
            .iter()
            .map(|symbol| {
                let row = InstrumentRow::from_metadata(symbol, observed_at_ms)?;
                Ok(serde_json::to_string(&row).unwrap_or_else(|_| "{}".to_owned()))
            })
            .collect::<Result<Vec<_>, ClickHouseError>>()?;
        insert_with_retry(
            &self.client,
            &self.config,
            "instruments",
            &rows,
            &self.stats,
        )
        .await
    }
    pub async fn shutdown(mut self) -> Result<ClickHouseStats, ClickHouseError> {
        let stats = Arc::clone(&self.stats);
        drop(self.tx);
        self.shutdown.notify_one();
        if let Some(task) = self.task.take() {
            task.await?;
        }
        Ok(stats.snapshot())
    }

}

impl ClickHouseWriter {
    pub fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> bool {
        let event_id = event_id_for_record(&record);
        let raw = EventRow::from_record_with_id(&record, event_id.clone());
        let raw = match serde_json::to_string(&raw) {
            Ok(row) => row,
            Err(_) => return false,
        };
        let mut rows = vec![QueuedRow {
            table: TABLE,
            row: raw,
        }];
        rows.extend(
            project_event(&record, &event_id)
                .into_iter()
                .map(|ProjectionRow { table, row }| QueuedRow { table, row }),
        );
        let row_count = rows.len();
        let event = QueuedEvent {
            event_id: event_id.clone(),
            row_count: row_count as u64,
            rows,
            stream: record.source.stream_name().to_owned(),
            payload: serde_json::to_string(&record.payload)
                .unwrap_or_else(|_| "null".to_owned()),
        };
        match self.tx.try_send(event) {
            Ok(()) => {
                self.stats
                    .enqueued
                    .fetch_add(row_count as u64, Ordering::Relaxed);
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.stats
                    .dropped
                    .fetch_add(row_count as u64, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
    /// bounded batch in memory and acknowledging each frame durably.
    pub async fn replay_journal(
        &self,
        root: impl AsRef<Path>,
        stream: StreamId,
    ) -> Result<ReplayBatchOutcome, ClickHouseError> {
        let root = root.as_ref().to_path_buf();
        let mut total = ReplayBatchOutcome::default();
        loop {
            let outcome = self.replay_journal_batch(&root, stream).await?;
            total.accepted += outcome.accepted;
            total.rejected += outcome.rejected;
            total.checkpoint_advanced |= outcome.checkpoint_advanced;
            if outcome.accepted == 0 && outcome.rejected == 0 {
                return Ok(total);
            }
        }
    }

    /// Replay one bounded batch. A caller can use this to interleave replay
    /// with live work; `replay_journal` drains the stream.
    pub async fn replay_journal_batch(
        &self,
        root: impl AsRef<Path>,
        stream: StreamId,
    ) -> Result<ReplayBatchOutcome, ClickHouseError> {
        let replay = JournalReplay::open(root, stream);
        let checkpoint = load_checkpoint(&self.client, &self.config, stream).await?;
        let cursor = JournalCursor {
            stream,
            day: checkpoint.as_ref().map_or(0, |value| value.day),
            offset: checkpoint.as_ref().map_or(0, |value| value.offset),
        };
        let frames = replay
            .next_batch(cursor, self.config.batch_size)
            .map_err(|error| ClickHouseError::ReplayCheckpoint(error.to_string()))?;
        let mut outcome = ReplayBatchOutcome::default();
        let mut checkpoint_updated_at_ms =
            checkpoint.as_ref().map_or(0, |value| value.updated_at_ms);
        let mut pending = Vec::with_capacity(frames.len());

        for frame in frames {
            let next_cursor = next_cursor(&frame.cursor, frame.payload.len());
            checkpoint_updated_at_ms =
                now_ms().max(checkpoint_updated_at_ms.saturating_add(1));
            let next_checkpoint = ReplayCheckpoint {
                stream: stream.stream_name().to_owned(),
                day: next_cursor.day,
                offset: next_cursor.offset,
                event_id: next_cursor.event_id(),
                updated_at_ms: checkpoint_updated_at_ms,
            };
            let record = match rmp_serde::from_slice::<JournalRecord<FeedEvent>>(&frame.payload) {
                Ok(record) => record,
                Err(error) => {
                    self.stats.failed.fetch_add(1, Ordering::Relaxed);
                    let dead = dead_letter_row(
                        &frame,
                        format!("messagepack decode failed: {error}"),
                    );
                    insert_dead_letter_with_retry(
                        &self.client,
                        &self.config,
                        &self.stats,
                        &dead,
                    )
                    .await?;
                    store_checkpoint(
                        &self.client,
                        &self.config,
                        &self.stats,
                        &next_checkpoint,
                    )
                    .await?;
                    self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .checkpoints_advanced
                        .fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.checkpoint_advanced = true;
                    continue;
                }
            };
            let event_id = if frame.event_id.is_empty() {
                frame.cursor.event_id()
            } else {
                frame.event_id.clone()
            };
            let raw = serde_json::to_string(&EventRow::from_record_with_id(&record, event_id))
                .map_err(|error| ClickHouseError::ReplayDecode(error.to_string()))?;
            let mut grouped = BTreeMap::<&'static str, Vec<String>>::new();
            grouped.entry(TABLE).or_default().push(raw);
            for ProjectionRow { table, row } in project_event(&record, &frame.cursor.event_id()) {
                grouped.entry(table).or_default().push(row);
            }
            pending.push((frame, next_checkpoint, grouped));
        }

        if pending.is_empty() {
            return Ok(outcome);
        }

        let mut grouped = BTreeMap::<&'static str, Vec<String>>::new();
        for (_, _, rows) in &pending {
            for (table, table_rows) in rows {
                grouped.entry(table).or_default().extend(table_rows.iter().cloned());
            }
        }
        let mut inserted_rows = 0_u64;
        let mut failure = None;
        for (table, rows) in &grouped {
            if let Err(error) =
                insert_with_retry(&self.client, &self.config, table, rows, &self.stats).await
            {
                failure = Some(error);
                break;
            }
            inserted_rows += rows.len() as u64;
        }

        if let Some(error) = failure {
            let rejected = pending.len();
            for (frame, next_checkpoint, _) in pending {
                tracing::error!(
                    error = %error,
                    stream = stream.stream_name(),
                    event_id = %frame.cursor.event_id(),
                    "ClickHouse journal replay batch failed"
                );
                self.stats.failed.fetch_add(1, Ordering::Relaxed);
                let dead = dead_letter_row(&frame, error.to_string());
                insert_dead_letter_with_retry(
                    &self.client,
                    &self.config,
                    &self.stats,
                    &dead,
                )
                .await?;
                store_checkpoint(
                    &self.client,
                    &self.config,
                    &self.stats,
                    &next_checkpoint,
                )
                .await?;
                self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .checkpoints_advanced
                    .fetch_add(1, Ordering::Relaxed);
            }
            outcome.rejected += rejected;
        } else {
            self.stats
                .written
                .fetch_add(inserted_rows, Ordering::Relaxed);
            outcome.accepted += pending.len();
            if let Some((_, next_checkpoint, _)) = pending.last() {
                store_checkpoint(
                    &self.client,
                    &self.config,
                    &self.stats,
                    next_checkpoint,
                )
                .await?;
                self.stats
                    .checkpoints_advanced
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        outcome.checkpoint_advanced = true;
        Ok(outcome)
    }
}
#[derive(Serialize)]
struct InstrumentRow {
    instrument_key: String,
    symbol_id: u64,
    asset_id: u32,
    market_kind: String,
    dex: String,
    coin: String,
    dex_index: Option<u32>,
    metadata_index: u32,
    size_decimals: u8,
    price_decimals: Option<u8>,
    tradeable: bool,
    delisted: bool,
    observed_at_ms: u64,
}

impl InstrumentRow {
    fn from_metadata(
        symbol: &MetadataSymbol,
        observed_at_ms: u64,
    ) -> Result<Self, ClickHouseError> {
        let metadata_index = symbol
            .metadata_index
            .or(symbol.spot_universe_index)
            .ok_or_else(|| ClickHouseError::InvalidMetadata {
                instrument: symbol.key.to_string(),
                reason: "metadata or spot universe index is missing",
            })?;
        let asset_id = if symbol.key.is_spot() {
            AssetId::checked_spot(metadata_index)
        } else if let Some(dex_index) = symbol.dex_index {
            AssetId::checked_hip3_perp(dex_index, metadata_index)
        } else {
            Some(AssetId::primary_perp(metadata_index))
        }
        .ok_or_else(|| ClickHouseError::InvalidMetadata {
            instrument: symbol.key.to_string(),
            reason: "asset ID overflow",
        })?;
        let size_decimals = symbol
            .size_decimals
            .ok_or_else(|| ClickHouseError::InvalidMetadata {
                instrument: symbol.key.to_string(),
                reason: "size decimals are missing",
            })?;
        Ok(Self {
            instrument_key: symbol.key.to_string(),
            symbol_id: u64::from(asset_id.0),
            asset_id: asset_id.0,
            market_kind: symbol.key.kind.to_string(),
            dex: symbol.key.dex.clone(),
            coin: symbol.key.coin.clone(),
            dex_index: symbol.dex_index,
            metadata_index,
            size_decimals,
            price_decimals: symbol.price_decimals,
            tradeable: symbol.tradeable,
            delisted: symbol.delisted,
            observed_at_ms,
        })
    }
}


#[derive(Serialize)]
struct EventRow {
    event_id: String,
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    source: String,
    market_kind: String,
    dex: String,
    coin: String,
    payload: String,
}

pub fn event_id_for_record(record: &JournalRecord<FeedEvent>) -> String {
    let payload = serde_json::to_string(&record.payload).unwrap_or_default();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    record.source.hash(&mut hasher);
    record.received_at_ms.hash(&mut hasher);
    record.exchange_ts_ms.hash(&mut hasher);
    payload.hash(&mut hasher);
    format!(
        "live:{}:{:016x}",
        record.source.stream_name(),
        hasher.finish()
    )
}

pub fn row_with_event_id(row: String, event_id: &str) -> String {
    let event_id = if event_id.is_empty() {
        "event:invalid"
    } else {
        event_id
    };
    let Ok(mut value) = serde_json::from_str::<Value>(&row) else {
        return row;
    };
    if let Value::Object(object) = &mut value {
        object.insert("event_id".to_owned(), Value::String(event_id.to_owned()));
        serde_json::to_string(&value).unwrap_or(row)
    } else {
        row
    }
}

fn next_cursor(cursor: &JournalCursor, payload_len: usize) -> JournalCursor {
    JournalCursor {
        stream: cursor.stream,
        day: cursor.day,
        offset: cursor
            .offset
            .saturating_add(4)
            .saturating_add(payload_len as u64),
    }
}

#[derive(Serialize)]
struct DeadLetterRow {
    event_id: String,
    stream: String,
    day: u32,
    offset: u64,
    error: String,
    payload: String,
    failed_at_ms: u64,
}

fn dead_letter_row(
    frame: &hip3_journal::JournalReplayFrame,
    error: String,
) -> DeadLetterRow {
    DeadLetterRow {
        stream: frame.cursor.stream.stream_name().to_owned(),
        day: frame.cursor.day,
        offset: frame.cursor.offset,
        error,
        event_id: if frame.event_id.is_empty() {
            frame.cursor.event_id()
        } else {
            frame.event_id.clone()
        },
        payload: frame
            .payload
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
        failed_at_ms: now_ms(),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

impl EventRow {
    fn from_record_with_id(record: &JournalRecord<FeedEvent>, event_id: String) -> Self {
        let market = record.market.clone();
        let (market_kind, dex, coin) = market
            .map(|key| {
                (
                    format!("{:?}", key.kind).to_ascii_lowercase(),
                    key.dex,
                    key.coin,
                )
            })
            .unwrap_or_else(|| (String::new(), String::new(), String::new()));
        Self {
            event_id,
            received_at_ms: record.received_at_ms,
            exchange_ts_ms: record.exchange_ts_ms,
            source: format!("{:?}", record.source).to_ascii_lowercase(),
            market_kind,
            dex,
            coin,
            payload: serde_json::to_string(&record.payload).unwrap_or_else(|_| "null".to_owned()),
        }
    }

}

fn query_request(
    client: &Client,
    config: &ClickHouseConfig,
    query: &str,
) -> reqwest::RequestBuilder {
    client
        .post(config.base_url())
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .query(&[("query", query)])
        .basic_auth(&config.user, Some(&config.password))
        .header(reqwest::header::CONTENT_LENGTH, "0")
        .body(Vec::<u8>::new())
}

async fn bounded_response_text(response: reqwest::Response) -> Result<String, ClickHouseError> {
    read_bounded_text(response, http_max_response_bytes())
        .await
        .map_err(|error| ClickHouseError::HttpBody(error.to_string()))
}

async fn execute(
    client: &Client,
    config: &ClickHouseConfig,
    query: &str,
) -> Result<(), ClickHouseError> {
    let response = query_request(client, config, query).send().await?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        let body = bounded_response_text(response).await?;
        Err(ClickHouseError::Server {
            status,
            body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
        })
    }
}
async fn insert_rows(
    client: &Client,
    config: &ClickHouseConfig,
    table: &str,
    rows: &[String],
) -> Result<(), ClickHouseError> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut body = rows.join("\n");
    body.push('\n');
    let query = format!(
        "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
        config.database, table
    );
    let response = client
        .post(config.base_url())
        .timeout(CLICKHOUSE_HTTP_TIMEOUT)
        .query(&[("query", query)])
        .basic_auth(&config.user, Some(&config.password))
        .body(body)
        .send()
        .await?;
    if response.status().is_success() {
        Ok(())
    } else {
        let status = response.status();
        let body = bounded_response_text(response).await?;
        Err(ClickHouseError::Server {
            status,
            body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetryOutcome {
    Retry,
    Exhausted,
    Permanent,
}

pub fn retryable(error: &ClickHouseError) -> bool {
    match error {
        ClickHouseError::Http(_) => true,
        ClickHouseError::Server { status, .. } => {
            status.is_server_error() || *status == reqwest::StatusCode::TOO_MANY_REQUESTS
        }
        _ => false,
    }
}

pub fn retry_outcome(
    error: &ClickHouseError,
    attempt: usize,
    max_attempts: usize,
) -> RetryOutcome {
    if !retryable(error) {
        RetryOutcome::Permanent
    } else if attempt < max_attempts.max(1) {
        RetryOutcome::Retry
    } else {
        RetryOutcome::Exhausted
    }
}

async fn insert_with_retry(
    client: &Client,
    config: &ClickHouseConfig,
    table: &str,
    rows: &[String],
    stats: &SharedStats,
) -> Result<(), ClickHouseError> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match insert_rows(client, config, table, rows).await {
            Ok(()) => return Ok(()),
            Err(error) => match retry_outcome(&error, attempt, REPLAY_MAX_ATTEMPTS) {
                RetryOutcome::Retry => {
                    stats.retried.fetch_add(rows.len() as u64, Ordering::Relaxed);
                    tokio::time::sleep(REPLAY_RETRY_DELAY).await;
                }
                RetryOutcome::Exhausted | RetryOutcome::Permanent => return Err(error),
            },
        }
    }
}

async fn insert_dead_letter_with_retry(
    client: &Client,
    config: &ClickHouseConfig,
    stats: &SharedStats,
    row: &DeadLetterRow,
) -> Result<(), ClickHouseError> {
    let value = serde_json::to_string(row)
        .map_err(|error| ClickHouseError::ReplayDecode(error.to_string()))?;
    insert_with_retry(
        client,
        config,
        "journal_dead_letters",
        &[value],
        stats,
    )
    .await
}

async fn load_checkpoint(
    client: &Client,
    config: &ClickHouseConfig,
    stream: StreamId,
) -> Result<Option<ReplayCheckpoint>, ClickHouseError> {
    let query = format!(
        "SELECT stream, day, offset, event_id, updated_at_ms FROM `{}`.`journal_checkpoints` FINAL \
         WHERE stream = '{}' ORDER BY updated_at_ms DESC LIMIT 1 FORMAT JSONEachRow",
        config.database,
        stream.stream_name()
    );
    let response = query_request(client, config, &query).send().await?;
    let status = response.status();
    let body = bounded_response_text(response).await?;
    if !status.is_success() {
        return Err(ClickHouseError::Server {
            status,
            body: preview_error_body(&body, DEFAULT_HTTP_ERROR_BODY_PREVIEW_BYTES),
        });
    }
    let Some(line) = body.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return Ok(None);
    };
    let checkpoint = serde_json::from_str::<ReplayCheckpoint>(line)
        .map_err(|error| ClickHouseError::ReplayCheckpoint(error.to_string()))?;
    if checkpoint.stream != stream.stream_name() {
        return Err(ClickHouseError::ReplayCheckpoint(format!(
            "checkpoint stream {} does not match {}",
            checkpoint.stream,
            stream.stream_name()
        )));
    }
    Ok(Some(checkpoint))
}

async fn store_checkpoint(
    client: &Client,
    config: &ClickHouseConfig,
    stats: &SharedStats,
    checkpoint: &ReplayCheckpoint,
) -> Result<(), ClickHouseError> {
    let row = serde_json::to_string(checkpoint)
        .map_err(|error| ClickHouseError::ReplayCheckpoint(error.to_string()))?;
    insert_with_retry(
        client,
        config,
        "journal_checkpoints",
        &[row],
        stats,
    )
    .await
}

async fn run_writer(
    client: Client,
    config: ClickHouseConfig,
    mut rx: mpsc::Receiver<QueuedEvent>,
    shutdown: Arc<Notify>,
    stats: Arc<SharedStats>,
) {
    let mut events = Vec::with_capacity(config.batch_size);
    let mut ticker = tokio::time::interval(config.flush_interval);
    loop {
        tokio::select! {
            value = rx.recv() => match value {
                Some(event) => {
                    events.push(event);
                    if events.len() >= config.batch_size {
                        flush(&client, &config, &mut events, &stats).await;
                    }
                }
                None => {
                    drain_shutdown(&client, &config, &mut rx, &mut events, &stats).await;
                    break;
                }
            },
            _ = ticker.tick() => flush(&client, &config, &mut events, &stats).await,
            _ = shutdown.notified() => {
                drain_shutdown(&client, &config, &mut rx, &mut events, &stats).await;
                break;
            }
        }
    }
}

async fn drain_shutdown(
    client: &Client,
    config: &ClickHouseConfig,
    rx: &mut mpsc::Receiver<QueuedEvent>,
    events: &mut Vec<QueuedEvent>,
    stats: &SharedStats,
) {
    let drained = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while let Some(event) = rx.recv().await {
            events.push(event);
            if events.len() >= config.batch_size {
                flush(client, config, events, stats).await;
            }
        }
        flush(client, config, events, stats).await;
    })
    .await
    .is_ok();

    if !drained {
        let mut dropped_rows = 0_u64;
        dropped_rows += events
            .drain(..)
            .map(|event| event.row_count)
            .sum::<u64>();
        while let Ok(event) = rx.try_recv() {
            dropped_rows += event.row_count;
        }
        if dropped_rows != 0 {
            stats
                .dropped
                .fetch_add(dropped_rows, Ordering::Relaxed);
            tracing::error!(
                rows = dropped_rows,
                timeout_ms = SHUTDOWN_DRAIN_TIMEOUT.as_millis() as u64,
                "ClickHouse shutdown drain timed out; accepted rows were dropped"
            );
        }
    }
}

async fn flush(
    client: &Client,
    config: &ClickHouseConfig,
    events: &mut Vec<QueuedEvent>,
    stats: &SharedStats,
) {
    if events.is_empty() {
        return;
    }
    let event_count = events.len();
    let mut grouped = BTreeMap::<&'static str, Vec<(usize, String)>>::new();
    for (index, event) in events.iter_mut().enumerate() {
        for QueuedRow { table, row } in event.rows.drain(..) {
            grouped.entry(table).or_default().push((index, row));
        }
    }
    let mut failures = vec![None::<String>; event_count];
    let max_rows = config.batch_size.max(1);

    for (table, rows) in &grouped {
        for chunk in rows.chunks(max_rows) {
            let active_rows = chunk
                .iter()
                .filter(|(index, _)| failures[*index].is_none())
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>();
            if active_rows.is_empty() {
                continue;
            }
            if let Err(error) = insert_with_retry(client, config, table, &active_rows, stats).await {
                let error = error.to_string();
                for (index, _) in chunk {
                    if failures[*index].is_none() {
                        failures[*index] = Some(error.clone());
                    }
                }
            }
        }
    }
    for (index, event) in events.drain(..).enumerate() {
        let row_count = event.row_count;
        match failures[index].as_deref() {
            None => {
                stats.written.fetch_add(row_count, Ordering::Relaxed);
            }
            Some(error) => {
                tracing::error!(
                    error = %error,
                    event_id = %event.event_id,
                    rows = row_count,
                    "ClickHouse event insert failed"
                );
                stats.failed.fetch_add(row_count, Ordering::Relaxed);
                let dead = DeadLetterRow {
                    event_id: event.event_id,
                    stream: event.stream,
                    day: 0,
                    offset: 0,
                    error: error.to_owned(),
                    payload: event.payload,
                    failed_at_ms: now_ms(),
                };
                match insert_dead_letter_with_retry(client, config, stats, &dead).await {
                    Ok(()) => {
                        stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(dead_error) => {
                        stats.failed.fetch_add(1, Ordering::Relaxed);
                        tracing::error!(
                            error = %dead_error,
                            event_id = %dead.event_id,
                            "ClickHouse live event dead-letter insert failed"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        event_id_for_record, next_cursor, now_ms, row_with_event_id, ClickHouseConfig, ClickHouseError,
        ClickHouseWriter, EventRow,
    };
    use hip3_journal::{JournalCursor, StreamId};
    use hip3_types::{
        FeedEvent, JournalRecord, JournalSource, MarketKey, MidsUpdate, Price, Quantity, Trade,
        TradeBatch, TradeSide,
    };
    use reqwest::Client;
    use std::collections::BTreeSet;

    #[test]
    fn endpoint_parser_accepts_host_port_and_url_without_duplication() {
        assert_eq!(
            super::parse_clickhouse_endpoint("localhost", 8123).expect("host"),
            "http://localhost:8123/"
        );
        assert_eq!(
            super::parse_clickhouse_endpoint("localhost:9000", 8123).expect("host:port"),
            "http://localhost:9000/"
        );
        assert_eq!(
            super::parse_clickhouse_endpoint("http://localhost:8123", 8123).expect("url"),
            "http://localhost:8123/"
        );
        assert_eq!(
            super::parse_clickhouse_endpoint("https://localhost:9443/clickhouse", 8123)
                .expect("url path"),
            "https://localhost:9443/clickhouse"
        );
    }

    #[test]
    fn debug_output_redacts_clickhouse_password() {
        let config = ClickHouseConfig {
            host: "localhost".to_owned(),
            port: 8123,
            user: "default".to_owned(),
            password: "super-secret".to_owned(),
            database: "hyperliquid".to_owned(),
            queue_capacity: 1,
            batch_size: 1,
            flush_interval: std::time::Duration::from_millis(1),
        };
        let rendered = format!("{config:?}");
        assert!(rendered.contains("[redacted]"));
        assert!(!rendered.contains("super-secret"));
    }

    #[test]
    fn endpoint_parser_rejects_embedded_credentials() {
        assert!(super::parse_clickhouse_endpoint("http://user:pass@127.0.0.1:8123", 8123).is_err());
    }

    #[test]
    fn query_request_has_fixed_length_empty_body() {
        let config = ClickHouseConfig {
            host: "localhost".to_owned(),
            port: 8123,
            user: "default".to_owned(),
            password: String::new(),
            database: "hyperliquid".to_owned(),
            queue_capacity: 1,
            batch_size: 1,
            flush_interval: std::time::Duration::from_millis(1),
        };
        let request = super::query_request(&Client::new(), &config, "SELECT 1")
            .build()
            .expect("query request");
        assert_eq!(request.timeout(), Some(&super::CLICKHOUSE_HTTP_TIMEOUT));
        assert_eq!(request.url().query(), Some("query=SELECT+1"));
        assert_eq!(
            request
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok()),
            Some("0")
        );
        assert!(request
            .headers()
            .get(reqwest::header::TRANSFER_ENCODING)
            .is_none());
        let body = request
            .body()
            .and_then(|body| body.as_bytes())
            .expect("known request body");
        assert!(body.is_empty());
    }

    #[test]
    fn retry_outcome_distinguishes_transient_and_permanent_failures() {
        let transient = ClickHouseError::Server {
            status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
            body: String::new(),
        };
        assert_eq!(
            super::retry_outcome(&transient, 1, 3),
            super::RetryOutcome::Retry
        );
        assert_eq!(
            super::retry_outcome(&transient, 3, 3),
            super::RetryOutcome::Exhausted
        );
        let permanent = ClickHouseError::Server {
            status: reqwest::StatusCode::BAD_REQUEST,
            body: String::new(),
        };
        assert_eq!(
            super::retry_outcome(&permanent, 1, 3),
            super::RetryOutcome::Permanent
        );
    }

    #[test]
    fn event_row_preserves_queryable_market_columns_payload_and_identity() {
        let record = JournalRecord {
            received_at_ms: 10,
            exchange_ts_ms: Some(9),
            source: JournalSource::Mids,
            market: Some(MarketKey::hype_perp()),
            payload: FeedEvent::Mids(MidsUpdate {
                market: MarketKey::hype_perp(),
                mid: Price::new(10735, 2),
                exchange_ts_ms: Some(9),
                received_at_ms: 10,
            }),
        };
        let row = EventRow::from_record_with_id(&record, event_id_for_record(&record));
        assert!(!row.event_id.is_empty());
        assert_eq!(row.event_id, event_id_for_record(&record));
        assert_eq!(row.source, "mids");
        assert_eq!(row.market_kind, "perp");
        assert_eq!(row.coin, "HYPE");
        assert!(row.payload.contains("107.35"));
    }

    #[test]
    fn replay_cursor_identity_is_nonempty_and_advances_by_frame_size() {
        let cursor = JournalCursor {
            stream: StreamId::Mids,
            day: 20260719,
            offset: 12,
        };
        assert_eq!(cursor.event_id(), "feed-mids:20260719:000000000000000c");
        let next = next_cursor(&cursor, 7);
        assert_eq!(next.offset, 23);
        assert!(!next.event_id().is_empty());
    }

    #[test]
    fn projection_json_gets_the_same_event_identity() {
        let row = row_with_event_id(r#"{"received_at_ms":10}"#.to_owned(), "feed-mids:1");
        let value: serde_json::Value = serde_json::from_str(&row).expect("valid JSON");
        assert_eq!(value["event_id"], "feed-mids:1");
    }
    #[test]
    fn schema_contains_registry_and_typed_market_tables() {
        let schema = include_str!("../schema.sql");
        for table in [
            "instruments",
            "feed_events",
            "mids",
            "asset_contexts",
            "trades",
            "book_snapshots",
            "subscription_events",
            "feed_status",
        ] {
            assert!(
                schema.contains(&format!("`hyperliquid`.`{table}`")),
                "missing table {table}"
            );
        }
        assert!(schema.contains("ReplacingMergeTree(observed_at_ms)"));
        assert!(schema.contains("PARTITION BY toDate(toDateTime(received_at_ms / 1000))"));
    }
    async fn unique_event_ids(
        client: &Client,
        config: &ClickHouseConfig,
        table: &str,
    ) -> Result<BTreeSet<String>, ClickHouseError> {
        let query = format!(
            "SELECT DISTINCT event_id FROM `{}`.`{}` WHERE event_id != '' FORMAT JSONEachRow",
            config.database, table
        );
        let response = super::query_request(client, config, &query).send().await?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            return Err(ClickHouseError::Server { status, body });
        }
        body.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("event_id")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned)
                    })
                    .filter(|event_id| !event_id.is_empty())
                    .ok_or_else(|| ClickHouseError::ReplayCheckpoint(
                        format!("invalid event_id response for {table}: {line}"),
                    ))
            })
            .collect()

    }

    #[tokio::test]
    #[ignore]
    async fn writer_clickhouse_smoke() {
        let config = match ClickHouseConfig::from_env() {
            Ok(Some(config)) => config,
            Ok(None) => return,
            Err(_) => panic!("invalid ClickHouse environment"),
        };

        let writer = ClickHouseWriter::connect(config.clone())
            .await
            .unwrap_or_else(|_| panic!("ClickHouse writer connection failed"));
        let base_ms = now_ms();
        let market = MarketKey::hype_perp();
        let mids_record = JournalRecord::new(
            base_ms,
            Some(base_ms.saturating_sub(1)),
            JournalSource::Mids,
            Some(market.clone()),
            FeedEvent::Mids(MidsUpdate {
                market: market.clone(),
                mid: Price::new(12345, 2),
                exchange_ts_ms: Some(base_ms.saturating_sub(1)),
                received_at_ms: base_ms,
            }),
        );
        let trades_record = JournalRecord::new(
            base_ms.saturating_add(1),
            Some(base_ms),
            JournalSource::Trades,
            Some(market.clone()),
            FeedEvent::Trades(TradeBatch {
                market,
                trades: vec![Trade {
                    trade_id: Some(format!("clickhouse-writer-smoke-{base_ms}")),
                    price: Price::new(12346, 2),
                    size: Quantity::new(1, 1),
                    side: TradeSide::Buy,
                    exchange_ts_ms: Some(base_ms),
                }],
                exchange_ts_ms: Some(base_ms),
                received_at_ms: base_ms.saturating_add(1),
            }),
        );
        let mids_event_id = event_id_for_record(&mids_record);
        let trades_event_id = event_id_for_record(&trades_record);
        assert!(!mids_event_id.is_empty());
        assert!(!trades_event_id.is_empty());
        assert_ne!(mids_event_id, trades_event_id);
        assert!(writer.try_enqueue(mids_record));
        assert!(writer.try_enqueue(trades_record));

        let stats = writer
            .shutdown()
            .await
            .unwrap_or_else(|_| panic!("ClickHouse writer shutdown failed"));
        assert_eq!(stats.enqueued, 4, "raw and typed rows must be queued: {stats:?}");
        assert_eq!(stats.written, 4, "raw and typed rows must be written: {stats:?}");
        assert_eq!(stats.failed, 0, "smoke rows must not fail: {stats:?}");
        assert_eq!(stats.dropped, 0, "smoke rows must not be dropped: {stats:?}");

        let client = Client::new();
        let feed_event_ids = unique_event_ids(&client, &config, "feed_events")
            .await
            .unwrap_or_else(|_| panic!("failed to query feed event IDs"));
        let mids_event_ids = unique_event_ids(&client, &config, "mids")
            .await
            .unwrap_or_else(|_| panic!("failed to query mids event IDs"));
        let trades_event_ids = unique_event_ids(&client, &config, "trades")
            .await
            .unwrap_or_else(|_| panic!("failed to query trades event IDs"));
        assert!(
            feed_event_ids.contains(&mids_event_id) && feed_event_ids.contains(&trades_event_id),
            "raw rows missing from configured database: expected ({mids_event_id}, {trades_event_id}), got {feed_event_ids:?}"
        );
        assert!(
            mids_event_ids.contains(&mids_event_id),
            "mids row missing from configured database: expected {mids_event_id}, got {mids_event_ids:?}"
        );
        assert!(
            trades_event_ids.contains(&trades_event_id),
            "trades row missing from configured database: expected {trades_event_id}, got {trades_event_ids:?}"
        );
    }
}
