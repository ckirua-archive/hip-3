#![forbid(unsafe_code)]

use hip3_types::{AssetId, FeedEvent, JournalRecord, MetadataSymbol, RegistrySnapshot};
use hip3_journal::{JournalCursor, JournalReplay, StreamId};
use serde::Deserialize;
use serde_json::Value;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use reqwest::Client;
use serde::Serialize;
use std::collections::BTreeMap;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
mod projection;
const REPLAY_MAX_ATTEMPTS: usize = 3;
const REPLAY_RETRY_DELAY: Duration = Duration::from_millis(25);
use projection::{project_event, ProjectionRow};

pub const DEFAULT_DATABASE: &str = "hyperliquid";
const TABLE: &str = "feed_events";
const DEFAULT_BATCH_SIZE: usize = 256;
const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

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


#[derive(Clone, Debug, Eq, PartialEq)]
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

#[derive(Debug, Error)]
pub enum ClickHouseConfigError {
    #[error("invalid CLICKHOUSE_PORT: {0}")]
    InvalidPort(#[source] std::num::ParseIntError),
    #[error("invalid ClickHouse setting {0}: {1}")]
    InvalidSetting(&'static str, &'static str),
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
            host: host.to_string_lossy().trim_end_matches('/').to_owned(),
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
        if self.host.starts_with("http://") || self.host.starts_with("https://") {
            format!("{}:{}/", self.host, http_port)
        } else {
            format!("http://{}:{}/", self.host, http_port)
        }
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

pub struct ClickHouseWriter {
    tx: mpsc::Sender<QueuedRow>,
    shutdown: Arc<Notify>,
    task: Option<JoinHandle<()>>,
    stats: Arc<SharedStats>,
    client: Client,
    config: ClickHouseConfig,
}

impl ClickHouseWriter {
    pub async fn connect(config: ClickHouseConfig) -> Result<Self, ClickHouseError> {
        let client = Client::new();
        let schema = include_str!("../schema.sql")
            .replace("`hyperliquid`", &format!("`{}`", config.database));
        for statement in schema
            .split(';')
            .map(str::trim)
            .filter(|statement| !statement.is_empty())
        {
            execute(&client, &config, statement).await?;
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
        insert_rows(&self.client, &self.config, "instruments", &rows).await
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
        insert_rows(&self.client, &self.config, "instruments", &rows).await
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
        let projections = project_event(&record);
        let row_count = projections.len().saturating_add(1);
        let mut permits = match self.tx.try_reserve_many(row_count) {
            Ok(permits) => permits,
            Err(mpsc::error::TrySendError::Full(())) => {
                self.stats
                    .dropped
                    .fetch_add(row_count as u64, Ordering::Relaxed);
                return false;
            }
            Err(mpsc::error::TrySendError::Closed(())) => return false,
        };
        permits
            .next()
            .expect("reserved raw feed event row")
            .send(QueuedRow {
                table: TABLE,
                row: raw,
            });
        for ProjectionRow { table, row } in projections {
            permits
                .next()
                .expect("reserved projection row")
                .send(QueuedRow {
                    table,
                    row: row_with_event_id(row, &event_id),
                });
        }
        self.stats
            .enqueued
            .fetch_add(row_count as u64, Ordering::Relaxed);
        true
    }
    /// Replay all complete journal frames for one stream, retaining only a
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
        let mut checkpoint_updated_at_ms = checkpoint.as_ref().map_or(0, |value| value.updated_at_ms);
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
                    store_checkpoint(&self.client, &self.config, &next_checkpoint).await?;
                    self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .checkpoints_advanced
                        .fetch_add(1, Ordering::Relaxed);
                    outcome.rejected += 1;
                    outcome.checkpoint_advanced = true;
                    continue;
                }
            };
            let event_id = frame.event_id.clone();
            let raw = serde_json::to_string(&EventRow::from_record_with_id(&record, event_id.clone()))
                .map_err(|error| ClickHouseError::ReplayDecode(error.to_string()))?;
            let projections = project_event(&record);
            let mut grouped = BTreeMap::<&'static str, Vec<String>>::new();
            grouped.entry(TABLE).or_default().push(raw);
            for ProjectionRow { table, row } in projections {
                grouped.entry(table)
                    .or_default()
                    .push(row_with_event_id(row, &event_id));
            }
            let mut inserted = true;
            let mut inserted_rows = 0u64;
            for (table, rows) in &grouped {
                match insert_with_retry(
                    &self.client,
                    &self.config,
                    table,
                    rows,
                    &self.stats,
                )
                .await
                {
                    Ok(()) => inserted_rows += rows.len() as u64,
                    Err(error) => {
                        tracing::error!(
                            error = %error,
                            stream = stream.stream_name(),
                            event_id = %event_id,
                            "ClickHouse journal replay insert failed"
                        );
                        self.stats.failed.fetch_add(rows.len() as u64, Ordering::Relaxed);
                        inserted = false;
                        let dead = dead_letter_row(&frame, error.to_string());
                        insert_dead_letter_with_retry(
                            &self.client,
                            &self.config,
                            &self.stats,
                            &dead,
                        )
                        .await?;
                        self.stats.dead_lettered.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
            if inserted {
                self.stats.written.fetch_add(inserted_rows, Ordering::Relaxed);
                outcome.accepted += 1;
            } else {
                outcome.rejected += 1;
            }
            // Both successful insertion and durable dead-lettering are safe
            // acknowledgement points. Never move this before either operation.
            store_checkpoint(&self.client, &self.config, &next_checkpoint).await?;
            self.stats
                .checkpoints_advanced
                .fetch_add(1, Ordering::Relaxed);
            outcome.checkpoint_advanced = true;
        }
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

fn event_id_for_record(record: &JournalRecord<FeedEvent>) -> String {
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

fn row_with_event_id(row: String, event_id: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(&row) else {
        return row;
    };
    if let Value::Object(ref mut object) = value {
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
        event_id: frame.event_id.clone(),
        stream: frame.cursor.stream.stream_name().to_owned(),
        day: frame.cursor.day,
        offset: frame.cursor.offset,
        error,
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

async fn execute(
    client: &Client,
    config: &ClickHouseConfig,
    query: &str,
) -> Result<(), ClickHouseError> {
    let response = client
        .post(config.base_url())
        .query(&[("query", query)])
        .basic_auth(&config.user, Some(&config.password))
        .header(reqwest::header::CONTENT_LENGTH, "0")
        .send()
        .await?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(ClickHouseError::Server {
            status: response.status(),
            body: response.text().await.unwrap_or_default(),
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
        .query(&[("query", query)])
        .basic_auth(&config.user, Some(&config.password))
        .body(body)
        .send()
        .await?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(ClickHouseError::Server {
            status: response.status(),
            body: response.text().await.unwrap_or_default(),
        })
    }
}

fn retryable(error: &ClickHouseError) -> bool {
    match error {
        ClickHouseError::Http(_) => true,
        ClickHouseError::Server { status, .. } => {
            status.is_server_error() || *status == reqwest::StatusCode::TOO_MANY_REQUESTS
        }
        _ => false,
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
            Err(error) if attempt < REPLAY_MAX_ATTEMPTS && retryable(&error) => {
                stats.retried.fetch_add(rows.len() as u64, Ordering::Relaxed);
                tokio::time::sleep(REPLAY_RETRY_DELAY).await;
            }
            Err(error) => return Err(error),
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
    let response = client
        .post(config.base_url())
        .query(&[("query", query)])
        .basic_auth(&config.user, Some(&config.password))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    if !status.is_success() {
        return Err(ClickHouseError::Server { status, body });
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
    checkpoint: &ReplayCheckpoint,
) -> Result<(), ClickHouseError> {
    let row = serde_json::to_string(checkpoint)
        .map_err(|error| ClickHouseError::ReplayCheckpoint(error.to_string()))?;
    insert_rows(client, config, "journal_checkpoints", &[row]).await
}

async fn run_writer(
    client: Client,
    config: ClickHouseConfig,
    mut rx: mpsc::Receiver<QueuedRow>,
    shutdown: Arc<Notify>,
    stats: Arc<SharedStats>,
) {
    let mut rows = Vec::with_capacity(config.batch_size);
    let mut ticker = tokio::time::interval(config.flush_interval);
    loop {
        tokio::select! {
            value = rx.recv() => match value {
                Some(row) => {
                    rows.push(row);
                    if rows.len() >= config.batch_size {
                        flush(&client, &config, &mut rows, &stats).await;
                    }
                }
                None => {
                    flush(&client, &config, &mut rows, &stats).await;
                    break;
                }
            },
            _ = ticker.tick() => flush(&client, &config, &mut rows, &stats).await,
            _ = shutdown.notified() => {
                while let Some(row) = rx.recv().await {
                    rows.push(row);
                }
                flush(&client, &config, &mut rows, &stats).await;
                break;
            }
        }
    }
}

async fn flush(
    client: &Client,
    config: &ClickHouseConfig,
    rows: &mut Vec<QueuedRow>,
    stats: &SharedStats,
) {
    if rows.is_empty() {
        return;
    }
    let mut grouped = BTreeMap::<&'static str, Vec<String>>::new();
    for QueuedRow { table, row } in rows.drain(..) {
        grouped.entry(table).or_default().push(row);
    }
    for (table, table_rows) in grouped {
        for batch in table_rows.chunks(config.batch_size) {
            match insert_rows(client, config, table, batch).await {
                Ok(()) => {
                    stats
                        .written
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                }
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        table,
                        rows = batch.len(),
                        "ClickHouse batch insert failed"
                    );
                    stats
                        .failed
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        event_id_for_record, next_cursor, row_with_event_id, ClickHouseConfig, ClickHouseError,
        ClickHouseWriter, EventRow,
    };
    use hip3_journal::{JournalCursor, StreamId};
    use hip3_types::{
        FeedEvent, JournalRecord, JournalSource, MarketKey, MidsUpdate, Price, Quantity, Trade,
        TradeBatch, TradeSide,
    };
    use reqwest::Client;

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
    async fn count_rows(
        client: &Client,
        config: &ClickHouseConfig,
        table: &str,
    ) -> Result<u64, ClickHouseError> {
        let query = format!("SELECT count() FROM `{}`.`{}`", config.database, table);
        let response = client
            .post(config.base_url())
            .query(&[("query", query)])
            .basic_auth(&config.user, Some(&config.password))
            .header(reqwest::header::CONTENT_LENGTH, "0")
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            return Err(ClickHouseError::Server { status, body });
        }
        body.trim().parse().map_err(|_| ClickHouseError::Server {
            status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            body,
        })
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
        let client = Client::new();
        let mids_before = count_rows(&client, &config, "mids")
            .await
            .unwrap_or_else(|_| panic!("failed to query mids count"));
        let trades_before = count_rows(&client, &config, "trades")
            .await
            .unwrap_or_else(|_| panic!("failed to query trades count"));

        let market = MarketKey::hype_perp();
        assert!(writer.try_enqueue(JournalRecord::new(
            1_700_000_000_001,
            Some(1_700_000_000_000),
            JournalSource::Mids,
            Some(market.clone()),
            FeedEvent::Mids(MidsUpdate {
                market: market.clone(),
                mid: Price::new(12345, 2),
                exchange_ts_ms: Some(1_700_000_000_000),
                received_at_ms: 1_700_000_000_001,
            }),
        )));
        assert!(writer.try_enqueue(JournalRecord::new(
            1_700_000_000_002,
            Some(1_700_000_000_001),
            JournalSource::Trades,
            Some(market.clone()),
            FeedEvent::Trades(TradeBatch {
                market,
                trades: vec![Trade {
                    trade_id: Some("clickhouse-writer-smoke".to_owned()),
                    price: Price::new(12346, 2),
                    size: Quantity::new(1, 1),
                    side: TradeSide::Buy,
                    exchange_ts_ms: Some(1_700_000_000_001),
                }],
                exchange_ts_ms: Some(1_700_000_000_001),
                received_at_ms: 1_700_000_000_002,
            }),
        )));

        let stats = writer
            .shutdown()
            .await
            .unwrap_or_else(|_| panic!("ClickHouse writer shutdown failed"));

        let mids_after = count_rows(&client, &config, "mids")
            .await
            .unwrap_or_else(|_| panic!("failed to query mids count after flush"));
        let trades_after = count_rows(&client, &config, "trades")
            .await
            .unwrap_or_else(|_| panic!("failed to query trades count after flush"));
        assert!(
            mids_after >= mids_before.saturating_add(1),
            "mids count did not increase: mids_before={}, mids_after={}, trades_before={}, trades_after={}, enqueued={}, written={}, failed={}, dropped={}",
            mids_before,
            mids_after,
            trades_before,
            trades_after,
            stats.enqueued,
            stats.written,
            stats.failed,
            stats.dropped
        );
        assert!(
            trades_after >= trades_before.saturating_add(1),
            "trades count did not increase: mids_before={}, mids_after={}, trades_before={}, trades_after={}, enqueued={}, written={}, failed={}, dropped={}",
            mids_before,
            mids_after,
            trades_before,
            trades_after,
            stats.enqueued,
            stats.written,
            stats.failed,
            stats.dropped
        );
    }
}
