#![forbid(unsafe_code)]

use hip3_types::{FeedEvent, JournalRecord};
use reqwest::Client;
use serde::Serialize;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

pub const DEFAULT_DATABASE: &str = "hyperliquid";
const TABLE: &str = "feed_events";
const DEFAULT_BATCH_SIZE: usize = 256;
const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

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

#[derive(Debug, Error)]
pub enum ClickHouseError {
    #[error("ClickHouse HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("ClickHouse returned HTTP {status}: {body}")]
    Server {
        status: reqwest::StatusCode,
        body: String,
    },
    #[error("ClickHouse writer task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ClickHouseStats {
    pub enqueued: u64,
    pub written: u64,
    pub failed: u64,
    pub dropped: u64,
}

struct SharedStats {
    enqueued: AtomicU64,
    written: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
}

impl SharedStats {
    fn snapshot(&self) -> ClickHouseStats {
        ClickHouseStats {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
        }
    }
}

pub struct ClickHouseWriter {
    tx: mpsc::Sender<String>,
    shutdown: Arc<Notify>,
    task: Option<JoinHandle<()>>,
    stats: Arc<SharedStats>,
}

impl ClickHouseWriter {
    pub async fn connect(config: ClickHouseConfig) -> Result<Self, ClickHouseError> {
        let client = Client::new();
        execute(
            &client,
            &config,
            &format!("CREATE DATABASE IF NOT EXISTS `{}`", config.database),
        )
        .await?;
        execute(&client, &config, &format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` (received_at_ms UInt64, exchange_ts_ms Nullable(UInt64), source LowCardinality(String), market_kind LowCardinality(String), dex String, coin String, payload String) ENGINE = MergeTree ORDER BY (source, received_at_ms, coin)",
            config.database, TABLE
        )).await?;

        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let shutdown = Arc::new(Notify::new());
        let stats = Arc::new(SharedStats {
            enqueued: AtomicU64::new(0),
            written: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        });
        let task = tokio::spawn(run_writer(
            client,
            config,
            rx,
            shutdown.clone(),
            stats.clone(),
        ));
        Ok(Self {
            tx,
            shutdown,
            task: Some(task),
            stats,
        })
    }

    pub fn stats(&self) -> ClickHouseStats {
        self.stats.snapshot()
    }

    pub async fn shutdown(mut self) -> Result<ClickHouseStats, ClickHouseError> {
        self.shutdown.notify_one();
        let stats = Arc::clone(&self.stats);
        drop(self.tx);
        if let Some(task) = self.task.take() {
            task.await?;
        }
        Ok(stats.snapshot())
    }
}

impl ClickHouseWriter {
    pub fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> bool {
        let row = EventRow::from_record(record);
        let encoded = match serde_json::to_string(&row) {
            Ok(encoded) => encoded,
            Err(_) => return false,
        };
        match self.tx.try_send(encoded) {
            Ok(()) => {
                self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

#[derive(Serialize)]
struct EventRow {
    received_at_ms: u64,
    exchange_ts_ms: Option<u64>,
    source: String,
    market_kind: String,
    dex: String,
    coin: String,
    payload: String,
}

impl EventRow {
    fn from_record(record: JournalRecord<FeedEvent>) -> Self {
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

async fn insert_batch(
    client: &Client,
    config: &ClickHouseConfig,
    rows: &[String],
) -> Result<(), ClickHouseError> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut body = rows.join("\n");
    body.push('\n');
    let query = format!(
        "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
        config.database, TABLE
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

async fn run_writer(
    client: Client,
    config: ClickHouseConfig,
    mut rx: mpsc::Receiver<String>,
    shutdown: Arc<Notify>,
    stats: Arc<SharedStats>,
) {
    let mut rows = Vec::with_capacity(config.batch_size);
    let mut ticker = tokio::time::interval(config.flush_interval);
    loop {
        tokio::select! {
            value = rx.recv() => match value {
                Some(row) => { rows.push(row); if rows.len() >= config.batch_size { flush(&client, &config, &mut rows, &stats).await; } }
                None => { flush(&client, &config, &mut rows, &stats).await; break; }
            },
            _ = ticker.tick() => flush(&client, &config, &mut rows, &stats).await,
            _ = shutdown.notified() => { while let Ok(row) = rx.try_recv() { rows.push(row); } flush(&client, &config, &mut rows, &stats).await; break; }
        }
    }
}

async fn flush(
    client: &Client,
    config: &ClickHouseConfig,
    rows: &mut Vec<String>,
    stats: &SharedStats,
) {
    if rows.is_empty() {
        return;
    }
    match insert_batch(client, config, rows).await {
        Ok(()) => stats
            .written
            .fetch_add(rows.len() as u64, Ordering::Relaxed),
        Err(error) => {
            tracing::error!(error = %error, rows = rows.len(), "ClickHouse batch insert failed");
            stats.failed.fetch_add(rows.len() as u64, Ordering::Relaxed);
            0
        }
    };
    rows.clear();
}

#[cfg(test)]
mod tests {
    use super::EventRow;
    use hip3_types::{FeedEvent, JournalRecord, JournalSource, MarketKey, MidsUpdate, Price};

    #[test]
    fn event_row_preserves_queryable_market_columns_and_payload() {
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
        let row = EventRow::from_record(record);
        assert_eq!(row.source, "mids");
        assert_eq!(row.market_kind, "perp");
        assert_eq!(row.coin, "HYPE");
        assert!(row.payload.contains("107.35"));
    }
}
