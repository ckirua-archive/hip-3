use hip3_clickhouse::{ClickHouseConfig, ClickHouseConfigError, ClickHouseError, ClickHouseWriter};
use hip3_journal::{EnqueueError, JournalConfig, JournalError, JournalWriter, QueueStats, StreamId};
use hip3_feed::{
    normalize_frame, allow_non_loopback_bind, ClientError, ConnectionAdmission, EventTimestamps,
    FanoutError, FeedConfig, FeedEventFanout, FeedHealthMonitor, FeedMetrics, FeedRuntime,
    FeedRuntimeError, HealthObservation, HealthSnapshot, is_loopback_bind_host, JournalEnqueueResult,
    JournalSink, MarketTimestamps, MetadataDiscovery, MetadataError, NormalizeError, Normalized,
    ReadinessState, sanitize_ws_frame, SinkEnqueueOutcome, tcp_max_read_frame_bytes,
    tcp_max_write_frame_bytes,
};
use hip3_feed_ws::{
    encode_subscription_request, LiveWebSocketConfig, LiveWebSocketEvent, LiveWebSocketRunner,
    INITIAL_INTERLEAVE_BATCH_SIZE,
};
use hip3_types::{
    FeedChannel, FeedEvent, JournalRecord, MarketKey, SubscriptionAckStatus, SubscriptionKey,
    SubscriptionState,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, RwLock};
use tokio::task::JoinSet;

#[derive(Debug, Error)]
enum StartupError {
    #[error("feed configuration failed: {0}")]
    Config(#[from] hip3_feed::ConfigError),
    #[error("ClickHouse configuration failed: {0}")]
    ClickHouseConfig(#[from] ClickHouseConfigError),
    #[error("ClickHouse startup failed: {0}")]
    ClickHouse(#[from] ClickHouseError),
    #[error("initial metadata discovery failed: {0}")]
    Metadata(#[from] MetadataError),
    #[error("feed runtime construction failed: {0}")]
    Runtime(#[from] FeedRuntimeError),
    #[error("journal writer startup failed: {0}")]
    Journal(#[from] JournalError),
    #[error("TCP listener startup failed: {0}")]
    Io(#[from] io::Error),
    #[error("feed runtime failed: {0}")]
    Run(#[from] RunError),
    #[error("observability listener configuration failed: {0}")]
    ObservabilityConfig(String),
}

struct ClickHouseSink(Arc<ClickHouseWriter>);

impl JournalSink for ClickHouseSink {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError> {
        Ok(self.0.try_enqueue(record))
    }

    fn sink_name(&self) -> &str { "clickhouse" }

    fn try_enqueue_outcomes(
        &self,
        record: JournalRecord<FeedEvent>,
    ) -> Vec<SinkEnqueueOutcome> {
        let outcome = if self.0.try_enqueue(record) {
            JournalEnqueueResult::Enqueued
        } else {
            // ClickHouseWriter currently exposes only a boolean enqueue result;
            // preserve that API's closed/queue-full ambiguity as a failed
            // enqueue rather than claiming the record was accepted.
            JournalEnqueueResult::Failed(EnqueueError::Closed)
        };
        vec![SinkEnqueueOutcome { sink: self.sink_name().to_owned(), outcome }]
    }
}

struct CompositeSink(Vec<Arc<dyn JournalSink>>);

impl JournalSink for CompositeSink {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError> {
        let mut accepted = false;
        let mut first_error = None;
        for sink in &self.0 {
            match sink.try_enqueue(record.clone()) {
                Ok(value) => accepted |= value,
                Err(error) => {
                    structured_log("error", "journal_sink_enqueue_failed", json!({"error": safe_error(&error)}));
                    eprintln!("hip3-feed: journal sink enqueue failed: {error}");
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(accepted),
        }
    }

    fn try_enqueue_outcomes(
        &self,
        record: JournalRecord<FeedEvent>,
    ) -> Vec<SinkEnqueueOutcome> {
        let mut outcomes = Vec::with_capacity(self.0.len());
        for sink in &self.0 {
            outcomes.extend(sink.try_enqueue_outcomes(record.clone()));
        }
        outcomes
    }
    fn queue_stats(&self) -> Option<QueueStats> {
        // The local journal is installed before ClickHouse, so preserve its
        // queue view while still allowing a composite with other sinks.
        self.0.iter().find_map(|sink| sink.queue_stats())
    }
}

#[derive(Debug, Error)]
enum RunError {
    #[error("feed runtime rejected normalized event: {0}")]
    Runtime(#[from] FeedRuntimeError),
    #[error("fanout publication failed: {0}")]
    Fanout(#[from] FanoutError),
    #[error("normalization failed: {0}")]
    Normalize(#[from] NormalizeError),
    #[error("websocket subscription encoding failed: {0}")]
    Subscription(#[from] hip3_feed_ws::SessionError),
    #[error("ClickHouse persistence failed: {0}")]
    ClickHouse(#[from] ClickHouseError),
    #[error("runtime I/O failed: {0}")]
    Io(#[from] io::Error),
}

// Health snapshots are diagnostic; readiness transitions still bypass this cap.
const HEALTH_PUBLICATION_INTERVAL_MS: u64 = 100;

#[derive(Clone)]
struct ObservabilityState {
    metrics: FeedMetrics,
    readiness: Arc<RwLock<ReadinessState>>,
    health: Arc<RwLock<Option<HealthSnapshot>>>,
    health_publication: Arc<HealthPublication>,
}

impl ObservabilityState {
    fn new() -> Self {
        Self {
            metrics: FeedMetrics::new(),
            readiness: Arc::new(RwLock::new(ReadinessState::default())),
            health: Arc::new(RwLock::new(None)),
            health_publication: Arc::new(HealthPublication::new()),
        }
    }

    fn request_health_publication(&self) {
        self.health_publication.request();
    }
}

struct HealthPublication {
    started_at: Instant,
    last_published_ms: AtomicU64,
    last_subscriptions_ready: AtomicBool,
    force_publication: AtomicBool,
    subscriptions_changed: AtomicBool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HealthPublicationDecision {
    publish: bool,
    readiness_transition: bool,
}

impl HealthPublication {
    fn new() -> Self {
        Self {
            started_at: Instant::now(),
            last_published_ms: AtomicU64::new(0),
            last_subscriptions_ready: AtomicBool::new(false),
            force_publication: AtomicBool::new(true),
            subscriptions_changed: AtomicBool::new(false),
        }
    }

    fn request(&self) {
        self.force_publication.store(true, Ordering::SeqCst);
    }

    fn mark_subscriptions_changed(&self) {
        self.subscriptions_changed.store(true, Ordering::SeqCst);
    }

    fn needs_evaluation(&self) -> bool {
        self.force_publication.load(Ordering::SeqCst)
            || self.subscriptions_changed.load(Ordering::SeqCst)
            || self.started_at.elapsed().as_millis() as u64
                >= self
                    .last_published_ms
                    .load(Ordering::SeqCst)
                    .saturating_add(HEALTH_PUBLICATION_INTERVAL_MS)
    }
    fn due(&self, subscriptions_ready: bool) -> HealthPublicationDecision {
        self.subscriptions_changed.store(false, Ordering::SeqCst);
        self.due_at(
            subscriptions_ready,
            self.started_at.elapsed().as_millis() as u64,
        )
    }

    fn due_at(
        &self,
        subscriptions_ready: bool,
        elapsed_ms: u64,
    ) -> HealthPublicationDecision {
        let readiness_transition = self
            .last_subscriptions_ready
            .swap(subscriptions_ready, Ordering::SeqCst)
            != subscriptions_ready;
        if readiness_transition {
            self.request();
        }

        if self.force_publication.swap(false, Ordering::SeqCst) {
            self.last_published_ms.store(elapsed_ms, Ordering::SeqCst);
            return HealthPublicationDecision {
                publish: true,
                readiness_transition,
            };
        }

        let previous = self.last_published_ms.load(Ordering::SeqCst);
        if elapsed_ms.saturating_sub(previous) < HEALTH_PUBLICATION_INTERVAL_MS {
            return HealthPublicationDecision {
                publish: false,
                readiness_transition,
            };
        }
        let published = self
            .last_published_ms
            .compare_exchange(previous, elapsed_ms, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        HealthPublicationDecision {
            publish: published,
            readiness_transition,
        }
    }
}

fn structured_log(level: &str, event: &str, fields: serde_json::Value) {
    let mut record = serde_json::Map::new();
    record.insert("level".to_owned(), json!(level));
    record.insert("event".to_owned(), json!(event));
    if let Some(object) = fields.as_object() {
        record.extend(object.iter().map(|(key, value)| (key.clone(), value.clone())));
    }
    eprintln!("{}", serde_json::Value::Object(record));
}

fn safe_error(error: impl std::fmt::Display) -> String {
    let mut sanitized = String::new();
    for token in error.to_string().split_whitespace() {
        if !sanitized.is_empty() {
            sanitized.push(' ');
        }
        if token.contains("://") {
            sanitized.push_str("[redacted-url]");
        } else {
            sanitized.push_str(token);
        }
        if sanitized.len() >= 512 {
            sanitized.truncate(512);
            break;
        }
    }
    sanitized
}

fn health_bind_addr() -> Result<SocketAddr, StartupError> {
    let host = env::var("HL_HEALTH_HOST")
        .or_else(|_| env::var("HIP3_HEALTH_HOST"))
        .unwrap_or_else(|_| "127.0.0.1".to_owned());
    hip3_feed::validate_bind_host("HL_HEALTH_HOST", &host).map_err(StartupError::Config)?;
    let port = env::var("HL_HEALTH_PORT")
        .or_else(|_| env::var("HIP3_HEALTH_PORT"))
        .unwrap_or_else(|_| "6003".to_owned());
    format!("{host}:{port}")
        .parse()
        .map_err(|error| StartupError::ObservabilityConfig(format!("{host}:{port}: {error}")))
}

struct ObservabilityServerState {
    inner: ObservabilityState,
    admission: Arc<ConnectionAdmission>,
}

async fn observability_server(
    listener: TcpListener,
    state: ObservabilityServerState,
    mut shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let Some(guard) = state.admission.try_admit() else {
                    state.inner.metrics.record_health_connection_rejected();
                    drop(stream);
                    continue;
                };
                state
                    .inner
                    .metrics
                    .set_health_connections_active(state.admission.active() as u64);
                let client_state = ObservabilityServerState {
                    inner: state.inner.clone(),
                    admission: Arc::clone(&state.admission),
                };
                let serve_state = client_state.inner.clone();
                let metrics = client_state.inner.metrics.clone();
                let admission = Arc::clone(&client_state.admission);
                tokio::spawn(async move {
                    let _guard = guard;
                    if let Err(error) = serve_observability(stream, serve_state).await {
                        structured_log("warn", "observability_request_failed", json!({"error": safe_error(&error)}));
                    }
                    metrics.set_health_connections_active(admission.active() as u64);
                });
            }
            _ = &mut shutdown => break,
        }
    }
    Ok(())
}

async fn serve_observability(mut stream: TcpStream, state: ObservabilityState) -> io::Result<()> {
    let mut request = [0_u8; 4096];
    let count = stream.read(&mut request).await?;
    let request = String::from_utf8_lossy(&request[..count]);
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/");
    let (status, content_type, body) = match path {
        "/metrics" => {
            let readiness = state.readiness.read().await.clone();
            let health = state.health.read().await;
            let mut body = state.metrics.render_prometheus();
            body.push_str(&format!(
                "# TYPE hip3_feed_liveness gauge\nhip3_feed_liveness 1\n# TYPE hip3_feed_ready gauge\nhip3_feed_ready {}\n# TYPE hip3_feed_metadata_ready gauge\nhip3_feed_metadata_ready {}\n# TYPE hip3_feed_subscriptions_ready gauge\nhip3_feed_subscriptions_ready {}\n",
                u8::from(readiness.ready()),
                u8::from(readiness.metadata_ready),
                u8::from(readiness.subscriptions_ready),
            ));
            if let Some(snapshot) = health.as_ref() {
                body.push_str(&format!(
                    "# TYPE hip3_feed_health_snapshot gauge\nhip3_feed_health_snapshot {}\n",
                    u8::from(snapshot.healthy)
                ));
            }
            ("200 OK", "text/plain; version=0.0.4", body)
        }
        "/healthz" => ("200 OK", "application/json", "{\"status\":\"ok\"}".to_owned()),
        "/readyz" => {
            let readiness = state.readiness.read().await.clone();
            let health = state.health.read().await;
            let reason = readiness.reasons();
            let body = json!({
                "status": if readiness.ready() {"ready"} else {"not_ready"},
                "startup_complete": readiness.startup_complete,
                "metadata_ready": readiness.metadata_ready,
                "subscriptions_ready": readiness.subscriptions_ready,
                "reasons": reason,
                "last_error": readiness.last_error,
                "health_snapshot": health.as_ref().map(|snapshot| snapshot.healthy),
            })
            .to_string();
            (if readiness.ready() { "200 OK" } else { "503 Service Unavailable" }, "application/json", body)
        }
        _ => ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_owned()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        structured_log("error", "process_exit", json!({"error": safe_error(&error)}));
        std::process::exit(1);
    }
}

async fn run() -> Result<(), StartupError> {
    let config = FeedConfig::from_env()?;
    if allow_non_loopback_bind()
        && (!is_loopback_bind_host(&config.listen_host)
            || !is_loopback_bind_host(
                &env::var("HL_HEALTH_HOST")
                    .or_else(|_| env::var("HIP3_HEALTH_HOST"))
                    .unwrap_or_else(|_| "127.0.0.1".to_owned()),
            ))
    {
        structured_log(
            "warn",
            "non_loopback_bind_enabled",
            json!({
                "feed_host": config.listen_host,
                "health_host": env::var("HL_HEALTH_HOST").or_else(|_| env::var("HIP3_HEALTH_HOST")).unwrap_or_else(|_| "127.0.0.1".to_owned()),
            }),
        );
    }
    let observability = ObservabilityState::new();
    let health_addr = health_bind_addr()?;
    let health_listener = TcpListener::bind(health_addr).await?;
    let health_admission = ConnectionAdmission::new(hip3_feed::health_max_connections());
    structured_log(
        "info",
        "startup",
        json!({
            "network": config.network.to_string(),
            "live": config.live,
            "tcp_host": config.listen_host,
            "tcp_port": config.listen_port,
            "health_addr": health_addr.to_string(),
            "tcp_max_read_frame_bytes": tcp_max_read_frame_bytes(),
            "tcp_max_write_frame_bytes": tcp_max_write_frame_bytes(),
            "feed_max_connections": hip3_feed::feed_max_connections(),
            "health_max_connections": hip3_feed::health_max_connections(),
        }),
    );
    let (health_shutdown_tx, health_shutdown_rx) = oneshot::channel();
    let health_state = ObservabilityServerState {
        inner: observability.clone(),
        admission: Arc::clone(&health_admission),
    };
    let health_task = tokio::spawn(async move {
        observability_server(health_listener, health_state, health_shutdown_rx).await
    });

    let result = async {
    // Discovery is intentionally performed before binding the serving socket. A
    // process never advertises an empty or partial market universe.
    let discovery = MetadataDiscovery::new(config.info_url.clone())?;
    let snapshot = discovery.discover().await?;
    structured_log("info", "metadata_ready", json!({"symbols": snapshot.registry.len()}));
    let mut runtime = FeedRuntime::new(snapshot.clone())?;
    {
        let mut readiness = observability.readiness.write().await;
        readiness.metadata_ready = true;
    }
    observability.request_health_publication();
    eprintln!(
        "hip3-feed: complete subscription set has {} channels",
        runtime.core().desired_subscriptions().len()
    );


    let journal_writer = if let Some(root) = config.journal_dir.as_ref() {
        let writer = JournalWriter::open_with_config(
            root,
            JournalConfig {
                queue_capacity: config.journal_queue_capacity,
                flush_interval: config.journal_flush_interval,
                flush_bytes: config.journal_flush_bytes,
                ..JournalConfig::default()
            },
        )
        .await?;
        let writer = Arc::new(writer);
        eprintln!("hip3-feed: local journaling enabled at {}", root.display());
        Some(writer)
    } else {
        eprintln!("hip3-feed: local journaling disabled");
        None
    };

    let clickhouse_writer = if let Some(clickhouse_config) = ClickHouseConfig::from_env()? {
        let writer = Arc::new(ClickHouseWriter::connect(clickhouse_config).await?);
        writer
            .sync_instruments_from_metadata(&snapshot.database_symbols, now_ms())
            .await?;
        eprintln!("hip3-feed: ClickHouse persistence enabled (database hyperliquid)");
        Some(writer)
    } else {
        eprintln!("hip3-feed: ClickHouse persistence disabled");
        None
    };

    if let (Some(root), Some(writer)) = (config.journal_dir.as_ref(), clickhouse_writer.as_ref()) {
        if let Some(journal) = journal_writer.as_ref() {
            // Include frames accepted by the journal writer before replay
            // begins, while retaining the journal's bounded queue semantics.
            journal.sync().await?;
        }
        for stream in StreamId::ALL {
            let outcome = writer.replay_journal(root, stream).await?;
            eprintln!(
                "hip3-feed: replayed ClickHouse stream {:?} (accepted={} rejected={} checkpoint_advanced={})",
                stream, outcome.accepted, outcome.rejected, outcome.checkpoint_advanced
            );
        }
    }

    let mut sinks: Vec<Arc<dyn JournalSink>> = Vec::new();
    if let Some(writer) = journal_writer.as_ref() {
        sinks.push(writer.clone());
    }
    if let Some(writer) = clickhouse_writer.as_ref() {
        sinks.push(Arc::new(ClickHouseSink(writer.clone())));
    }
    if !sinks.is_empty() {
        runtime.set_journal_sink(Some(Arc::new(CompositeSink(sinks))));
    }

    let fanout = FeedEventFanout::with_config(
        config.fanout_queue_capacity,
        tcp_max_write_frame_bytes(),
    );
    let initial_symbols = hip3_types::FeedEvent::SymbolsSnapshot {
        snapshot: runtime.registry_snapshot(),
        received_at_ms: now_ms(),
    };
    fanout.set_snapshot_hook(move |_| vec![initial_symbols.clone()]);

    let listener = TcpListener::bind((config.listen_host.as_str(), config.listen_port)).await?;
    eprintln!(
        "hip3-feed: TCP server listening on {}",
        listener.local_addr()?
    );
    {
        let mut readiness = observability.readiness.write().await;
        readiness.startup_complete = true;
    }
    structured_log("info", "tcp_listening", json!({"address": listener.local_addr()?.to_string()}));
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server_fanout = fanout.clone();
    let feed_admission = ConnectionAdmission::new(hip3_feed::feed_max_connections());
    observability.request_health_publication();
    let server_metrics = observability.metrics.clone();
    let server_task = tokio::spawn(async move {
        tcp_server(
            listener,
            server_fanout,
            shutdown_rx,
            feed_admission,
            server_metrics,
            tcp_max_write_frame_bytes(),
        )
        .await
    });
    let result = if config.live {
        run_live(
            &config,
            &discovery,
            &mut runtime,
            fanout.clone(),
            clickhouse_writer.as_deref(),
            observability.clone(),
        )
        .await
    } else {
        eprintln!("hip3-feed: live transport disabled (set HL_FEED_LIVE=true to connect)");
        tokio::signal::ctrl_c().await.map_err(StartupError::Io)?;
        Ok(())
    };


    let _ = shutdown_tx.send(());
    match server_task.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("hip3-feed: TCP server stopped: {error}"),
        Err(error) => eprintln!("hip3-feed: TCP server task failed: {error}"),
    }

    runtime.set_journal_sink(None);
    if let Some(writer) = journal_writer {
        if let Ok(writer) = Arc::try_unwrap(writer) {
            writer.flush().await.map_err(StartupError::Journal)?;
            writer.shutdown().await.map_err(StartupError::Journal)?;
        } else {
            eprintln!("hip3-feed: local journal writer still referenced; queue flush delegated to its task");
        }
    }
    if let Some(writer) = clickhouse_writer {
        if let Ok(writer) = Arc::try_unwrap(writer) {
            let stats = writer.shutdown().await?;
            eprintln!(
                "hip3-feed: ClickHouse persistence stopped (written={} failed={} dropped={})",
                stats.written, stats.failed, stats.dropped
            );
        } else {
            eprintln!(
                "hip3-feed: ClickHouse writer still referenced; queue flush delegated to its task"
            );
        }
    }

    result?;
    Ok::<(), StartupError>(())
    }.await;

    let _ = health_shutdown_tx.send(());
    match health_task.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => structured_log("warn", "observability_server_stopped", json!({"error": safe_error(&error)})),
        Err(error) => structured_log("warn", "observability_task_failed", json!({"error": safe_error(&error)})),
    }
    result
}

#[derive(Clone, Copy, Debug)]
enum SlotId { Global, Market }

enum SlotCommand {
    Desired(BTreeSet<SubscriptionKey>),
    Stop,
}

enum SlotEvent {
    Frame(hip3_feed_ws::DecodedFrame),
    Refresh(hip3_feed_ws::RefreshReport),
    Reconnected,
}
const MAX_REJECTED_SUBSCRIPTION_RETRIES: u32 = 3;
const MIN_RETRY_DELAY: Duration = Duration::from_millis(100);
const MISSING_ACK_RETRY_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
struct RejectedSubscription {
    reason: String,
    attempts: u32,
    next_retry: tokio::time::Instant,
}

fn retry_delay(initial: Duration, maximum: Duration, attempt: u32) -> Duration {
    let initial = initial.max(MIN_RETRY_DELAY);
    let maximum = maximum.max(initial);
    (0..attempt.saturating_sub(1)).fold(initial, |delay, _| bounded_backoff(delay, maximum))
}

async fn send_slot_requests(
    runner: &mut LiveWebSocketRunner,
    keys: impl IntoIterator<Item = SubscriptionKey>,
    subscribe: bool,
) -> Result<hip3_feed_ws::RefreshReport, hip3_feed_ws::LiveWebSocketError> {
    let keys = keys.into_iter().collect::<Vec<_>>();
    let requests = keys.iter().map(|key| {
        if subscribe { encode_subscription_request(key) }
        else { hip3_feed_ws::encode_unsubscribe_request(key) }
    }).collect::<Result<Vec<_>, _>>().map_err(|error| hip3_feed_ws::LiveWebSocketError::Send(error.to_string()))?;
    runner.run(requests).await?;
    Ok(if subscribe {
        hip3_feed_ws::RefreshReport { subscribed: keys, unsubscribed: Vec::new() }
    } else {
        hip3_feed_ws::RefreshReport { subscribed: Vec::new(), unsubscribed: keys }
    })
}

type BufferedInbound = (LiveWebSocketEvent, Option<String>);

const MAX_INITIAL_DIAGNOSTIC_CHARS: usize = 512;

fn bounded_initial_diagnostic(value: &str) -> String {
    let mut chars = value.chars();
    let mut bounded = chars.by_ref().take(MAX_INITIAL_DIAGNOSTIC_CHARS).collect::<String>();
    if chars.next().is_some() {
        bounded.push_str("...");
    }
    bounded
}

fn initial_close_detail(info: &hip3_feed_ws::CloseInfo) -> String {
    format!(
        "code={:?} reason={:?}",
        info.code,
        info.reason.as_deref().map(bounded_initial_diagnostic)
    )
}

fn format_initial_subscription_progress(
    slot: SlotId,
    sent: usize,
    total: usize,
    inbound_serviced: usize,
) -> String {
    format!("{slot:?} initial subscription progress sent={sent}/{total} inbound_serviced={inbound_serviced}")
}


fn initial_subscription_failure_phase(
    error: &hip3_feed_ws::LiveWebSocketError,
) -> &'static str {
    match error {
        hip3_feed_ws::LiveWebSocketError::Send(_) => "send",
        hip3_feed_ws::LiveWebSocketError::Closed => "close",
        _ => "receive",
    }
}

struct InitialSubscriptionFailureContext<'a> {
    slot: SlotId,
    request_index: usize,
    request_total: usize,
    key: &'a SubscriptionKey,
    phase: &'a str,
    error: &'a hip3_feed_ws::LiveWebSocketError,
    raw: Option<&'a str>,
    close: Option<&'a hip3_feed_ws::CloseInfo>,
}

fn log_initial_subscription_failure(context: InitialSubscriptionFailureContext<'_>) {
    let raw = context.raw.map(sanitize_ws_frame);
    let close = context.close.map(initial_close_detail);
    eprintln!(
        "hip3-feed: {:?} initial subscription failure phase={} index={}/{} key={:?} error={}; raw={:?} close={:?}",
        context.slot,
        context.phase,
        context.request_index,
        context.request_total,
        context.key,
        context.error,
        raw,
        close
    );
}

async fn receive_initial_subscription_event(
    slot: SlotId,
    request_index: usize,
    request_total: usize,
    key: &SubscriptionKey,
    runner: &mut LiveWebSocketRunner,
    last_close: &mut Option<hip3_feed_ws::CloseInfo>,
) -> Result<(LiveWebSocketEvent, Option<String>), hip3_feed_ws::LiveWebSocketError> {
    let event = match runner.next().await {
        Ok(Some(event)) => event,
        Ok(None) => {
            let raw = runner.take_last_text();
            let error = hip3_feed_ws::LiveWebSocketError::Receive(
                "websocket ended while sending initial subscriptions".to_owned(),
            );
            log_initial_subscription_failure(InitialSubscriptionFailureContext {
                slot,
                request_index,
                request_total,
                key,
                phase: "close",
                error: &error,
                raw: raw.as_deref(),
                close: last_close.as_ref(),
            });
            return Err(error);
        }
        Err(error) => {
            let raw = runner.take_last_text();
            let phase = initial_subscription_failure_phase(&error);
            log_initial_subscription_failure(InitialSubscriptionFailureContext {
                slot,
                request_index,
                request_total,
                key,
                phase,
                error: &error,
                raw: raw.as_deref(),
                close: last_close.as_ref(),
            });
            return Err(error);
        }
    };
    let raw = runner.take_last_text();
    if let LiveWebSocketEvent::Close(info) = &event {
        *last_close = Some(info.clone());
        let error = hip3_feed_ws::LiveWebSocketError::Receive(format!(
            "websocket closed while sending initial subscriptions: {}",
            initial_close_detail(info)
        ));
        log_initial_subscription_failure(InitialSubscriptionFailureContext {
            slot,
            request_index,
            request_total,
            key,
            phase: "close",
            error: &error,
            raw: raw.as_deref(),
            close: Some(info),
        });
    }
    Ok((event, raw))
}

/// Pace the initial subscription set while giving the peer a chance to send
/// frames between every request. The reservation is made before waiting, so
/// this preserves the configured limiter schedule even when inbound traffic
/// arrives during the wait.
async fn send_slot_requests_interleaved(
    slot: SlotId,
    runner: &mut LiveWebSocketRunner,
    keys: impl IntoIterator<Item = SubscriptionKey>,
    subscribe: bool,
) -> Result<(hip3_feed_ws::RefreshReport, Vec<BufferedInbound>), hip3_feed_ws::LiveWebSocketError> {
    let keys = keys.into_iter().collect::<Vec<_>>();
    let requests = keys
        .iter()
        .map(|key| {
            if subscribe {
                encode_subscription_request(key)
            } else {
                hip3_feed_ws::encode_unsubscribe_request(key)
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| hip3_feed_ws::LiveWebSocketError::Send(error.to_string()))?;
    let mut inbound = Vec::new();
    let mut last_close = None;
    let mut sent_since_poll = 0;
    let request_count = requests.len();
    for (index, request) in requests.into_iter().enumerate() {
        let request_index = index + 1;
        let key = &keys[index];
        let deadline = tokio::time::Instant::now() + runner.reserve_subscription_request();
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                event = receive_initial_subscription_event(
                    slot,
                    request_index,
                    request_count,
                    key,
                    runner,
                    &mut last_close,
                ) => match event {
                    Ok(event) => inbound.push(event),
                    Err(error) => return Err(error),
                }
            }
        }
        if let Err(error) = runner.websocket_mut().send_text(request).await {
            let raw = runner.take_last_text();
            let phase = initial_subscription_failure_phase(&error);
            log_initial_subscription_failure(InitialSubscriptionFailureContext {
                slot,
                request_index,
                request_total: request_count,
                key,
                phase,
                error: &error,
                raw: raw.as_deref(),
                close: last_close.as_ref(),
            });
            return Err(error);
        }
        sent_since_poll += 1;
        if sent_since_poll < INITIAL_INTERLEAVE_BATCH_SIZE {
            continue;
        }
        sent_since_poll = 0;

        // Poll once after each bounded batch even when the limiter permits an
        // immediate request. This prevents writes from starving the reader.
        tokio::select! {
            biased;
            event = receive_initial_subscription_event(
                slot,
                request_index,
                request_count,
                key,
                runner,
                &mut last_close,
            ) => match event {
                Ok(event) => inbound.push(event),
                Err(error) => return Err(error),
            },
            _ = tokio::task::yield_now() => {}
        }
        let sent = index + 1;
        if sent % 32 == 0 || sent == request_count {
            eprintln!(
                "hip3-feed: {}",
                format_initial_subscription_progress(slot, sent, request_count, inbound.len())
            );
        }
    }
    let report = if subscribe {
        hip3_feed_ws::RefreshReport { subscribed: keys, unsubscribed: Vec::new() }
    } else {
        hip3_feed_ws::RefreshReport { subscribed: Vec::new(), unsubscribed: keys }
    };
    Ok((report, inbound))
}

fn ack_market(raw_coin: &str, active_context: bool) -> Option<MarketKey> {
    if raw_coin.trim() != raw_coin
        || raw_coin.is_empty()
        || raw_coin.chars().any(char::is_whitespace)
    {
        return None;
    }
    match raw_coin.split_once(':') {
        Some((dex, coin)) if !dex.is_empty() && !coin.is_empty() && !coin.contains(':') => {
            Some(MarketKey::hip3_perp(dex.to_owned(), coin.to_owned()))
        }
        Some(_) => None,
        None if !active_context && raw_coin.starts_with('@') => {
            Some(MarketKey::spot(raw_coin.to_owned()))
        }
        None if !raw_coin.starts_with('@') => Some(MarketKey::primary_perp(raw_coin.to_owned())),
        None => None,
    }
}

fn ack_key(raw: &str) -> Option<SubscriptionKey> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let data = value.get("data")?;
    let subscription = data.get("subscription")?.as_object()?;
    match subscription.get("type")?.as_str()? {
        "allMids" => {
            let dex = match subscription.get("dex") {
                None => None,
                Some(serde_json::Value::String(value))
                    if !value.trim().is_empty() && !value.contains(':') =>
                {
                    Some(value.clone())
                }
                _ => return None,
            };
            if subscription.len() != if dex.is_some() { 2 } else { 1 } {
                return None;
            }
            Some(SubscriptionKey::global(FeedChannel::AllMids { dex }))
        }
        "allDexsAssetCtxs" if subscription.len() == 1 => {
            Some(SubscriptionKey::global(FeedChannel::AllDexsAssetCtxs))
        }
        "activeAssetCtx" | "l2Book" | "trades" => {
            let channel_name = subscription.get("type")?.as_str()?;
            let market = ack_market(
                subscription.get("coin")?.as_str()?,
                channel_name == "activeAssetCtx",
            )?;
            let channel = match channel_name {
                "activeAssetCtx" => FeedChannel::ActiveAssetCtx,
                "l2Book" => FeedChannel::L2Book,
                "trades" => FeedChannel::Trades,
                _ => return None,
            };
            Some(SubscriptionKey::market(market, channel))
        }
        _ => None,
    }
}

fn log_inbound_websocket_error(
    slot: SlotId,
    error: &hip3_feed_ws::LiveWebSocketError,
    runner: &mut LiveWebSocketRunner,
) {
    let Some(raw) = runner.take_last_text() else {
        eprintln!("hip3-feed: {slot:?} websocket transport error: {error}; raw inbound frame unavailable");
        return;
    };
    let value = serde_json::from_str::<serde_json::Value>(&raw).ok();
    let channel = value
        .as_ref()
        .and_then(|value| value.get("channel"))
        .and_then(serde_json::Value::as_str);
    let key = (channel == Some("subscriptionResponse")).then(|| ack_key(&raw)).flatten();
    eprintln!(
        "hip3-feed: {slot:?} websocket transport/decode error: {error}; channel={channel:?} key={key:?} frame={}",
        sanitize_ws_frame(&raw),
    );
}

struct SubscriptionFrameContext<'a> {
    desired: &'a BTreeSet<SubscriptionKey>,
    sent: &'a BTreeSet<SubscriptionKey>,
    acknowledged: &'a mut BTreeSet<SubscriptionKey>,
    rejected: &'a mut BTreeMap<SubscriptionKey, RejectedSubscription>,
    rejection_seen: &'a mut bool,
    reconnect_initial: Duration,
    reconnect_max: Duration,
}

fn process_subscription_frame(
    slot: SlotId,
    frame: &hip3_feed_ws::DecodedFrame,
    raw: Option<String>,
    context: &mut SubscriptionFrameContext<'_>,
) -> bool {
    if frame.channel != "subscriptionResponse" {
        return false;
    }
    let Some(raw) = raw else {
        return false;
    };
    let value = serde_json::from_str::<serde_json::Value>(&raw).ok();
    let key = ack_key(&raw);
    let data = value.as_ref().and_then(|value| value.get("data"));
    let method = data
        .and_then(|data| data.get("method"))
        .and_then(serde_json::Value::as_str);
    let success = data
        .and_then(|data| {
            data.get("success")
                .and_then(serde_json::Value::as_bool)
                .or_else(|| data.get("ok").and_then(serde_json::Value::as_bool))
        })
        .unwrap_or_else(|| {
            data.and_then(|data| data.get("status"))
                .and_then(serde_json::Value::as_str)
                .map(|status| {
                    !matches!(
                        status.to_ascii_lowercase().as_str(),
                        "error" | "rejected" | "failed"
                    )
                })
                .unwrap_or(true)
        });
    if !success {
        let reason = data
            .and_then(|data| {
                data.get("error")
                    .or_else(|| data.get("reason"))
                    .or_else(|| data.get("status"))
            })
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())
            })
            .unwrap_or_else(|| "subscription rejected".to_owned());
        eprintln!(
            "hip3-feed: {slot:?} subscriptionResponse rejected method={} key={:?} reason={} frame={}",
            method.unwrap_or("<missing>"),
            key,
            bounded_initial_diagnostic(&reason),
            sanitize_ws_frame(&raw),
        );
        if method == Some("subscribe") {
            if let Some(key) = key.filter(|key| context.desired.contains(key)) {
                let attempts = context.rejected.get(&key).map(|state| state.attempts).unwrap_or(1);
                context.rejected.insert(
                    key,
                    RejectedSubscription {
                        reason,
                        attempts,
                        next_retry: tokio::time::Instant::now()
                            + retry_delay(context.reconnect_initial, context.reconnect_max, attempts),
                    },
                );
                *context.rejection_seen = true;
                return attempts >= MAX_REJECTED_SUBSCRIPTION_RETRIES;
            }
        }
    } else if let Some(key) = key {
        if method == Some("subscribe") {
            context.acknowledged.insert(key.clone());
            context.rejected.remove(&key);
            if context.rejected.is_empty() {
                *context.rejection_seen = false;
            }
        } else if method == Some("unsubscribe") && !context.sent.contains(&key) {
            context.acknowledged.remove(&key);
        }
    }
    false
}

async fn run_slot(
    slot: SlotId,
    config: LiveWebSocketConfig,
    mut desired: BTreeSet<SubscriptionKey>,
    mut commands: mpsc::Receiver<SlotCommand>,
    events: mpsc::Sender<SlotEvent>,
    reconnect_initial: Duration,
    reconnect_max: Duration,
) {
    let reconnect_initial = reconnect_initial.max(MIN_RETRY_DELAY);
    let mut reconnect_delay = reconnect_initial;
    let mut connected_once = false;
    loop {
        let mut runner = loop {
            tokio::select! {
                result = LiveWebSocketRunner::connect(config.clone()) => {
                    match result {
                        Ok(runner) => {
                            if connected_once && events.send(SlotEvent::Reconnected).await.is_err() {
                                return;
                            }
                            connected_once = true;
                            break runner;
                        }
                        Err(error) => {
                            structured_log("warn", "websocket_connect_failed", json!({"slot": format!("{slot:?}"), "error": safe_error(&error), "retry_ms": reconnect_delay.as_millis()}));
                            eprintln!(
                                "hip3-feed: {slot:?} websocket connect failed: {error}; retrying in {reconnect_delay:?}"
                            );
                            let retry_sleep = tokio::time::sleep(reconnect_delay);
                            tokio::pin!(retry_sleep);
                            loop {
                                tokio::select! {
                                    _ = &mut retry_sleep => break,
                                    command = commands.recv() => match command {
                                        Some(SlotCommand::Desired(next)) => desired = next,
                                        Some(SlotCommand::Stop) | None => return,
                                    }
                                }
                            }
                            reconnect_delay = bounded_backoff(reconnect_delay, reconnect_max);
                        }
                    }
                }
                command = commands.recv() => match command {
                    Some(SlotCommand::Desired(next)) => desired = next,
                    Some(SlotCommand::Stop) | None => return,
                }
            }
        };

        let mut sent = desired.clone();
        let mut acknowledged = BTreeSet::new();
        let mut rejected = BTreeMap::<SubscriptionKey, RejectedSubscription>::new();
        let mut rejection_seen = false;
        let mut initial_rejection_exhausted = false;
        match send_slot_requests_interleaved(slot, &mut runner, desired.clone(), true).await {
            Ok((report, inbound)) => {
                eprintln!(
                    "hip3-feed: {slot:?} initial subscription batch sent={} inbound_serviced={}",
                    report.subscribed.len(),
                    inbound.len()
                );
                if !report.is_empty() && events.send(SlotEvent::Refresh(report)).await.is_err() {
                    return;
                }
                for (event, raw) in inbound {
                    if let LiveWebSocketEvent::Frame(frame) = event {
                        let mut context = SubscriptionFrameContext {
                            desired: &desired,
                            sent: &sent,
                            acknowledged: &mut acknowledged,
                            rejected: &mut rejected,
                            rejection_seen: &mut rejection_seen,
                            reconnect_initial,
                            reconnect_max,
                        };
                        initial_rejection_exhausted |=
                            process_subscription_frame(slot, &frame, raw, &mut context);
                        if events.send(SlotEvent::Frame(*frame)).await.is_err() {
                            return;
                        }
                    }
                }
            }
            Err(error) => {
                structured_log("warn", "initial_subscription_failed", json!({"slot": format!("{slot:?}"), "error": safe_error(&error), "retry_ms": reconnect_delay.as_millis()}));
                eprintln!(
                    "hip3-feed: {slot:?} initial subscription failed: {error}; retrying in {reconnect_delay:?}"
                );
                let retry_sleep = tokio::time::sleep(reconnect_delay);
                tokio::pin!(retry_sleep);
                loop {
                    tokio::select! {
                        _ = &mut retry_sleep => break,
                        command = commands.recv() => match command {
                            Some(SlotCommand::Desired(next)) => desired = next,
                            Some(SlotCommand::Stop) | None => return,
                        }
                    }
                }
                reconnect_delay = bounded_backoff(reconnect_delay, reconnect_max);
                continue;
            }
        }
        let mut missing_ack_retry = tokio::time::interval(MISSING_ACK_RETRY_INTERVAL);
        missing_ack_retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        missing_ack_retry.tick().await;
        loop {
            if initial_rejection_exhausted {
                break;
            }
            // A rejected request is retried on this connection after a bounded
            // delay. Keeping the socket alive lets all other channels continue
            // delivering data while the failed channel recovers.
            let retry_deadline = rejected
                .values()
                .map(|state| state.next_retry)
                .min()
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86_400));
            let retry_sleep = tokio::time::sleep_until(retry_deadline);
            tokio::pin!(retry_sleep);
            tokio::select! {
                _ = missing_ack_retry.tick() => {
                    let missing = sent
                        .difference(&acknowledged)
                        .cloned()
                        .collect::<Vec<_>>();
                    if !missing.is_empty() {
                        match send_slot_requests(&mut runner, missing, true).await {
                            Ok(report) => {
                                if !report.is_empty() && events.send(SlotEvent::Refresh(report)).await.is_err() {
                                    return;
                                }
                            }
                            Err(error) => {
                                eprintln!("hip3-feed: {slot:?} missing acknowledgement retry failed: {error}");
                                break;
                            }
                        }
                    }
                }
                _ = &mut retry_sleep => {
                    let now = tokio::time::Instant::now();
                    let retry_keys = rejected
                        .iter()
                        .filter(|(_, state)| state.next_retry <= now)
                        .map(|(key, _)| key.clone())
                        .collect::<Vec<_>>();
                    let mut exhausted = false;
                    for key in retry_keys {
                        let Some(state) = rejected.get(&key) else { continue };
                        if state.attempts >= MAX_REJECTED_SUBSCRIPTION_RETRIES {
                            eprintln!(
                                "hip3-feed: {slot:?} subscription retry budget exhausted key={key:?} reason={}",
                                state.reason
                            );
                            exhausted = true;
                            break;
                        }
                        let attempt = state.attempts.saturating_add(1);
                        eprintln!(
                            "hip3-feed: {slot:?} retrying rejected subscription key={key:?} attempt={attempt}/{MAX_REJECTED_SUBSCRIPTION_RETRIES}"
                        );
                        if let Some(state) = rejected.get_mut(&key) {
                            state.attempts = attempt;
                            state.next_retry = now + retry_delay(reconnect_initial, reconnect_max, attempt);
                        }
                        match send_slot_requests(&mut runner, [key.clone()], true).await {
                            Ok(report) => {
                                if !report.is_empty() && events.send(SlotEvent::Refresh(report)).await.is_err() {
                                    return;
                                }
                            }
                            Err(error) => {
                                eprintln!(
                                    "hip3-feed: {slot:?} rejected subscription retry transport error key={key:?}: {error}"
                                );
                                exhausted = true;
                                break;
                            }
                        }
                    }
                    if exhausted {
                        break;
                    }
                }
                command = commands.recv() => match command {
                    Some(SlotCommand::Desired(next)) => {
                        let removed = sent.difference(&next).cloned().collect::<Vec<_>>();
                        let added = next.difference(&sent).cloned().collect::<Vec<_>>();
                        desired = next.clone();
                        rejected.retain(|key, _| next.contains(key));
                        let mut report = hip3_feed_ws::RefreshReport::default();
                        match send_slot_requests(&mut runner, removed, false).await {
                            Ok(part) => report.unsubscribed.extend(part.unsubscribed),
                            Err(error) => {
                                eprintln!("hip3-feed: {slot:?} unsubscribe update failed: {error}");
                                break;
                            }
                        }
                        match send_slot_requests(&mut runner, added.clone(), true).await {
                            Ok(part) => report.subscribed.extend(part.subscribed),
                            Err(error) => {
                                eprintln!("hip3-feed: {slot:?} subscribe update failed: {error}");
                                break;
                            }
                        }
                        sent.retain(|key| next.contains(key));
                        sent.extend(added);
                        acknowledged.retain(|key| next.contains(key));
                        if !report.is_empty() && events.send(SlotEvent::Refresh(report)).await.is_err() {
                            return;
                        }
                    }
                    Some(SlotCommand::Stop) | None => {
                        let _ = runner.websocket_mut().close().await;
                        return;
                    }
                },
                inbound = runner.next() => match inbound {
                    Ok(Some(LiveWebSocketEvent::Frame(frame))) => {
                        let raw = (frame.channel == "subscriptionResponse")
                            .then(|| runner.take_last_text())
                            .flatten();
                        let mut context = SubscriptionFrameContext {
                            desired: &desired,
                            sent: &sent,
                            acknowledged: &mut acknowledged,
                            rejected: &mut rejected,
                            rejection_seen: &mut rejection_seen,
                            reconnect_initial,
                            reconnect_max,
                        };
                        let exhausted = process_subscription_frame(slot, &frame, raw, &mut context);
                        if !rejection_seen {
                            reconnect_delay = reconnect_initial;
                        }
                        if events.send(SlotEvent::Frame(*frame)).await.is_err() {
                            return;
                        }
                        if exhausted {
                            eprintln!(
                                "hip3-feed: {slot:?} escalating rejected subscription to reconnect after {MAX_REJECTED_SUBSCRIPTION_RETRIES} attempts"
                            );
                            break;
                        }
                    }
                    Ok(Some(LiveWebSocketEvent::Ping(_))) | Ok(Some(LiveWebSocketEvent::Pong(_))) => {}
                    Ok(Some(LiveWebSocketEvent::Close(info))) => {
                        structured_log("info", "websocket_closed", json!({"slot": format!("{slot:?}"), "code": info.code, "reason": info.reason.as_ref().map(safe_error)}));
                        eprintln!(
                            "hip3-feed: {slot:?} websocket closed code={:?} reason={:?}",
                            info.code, info.reason
                        );
                        break;
                    }
                    Ok(None) => {
                        eprintln!("hip3-feed: {slot:?} websocket ended without CloseInfo");
                        structured_log("warn", "websocket_ended", json!({"slot": format!("{slot:?}")}));
                        break;
                    }
                    Err(error) => {
                        log_inbound_websocket_error(slot, &error, &mut runner);
                        break;
                    }
                }
            }
        }

        if !rejection_seen {
            reconnect_delay = reconnect_initial;
        }
        structured_log("warn", "websocket_disconnected", json!({"slot": format!("{slot:?}"), "retry_ms": reconnect_delay.as_millis()}));
        eprintln!("hip3-feed: {slot:?} websocket disconnected; reconnecting independently");
        let retry_sleep = tokio::time::sleep(reconnect_delay);
        tokio::pin!(retry_sleep);
        loop {
            tokio::select! {
                _ = &mut retry_sleep => break,
                command = commands.recv() => match command {
                    Some(SlotCommand::Desired(next)) => desired = next,
                    Some(SlotCommand::Stop) | None => return,
                }
            }
        }
        reconnect_delay = bounded_backoff(reconnect_delay, reconnect_max);
    }
}


async fn run_live(
    config: &FeedConfig,
    discovery: &MetadataDiscovery<hip3_feed::HyperliquidInfoClient>,
    runtime: &mut FeedRuntime,
    fanout: FeedEventFanout,
    clickhouse: Option<&ClickHouseWriter>,
    observability: ObservabilityState,
) -> Result<(), RunError> {
    let mut websocket_config = LiveWebSocketConfig::url(config.feed_ws_url.clone());
    websocket_config.request_min_interval = config.ws_request_min_interval;
    websocket_config.request_burst = config.ws_request_burst;
    let (global_keys, market_keys) =
        hip3_feed::orchestrator::partition_subscriptions(runtime.core().desired_subscriptions());
    let (global_tx, global_rx) = mpsc::channel(8);
    let (market_tx, market_rx) = mpsc::channel(8);
    let (events_tx, mut events_rx) = mpsc::channel(4096);
    let global_task = tokio::spawn(run_slot(
        SlotId::Global,
        websocket_config.clone(),
        global_keys.clone(),
        global_rx,
        events_tx.clone(),
        config.reconnect_backoff.initial,
        config.reconnect_backoff.max,
    ));
    let market_task = tokio::spawn(run_slot(
        SlotId::Market,
        websocket_config,
        market_keys.clone(),
        market_rx,
        events_tx,
        config.reconnect_backoff.initial,
        config.reconnect_backoff.max,
    ));
    let _ = global_tx.send(SlotCommand::Desired(global_keys)).await;
    let _ = market_tx.send(SlotCommand::Desired(market_keys)).await;
    let mut subscription_state = SubscriptionState::from_registry(runtime.registry());
    observability.metrics.set_subscription_pending(
        subscription_state.missing_acknowledgements().len() as u64
    );
    let mut timestamps = EventTimestamps::default();
    let health_monitor = FeedHealthMonitor::default();
    publish_health(&observability, runtime, &fanout, &subscription_state, &timestamps, &health_monitor).await;
    let result = async {
        let mut refresh = tokio::time::interval(config.metadata_refresh);
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        refresh.tick().await;
        loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => {
                    signal?;
                    structured_log("info", "shutdown_signal", json!({}));
                    break;
                }
                event = events_rx.recv() => {
                    let Some(event) = event else { break };
                    match event {
                        SlotEvent::Frame(frame) => {
                            process_frame(
                                frame,
                                runtime,
                                &fanout,
                                &mut subscription_state,
                                &mut timestamps,
                                &observability,
                                &health_monitor,
                            ).await?
                        }
                        SlotEvent::Refresh(report) => {
                            runtime.record_subscription_refresh(report);
                            publish_health(&observability, runtime, &fanout, &subscription_state, &timestamps, &health_monitor).await;
                        }
                        SlotEvent::Reconnected => {
                            runtime.record_reconnect();
                            subscription_state.on_disconnect();
                            observability.metrics.record_reconnect();
                            observability.readiness.write().await.subscriptions_ready = false;
                            observability.request_health_publication();
                            publish_health(&observability, runtime, &fanout, &subscription_state, &timestamps, &health_monitor).await;
                        }
                    }
                }
                _ = refresh.tick() => {
                    let before = runtime.core().desired_subscriptions().clone();
                    let outcome = discovery.discover().await;
                    match outcome {
                        Ok(snapshot) => {
                            let received_at = now_ms();
                            if let Some(writer) = clickhouse {
                                writer.sync_instruments_from_metadata(&snapshot.database_symbols, received_at).await?;
                            }
                            runtime.apply_metadata_snapshot(snapshot, received_at)?;
                            subscription_state.reconcile(runtime.registry());
                            {
                                let mut readiness = observability.readiness.write().await;
                                readiness.metadata_ready = true;
                                readiness.last_error = None;
                            }
                            observability.metrics.set_subscription_pending(
                                subscription_state.missing_acknowledgements().len() as u64
                            );
                            observability.request_health_publication();
                            let after = runtime.core().desired_subscriptions();
                            let (global_before, market_before) = hip3_feed::orchestrator::partition_subscriptions(&before);
                            let (global_after, market_after) = hip3_feed::orchestrator::partition_subscriptions(after);
                            if global_before != global_after {
                                let _ = global_tx.send(SlotCommand::Desired(global_after)).await;
                            }
                            if market_before != market_after {
                                let _ = market_tx.send(SlotCommand::Desired(market_after)).await;
                            }
                            publish_health(&observability, runtime, &fanout, &subscription_state, &timestamps, &health_monitor).await;
                        }
                        Err(error) => {
                            {
                                let mut readiness = observability.readiness.write().await;
                                readiness.metadata_ready = false;
                                readiness.last_error = Some("metadata refresh failed".to_owned());
                            }
                            structured_log("warn", "metadata_refresh_failed", json!({"error": safe_error(&error)}));
                            observability.request_health_publication();
                            publish_health(&observability, runtime, &fanout, &subscription_state, &timestamps, &health_monitor).await;
                        }
                    }
                }
            }
        }
        Ok::<(), RunError>(())
    }.await;

    let _ = global_tx.send(SlotCommand::Stop).await;
    let _ = market_tx.send(SlotCommand::Stop).await;

    let _ = global_task.await;
    let _ = market_task.await;
    result
}
fn record_event_timestamp(event: &FeedEvent, timestamps: &mut EventTimestamps) {
    let received_at_ms = event.received_at_ms();
    match event {
        FeedEvent::Mids(value) => {
            timestamps.record_channel(
                SubscriptionKey::global(FeedChannel::AllMids { dex: None }),
                received_at_ms,
            );
            // HIP-3 metadata also creates dex-specific allMids subscriptions.
            timestamps.record_channel(
                SubscriptionKey::global(FeedChannel::AllMids {
                    dex: Some(value.market.dex.clone()),
                }),
                received_at_ms,
            );
        }
        FeedEvent::AssetCtx(value) => {
            timestamps.record_channel(
                SubscriptionKey::market(value.market.clone(), FeedChannel::ActiveAssetCtx),
                received_at_ms,
            );
            // allDexsAssetCtxs carries the same normalized event shape, so
            // retain a timestamp for its global desired subscription too.
            timestamps.record_channel(
                SubscriptionKey::global(FeedChannel::AllDexsAssetCtxs),
                received_at_ms,
            );
        }
        FeedEvent::L2BookSnapshot(value) => timestamps.record_channel(
            SubscriptionKey::market(value.market.clone(), FeedChannel::L2Book),
            received_at_ms,
        ),
        FeedEvent::L2BookDiff(value) => timestamps.record_channel(
            SubscriptionKey::market(value.market.clone(), FeedChannel::L2Book),
            received_at_ms,
        ),
        FeedEvent::Trades(value) => timestamps.record_channel(
            SubscriptionKey::market(value.market.clone(), FeedChannel::Trades),
            received_at_ms,
        ),
        FeedEvent::SubscriptionStatus(value) => {
            timestamps.record_channel(value.key.clone(), received_at_ms);
        }
        FeedEvent::SymbolsSnapshot { .. }
        | FeedEvent::SymbolsDiff { .. }
        | FeedEvent::WsStatus(_)
        | FeedEvent::Heartbeat(_) => {}
    }
    if let Some(market) = event.market() {
        let exchange_ts_ms = match event {
            FeedEvent::Mids(value) => value.exchange_ts_ms,
            FeedEvent::AssetCtx(value) => value.exchange_ts_ms,
            FeedEvent::L2BookSnapshot(value) => value.exchange_ts_ms,
            FeedEvent::L2BookDiff(value) => value.exchange_ts_ms,
            FeedEvent::Trades(value) => value.exchange_ts_ms,
            FeedEvent::Heartbeat(value) => value.exchange_ts_ms,
            FeedEvent::SubscriptionStatus(_)
            | FeedEvent::SymbolsSnapshot { .. }
            | FeedEvent::SymbolsDiff { .. }
            | FeedEvent::WsStatus(_) => None,
        };
        timestamps.record_market(
            market.clone(),
            MarketTimestamps {
                latest_received_at_ms: event.received_at_ms(),
                latest_exchange_ts_ms: exchange_ts_ms,
            },
        );
    }
}

async fn publish_health(
    observability: &ObservabilityState,
    runtime: &FeedRuntime,
    fanout: &FeedEventFanout,
    subscriptions: &SubscriptionState,
    timestamps: &EventTimestamps,
    monitor: &FeedHealthMonitor,
) {
    if !observability.health_publication.needs_evaluation() {
        return;
    }
    let subscriptions_ready = !subscriptions.desired().is_empty()
        && subscriptions.missing_acknowledgements().is_empty();
    let decision = observability.health_publication.due(subscriptions_ready);
    if decision.readiness_transition {
        let mut readiness = observability.readiness.write().await;
        readiness.subscriptions_ready = subscriptions_ready;
    }
    if !decision.publish {
        return;
    }

    let runtime_health = runtime.health();
    let mut observation = HealthObservation::new(
        now_ms(),
        runtime_health.core,
        subscriptions.clone(),
    );
    observation.timestamps = timestamps.clone();
    observation.reconnect_count = runtime_health.subscriptions.reconnect_count;
    let metrics = observability.metrics.snapshot();
    observation.subscription_rejection_count = metrics.subscription_rejects;
    observation.journal = runtime_health
        .journal
        .map(|stats| hip3_feed::JournalHealth {
            queue_len: stats.len,
            queue_capacity: stats.capacity,
            dropped: stats.dropped,
        })
        .unwrap_or_default();
    let fanout_stats = fanout.stats();
    observation.fanout = hip3_feed::FanoutHealth {
        // Fanout currently exposes drop counters, while lag is supplied by
        // the metrics boundary when a caller has a meaningful duration.
        lag_ms: metrics.fanout_lag_ms,
        dropped: fanout_stats.dropped,
    };
    let snapshot = monitor.evaluate(&observation);
    *observability.health.write().await = Some(snapshot);
}

async fn process_frame(
    frame: hip3_feed_ws::DecodedFrame,
    runtime: &mut FeedRuntime,
    fanout: &FeedEventFanout,
    subscriptions: &mut SubscriptionState,
    timestamps: &mut EventTimestamps,
    observability: &ObservabilityState,
    monitor: &FeedHealthMonitor,
) -> Result<(), RunError> {
    observability.metrics.record_decoded_event();
    let received_at = now_ms();
    let items = normalize_frame(frame, runtime.registry(), received_at).inspect_err(|error| {
        observability.metrics.record_malformed_payload();
        let _ = error;
    })?;
    for item in items {
        let Normalized::Event(event) = item else {
            observability.metrics.record_filtered_event();
            continue;
        };
        observability.metrics.record_normalized_event();
        record_event_timestamp(&event, timestamps);
        observability
            .metrics
            .record_event_age_ms(received_at.saturating_sub(event.received_at_ms()));
        if let FeedEvent::SubscriptionStatus(status) = &event {
            match status.status {
                SubscriptionAckStatus::Subscribed | SubscriptionAckStatus::Unsubscribed => {
                    observability.metrics.record_subscription_ack();
                }
                SubscriptionAckStatus::Rejected => observability.metrics.record_subscription_reject(),
            }
            match status.status {
                SubscriptionAckStatus::Subscribed => subscriptions.acknowledge(status.key.clone()),
                SubscriptionAckStatus::Unsubscribed => subscriptions.mark_unsubscribed([status.key.clone()]),
                SubscriptionAckStatus::Rejected => subscriptions.reject(status.key.clone()),
            }
            observability.metrics.set_subscription_pending(
                subscriptions.missing_acknowledgements().len() as u64
            );
            observability.health_publication.mark_subscriptions_changed();
        }
        let encoded = fanout.encode_event(&event)?;
        let ingest = runtime.ingest(event)?;
        observability.metrics.record_journal_writes(ingest.persistence.accepted_count());
        observability.metrics.record_journal_queue_drops(ingest.persistence.dropped_count());
        fanout.note_publication();
        let report = fanout.try_publish_encoded(encoded, None);
        let dropped = report.dropped() as u64;
        if dropped > 0 {
            observability.metrics.record_fanout_drops(dropped);
        }
    }
    publish_health(observability, runtime, fanout, subscriptions, timestamps, monitor).await;
    Ok(())
}


async fn tcp_server(
    listener: TcpListener,
    fanout: FeedEventFanout,
    mut shutdown: oneshot::Receiver<()>,
    admission: Arc<ConnectionAdmission>,
    metrics: FeedMetrics,
    max_write_frame_bytes: usize,
) -> io::Result<()> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let Some(guard) = admission.try_admit() else {
                    metrics.record_feed_connection_rejected();
                    drop(stream);
                    continue;
                };
                metrics.set_feed_connections_active(admission.active() as u64);
                eprintln!("hip3-feed: TCP client connected {peer}");
                let client_fanout = fanout.clone();
                let client_metrics = metrics.clone();
                let client_admission = Arc::clone(&admission);
                clients.spawn(async move {
                    let _guard = guard;
                    serve_client(stream, client_fanout, max_write_frame_bytes).await;
                    client_metrics.set_feed_connections_active(client_admission.active() as u64);
                });
            }
            _ = &mut shutdown => break,
        }
    }
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    Ok(())
}

async fn serve_client(stream: TcpStream, fanout: FeedEventFanout, max_write_frame_bytes: usize) {
    let (client_id, receiver) = fanout.register();
    if let Err(error) = fanout.request_snapshot(client_id) {
        eprintln!("hip3-feed: TCP client {client_id} snapshot unavailable: {error}");
    }
    let result = hip3_feed::writer_loop_with_max(receiver, stream, max_write_frame_bytes).await;
    fanout.remove_client(client_id);
    match result {
        Ok(stats) => eprintln!(
            "hip3-feed: TCP client {client_id} ended after {} events",
            stats.written
        ),
        Err(ClientError::Write { source, .. }) => {
            eprintln!("hip3-feed: TCP client {client_id} write failed: {source}")
        }
    }
}

fn bounded_backoff(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum.max(current))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod initial_subscription_diagnostics_tests {
    use super::{format_initial_subscription_progress, SlotId};

    #[test]
    fn progress_format_is_deterministic() {
        assert_eq!(
            format_initial_subscription_progress(SlotId::Market, 32, 97, 4),
            "Market initial subscription progress sent=32/97 inbound_serviced=4"
        );
    }
}

#[cfg(test)]
mod health_publication_tests {
    use super::HealthPublication;

    #[test]
    fn publication_is_throttled_but_readiness_transitions_are_immediate() {
        let gate = HealthPublication::new();
        assert!(gate.due_at(false, 0).publish);
        assert!(!gate.due_at(false, 99).publish);
        assert!(gate.due_at(false, 100).publish);

        let transition = gate.due_at(true, 101);
        assert!(transition.publish);
        assert!(transition.readiness_transition);
        assert!(!gate.due_at(true, 150).publish);

        gate.request();
        assert!(gate.due_at(true, 151).publish);
    }
}

#[cfg(test)]
mod observability_endpoint_tests {
    use super::{serve_observability, ObservabilityState};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn readiness_and_metrics_endpoints_are_http_safe() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = ObservabilityState::new();
        {
            let mut readiness = state.readiness.write().await;
            readiness.startup_complete = true;
            readiness.metadata_ready = true;
            readiness.subscriptions_ready = true;
        }
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_observability(stream, state).await.unwrap();
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        task.await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("\"status\":\"ready\""));
    }
}
