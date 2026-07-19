use hip3_clickhouse::{ClickHouseConfig, ClickHouseConfigError, ClickHouseError, ClickHouseWriter};
use hip3_journal::{EnqueueError, JournalConfig, JournalError, JournalWriter, StreamId};
use hip3_feed::{
    normalize_frame, ClientError, FanoutError, FeedConfig, FeedEventFanout, FeedRuntime,
    FeedRuntimeError, JournalEnqueueResult, JournalSink, MetadataDiscovery, MetadataError,
    NormalizeError, Normalized, SinkEnqueueOutcome,
};
use hip3_feed_ws::{
    encode_subscription_request, LiveWebSocketConfig, LiveWebSocketEvent, LiveWebSocketRunner,
};
use hip3_types::{FeedChannel, FeedEvent, JournalRecord, MarketKey, SubscriptionKey};
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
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

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("hip3-feed: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), StartupError> {
    let config = FeedConfig::from_env()?;
    eprintln!(
        "hip3-feed: starting network={} live={} listen={}:{}",
        config.network, config.live, config.listen_host, config.listen_port
    );

    // Discovery is intentionally performed before binding the serving socket. A
    // process never advertises an empty or partial market universe.
    let discovery = MetadataDiscovery::new(config.info_url.clone())?;
    let snapshot = discovery.discover().await?;
    eprintln!(
        "hip3-feed: discovered {} active/known symbols",
        snapshot.registry.len()
    );
    let mut runtime = FeedRuntime::new(snapshot.clone())?;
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

    let fanout = FeedEventFanout::new(config.trade_ring_capacity);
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
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server_fanout = fanout.clone();
    let server_task =
        tokio::spawn(async move { tcp_server(listener, server_fanout, shutdown_rx).await });

    let result = if config.live {
        run_live(&config, &discovery, &mut runtime, fanout.clone(), clickhouse_writer.as_deref()).await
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
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum SlotId { Global, Market }

enum SlotCommand {
    Desired(BTreeSet<SubscriptionKey>),
    Stop,
}

async fn send_slot_requests(
    runner: &mut LiveWebSocketRunner,
    keys: impl IntoIterator<Item = SubscriptionKey>,
    subscribe: bool,
) -> Result<(), hip3_feed_ws::LiveWebSocketError> {
    let requests = keys.into_iter().map(|key| {
        if subscribe { encode_subscription_request(&key) }
        else { hip3_feed_ws::encode_unsubscribe_request(&key) }
    }).collect::<Result<Vec<_>, _>>().map_err(|error| hip3_feed_ws::LiveWebSocketError::Send(error.to_string()))?;
    runner.run(requests).await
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

async fn run_slot(
    slot: SlotId,
    config: LiveWebSocketConfig,
    mut desired: BTreeSet<SubscriptionKey>,
    mut commands: mpsc::Receiver<SlotCommand>,
    events: mpsc::Sender<hip3_feed_ws::DecodedFrame>,
    reconnect_initial: Duration,
    reconnect_max: Duration,
) {
    let mut reconnect_delay = reconnect_initial;
    loop {
        let mut runner = loop {
            tokio::select! {
                result = LiveWebSocketRunner::connect(config.clone()) => {
                    match result {
                        Ok(runner) => break runner,
                        Err(error) => {
                            eprintln!("hip3-feed: {slot:?} websocket connect failed: {error}; retrying in {reconnect_delay:?}");
                            tokio::select! {
                                _ = tokio::time::sleep(reconnect_delay) => {},
                                command = commands.recv() => match command {
                                    Some(SlotCommand::Desired(next)) => { desired = next; continue; }
                                    Some(SlotCommand::Stop) | None => return,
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
        if let Err(error) = send_slot_requests(&mut runner, desired.clone(), true).await {
            eprintln!("hip3-feed: {slot:?} initial subscription failed: {error}");
            continue;
        }
        reconnect_delay = reconnect_initial;
        // Track every request emitted on this connection, including requests
        // still in flight. Removal must not depend on an acknowledgement that
        // may have been lost during a reconnect.
        let mut sent = desired.clone();
        let mut acknowledged = BTreeSet::new();
        loop {
            tokio::select! {
                command = commands.recv() => match command {
                    Some(SlotCommand::Desired(next)) => {
                        let removed = sent.difference(&next).cloned().collect::<Vec<_>>();
                        let added = next.difference(&sent).cloned().collect::<Vec<_>>();
                        if send_slot_requests(&mut runner, removed, false).await.is_err()
                            || send_slot_requests(&mut runner, added.clone(), true).await.is_err() {
                            break;
                        }
                        sent.retain(|key| next.contains(key));
                        sent.extend(added);
                        acknowledged.retain(|key| next.contains(key));
                        desired = next;
                    }
                    Some(SlotCommand::Stop) | None => {
                        let _ = runner.websocket_mut().close().await;
                        return;
                    }
                },
                inbound = runner.next() => match inbound {
                    Ok(Some(LiveWebSocketEvent::Frame(frame))) => {
                        if frame.channel == "subscriptionResponse" {
                            if let Some(raw) = runner.take_last_text() {
                                let value = serde_json::from_str::<serde_json::Value>(&raw).ok();
                                let key = ack_key(&raw);
                                let data = value.as_ref().and_then(|value| value.get("data"));
                                let success = data.and_then(|data| data.get("success").and_then(serde_json::Value::as_bool)
                                    .or_else(|| data.get("ok").and_then(serde_json::Value::as_bool))).unwrap_or(true);
                                if success {
                                    if let Some(key) = key {
                                        let method = data.and_then(|data| data.get("method")).and_then(serde_json::Value::as_str);
                                        if method == Some("subscribe") { acknowledged.insert(key); }
                                        else if method == Some("unsubscribe") && !sent.contains(&key) {
                                            acknowledged.remove(&key);
                                        }
                                    }
                                }
                            }
                        } else if events.send(*frame).await.is_err() {
                            return;
                        }
                    }
                    Ok(Some(LiveWebSocketEvent::Ping(_))) | Ok(Some(LiveWebSocketEvent::Pong(_))) => {}
                    Ok(Some(LiveWebSocketEvent::Close(_))) | Ok(None) | Err(_) => break,
                }
            }
        }
        eprintln!("hip3-feed: {slot:?} websocket disconnected; reconnecting independently");
        tokio::select! {
            _ = tokio::time::sleep(reconnect_delay) => {},
            command = commands.recv() => match command {
                Some(SlotCommand::Desired(next)) => { desired = next; continue; }
                Some(SlotCommand::Stop) | None => return,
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

    let result = async {
        let mut refresh = tokio::time::interval(config.metadata_refresh);
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        refresh.tick().await;
        loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => {
                    signal?;
                    eprintln!("hip3-feed: shutdown signal received");
                    break;
                }
                frame = events_rx.recv() => {
                    let Some(frame) = frame else { break };
                    process_frame(frame, runtime, &fanout)?;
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
                            let after = runtime.core().desired_subscriptions();
                            let (global_before, market_before) = hip3_feed::orchestrator::partition_subscriptions(&before);
                            let (global_after, market_after) = hip3_feed::orchestrator::partition_subscriptions(after);
                            if global_before != global_after {
                                let _ = global_tx.send(SlotCommand::Desired(global_after)).await;
                            }
                            if market_before != market_after {
                                let _ = market_tx.send(SlotCommand::Desired(market_after)).await;
                            }
                        }
                        Err(error) => eprintln!("hip3-feed: metadata refresh stale: {error}"),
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

fn process_frame(
    frame: hip3_feed_ws::DecodedFrame,
    runtime: &mut FeedRuntime,
    fanout: &FeedEventFanout,
) -> Result<(), RunError> {
    let received_at = now_ms();
    for item in normalize_frame(frame, runtime.registry(), received_at)? {
        let Normalized::Event(event) = item else {
            continue;
        };
        runtime.ingest(event.clone())?;
        fanout.try_publish(&event)?;
    }
    Ok(())
}

async fn tcp_server(
    listener: TcpListener,
    fanout: FeedEventFanout,
    mut shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                eprintln!("hip3-feed: TCP client connected {peer}");
                let client_fanout = fanout.clone();
                clients.spawn(async move { serve_client(stream, client_fanout).await });
            }
            _ = &mut shutdown => break,
        }
    }
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    Ok(())
}

async fn serve_client(stream: TcpStream, fanout: FeedEventFanout) {
    let (client_id, receiver) = fanout.register();
    if let Err(error) = fanout.request_snapshot(client_id) {
        eprintln!("hip3-feed: TCP client {client_id} snapshot unavailable: {error}");
    }
    let result = hip3_feed::writer_loop(receiver, stream).await;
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
