use hip3_feed::{
    normalize_frame, ClientError, FeedConfig, FeedEventFanout, FeedRuntime, FeedRuntimeError,
    FanoutError, MetadataDiscovery, MetadataError, Normalized, NormalizeError,
};
use hip3_journal::{JournalConfig, JournalError, JournalWriter};
use hip3_feed_ws::{
    encode_subscription_request, LiveWebSocketConfig, LiveWebSocketEvent, LiveWebSocketRunner,
};
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

#[derive(Debug, Error)]
enum StartupError {
    #[error("feed configuration failed: {0}")]
    Config(#[from] hip3_feed::ConfigError),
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
    eprintln!("hip3-feed: discovered {} active/known symbols", snapshot.registry.len());

    let mut runtime = FeedRuntime::new(snapshot.clone())?;
    eprintln!("hip3-feed: complete subscription set has {} channels", runtime.core().desired_subscriptions().len());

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
        runtime = runtime.with_journal_writer(Arc::clone(&writer));
        eprintln!("hip3-feed: journaling enabled at {}", root.display());
        Some(writer)
    } else {
        eprintln!("hip3-feed: journaling disabled");
        None
    };

    let fanout = FeedEventFanout::new(config.trade_ring_capacity);
    let initial_symbols = hip3_types::FeedEvent::SymbolsSnapshot {
        snapshot: runtime.registry_snapshot(),
        received_at_ms: now_ms(),
    };
    fanout.set_snapshot_hook(move |_| vec![initial_symbols.clone()]);

    let listener = TcpListener::bind((config.listen_host.as_str(), config.listen_port)).await?;
    eprintln!("hip3-feed: TCP server listening on {}", listener.local_addr()?);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server_fanout = fanout.clone();
    let server_task = tokio::spawn(async move { tcp_server(listener, server_fanout, shutdown_rx).await });

    let result = if config.live {
        tokio::select! {
            result = run_live(&config, &discovery, &mut runtime, fanout.clone()) => result,
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(StartupError::Io)?;
                eprintln!("hip3-feed: shutdown signal received");
                Ok(())
            }
        }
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

    if let Some(writer) = journal_writer {
        runtime.set_journal_sink(None);
        if let Ok(writer) = Arc::try_unwrap(writer) {
            writer.flush().await.map_err(StartupError::Journal)?;
            writer.shutdown().await.map_err(StartupError::Journal)?;
        } else {
            eprintln!("hip3-feed: journal writer still referenced; queue flush delegated to its task");
        }
    }

    result?;
    Ok(())
}

async fn run_live(
    config: &FeedConfig,
    discovery: &MetadataDiscovery<hip3_feed::HyperliquidInfoClient>,
    runtime: &mut FeedRuntime,
    fanout: FeedEventFanout,
) -> Result<(), RunError> {
    let websocket_config = LiveWebSocketConfig::url(config.feed_ws_url.clone());
    let mut reconnect_delay = config.reconnect_backoff.initial;
    let mut refresh = tokio::time::interval(config.metadata_refresh);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // The first discovery already happened before serving; do not immediately
    // perform the same request again.
    refresh.tick().await;

    loop {
        eprintln!("hip3-feed: connecting websocket {}", websocket_config.url);
        let mut runner = match LiveWebSocketRunner::connect(websocket_config.clone()).await {
            Ok(runner) => runner,
            Err(error) => {
                eprintln!("hip3-feed: websocket connect failed: {error}; retrying in {:?}", reconnect_delay);
                tokio::time::sleep(reconnect_delay).await;
                reconnect_delay = bounded_backoff(reconnect_delay, config.reconnect_backoff.max);
                continue;
            }
        };

        let desired = runtime.core().desired_subscriptions().iter().cloned().collect::<Vec<_>>();
        let requests = desired
            .iter()
            .map(encode_subscription_request)
            .collect::<Result<Vec<_>, _>>()?;
        if let Err(error) = runner.run(requests).await {
            eprintln!("hip3-feed: initial websocket subscribe failed: {error}; reconnecting in {:?}", reconnect_delay);
            runtime.record_reconnect();
            tokio::time::sleep(reconnect_delay).await;
            reconnect_delay = bounded_backoff(reconnect_delay, config.reconnect_backoff.max);
            continue;
        }
        eprintln!("hip3-feed: subscribed to {} channels", desired.len());
        reconnect_delay = config.reconnect_backoff.initial;

        loop {
            tokio::select! {
                inbound = runner.next() => {
                    match inbound {
                        Ok(Some(LiveWebSocketEvent::Frame(frame))) => {
                            process_frame(*frame, runtime, &fanout)?;
                        }
                        Ok(Some(LiveWebSocketEvent::Ping(_))) | Ok(Some(LiveWebSocketEvent::Pong(_))) => {}
                        Ok(Some(LiveWebSocketEvent::Close(info))) => {
                            eprintln!("hip3-feed: websocket closed by peer code={:?} reason={:?}", info.code, info.reason);
                            break;
                        }
                        Ok(None) => {
                            eprintln!("hip3-feed: websocket ended; reconnecting");
                            break;
                        }
                        Err(error) => {
                            eprintln!("hip3-feed: websocket receive failed: {error}; reconnecting");
                            break;
                        }
                    }
                }
                _ = refresh.tick() => {
                    let before = runtime.core().desired_subscriptions().clone();
                    let outcome = discovery.discover().await;
                    match outcome {
                        Ok(snapshot) => {
                            let received_at = now_ms();
                            runtime.apply_metadata_snapshot(snapshot, received_at)?;
                            let after = runtime.core().desired_subscriptions();
                            let unsubscribe = before.difference(after).map(hip3_feed_ws::encode_unsubscribe_request).collect::<Result<Vec<_>, _>>()?;
                            let subscribe = after.difference(&before).map(encode_subscription_request).collect::<Result<Vec<_>, _>>()?;
                            let unsubscribe_count = unsubscribe.len();
                            let subscribe_count = subscribe.len();
                            if !unsubscribe.is_empty() {
                                if let Err(error) = runner.run(unsubscribe).await {
                                    eprintln!("hip3-feed: metadata unsubscribe failed: {error}; reconnecting");
                                    break;
                                }
                            }
                            if !subscribe.is_empty() {
                                if let Err(error) = runner.run(subscribe).await {
                                    eprintln!("hip3-feed: metadata subscribe failed: {error}; reconnecting");
                                    break;
                                }
                            }
                            eprintln!("hip3-feed: metadata refresh accepted ({} channels added, {} removed)", subscribe_count, unsubscribe_count);
                        }
                        Err(error) => eprintln!("hip3-feed: metadata refresh stale: {error}"),
                    }
                }
            }
        }
        runtime.record_reconnect();
        tokio::time::sleep(reconnect_delay).await;
        reconnect_delay = bounded_backoff(reconnect_delay, config.reconnect_backoff.max);
    }
}

fn process_frame(
    frame: hip3_feed_ws::DecodedFrame,
    runtime: &mut FeedRuntime,
    fanout: &FeedEventFanout,
) -> Result<(), RunError> {
    let received_at = now_ms();
    for item in normalize_frame(frame, runtime.registry(), received_at)? {
        let Normalized::Event(event) = item else { continue };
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
        Ok(stats) => eprintln!("hip3-feed: TCP client {client_id} ended after {} events", stats.written),
        Err(ClientError::Write { source, .. }) => eprintln!("hip3-feed: TCP client {client_id} write failed: {source}"),
    }
}

fn bounded_backoff(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum.max(current))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}
