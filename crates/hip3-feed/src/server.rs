//! Async TCP data-client boundary for the public feed.
//!
//! The server owns no websocket or persistence tasks.  Callers ingest already
//! normalized events through [`FeedServer::ingest`]; request handlers read the
//! resulting state from [`FeedCore`] and clients receive bounded fanout events.

use crate::core::{ApplyResult, FeedCore, FeedCoreError};
use crate::fanout::{ClientReceiver, FeedEventFanout, FanoutError};
use crate::protocol::{
    FeedError, FeedErrorCode, FeedFrame, FeedRequest, FeedRequestEnvelope, FeedResponse,
    FeedResponseEnvelope, FeedStats, RequestValidationError,
};
use crate::runtime::PersistenceCounters;
use crate::security::ConnectionAdmission;
use crate::tcp::{self, FrameError, FrameWriteBatch, DEFAULT_MAX_FRAME_LEN, DEFAULT_TCP_MAX_READ_FRAME_BYTES};
use hip3_types::{FeedChannel, FeedEvent, MarketKey, SubscriptionKey};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, RwLock, mpsc};

/// Server-level failures.  Per-request validation failures are sent as typed
/// [`FeedResponse::Error`] values and are not returned as transport errors.
#[derive(Debug, Error)]
pub enum FeedServerError {
    #[error("TCP listener failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("feed frame failed: {0}")]
    Frame(#[from] FrameError),
    #[error("feed core failed: {0}")]
    Core(#[from] FeedCoreError),
    #[error("fanout failed: {0}")]
    Fanout(#[from] FanoutError),
    #[error("client writer failed: {0}")]
    Writer(String),
}

/// Per-client bounded response queue.  Events use the fanout's bounded queue;
/// responses are bounded separately so a peer cannot make request processing
/// allocate without limit.
const RESPONSE_QUEUE_CAPACITY: usize = 64;

struct ServerState {
    core: Arc<RwLock<FeedCore>>,
    fanout: FeedEventFanout,
    subscriptions: Mutex<BTreeMap<u64, BTreeSet<SubscriptionKey>>>,
    decode_errors: AtomicU64,
    persistence: PersistenceCounters,
}

/// A transport-independent feed server.  It can be attached to any listener
/// and is also useful with `tokio::io::duplex` in tests.
#[derive(Clone)]
pub struct FeedServer {
    state: Arc<ServerState>,
    max_read_frame_len: usize,
    max_write_frame_len: usize,
    connection_admission: Option<Arc<ConnectionAdmission>>,
}

impl fmt::Debug for FeedServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeedServer")
            .field("max_read_frame_len", &self.max_read_frame_len)
            .field("max_write_frame_len", &self.max_write_frame_len)
            .field("fanout", &self.state.fanout)
            .finish()
    }
}

impl FeedServer {
    /// Construct a server from an owned core.
    pub fn new(core: FeedCore, fanout: FeedEventFanout) -> Self {
        let max_write_frame_len = fanout.max_frame_len();
        Self::shared(Arc::new(RwLock::new(core)), fanout)
            .with_write_frame_len(max_write_frame_len)
    }

    /// Construct a server sharing a core with the ingestion side of the feed.
    pub fn shared(core: Arc<RwLock<FeedCore>>, fanout: FeedEventFanout) -> Self {
        let max_write_frame_len = fanout.max_frame_len();
        let fanout = fanout.with_feed_frame_wire_format();
        Self {
            state: Arc::new(ServerState {
                core,
                fanout,
                subscriptions: Mutex::new(BTreeMap::new()),
                decode_errors: AtomicU64::new(0),
                persistence: PersistenceCounters::default(),
            }),
            max_read_frame_len: DEFAULT_TCP_MAX_READ_FRAME_BYTES,
            max_write_frame_len,
            connection_admission: None,
        }
    }

    /// Set an explicit inbound wire frame bound.
    pub fn with_read_frame_len(mut self, max_read_frame_len: usize) -> Self {
        self.max_read_frame_len = max_read_frame_len.min(u32::MAX as usize).max(1);
        self
    }

    /// Set an explicit outbound wire frame bound.
    pub fn with_write_frame_len(mut self, max_write_frame_len: usize) -> Self {
        self.max_write_frame_len = max_write_frame_len.min(u32::MAX as usize).max(1);
        self
    }

    /// Backwards-compatible alias that sets both read and write bounds.
    pub fn with_max_frame_len(mut self, max_frame_len: usize) -> Self {
        let bound = max_frame_len.min(u32::MAX as usize).max(1);
        self.max_read_frame_len = bound;
        self.max_write_frame_len = bound;
        self
    }

    pub fn with_connection_admission(mut self, admission: Arc<ConnectionAdmission>) -> Self {
        self.connection_admission = Some(admission);
        self
    }

    pub fn core(&self) -> Arc<RwLock<FeedCore>> { Arc::clone(&self.state.core) }
    pub fn fanout(&self) -> FeedEventFanout { self.state.fanout.clone() }
    /// Shares runtime persistence counters with `GetStats`.
    pub fn with_persistence_counters(mut self, counters: PersistenceCounters) -> Self {
        Arc::get_mut(&mut self.state)
            .expect("persistence counters must be configured before cloning the server")
            .persistence = counters;
        self
    }

    pub fn persistence_counters(&self) -> PersistenceCounters { self.state.persistence.clone() }

    /// Bind a listener and return a serving handle.
    pub async fn bind<A>(
        addr: A,
        core: Arc<RwLock<FeedCore>>,
        fanout: FeedEventFanout,
    ) -> Result<FeedTcpServer, FeedServerError>
    where
        A: tokio::net::ToSocketAddrs,
    {
        let listener = TcpListener::bind(addr).await?;
        let server = Self::shared(core, fanout);
        Ok(FeedTcpServer { server, listener })
    }

    /// Bind using an owned core.
    pub async fn bind_core<A>(
        addr: A,
        core: FeedCore,
        fanout: FeedEventFanout,
    ) -> Result<FeedTcpServer, FeedServerError>
    where
        A: tokio::net::ToSocketAddrs,
    {
        Self::bind(addr, Arc::new(RwLock::new(core)), fanout).await
    }

    /// Accept clients forever from a caller-owned listener.
    pub async fn serve(&self, listener: TcpListener) -> Result<(), FeedServerError> {
        loop {
            let (stream, _) = listener.accept().await?;
            let server = self.clone();
            if let Some(admission) = server.connection_admission.as_ref() {
                let Some(_guard) = admission.try_admit() else {
                    drop(stream);
                    continue;
                };
                tokio::spawn(async move {
                    let _guard = _guard;
                    let _ = server.handle_connection(stream).await;
                });
            } else {
                tokio::spawn(async move {
                    let _ = server.handle_connection(stream).await;
                });
            }
        }
    }

    /// Handle one bidirectional connection until EOF or a transport failure.
    pub async fn handle_connection<S>(&self, stream: S) -> Result<(), FeedServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut reader, writer) = tokio::io::split(stream);
        let (client_id, events) = self.state.fanout.register();
        self.state.subscriptions.lock().await.insert(client_id, BTreeSet::new());

        let (response_tx, response_rx) = mpsc::channel(RESPONSE_QUEUE_CAPACITY);
        let max_read_frame_len = self.max_read_frame_len;
        let max_write_frame_len = self.max_write_frame_len;
        let writer_task = tokio::spawn(write_client_frames(
            events,
            response_rx,
            writer,
            max_write_frame_len,
        ));

        let result = loop {
            let frame = match tcp::read_frame_with_max(&mut reader, max_read_frame_len).await {
                Ok(Some(payload)) => payload,
                Ok(None) => break Ok(()),
                Err(error) => {
                    self.state.decode_errors.fetch_add(1, Ordering::Relaxed);
                    break Err(FeedServerError::Frame(error));
                }
            };
            let request = match decode_request(&frame) {
                Ok(request) => request,
                Err(error) => {
                    self.state.decode_errors.fetch_add(1, Ordering::Relaxed);
                    break Err(FeedServerError::Frame(error));
                }
            };
            let response = self.handle_request(client_id, request).await;
            if response_tx
                .send(FeedFrame::Response(response))
                .await
                .is_err()
            {
                break Err(FeedServerError::Writer("client writer closed".to_owned()));
            }
        };

        self.state.subscriptions.lock().await.remove(&client_id);
        self.state.fanout.remove_client(client_id);
        drop(response_tx);
        match writer_task.await {
            Ok(Ok(())) => result,
            Ok(Err(error)) => {
                if result.is_ok() { Err(error) } else { result }
            }
            Err(error) => {
                if result.is_ok() { Err(FeedServerError::Writer(error.to_string())) } else { result }
            }
        }
    }

    /// Apply an event to current state and publish it without ever waiting for
    /// a client queue.  A lagging client is counted by the fanout and skipped.
    pub async fn ingest(&self, event: FeedEvent) -> Result<ApplyResult, FeedCoreError> {
        let targets: Vec<u64> = {
            let subscriptions = self.state.subscriptions.lock().await;
            subscriptions
                .iter()
                .filter_map(|(client_id, keys)| event_matches(&event, keys).then_some(*client_id))
                .collect()
        };
        let encoded = if targets.is_empty() {
            None
        } else {
            self.state.fanout.encode_event(&event).ok()
        };
        let applied = self.state.core.write().await.apply(event)?;
        if let Some(encoded) = encoded {
            self.state.fanout.note_publication();
            for client_id in targets {
                let _ = self.state.fanout.try_publish_encoded_to(client_id, encoded.clone());
            }
        }
        Ok(applied)
    }

    pub async fn ingest_event(&self, event: FeedEvent) -> Result<ApplyResult, FeedCoreError> {
        self.ingest(event).await
    }

    async fn handle_request(&self, client_id: u64, envelope: FeedRequestEnvelope) -> FeedResponseEnvelope {
        let id = envelope.id;
        let response = match self.dispatch(client_id, &envelope.request).await {
            Ok(response) => response,
            Err(error) => FeedResponse::error(error),
        };
        FeedResponseEnvelope::new(id, response)
    }

    async fn dispatch(&self, client_id: u64, request: &FeedRequest) -> Result<FeedResponse, FeedError> {
        let core = self.state.core.read().await;
        if let Err(error) = request.validate(core.registry()) {
            return Err(validation_error(error));
        }
        let response = match request {
            FeedRequest::Ping => FeedResponse::pong(),
            FeedRequest::GetSymbols => FeedResponse::symbols_snapshot(core.registry_snapshot()),
            FeedRequest::GetMids => {
                let updates = core
                    .mids()
                    .iter()
                    .map(|(market, mid)| {
                        let timestamp = core.timestamps(market).unwrap_or_default();
                        hip3_types::MidsUpdate {
                            market: market.clone(),
                            mid: *mid,
                            exchange_ts_ms: timestamp.latest_exchange_ts_ms,
                            received_at_ms: timestamp.latest_received_at_ms,
                        }
                    })
                    .collect();
                FeedResponse::mids(updates)
            }
            FeedRequest::GetAssetCtxs => {
                let updates = core
                    .asset_contexts()
                    .iter()
                    .map(|(market, context)| {
                        let timestamp = core.timestamps(market).unwrap_or_default();
                        hip3_types::AssetCtxUpdate {
                            market: market.clone(),
                            context: context.clone(),
                            exchange_ts_ms: timestamp.latest_exchange_ts_ms,
                            received_at_ms: timestamp.latest_received_at_ms,
                        }
                    })
                    .collect();
                FeedResponse::asset_ctxs(updates)
            }
            FeedRequest::GetBook { market } => match core.book(market) {
                Some(book) => FeedResponse::book(hip3_types::L2BookSnapshot {
                    market: market.clone(),
                    bids: book.bids.clone(),
                    asks: book.asks.clone(),
                    sequence: book.sequence,
                    exchange_ts_ms: book.exchange_ts_ms,
                    received_at_ms: book.received_at_ms,
                }),
                None => {
                    return Err(FeedError::new(
                        FeedErrorCode::Internal,
                        "no book snapshot is available for this market",
                    ));
                }
            },
            FeedRequest::GetStats => {
                let symbols = core.registry().symbols();
                let subscriptions = self
                    .state
                    .subscriptions
                    .lock()
                    .await
                    .values()
                    .map(BTreeSet::len)
                    .sum::<usize>();
                let health = core.health();
                let fanout = self.state.fanout.stats();
                let persistence = self.state.persistence.snapshot();
                FeedResponse::stats(FeedStats {
                    symbols: symbols.len() as u64,
                    active_symbols: symbols.iter().filter(|symbol| symbol.is_active()).count() as u64,
                    subscriptions: subscriptions as u64,
                    events: health.event_count,
                    dropped_events: fanout.dropped,
                    decode_errors: self.state.decode_errors.load(Ordering::Relaxed),
                    last_event_at_ms: core.latest_received_at_ms(),
                    persistence_accepted: persistence.accepted,
                    persistence_dropped: persistence.dropped,
                    persistence_failed: persistence.failed,
                })
            }
            FeedRequest::Subscribe { subscription } => {
                drop(core);
                self.state
                    .subscriptions
                    .lock()
                    .await
                    .entry(client_id)
                    .or_default()
                    .insert(subscription.clone());
                FeedResponse::subscribed(subscription.clone())
            }
            FeedRequest::Unsubscribe { subscription } => {
                drop(core);
                self.state
                    .subscriptions
                    .lock()
                    .await
                    .entry(client_id)
                    .or_default()
                    .remove(subscription);
                FeedResponse::unsubscribed(subscription.clone())
            }
        };
        Ok(response)
    }
}

/// A bound server.  Cloning the embedded [`FeedServer`] is cheap and permits
/// callers to ingest events while [`serve`](FeedTcpServer::serve) is running.
pub struct FeedTcpServer {
    server: FeedServer,
    listener: TcpListener,
}

impl fmt::Debug for FeedTcpServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("FeedTcpServer").field("local_addr", &self.local_addr()).finish()
    }
}

impl FeedTcpServer {
    pub async fn bind<A>(
        addr: A,
        core: Arc<RwLock<FeedCore>>,
        fanout: FeedEventFanout,
    ) -> Result<Self, FeedServerError>
    where
        A: tokio::net::ToSocketAddrs,
    {
        FeedServer::bind(addr, core, fanout).await
    }

    pub fn local_addr(&self) -> Result<std::net::SocketAddr, FeedServerError> { Ok(self.listener.local_addr()?) }
    pub fn server(&self) -> FeedServer { self.server.clone() }
    pub fn core(&self) -> Arc<RwLock<FeedCore>> { self.server.core() }
    pub fn fanout(&self) -> FeedEventFanout { self.server.fanout() }

    pub async fn serve(self) -> Result<(), FeedServerError> {
        self.server.serve(self.listener).await
    }

    pub async fn handle_connection<S>(&self, stream: S) -> Result<(), FeedServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        self.server.handle_connection(stream).await
    }
}

/// Alias retained for callers that use the shorter name.
pub type Server = FeedTcpServer;

/// Convenience free function for composition roots.
pub async fn bind<A>(
    addr: A,
    core: Arc<RwLock<FeedCore>>,
    fanout: FeedEventFanout,
) -> Result<FeedTcpServer, FeedServerError>
where
    A: tokio::net::ToSocketAddrs,
{
    FeedTcpServer::bind(addr, core, fanout).await
}

fn decode_request(payload: &[u8]) -> Result<FeedRequestEnvelope, FrameError> {
    match tcp::decode_named(payload) {
        Ok(envelope) => Ok(envelope),
        Err(first) => match tcp::decode_named::<FeedFrame>(payload) {
            Ok(FeedFrame::Request(envelope)) => Ok(envelope),
            Ok(_) => Err(first),
            Err(_) => Err(first),
        },
    }
}

fn validation_error(error: RequestValidationError) -> FeedError {
    let code = match &error {
        RequestValidationError::InvalidRegistry(_) => FeedErrorCode::InvalidRegistry,
        RequestValidationError::UnsupportedMarket(_) => FeedErrorCode::UnsupportedMarket,
        RequestValidationError::InactiveMarket(_) => FeedErrorCode::InactiveMarket,
        RequestValidationError::InvalidSubscriptionScope | RequestValidationError::DuplicateSubscription(_) => {
            FeedErrorCode::InvalidSubscription
        }
    };
    FeedError::new(code, error.to_string())
}

fn event_matches(event: &FeedEvent, subscriptions: &BTreeSet<SubscriptionKey>) -> bool {
    subscriptions.iter().any(|subscription| match (&subscription.market, &subscription.channel, event) {
        (None, FeedChannel::AllMids { dex }, FeedEvent::Mids(update)) => {
            dex.as_deref().is_none_or(|wanted| update.market.is_hip3() && update.market.dex == wanted)
        }
        (None, FeedChannel::AllDexsAssetCtxs, FeedEvent::AssetCtx(_)) => true,
        (Some(market), FeedChannel::L2Book, FeedEvent::L2BookSnapshot(snapshot)) => market == &snapshot.market,
        (Some(market), FeedChannel::L2Book, FeedEvent::L2BookDiff(diff)) => market == &diff.market,
        (Some(market), FeedChannel::Trades, FeedEvent::Trades(batch)) => market == &batch.market,
        _ => false,
    })
}

async fn write_client_frames<W>(
    mut events: ClientReceiver,
    mut responses: mpsc::Receiver<FeedFrame>,
    mut writer: W,
    maximum: usize,
) -> Result<(), FeedServerError>
where
    W: AsyncWrite + Unpin,
{
    let mut batch = FrameWriteBatch::new();
    loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(event) => {
                    write_preencoded_frame(&mut writer, event.payload(), maximum, &mut batch).await?;
                }
                None => {
                    tcp::flush_frame_batch(&mut writer, &mut batch, true).await?;
                    return Ok(());
                }
            },
            response = responses.recv() => match response {
                Some(response) => {
                    tcp::write_named_with_max(&mut writer, &response, maximum).await?;
                    batch.reset();
                }
                None => {
                    while let Some(event) = events.recv().await {
                        write_preencoded_frame(&mut writer, event.payload(), maximum, &mut batch).await?;
                    }
                    tcp::flush_frame_batch(&mut writer, &mut batch, true).await?;
                    return Ok(());
                }
            },
        }
    }
}

async fn write_preencoded_frame<W>(
    writer: &mut W,
    payload: &[u8],
    maximum: usize,
    batch: &mut FrameWriteBatch,
) -> Result<(), FeedServerError>
where
    W: AsyncWrite + Unpin,
{
    tcp::write_frame_batched(writer, payload, maximum, batch)
        .await
        .map_err(FeedServerError::Frame)
}

/// Compatibility aliases for error naming used by composition roots.
pub type ServerError = FeedServerError;
pub const SERVER_DEFAULT_MAX_FRAME_LEN: usize = DEFAULT_MAX_FRAME_LEN;

/// The standard TCP stream is accepted explicitly by this helper for callers
/// that do not need the generic duplex-capable [`FeedServer::handle_connection`].
pub async fn handle_connection(
    server: &FeedServer,
    stream: TcpStream,
) -> Result<(), FeedServerError> {
    server.handle_connection(stream).await
}

/// Alias for the primary server type.
pub type TcpFeedServer = FeedTcpServer;

/// Alias for the primary server state type.
pub type PublicFeedServer = FeedServer;

/// Keep a market key import in this module's public API documentation.
#[allow(dead_code)]
fn _market_key_type(_: Option<MarketKey>) {}
