//! Bounded, non-blocking fanout for normalized [`hip3_types::FeedEvent`] values.
//!
//! The fanout serializes an event once into named MessagePack and gives each
//! registered client a bounded queue containing that payload. Publishing only
//! uses `try_send`; a slow client therefore cannot hold up decoding, state
//! application, or persistence. TCP framing is applied by [`writer_loop`]
//! when a client is drained.

use bytes::Bytes;
use hip3_types::FeedEvent;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use thiserror::Error;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::protocol::FeedFrame;
use crate::tcp::{self, FrameError, FrameWriteBatch, DEFAULT_MAX_FRAME_LEN};

/// Stable identifier assigned to a registered client.
pub type ClientId = u64;

/// A serialized event waiting in one client's queue.
///
/// `payload` is the named MessagePack payload without the four-byte TCP frame
/// prefix. Keeping the payload rather than a `FeedEvent` avoids serializing
/// once per client; [`writer_loop`] applies the prefix with [`tcp::write_frame`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientEvent {
    /// Monotonically assigned fanout sequence (per [`FeedEventFanout`]).
    pub sequence: u64,
    /// Named MessagePack event payload, shared by all clients that accepted it.
    pub payload: Bytes,
}

impl ClientEvent {
    /// Return the serialized named MessagePack payload.
    pub fn payload(&self) -> &[u8] { self.payload.as_ref() }

    /// Return the event sequence assigned at publication time.
    pub fn sequence(&self) -> u64 { self.sequence }
}

/// Backwards-friendly name for the serialized event boundary.
pub type ClientFrame = ClientEvent;

/// Errors returned while publishing or invoking a snapshot hook.
#[derive(Debug, Error)]
pub enum FanoutError {
    /// The normalized event could not be serialized as named MessagePack.
    #[error("fanout event encoding failed: {0}")]
    Encode(#[source] rmp_serde::encode::Error),
    /// The encoded event does not fit the configured TCP frame limit.
    #[error("fanout event payload is {length} bytes, maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    /// A zero-length payload is not a valid named MessagePack frame.
    #[error("fanout event payload is empty")]
    EmptyPayload,
    /// A targeted publish was requested for an unknown or removed client.
    #[error("fanout client {0} is not registered")]
    ClientNotFound(ClientId),
    /// No snapshot provider has been installed.
    #[error("no snapshot hook is installed")]
    SnapshotUnavailable,
}

/// Errors reported by a client's asynchronous writer loop.
#[derive(Debug, Error)]
pub enum ClientError {
    /// TCP framing or the underlying writer failed.
    #[error("client {client_id} write failed: {source}")]
    Write {
        client_id: ClientId,
        #[source]
        source: FrameError,
    },
}

/// Per-client counters. `lagged` counts events rejected because the bounded
/// queue was full; `dropped` includes those and events rejected after closure.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClientStats {
    /// Number of events currently waiting for this client.
    pub queued: usize,
    /// Queue bound assigned at registration.
    pub capacity: usize,
    /// Events accepted by this client's queue.
    pub accepted: u64,
    /// Events not delivered to this client.
    pub dropped: u64,
    /// Events dropped specifically because the client was lagging.
    pub lagged: u64,
    /// Publish attempts made after the client queue had closed.
    pub closed: u64,
    /// Whether the receiver has been closed or removed.
    pub is_closed: bool,
}

/// Aggregate counters for a fanout.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FanoutStats {
    /// Number of currently registered clients.
    pub clients: usize,
    /// Events successfully encoded for publication.
    pub published: u64,
    /// Events accepted by all client queues.
    pub delivered: u64,
    /// Events rejected by client queues.
    pub dropped: u64,
    /// Events rejected because a queue was full.
    pub lagged: u64,
    /// Events rejected because a queue was closed.
    pub closed: u64,
}

/// Result of one nonblocking publication.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PublishReport {
    /// Number of clients whose queues accepted the event.
    pub delivered: usize,
    /// Number of clients that rejected the event due to a full queue.
    pub lagged: usize,
    /// Number of clients that were already closed.
    pub closed: usize,
}

impl PublishReport {
    /// Number of clients that did not accept this event.
    pub fn dropped(self) -> usize { self.lagged.saturating_add(self.closed) }

    /// Whether no client accepted this event.
    pub fn is_empty(self) -> bool { self.delivered == 0 && self.lagged == 0 && self.closed == 0 }
}

/// Result returned by [`writer_loop`] after a client's queue is drained.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriterStats {
    /// Client whose queue was drained.
    pub client_id: ClientId,
    /// Number of payloads successfully written and flushed.
    pub written: u64,
}

struct ClientCounters {
    accepted: AtomicU64,
    dropped: AtomicU64,
    lagged: AtomicU64,
    closed: AtomicU64,
}

impl ClientCounters {
    fn new() -> Self {
        Self {
            accepted: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            lagged: AtomicU64::new(0),
            closed: AtomicU64::new(0),
        }
    }
}

struct ClientSlot {
    sender: mpsc::Sender<ClientEvent>,
    counters: Arc<ClientCounters>,
}

/// MessagePack layout stored in each client's queue before TCP framing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum FanoutWireFormat {
    /// Raw [`FeedEvent`] named MessagePack (legacy hip3-feed TCP clients).
    #[default]
    EventPayload,
    /// [`FeedFrame::Event`] wrapper used by [`crate::FeedServer`].
    FeedFrameEvent,
}

struct FanoutInner {
    clients: Mutex<BTreeMap<ClientId, ClientSlot>>,
    next_client_id: AtomicU64,
    next_sequence: AtomicU64,
    published: AtomicU64,
    delivered: AtomicU64,
    dropped: AtomicU64,
    lagged: AtomicU64,
    closed: AtomicU64,
    snapshot_hook: Mutex<Option<Arc<dyn SnapshotHook>>>,
}

/// A shared bounded asynchronous event fanout.
#[derive(Clone)]
pub struct FeedEventFanout {
    inner: Arc<FanoutInner>,
    queue_capacity: usize,
    max_frame_len: usize,
    wire_format: FanoutWireFormat,
}

impl fmt::Debug for FeedEventFanout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeedEventFanout")
            .field("queue_capacity", &self.queue_capacity)
            .field("max_frame_len", &self.max_frame_len)
            .field("wire_format", &self.wire_format)
            .field("stats", &self.stats())
            .finish()
    }
}

impl FeedEventFanout {
    /// Construct a fanout with a per-client queue bound.
    ///
    /// A zero bound is promoted to one because Tokio's bounded channel rejects
    /// zero-capacity channels. Publishing remains nonblocking regardless.
    pub fn new(queue_capacity: usize) -> Self { Self::with_config(queue_capacity, DEFAULT_MAX_FRAME_LEN) }

    /// Alias for [`Self::new`].
    pub fn with_capacity(queue_capacity: usize) -> Self { Self::new(queue_capacity) }

    /// Construct a fanout with explicit queue and frame bounds.
    pub fn with_config(queue_capacity: usize, max_frame_len: usize) -> Self {
        Self {
            inner: Arc::new(FanoutInner {
                clients: Mutex::new(BTreeMap::new()),
                next_client_id: AtomicU64::new(1),
                next_sequence: AtomicU64::new(1),
                published: AtomicU64::new(0),
                delivered: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
                lagged: AtomicU64::new(0),
                closed: AtomicU64::new(0),
                snapshot_hook: Mutex::new(None),
            }),
            queue_capacity: queue_capacity.max(1),
            max_frame_len,
            wire_format: FanoutWireFormat::default(),
        }
    }

    /// Store [`FeedFrame::Event`] payloads for [`crate::FeedServer`] clients.
    pub fn with_feed_frame_wire_format(mut self) -> Self {
        self.wire_format = FanoutWireFormat::FeedFrameEvent;
        self
    }

    /// Active queue payload layout.
    pub fn wire_format(&self) -> FanoutWireFormat { self.wire_format }

    /// Maximum number of queued events for each client.
    pub fn capacity(&self) -> usize { self.queue_capacity }

    /// Maximum payload size accepted by this fanout.
    pub fn max_frame_len(&self) -> usize { self.max_frame_len }

    /// Register a client and return its identifier and bounded receiver.
    pub fn register(&self) -> (ClientId, ClientReceiver) {
        let id = self.next_client_id();
        let (sender, receiver) = mpsc::channel(self.queue_capacity);
        let counters = Arc::new(ClientCounters::new());
        self.inner
            .clients
            .lock()
            .expect("feed fanout client mutex poisoned")
            .insert(id, ClientSlot { sender, counters: Arc::clone(&counters) });
        (
            id,
            ClientReceiver {
                id,
                capacity: self.queue_capacity,
                max_frame_len: self.max_frame_len,
                receiver,
                counters,
                fanout: Arc::downgrade(&self.inner),
            },
        )
    }

    /// Alias for [`Self::register`].
    pub fn register_client(&self) -> (ClientId, ClientReceiver) { self.register() }

    /// Remove a client. Removing closes its queue and makes subsequent
    /// targeted publications return [`FanoutError::ClientNotFound`].
    pub fn remove(&self, client_id: ClientId) -> bool { self.remove_client(client_id) }

    /// Remove a client and close its receiver.
    pub fn remove_client(&self, client_id: ClientId) -> bool {
        self.inner
            .clients
            .lock()
            .expect("feed fanout client mutex poisoned")
            .remove(&client_id)
            .is_some()
    }
    /// Alias for [`Self::try_publish`].
    pub fn publish(&self, event: &FeedEvent) -> Result<PublishReport, FanoutError> { self.try_publish(event) }

    /// Alias for [`Self::try_publish_event`].
    pub fn publish_event(&self, event: FeedEvent) -> Result<PublishReport, FanoutError> {
        self.try_publish_event(event)
    }

    /// Publish one normalized event without waiting for any client.
    pub fn try_publish(&self, event: &FeedEvent) -> Result<PublishReport, FanoutError> {
        let encoded = self.encode_event(event)?;
        self.inner.published.fetch_add(1, Ordering::Relaxed);
        Ok(self.try_publish_encoded(encoded, None))
    }

    /// Alias accepting an owned event without retaining it.
    pub fn try_publish_event(&self, event: FeedEvent) -> Result<PublishReport, FanoutError> {
        self.try_publish(&event)
    }

    /// Encode one event once for later nonblocking publication.
    pub fn encode_event(&self, event: &FeedEvent) -> Result<ClientEvent, FanoutError> {
        let payload = self.encode_payload(event)?;
        let sequence = self.inner.next_sequence.fetch_add(1, Ordering::Relaxed);
        Ok(ClientEvent { sequence, payload: Bytes::from(payload) })
    }

    /// Publish a pre-encoded event without re-serializing its payload.
    pub fn try_publish_encoded(
        &self,
        event: ClientEvent,
        only: Option<ClientId>,
    ) -> PublishReport {
        self.publish_encoded(event, only)
    }

    /// Publish one event only to a specific client without waiting.
    pub fn try_publish_to(&self, client_id: ClientId, event: &FeedEvent) -> Result<bool, FanoutError> {
        if !self
            .inner
            .clients
            .lock()
            .expect("feed fanout client mutex poisoned")
            .contains_key(&client_id)
        {
            return Err(FanoutError::ClientNotFound(client_id));
        }
        let encoded = self.encode_event(event)?;
        self.inner.published.fetch_add(1, Ordering::Relaxed);
        let report = self.publish_encoded(encoded, Some(client_id));
        Ok(report.delivered == 1)
    }

    /// Publish a pre-encoded event to one client without re-serializing.
    pub fn try_publish_encoded_to(&self, client_id: ClientId, event: ClientEvent) -> Result<bool, FanoutError> {
        if !self
            .inner
            .clients
            .lock()
            .expect("feed fanout client mutex poisoned")
            .contains_key(&client_id)
        {
            return Err(FanoutError::ClientNotFound(client_id));
        }
        let report = self.publish_encoded(event, Some(client_id));
        Ok(report.delivered == 1)
    }

    /// Record one logical publication for aggregate fanout counters.
    pub fn note_publication(&self) {
        self.inner.published.fetch_add(1, Ordering::Relaxed);
    }

    /// Current aggregate counters, including queue drops caused by lagging
    /// clients.
    pub fn stats(&self) -> FanoutStats {
        FanoutStats {
            clients: self.inner.clients.lock().expect("feed fanout client mutex poisoned").len(),
            published: self.inner.published.load(Ordering::Relaxed),
            delivered: self.inner.delivered.load(Ordering::Relaxed),
            dropped: self.inner.dropped.load(Ordering::Relaxed),
            lagged: self.inner.lagged.load(Ordering::Relaxed),
            closed: self.inner.closed.load(Ordering::Relaxed),
        }
    }

    /// Install a callback used by [`Self::request_snapshot`]. The callback is
    /// intentionally transport-neutral: protocol request enums can be added by
    /// a later layer without changing this fanout boundary.
    pub fn set_snapshot_hook<H>(&self, hook: H)
    where
        H: SnapshotHook + 'static,
    {
        *self.inner.snapshot_hook.lock().expect("feed fanout snapshot mutex poisoned") = Some(Arc::new(hook));
    }

    /// Remove an installed snapshot callback.
    pub fn clear_snapshot_hook(&self) {
        *self.inner.snapshot_hook.lock().expect("feed fanout snapshot mutex poisoned") = None;
    }

    /// Ask the installed hook for normalized snapshot events and enqueue them
    /// for one client. Snapshot production itself remains outside this type.
    pub fn request_snapshot(&self, client_id: ClientId) -> Result<usize, FanoutError> {
        if !self.inner.clients.lock().expect("feed fanout client mutex poisoned").contains_key(&client_id) {
            return Err(FanoutError::ClientNotFound(client_id));
        }
        let hook = self
            .inner
            .snapshot_hook
            .lock()
            .expect("feed fanout snapshot mutex poisoned")
            .clone()
            .ok_or(FanoutError::SnapshotUnavailable)?;
        let events = hook.snapshot(client_id);
        let mut accepted = 0;
        for event in events {
            let encoded = self.encode_event(&event)?;
            self.inner.published.fetch_add(1, Ordering::Relaxed);
            if self.try_publish_encoded_to(client_id, encoded)? {
                accepted += 1;
            }
        }
        Ok(accepted)
    }

    fn next_client_id(&self) -> ClientId {
        let id = self.inner.next_client_id.fetch_add(1, Ordering::Relaxed);
        if id == 0 { self.inner.next_client_id.fetch_add(1, Ordering::Relaxed) } else { id }
    }

    fn encode_payload(&self, event: &FeedEvent) -> Result<Vec<u8>, FanoutError> {
        let payload = match self.wire_format {
            FanoutWireFormat::EventPayload => rmp_serde::to_vec_named(event).map_err(FanoutError::Encode)?,
            FanoutWireFormat::FeedFrameEvent => {
                rmp_serde::to_vec_named(&FeedFrame::Event(event.clone())).map_err(FanoutError::Encode)?
            }
        };
        if payload.is_empty() { return Err(FanoutError::EmptyPayload); }
        let maximum = self.max_frame_len.min(u32::MAX as usize);
        if payload.len() > maximum { return Err(FanoutError::FrameTooLarge { length: payload.len(), maximum }); }
        Ok(payload)
    }

    fn publish_encoded(&self, event: ClientEvent, only: Option<ClientId>) -> PublishReport {
        let clients = self.inner.clients.lock().expect("feed fanout client mutex poisoned");
        let mut report = PublishReport::default();
        for (&id, slot) in clients.iter() {
            if only.is_some_and(|target| target != id) { continue; }
            match slot.sender.try_send(event.clone()) {
                Ok(()) => {
                    slot.counters.accepted.fetch_add(1, Ordering::Relaxed);
                    self.inner.delivered.fetch_add(1, Ordering::Relaxed);
                    report.delivered += 1;
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    slot.counters.dropped.fetch_add(1, Ordering::Relaxed);
                    slot.counters.lagged.fetch_add(1, Ordering::Relaxed);
                    self.inner.dropped.fetch_add(1, Ordering::Relaxed);
                    self.inner.lagged.fetch_add(1, Ordering::Relaxed);
                    report.lagged += 1;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    slot.counters.dropped.fetch_add(1, Ordering::Relaxed);
                    slot.counters.closed.fetch_add(1, Ordering::Relaxed);
                    self.inner.dropped.fetch_add(1, Ordering::Relaxed);
                    self.inner.closed.fetch_add(1, Ordering::Relaxed);
                    report.closed += 1;
                }
            }
        }
        report
    }
}

/// Transport-neutral source of initial snapshots for newly connected clients.
pub trait SnapshotHook: Send + Sync {
    /// Return normalized events to enqueue for `client_id`.
    fn snapshot(&self, client_id: ClientId) -> Vec<FeedEvent>;
}

impl<F> SnapshotHook for F
where
    F: Fn(ClientId) -> Vec<FeedEvent> + Send + Sync,
{
    fn snapshot(&self, client_id: ClientId) -> Vec<FeedEvent> { self(client_id) }
}

/// A registered client's bounded event receiver.
pub struct ClientReceiver {
    id: ClientId,
    capacity: usize,
    max_frame_len: usize,
    receiver: mpsc::Receiver<ClientEvent>,
    counters: Arc<ClientCounters>,
    fanout: Weak<FanoutInner>,
}

impl fmt::Debug for ClientReceiver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ClientReceiver").field("id", &self.id).field("stats", &self.stats()).finish()
    }
}

impl ClientReceiver {
    /// Identifier assigned by [`FeedEventFanout::register`].
    pub fn id(&self) -> ClientId { self.id }

    /// Wait for the next event. `None` means the client was removed or all
    /// senders were dropped.
    pub async fn recv(&mut self) -> Option<ClientEvent> { self.receiver.recv().await }

    /// Receive without waiting.
    pub fn try_recv(&mut self) -> Result<ClientEvent, mpsc::error::TryRecvError> { self.receiver.try_recv() }

    /// Return queue and drop/lag counters at this instant.
    pub fn stats(&self) -> ClientStats {
        ClientStats {
            queued: self.receiver.len(),
            capacity: self.capacity,
            accepted: self.counters.accepted.load(Ordering::Relaxed),
            dropped: self.counters.dropped.load(Ordering::Relaxed),
            lagged: self.counters.lagged.load(Ordering::Relaxed),
            closed: self.counters.closed.load(Ordering::Relaxed),
            is_closed: self.receiver.is_closed(),
        }
    }

    /// Explicitly remove this client from its fanout, if the fanout is alive.
    pub fn remove(&self) -> bool {
        self.fanout.upgrade().map(|inner| {
            inner.clients.lock().expect("feed fanout client mutex poisoned").remove(&self.id).is_some()
        }).unwrap_or(false)
    }
}

/// Drain one client and write each payload using the existing TCP framing
/// helpers. The writer is generic over any `AsyncWrite`, so this boundary does
/// not create sockets or impose a listener/protocol implementation.
pub async fn writer_loop<W>(client: ClientReceiver, writer: W) -> Result<WriterStats, ClientError>
where
    W: AsyncWrite + Unpin,
{
    let maximum = client.max_frame_len;
    writer_loop_with_batch(client, writer, maximum, FrameWriteBatch::new()).await
}

/// Writer-loop alias with an explicit frame bound.
pub async fn writer_loop_with_max<W>(client: ClientReceiver, writer: W, maximum: usize) -> Result<WriterStats, ClientError>
where
    W: AsyncWrite + Unpin,
{
    writer_loop_with_batch(client, writer, maximum, FrameWriteBatch::new()).await
}

async fn writer_loop_with_batch<W>(
    mut client: ClientReceiver,
    mut writer: W,
    maximum: usize,
    mut batch: FrameWriteBatch,
) -> Result<WriterStats, ClientError>
where
    W: AsyncWrite + Unpin,
{
    let client_id = client.id();
    let mut written: u64 = 0;
    while let Some(event) = client.recv().await {
        tcp::write_frame_batched(&mut writer, event.payload(), maximum, &mut batch)
            .await
            .map_err(|source| ClientError::Write { client_id, source })?;
        written = written.saturating_add(1);
    }
    tcp::flush_frame_batch(&mut writer, &mut batch, true)
        .await
        .map_err(|source| ClientError::Write { client_id, source })?;
    Ok(WriterStats { client_id, written })
}

/// Explicitly named alias for callers that prefer the operation's verb.
pub async fn write_client_events<W>(client: ClientReceiver, writer: W) -> Result<WriterStats, ClientError>
where
    W: AsyncWrite + Unpin,
{
    writer_loop(client, writer).await
}

/// Convenience alias for [`FeedEventFanout`].
pub type Fanout = FeedEventFanout;

/// Convenience alias for [`ClientReceiver`].
pub type Client = ClientReceiver;
