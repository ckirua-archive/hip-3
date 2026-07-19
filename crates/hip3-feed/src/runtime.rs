use crate::{ApplyResult, FeedCore, FeedCoreError, FeedHealth, MetadataSnapshot};
use crate::refresh::MetadataRefreshOutcome;
use hip3_feed_ws::RefreshReport;
use hip3_journal::{encode_named, EnqueueError, JournalFrame, JournalQueue, JournalWriter, QueueStats, StreamId, DEFAULT_MAX_FRAME_LEN};
use hip3_types::{FeedEvent, JournalRecord, RegistrySnapshot, SymbolRegistry};
use std::sync::Arc;
use thiserror::Error;

/// Errors raised while applying a normalized event to the in-memory feed core.
#[derive(Debug, Error)]
pub enum FeedRuntimeError {
    #[error("feed core rejected event: {0}")]
    Core(#[from] FeedCoreError),
}

/// The outcome of the best-effort, non-blocking journal enqueue for one event.
#[derive(Debug)]
pub enum JournalEnqueueResult {
    /// No journal sink was attached to this runtime.
    NotConfigured,
    /// The record was accepted by the bounded queue.
    Enqueued,
    /// The sink was closed or otherwise refused the record.
    Failed(EnqueueError),
}

impl JournalEnqueueResult {
    pub fn is_enqueued(&self) -> bool { matches!(self, Self::Enqueued) }
    pub fn is_failed(&self) -> bool { matches!(self, Self::Failed(_)) }
}

/// A bounded result for one event accepted by [`FeedRuntime::ingest`].
#[derive(Debug)]
pub struct FeedIngestResult {
    pub apply: ApplyResult,
    pub journal: JournalEnqueueResult,
}

impl FeedIngestResult {
    pub fn applied(&self) -> bool {
        matches!(
            &self.apply,
            ApplyResult::Applied | ApplyResult::RegistryReplaced | ApplyResult::RegistryUpdated
        )
    }
    pub fn unknown_market(&self) -> bool { matches!(&self.apply, ApplyResult::IgnoredUnknownMarket { .. }) }
    pub fn stale_book(&self) -> bool { matches!(&self.apply, ApplyResult::StaleBook { .. }) }
}

/// A small adapter boundary for a non-blocking journal implementation.
///
/// [`JournalWriter`] and [`JournalQueue`] implement this trait. Keeping the
/// boundary as a trait also lets callers supply a bounded test or process-local
/// sink without giving the runtime ownership of a writer task.
pub trait JournalSink: Send + Sync {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError>;
    fn queue_stats(&self) -> Option<QueueStats> { None }
}

impl JournalSink for JournalWriter {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError> {
        JournalWriter::try_enqueue(self, record)
    }

    fn queue_stats(&self) -> Option<QueueStats> { Some(self.queue().stats()) }
}

impl JournalSink for JournalQueue {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError> {
        let stream: StreamId = record.source.into();
        let payload = encode_named(&record, DEFAULT_MAX_FRAME_LEN)?;
        Ok(self.try_push(JournalFrame::new(stream, payload)))
    }

    fn queue_stats(&self) -> Option<QueueStats> { Some(self.stats()) }
}

/// Metadata refresh state retained by the runtime.
#[derive(Clone, Debug, Default)]
pub struct MetadataRefreshReport {
    pub accepted: bool,
    pub retained_last_valid: bool,
    pub refresh_count: u64,
    pub failure_count: u64,
    pub last_error: Option<String>,
}

/// Runtime-level subscription/reconnect observations. Transport I/O remains
/// owned by the websocket session and is reported here by value.
#[derive(Clone, Debug, Default)]
pub struct SubscriptionRuntimeHealth {
    pub refresh_count: u64,
    pub reconnect_count: u64,
    pub subscribed: u64,
    pub unsubscribed: u64,
    pub last_refresh: Option<RefreshReport>,
}

/// A snapshot of the state exposed by the coordinator.
#[derive(Clone, Debug)]
pub struct FeedRuntimeHealth {
    pub core: FeedHealth,
    pub metadata: MetadataRefreshReport,
    pub subscriptions: SubscriptionRuntimeHealth,
    pub journal: Option<QueueStats>,
}

/// Coordinates normalized feed state, metadata retention, subscription
/// observations, and optional asynchronous journal persistence.
///
/// The runtime is deliberately synchronous at its composition boundary: event
/// application is ordered and bounded, while attached journal sinks must make
/// enqueue calls non-blocking. A [`JournalWriter`] owns its asynchronous writer
/// task; a [`JournalQueue`] can instead be drained by a caller-owned writer.
pub struct FeedRuntime {
    core: FeedCore,
    metadata: Option<MetadataSnapshot>,
    metadata_health: MetadataRefreshReport,
    subscriptions: SubscriptionRuntimeHealth,
    journal: Option<Arc<dyn JournalSink>>,
}

impl FeedRuntime {
    /// Creates a runtime from the first valid metadata snapshot.
    pub fn new(snapshot: MetadataSnapshot) -> Result<Self, FeedRuntimeError> {
        let core = FeedCore::from_snapshot(snapshot.registry.snapshot())?;
        Ok(Self {
            core,
            metadata: Some(snapshot),
            metadata_health: MetadataRefreshReport::default(),
            subscriptions: SubscriptionRuntimeHealth::default(),
            journal: None,
        })
    }

    pub fn from_snapshot(snapshot: MetadataSnapshot) -> Result<Self, FeedRuntimeError> { Self::new(snapshot) }

    pub fn with_journal_sink(mut self, sink: Arc<dyn JournalSink>) -> Self {
        self.journal = Some(sink);
        self
    }

    pub fn with_journal_writer(self, writer: Arc<JournalWriter>) -> Self {
        self.with_journal_sink(writer)
    }

    pub fn with_journal_queue(self, queue: Arc<JournalQueue>) -> Self { self.with_journal_sink(queue) }

    pub fn set_journal_sink(&mut self, sink: Option<Arc<dyn JournalSink>>) { self.journal = sink; }

    pub fn journal_sink(&self) -> Option<&Arc<dyn JournalSink>> { self.journal.as_ref() }

    pub fn core(&self) -> &FeedCore { &self.core }
    pub fn core_mut(&mut self) -> &mut FeedCore { &mut self.core }
    pub fn registry(&self) -> &SymbolRegistry { self.core.registry() }
    pub fn registry_snapshot(&self) -> RegistrySnapshot { self.core.registry_snapshot() }
    pub fn core_health(&self) -> FeedHealth { self.core.health() }
    pub fn metadata(&self) -> Option<&MetadataSnapshot> { self.metadata.as_ref() }
    pub fn last_valid_metadata(&self) -> Option<&MetadataSnapshot> { self.metadata() }
    pub fn metadata_health(&self) -> &MetadataRefreshReport { &self.metadata_health }
    pub fn subscription_health(&self) -> &SubscriptionRuntimeHealth { &self.subscriptions }

    /// Applies one normalized event and submits its timestamp-preserving
    /// [`JournalRecord`] without waiting for disk I/O.
    pub fn ingest(&mut self, event: FeedEvent) -> Result<FeedIngestResult, FeedRuntimeError> {
        let apply = self.core.apply(event.clone())?;
        let journal = match &self.journal {
            None => JournalEnqueueResult::NotConfigured,
            Some(sink) => match sink.try_enqueue(JournalRecord::from_event(event)) {
                Ok(true) => JournalEnqueueResult::Enqueued,
                Ok(false) => JournalEnqueueResult::Failed(EnqueueError::Closed),
                Err(error) => JournalEnqueueResult::Failed(error),
            },
        };
        Ok(FeedIngestResult { apply, journal })
    }

    pub fn ingest_event(&mut self, event: FeedEvent) -> Result<FeedIngestResult, FeedRuntimeError> { self.ingest(event) }
    pub fn accept_event(&mut self, event: FeedEvent) -> Result<FeedIngestResult, FeedRuntimeError> { self.ingest(event) }

    /// Applies a valid metadata refresh. The prior snapshot is retained if
    /// applying the corresponding registry event fails.
    pub fn apply_metadata_snapshot(&mut self, snapshot: MetadataSnapshot, received_at_ms: u64) -> Result<FeedIngestResult, FeedRuntimeError> {
        let event = FeedEvent::SymbolsSnapshot { snapshot: snapshot.registry.snapshot(), received_at_ms };
        let result = self.ingest(event)?;
        self.metadata = Some(snapshot);
        self.metadata_health.accepted = true;
        self.metadata_health.retained_last_valid = false;
        self.metadata_health.refresh_count = self.metadata_health.refresh_count.saturating_add(1);
        self.metadata_health.last_error = None;
        Ok(result)
    }

    /// Records a discovery attempt while retaining the last valid metadata on
    /// failure. Discovery itself is intentionally outside this coordinator.
    pub fn apply_metadata_refresh(&mut self, outcome: Result<MetadataSnapshot, impl std::fmt::Display>, received_at_ms: u64) -> MetadataRefreshReport {
        self.metadata_health.refresh_count = self.metadata_health.refresh_count.saturating_add(1);
        match outcome {
            Ok(snapshot) => match self.apply_metadata_snapshot(snapshot, received_at_ms) {
                Ok(_) => {
                    self.metadata_health.refresh_count = self.metadata_health.refresh_count.saturating_sub(1);
                    self.metadata_health.clone()
                }
                Err(error) => {
                    self.metadata_health.failure_count = self.metadata_health.failure_count.saturating_add(1);
                    self.metadata_health.accepted = false;
                    self.metadata_health.retained_last_valid = self.metadata.is_some();
                    self.metadata_health.last_error = Some(error.to_string());
                    self.metadata_health.clone()
                }
            },
            Err(error) => {
                self.metadata_health.failure_count = self.metadata_health.failure_count.saturating_add(1);
                self.metadata_health.accepted = false;
                self.metadata_health.retained_last_valid = self.metadata.is_some();
                self.metadata_health.last_error = Some(error.to_string());
                self.metadata_health.clone()
            }
        }
    }

    /// Applies a result from [`MetadataRefreshOutcome`]. Stale outcomes never
    /// replace the retained snapshot, while successful outcomes reconcile both
    /// the core registry and the subscription refresh observation.
    pub fn apply_refresh_outcome(&mut self, outcome: MetadataRefreshOutcome, received_at_ms: u64) -> MetadataRefreshReport {
        self.record_subscription_refresh(RefreshReport {
            subscribed: outcome.subscribe,
            unsubscribed: outcome.unsubscribe,
        });
        self.metadata_health.refresh_count = self.metadata_health.refresh_count.saturating_add(1);
        if outcome.stale || outcome.error.is_some() {
            self.metadata_health.failure_count = self.metadata_health.failure_count.saturating_add(1);
            self.metadata_health.accepted = false;
            self.metadata_health.retained_last_valid = self.metadata.is_some();
            self.metadata_health.last_error = outcome.error.or_else(|| Some("metadata refresh was stale".to_owned()));
            return self.metadata_health.clone();
        }
        match outcome.snapshot {
            Some(snapshot) => match self.apply_metadata_snapshot(snapshot, received_at_ms) {
                Ok(_) => {
                    self.metadata_health.refresh_count = self.metadata_health.refresh_count.saturating_sub(1);
                    self.metadata_health.clone()
                }
                Err(error) => {
                    self.metadata_health.failure_count = self.metadata_health.failure_count.saturating_add(1);
                    self.metadata_health.accepted = false;
                    self.metadata_health.retained_last_valid = self.metadata.is_some();
                    self.metadata_health.last_error = Some(error.to_string());
                    self.metadata_health.clone()
                }
            },
            None => {
                self.metadata_health.failure_count = self.metadata_health.failure_count.saturating_add(1);
                self.metadata_health.accepted = false;
                self.metadata_health.retained_last_valid = self.metadata.is_some();
                self.metadata_health.last_error = Some("metadata refresh returned no snapshot".to_owned());
                self.metadata_health.clone()
            }
        }
    }

    pub fn record_subscription_refresh(&mut self, report: RefreshReport) {
        self.subscriptions.refresh_count = self.subscriptions.refresh_count.saturating_add(1);
        self.subscriptions.subscribed = self.subscriptions.subscribed.saturating_add(report.subscribed.len() as u64);
        self.subscriptions.unsubscribed = self.subscriptions.unsubscribed.saturating_add(report.unsubscribed.len() as u64);
        self.subscriptions.last_refresh = Some(report);
    }

    pub fn on_subscription_refresh(&mut self, report: RefreshReport) { self.record_subscription_refresh(report) }

    pub fn record_reconnect(&mut self) { self.subscriptions.reconnect_count = self.subscriptions.reconnect_count.saturating_add(1); }
    pub fn on_reconnect(&mut self) { self.record_reconnect() }

    pub fn health(&self) -> FeedRuntimeHealth {
        FeedRuntimeHealth {
            core: self.core.health(),
            metadata: self.metadata_health.clone(),
            subscriptions: self.subscriptions.clone(),
            journal: self.journal.as_ref().and_then(|sink| sink.queue_stats()),
        }
    }

    pub fn journal_stats(&self) -> Option<QueueStats> { self.journal.as_ref().and_then(|sink| sink.queue_stats()) }

}
