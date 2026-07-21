use crate::{ApplyResult, FeedCore, FeedCoreError, FeedHealth, MetadataSnapshot};
use crate::refresh::MetadataRefreshOutcome;
use hip3_feed_ws::RefreshReport;
use hip3_journal::{
    encode_named, EnqueueError, JournalFrame, JournalQueue, JournalWriter, QueuePushOutcome,
    QueueStats, StreamId, DEFAULT_MAX_FRAME_LEN,
};
use hip3_types::{FeedEvent, JournalRecord, RegistrySnapshot, SymbolRegistry};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thiserror::Error;

/// Errors raised while applying a normalized event to the in-memory feed core.
#[derive(Debug, Error)]
pub enum FeedRuntimeError {
    #[error("feed core failed: {0}")]
    Core(#[from] FeedCoreError),
}
/// Why a persistence sink did not produce a durable queue entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersistenceDropReason {
    Overflow,
    Closed,
}

/// The outcome reported by one persistence sink.
#[derive(Debug)]
pub enum JournalEnqueueResult {
    /// No journal sink was attached to this runtime.
    NotConfigured,
    /// The record was accepted without evicting an older queued record.
    Enqueued,
    /// The record was accepted, but queue overflow evicted an older record.
    Dropped(PersistenceDropReason),
    /// The sink failed before accepting the record.
    Failed(EnqueueError),
}

impl JournalEnqueueResult {
    pub fn is_enqueued(&self) -> bool {
        matches!(self, Self::Enqueued | Self::Dropped(PersistenceDropReason::Overflow))
    }

    pub fn is_accepted(&self) -> bool { self.is_enqueued() }
    pub fn is_dropped(&self) -> bool { matches!(self, Self::Dropped(_)) }
    pub fn is_failed(&self) -> bool { matches!(self, Self::Failed(_)) }
}

/// One named sink's result. A composite sink can override
/// [`JournalSink::try_enqueue_outcomes`] to expose each child independently.
#[derive(Debug)]
pub struct SinkEnqueueOutcome {
    pub sink: String,
    pub outcome: JournalEnqueueResult,
}

/// Aggregated non-blocking persistence outcomes for one feed event.
#[derive(Debug, Default)]
pub struct PersistenceEnqueueReport {
    pub outcomes: Vec<SinkEnqueueOutcome>,
}

impl PersistenceEnqueueReport {
    pub fn accepted_count(&self) -> u64 {
        self.outcomes.iter().filter(|item| item.outcome.is_accepted()).count() as u64
    }
    pub fn dropped_count(&self) -> u64 {
        self.outcomes.iter().filter(|item| item.outcome.is_dropped()).count() as u64
    }
    pub fn failed_count(&self) -> u64 {
        self.outcomes.iter().filter(|item| item.outcome.is_failed()).count() as u64
    }
    pub fn all_failed(&self) -> bool {
        !self.outcomes.is_empty() && self.accepted_count() == 0
            && self.dropped_count() == 0 && self.failed_count() == self.outcomes.len() as u64
    }
}

/// A bounded result for one event accepted by [`FeedRuntime::ingest`].
#[derive(Debug)]
pub struct FeedIngestResult {
    pub apply: ApplyResult,
    /// Compatibility view for the historical single-journal API.
    pub journal: JournalEnqueueResult,
    pub persistence: PersistenceEnqueueReport,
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
/// The legacy boolean method remains required so existing sinks continue to
/// compile. Composite sinks can override `try_enqueue_outcomes` to call every
/// child and return each result; runtime ingestion never short-circuits core
/// application on a sink result.
pub trait JournalSink: Send + Sync {
    fn try_enqueue(&self, record: JournalRecord<FeedEvent>) -> Result<bool, EnqueueError>;
    fn sink_name(&self) -> &str { "journal" }
    fn try_enqueue_outcomes(&self, record: JournalRecord<FeedEvent>) -> Vec<SinkEnqueueOutcome> {
        let outcome = match self.try_enqueue(record) {
            Ok(true) => JournalEnqueueResult::Enqueued,
            Ok(false) => JournalEnqueueResult::Failed(EnqueueError::Closed),
            Err(error) => JournalEnqueueResult::Failed(error),
        };
        vec![SinkEnqueueOutcome { sink: self.sink_name().to_owned(), outcome }]
    }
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

    fn try_enqueue_outcomes(&self, record: JournalRecord<FeedEvent>) -> Vec<SinkEnqueueOutcome> {
        let outcome = match encode_named(&record, DEFAULT_MAX_FRAME_LEN) {
            Err(error) => JournalEnqueueResult::Failed(error),
            Ok(payload) => {
                let stream: StreamId = record.source.into();
                match self.try_push_outcome(JournalFrame::new(stream, payload)) {
                    QueuePushOutcome::Enqueued => JournalEnqueueResult::Enqueued,
                    QueuePushOutcome::Overflowed => {
                        JournalEnqueueResult::Dropped(PersistenceDropReason::Overflow)
                    }
                    QueuePushOutcome::Closed => {
                        JournalEnqueueResult::Dropped(PersistenceDropReason::Closed)
                    }
                }
            }
        };
        vec![SinkEnqueueOutcome { sink: self.sink_name().to_owned(), outcome }]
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
#[derive(Default)]
struct PersistenceCounterState {
    accepted: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
}

/// Shared, non-blocking persistence counters suitable for a feed server.
#[derive(Clone, Default)]
pub struct PersistenceCounters {
    state: Arc<PersistenceCounterState>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PersistenceStats {
    pub accepted: u64,
    pub dropped: u64,
    pub failed: u64,
}

impl PersistenceCounters {
    pub fn snapshot(&self) -> PersistenceStats {
        PersistenceStats {
            accepted: self.state.accepted.load(Ordering::Relaxed),
            dropped: self.state.dropped.load(Ordering::Relaxed),
            failed: self.state.failed.load(Ordering::Relaxed),
        }
    }

    fn record(&self, report: &PersistenceEnqueueReport) {
        self.state.accepted.fetch_add(report.accepted_count(), Ordering::Relaxed);
        self.state.dropped.fetch_add(report.dropped_count(), Ordering::Relaxed);
        self.state.failed.fetch_add(report.failed_count(), Ordering::Relaxed);
    }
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
    pub persistence: PersistenceStats,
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
    persistence: PersistenceCounters,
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
            persistence: PersistenceCounters::default(),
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
    pub fn persistence_counters(&self) -> PersistenceCounters { self.persistence.clone() }
    pub fn persistence_stats(&self) -> PersistenceStats { self.persistence.snapshot() }

    /// Applies one normalized event and submits its timestamp-preserving
    /// [`JournalRecord`] without waiting for disk I/O.
    pub fn ingest(&mut self, event: FeedEvent) -> Result<FeedIngestResult, FeedRuntimeError> {
        let mut persistence = PersistenceEnqueueReport::default();
        if let Some(sink) = &self.journal {
            persistence.outcomes = sink.try_enqueue_outcomes(JournalRecord::from_event(event.clone()));
        }
        let apply = self.core.apply(event)?;
        self.persistence.record(&persistence);
        let journal = match persistence.outcomes.first().map(|item| &item.outcome) {
            Some(JournalEnqueueResult::Enqueued) => JournalEnqueueResult::Enqueued,
            Some(JournalEnqueueResult::Dropped(reason)) => JournalEnqueueResult::Dropped(*reason),
            Some(JournalEnqueueResult::Failed(_)) => JournalEnqueueResult::Failed(EnqueueError::Closed),
            Some(JournalEnqueueResult::NotConfigured) | None => JournalEnqueueResult::NotConfigured,
        };
        Ok(FeedIngestResult { apply, journal, persistence })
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
            persistence: self.persistence.snapshot(),
        }
    }

    pub fn journal_stats(&self) -> Option<QueueStats> { self.journal.as_ref().and_then(|sink| sink.queue_stats()) }

}
