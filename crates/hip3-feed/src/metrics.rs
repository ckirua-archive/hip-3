//! Synchronous, transport-neutral feed counters.
//!
//! `FeedMetrics` contains no runtime handles and performs only atomic counter
//! updates. A websocket decoder, normalizer, journal sink, or fanout writer can
//! share one instance without coupling those layers to one another.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct Counters {
    decoded_events: AtomicU64,
    normalized_events: AtomicU64,
    unknown_symbols: AtomicU64,
    malformed_payloads: AtomicU64,
    subscription_acks: AtomicU64,
    subscription_rejects: AtomicU64,
    subscription_pending: AtomicU64,
    reconnects: AtomicU64,
    event_age_ms: AtomicU64,
    max_event_age_ms: AtomicU64,
    journal_queue_drops: AtomicU64,
    journal_writes: AtomicU64,
    fanout_drops: AtomicU64,
    fanout_lag_ms: AtomicU64,
    max_fanout_lag_ms: AtomicU64,
}

/// Shared metrics handle. Every operation is synchronous and non-blocking.
#[derive(Clone, Default)]
pub struct FeedMetrics {
    counters: Arc<Counters>,
}

/// Point-in-time metrics suitable for health endpoints or logs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetricsSnapshot {
    pub decoded_events: u64,
    pub normalized_events: u64,
    pub unknown_symbols: u64,
    pub malformed_payloads: u64,
    pub subscription_acks: u64,
    pub subscription_rejects: u64,
    pub subscription_pending: u64,
    pub reconnects: u64,
    /// Most recently observed event age in milliseconds.
    pub event_age_ms: u64,
    /// Highest event age observed since this handle was created.
    pub max_event_age_ms: u64,
    pub journal_queue_drops: u64,
    pub journal_writes: u64,
    pub fanout_drops: u64,
    /// Most recently observed fanout lag in milliseconds.
    pub fanout_lag_ms: u64,
    pub max_fanout_lag_ms: u64,
}

/// Descriptive aliases for callers exposing a counter/snapshot API.
pub type FeedMetricsSnapshot = MetricsSnapshot;
pub type HealthMetrics = FeedMetrics;
pub type HealthMetricsSnapshot = MetricsSnapshot;

impl FeedMetrics {
    pub fn new() -> Self { Self::default() }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        MetricsSnapshot {
            decoded_events: load(&self.counters.decoded_events),
            normalized_events: load(&self.counters.normalized_events),
            unknown_symbols: load(&self.counters.unknown_symbols),
            malformed_payloads: load(&self.counters.malformed_payloads),
            subscription_acks: load(&self.counters.subscription_acks),
            subscription_rejects: load(&self.counters.subscription_rejects),
            subscription_pending: load(&self.counters.subscription_pending),
            reconnects: load(&self.counters.reconnects),
            event_age_ms: load(&self.counters.event_age_ms),
            max_event_age_ms: load(&self.counters.max_event_age_ms),
            journal_queue_drops: load(&self.counters.journal_queue_drops),
            journal_writes: load(&self.counters.journal_writes),
            fanout_drops: load(&self.counters.fanout_drops),
            fanout_lag_ms: load(&self.counters.fanout_lag_ms),
            max_fanout_lag_ms: load(&self.counters.max_fanout_lag_ms),
        }
    }

    pub fn record_decoded_event(&self) { increment(&self.counters.decoded_events); }
    pub fn record_decoded(&self) { self.record_decoded_event(); }
    pub fn inc_decoded_events(&self) { self.record_decoded_event(); }

    pub fn record_normalized_event(&self) { increment(&self.counters.normalized_events); }
    pub fn record_normalized(&self) { self.record_normalized_event(); }
    pub fn inc_normalized_events(&self) { self.record_normalized_event(); }

    pub fn record_unknown_symbol(&self) { increment(&self.counters.unknown_symbols); }
    pub fn record_unknown_symbols(&self, count: u64) { self.counters.unknown_symbols.fetch_add(count, Ordering::Relaxed); }
    pub fn inc_unknown_symbols(&self) { self.record_unknown_symbol(); }

    pub fn record_malformed_payload(&self) { increment(&self.counters.malformed_payloads); }
    pub fn record_malformed(&self) { self.record_malformed_payload(); }
    pub fn inc_malformed_payloads(&self) { self.record_malformed_payload(); }

    pub fn record_subscription_ack(&self) { increment(&self.counters.subscription_acks); }
    pub fn record_subscription_acknowledged(&self) { self.record_subscription_ack(); }
    pub fn inc_subscription_acks(&self) { self.record_subscription_ack(); }

    pub fn record_subscription_reject(&self) { increment(&self.counters.subscription_rejects); }
    pub fn record_subscription_rejection(&self) { self.record_subscription_reject(); }
    pub fn inc_subscription_rejects(&self) { self.record_subscription_reject(); }

    /// Set the number of subscriptions currently awaiting an acknowledgement.
    pub fn set_subscription_pending(&self, pending: u64) { self.counters.subscription_pending.store(pending, Ordering::Relaxed); }
    pub fn subscription_pending(&self) -> u64 { self.counters.subscription_pending.load(Ordering::Relaxed) }

    pub fn record_reconnect(&self) { increment(&self.counters.reconnects); }
    pub fn inc_reconnects(&self) { self.record_reconnect(); }

    /// Record an age observation. The latest value is retained while the
    /// maximum is monotonic, making both live and diagnostic health useful.
    pub fn record_event_age_ms(&self, age_ms: u64) {
        self.counters.event_age_ms.store(age_ms, Ordering::Relaxed);
        max(&self.counters.max_event_age_ms, age_ms);
    }
    pub fn record_event_age(&self, age: Duration) { self.record_event_age_ms(age.as_millis().min(u64::MAX as u128) as u64); }
    pub fn set_event_age_ms(&self, age_ms: u64) { self.record_event_age_ms(age_ms); }

    pub fn record_journal_queue_drop(&self) { increment(&self.counters.journal_queue_drops); }
    pub fn record_journal_queue_drops(&self, count: u64) { self.counters.journal_queue_drops.fetch_add(count, Ordering::Relaxed); }
    pub fn inc_journal_queue_drops(&self) { self.record_journal_queue_drop(); }

    pub fn record_journal_write(&self) { increment(&self.counters.journal_writes); }
    pub fn record_journal_writes(&self, count: u64) { self.counters.journal_writes.fetch_add(count, Ordering::Relaxed); }
    pub fn inc_journal_writes(&self) { self.record_journal_write(); }

    pub fn record_fanout_drop(&self) { increment(&self.counters.fanout_drops); }
    pub fn record_fanout_drops(&self, count: u64) { self.counters.fanout_drops.fetch_add(count, Ordering::Relaxed); }
    pub fn inc_fanout_drops(&self) { self.record_fanout_drop(); }

    pub fn record_fanout_lag_ms(&self, lag_ms: u64) {
        self.counters.fanout_lag_ms.store(lag_ms, Ordering::Relaxed);
        max(&self.counters.max_fanout_lag_ms, lag_ms);
    }
    pub fn record_fanout_lag(&self, lag: Duration) { self.record_fanout_lag_ms(lag.as_millis().min(u64::MAX as u128) as u64); }
    pub fn set_fanout_lag_ms(&self, lag_ms: u64) { self.record_fanout_lag_ms(lag_ms); }
}

fn increment(counter: &AtomicU64) { counter.fetch_add(1, Ordering::Relaxed); }

fn max(counter: &AtomicU64, value: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    while current < value {
        match counter.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}
