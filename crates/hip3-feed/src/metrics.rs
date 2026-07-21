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
    /// Deliberately filtered or ignored wire items (for example, symbols
    /// outside the configured registry).
    filtered_events: AtomicU64,
    /// Genuine unknown-symbol failures, when a caller can distinguish them
    /// from expected filtering.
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
    feed_connections_active: AtomicU64,
    feed_connections_rejected: AtomicU64,
    health_connections_active: AtomicU64,
    health_connections_rejected: AtomicU64,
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
    /// Deliberately filtered or ignored wire items.
    pub filtered_events: u64,
    /// Genuine unknown-symbol failures, when distinguishable from filtering.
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
    pub feed_connections_active: u64,
    pub feed_connections_rejected: u64,
    pub health_connections_active: u64,
    pub health_connections_rejected: u64,
}

impl MetricsSnapshot {
    /// Render the snapshot in the Prometheus text exposition format.
    ///
    /// Names are intentionally stable and contain no market, URL, or credential
    /// labels so this endpoint is safe to expose to a local scraper.
    pub fn render_prometheus(&self) -> String {
        use std::fmt::Write;
        let mut output = String::with_capacity(1024);
        const METRICS: &[(&str, &str)] = &[
            ("decoded_events_total", "Decoded websocket frames"),
            ("normalized_events_total", "Normalized feed events"),
            ("filtered_events_total", "Expected filtered or ignored events"),
            ("unknown_symbols_total", "Genuine unresolved symbol failures"),
            ("malformed_payloads_total", "Malformed websocket payloads"),
            ("subscription_acks_total", "Subscription acknowledgements"),
            ("subscription_rejects_total", "Rejected subscriptions"),
            ("subscription_pending", "Subscriptions awaiting acknowledgement"),
            ("reconnects_total", "Websocket reconnects"),
            ("event_age_ms", "Most recent event age in milliseconds"),
            ("max_event_age_ms", "Maximum observed event age in milliseconds"),
            ("journal_queue_drops_total", "Journal queue drops"),
            ("journal_writes_total", "Journal writes"),
            ("fanout_drops_total", "Fanout drops"),
            ("fanout_lag_ms", "Most recent fanout lag in milliseconds"),
            ("max_fanout_lag_ms", "Maximum observed fanout lag in milliseconds"),
            ("feed_connections_active", "Active feed TCP client connections"),
            ("feed_connections_rejected_total", "Feed TCP connections rejected at admission"),
            ("health_connections_active", "Active health HTTP client connections"),
            ("health_connections_rejected_total", "Health HTTP connections rejected at admission"),
        ];
        let values = [
            self.decoded_events,
            self.normalized_events,
            self.filtered_events,
            self.unknown_symbols,
            self.malformed_payloads,
            self.subscription_acks,
            self.subscription_rejects,
            self.subscription_pending,
            self.reconnects,
            self.event_age_ms,
            self.max_event_age_ms,
            self.journal_queue_drops,
            self.journal_writes,
            self.fanout_drops,
            self.fanout_lag_ms,
            self.max_fanout_lag_ms,
            self.feed_connections_active,
            self.feed_connections_rejected,
            self.health_connections_active,
            self.health_connections_rejected,
        ];
        for ((name, help), value) in METRICS.iter().zip(values) {
            let _ = writeln!(output, "# HELP hip3_feed_{name} {help}");
            let _ = writeln!(output, "# TYPE hip3_feed_{name} {}", if name.ends_with("_total") { "counter" } else { "gauge" });
            let _ = writeln!(output, "hip3_feed_{name} {value}");
        }
        output
    }
}

impl FeedMetrics {
    /// Render the current point-in-time values for a Prometheus scraper.
    pub fn render_prometheus(&self) -> String { self.snapshot().render_prometheus() }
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
            filtered_events: load(&self.counters.filtered_events),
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
            feed_connections_active: load(&self.counters.feed_connections_active),
            feed_connections_rejected: load(&self.counters.feed_connections_rejected),
            health_connections_active: load(&self.counters.health_connections_active),
            health_connections_rejected: load(&self.counters.health_connections_rejected),
        }
    }

    pub fn record_decoded_event(&self) { increment(&self.counters.decoded_events); }
    pub fn record_decoded(&self) { self.record_decoded_event(); }
    pub fn inc_decoded_events(&self) { self.record_decoded_event(); }

    pub fn record_normalized_event(&self) { increment(&self.counters.normalized_events); }
    pub fn record_normalized(&self) { self.record_normalized_event(); }
    pub fn inc_normalized_events(&self) { self.record_normalized_event(); }
    pub fn record_filtered_event(&self) { increment(&self.counters.filtered_events); }
    pub fn record_filtered_events(&self, count: u64) { self.counters.filtered_events.fetch_add(count, Ordering::Relaxed); }
    pub fn inc_filtered_events(&self) { self.record_filtered_event(); }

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

    pub fn set_feed_connections_active(&self, active: u64) {
        self.counters.feed_connections_active.store(active, Ordering::Relaxed);
    }

    pub fn record_feed_connection_rejected(&self) {
        increment(&self.counters.feed_connections_rejected);
    }

    pub fn set_health_connections_active(&self, active: u64) {
        self.counters.health_connections_active.store(active, Ordering::Relaxed);
    }

    pub fn record_health_connection_rejected(&self) {
        increment(&self.counters.health_connections_rejected);
    }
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

#[cfg(test)]
mod tests {
    use super::FeedMetrics;

    #[test]
    fn prometheus_rendering_is_stable_and_escapes_no_runtime_data() {
        let metrics = FeedMetrics::new();
        metrics.record_decoded_event();
        metrics.record_reconnect();
        metrics.set_subscription_pending(2);
        let rendered = metrics.render_prometheus();
        assert!(rendered.contains("# TYPE hip3_feed_decoded_events_total counter"));
        assert!(rendered.contains("hip3_feed_decoded_events_total 1"));
        assert!(rendered.contains("hip3_feed_subscription_pending 2"));
        assert!(rendered.contains("hip3_feed_reconnects_total 1"));
        assert!(!rendered.contains("wss://"));
    }

    #[test]
    fn filtered_events_are_separate_from_unknown_symbols() {
        let metrics = FeedMetrics::new();
        metrics.record_filtered_event();
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.filtered_events, 1);
        assert_eq!(snapshot.unknown_symbols, 0);
        assert!(metrics.render_prometheus().contains("hip3_feed_filtered_events_total 1"));
    }
}
