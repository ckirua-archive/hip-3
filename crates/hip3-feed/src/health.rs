//! Synchronous feed health and stall evaluation.
//!
//! This module deliberately only evaluates a caller-provided observation.  It
//! does not own a socket, spawn a task, or mutate any of the feed's state.

use crate::core::{FeedHealth, MarketTimestamps};
use hip3_types::{MarketKey, SubscriptionKey, SubscriptionState};
use std::collections::{BTreeMap, BTreeSet};

/// Thresholds used by [`FeedHealthMonitor`].  A zero threshold disables the
/// corresponding limit, except `max_event_age_ms`, where zero means that every
/// channel with an event is immediately stale.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthThresholds {
    /// Maximum age of an event for a subscribed channel. `None` means no
    /// event has been observed and is always considered unhealthy when the
    /// channel is desired.
    pub max_event_age_ms: u64,
    /// Maximum number of desired subscriptions which are not acknowledged.
    pub max_pending_subscriptions: usize,
    /// Maximum reconnect count in the observed process lifetime.
    pub max_reconnects: u64,
    /// Maximum subscription rejection count in the observed process lifetime.
    pub max_subscription_rejections: u64,
    /// Maximum number of frames waiting in the journal queue. Zero disables
    /// the queue-depth check.
    pub max_journal_queue_len: usize,
    /// Maximum journal drops in the observed process lifetime.
    pub max_journal_drops: u64,
    /// Maximum fanout lag, in milliseconds. Zero disables the lag check.
    pub max_fanout_lag_ms: u64,
    /// Maximum fanout drops in the observed process lifetime.
    pub max_fanout_drops: u64,
    /// Maximum unknown-market events in the feed core.
    pub max_unknown_market_events: u64,
    /// Maximum sequence gaps observed by the feed core.
    pub max_sequence_gaps: u64,
    /// Maximum books currently requiring a recovery snapshot.
    pub max_stale_symbols: usize,
}

/// Process-level startup gates used by the HTTP readiness endpoint.
///
/// Liveness is deliberately independent of these gates: a process can be
/// alive while metadata discovery or websocket subscriptions are recovering.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadinessState {
    pub startup_complete: bool,
    pub metadata_ready: bool,
    pub subscriptions_ready: bool,
    pub last_error: Option<String>,
}

impl ReadinessState {
    pub fn ready(&self) -> bool {
        self.startup_complete && self.metadata_ready && self.subscriptions_ready
    }

    pub fn reasons(&self) -> Vec<&'static str> {
        let mut reasons = Vec::new();
        if !self.startup_complete {
            reasons.push("startup");
        }
        if !self.metadata_ready {
            reasons.push("metadata");
        }
        if !self.subscriptions_ready {
            reasons.push("subscriptions");
        }
        reasons
    }
}

impl Default for HealthThresholds {
    fn default() -> Self {
        Self {
            max_event_age_ms: 30_000,
            max_pending_subscriptions: 0,
            max_reconnects: u64::MAX,
            max_subscription_rejections: 0,
            max_journal_queue_len: 0,
            max_journal_drops: 0,
            max_fanout_lag_ms: 0,
            max_fanout_drops: 0,
            max_unknown_market_events: 0,
            max_sequence_gaps: 0,
            max_stale_symbols: 0,
        }
    }
}

/// Counters supplied by a journal producer/writer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JournalHealth {
    pub queue_len: usize,
    pub queue_capacity: usize,
    pub dropped: u64,
}

/// Counters supplied by a fanout layer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FanoutHealth {
    pub lag_ms: u64,
    pub dropped: u64,
}

/// A timestamp set used to evaluate channel and market stalls.
///
/// Channel timestamps take precedence over market timestamps.  This permits a
/// caller to distinguish (for example) a live trades channel from a quiet book
/// channel for the same market.  Market timestamps are useful as a fallback
/// when the core only exposes its per-market clock.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventTimestamps {
    pub channels: BTreeMap<SubscriptionKey, u64>,
    pub markets: BTreeMap<MarketKey, MarketTimestamps>,
}

impl EventTimestamps {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_channel(&mut self, key: SubscriptionKey, received_at_ms: u64) {
        self.channels
            .entry(key)
            .and_modify(|old| *old = (*old).max(received_at_ms))
            .or_insert(received_at_ms);
    }

    pub fn record_market(&mut self, market: MarketKey, timestamp: MarketTimestamps) {
        self.markets
            .entry(market)
            .and_modify(|old| {
                if timestamp.latest_received_at_ms > old.latest_received_at_ms {
                    *old = timestamp;
                }
            })
            .or_insert(timestamp);
    }

    fn last_event_at(&self, key: &SubscriptionKey) -> Option<u64> {
        self.channels.get(key).copied().or_else(|| {
            key.market
                .as_ref()
                .and_then(|market| self.markets.get(market))
                .map(|timestamp| timestamp.latest_received_at_ms)
        })
    }
}

/// Everything needed for one deterministic health evaluation.
#[derive(Clone, Debug, PartialEq)]
pub struct HealthObservation {
    pub now_ms: u64,
    pub feed: FeedHealth,
    pub subscriptions: SubscriptionState,
    pub timestamps: EventTimestamps,
    pub reconnect_count: u64,
    pub subscription_rejection_count: u64,
    pub journal: JournalHealth,
    pub fanout: FanoutHealth,
}

impl HealthObservation {
    pub fn new(now_ms: u64, feed: FeedHealth, subscriptions: SubscriptionState) -> Self {
        Self {
            now_ms,
            feed,
            subscriptions,
            timestamps: EventTimestamps::default(),
            reconnect_count: 0,
            subscription_rejection_count: 0,
            journal: JournalHealth::default(),
            fanout: FanoutHealth::default(),
        }
    }

    pub fn from_subscription_state(
        now_ms: u64,
        feed: FeedHealth,
        subscriptions: &SubscriptionState,
    ) -> Self {
        Self::new(now_ms, feed, subscriptions.clone())
    }
}

/// The reason a health evaluation is unhealthy.  Variants carry the measured
/// value and threshold so callers can expose useful diagnostics without
/// parsing text.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum UnhealthyReason {
    StaleChannel {
        key: SubscriptionKey,
        age_ms: Option<u64>,
        threshold_ms: u64,
    },
    SubscriptionsNotConverged {
        desired: usize,
        acknowledged: usize,
        pending: usize,
        threshold: usize,
    },
    ReconnectsExceeded { count: u64, threshold: u64 },
    SubscriptionRejectionsExceeded { count: u64, threshold: u64 },
    JournalQueueExceeded { len: usize, threshold: usize },
    JournalDropsExceeded { dropped: u64, threshold: u64 },
    FanoutLagExceeded { lag_ms: u64, threshold_ms: u64 },
    FanoutDropsExceeded { dropped: u64, threshold: u64 },
    UnknownMarketEventsExceeded { count: u64, threshold: u64 },
    SequenceGapsExceeded { count: u64, threshold: u64 },
    StaleSymbolsExceeded { count: usize, threshold: usize },
}

/// Per-subscription event age in the evaluated snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelHealth {
    pub last_event_at_ms: Option<u64>,
    pub age_ms: Option<u64>,
}

/// Stable, side-effect-free output of a health evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub now_ms: u64,
    pub feed: FeedHealth,
    pub desired_subscriptions: usize,
    pub acknowledged_subscriptions: usize,
    pub pending_subscriptions: BTreeSet<SubscriptionKey>,
    pub channel_health: BTreeMap<SubscriptionKey, ChannelHealth>,
    pub reconnect_count: u64,
    pub subscription_rejection_count: u64,
    pub journal: JournalHealth,
    pub fanout: FanoutHealth,
    pub healthy: bool,
    pub unhealthy_reasons: Vec<UnhealthyReason>,
}

impl HealthSnapshot {
    pub fn is_healthy(&self) -> bool {
        self.healthy
    }

    pub fn reasons(&self) -> &[UnhealthyReason] {
        &self.unhealthy_reasons
    }

    pub fn stale_channel_count(&self) -> usize {
        self.unhealthy_reasons
            .iter()
            .filter(|reason| matches!(reason, UnhealthyReason::StaleChannel { .. }))
            .count()
    }

    pub fn pending_subscription_count(&self) -> usize {
        self.pending_subscriptions.len()
    }
}

/// Configured synchronous evaluator. Reusing one is cheap and guarantees the
/// same thresholds are used by each periodic runtime check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedHealthMonitor {
    thresholds: HealthThresholds,
}

impl FeedHealthMonitor {
    pub fn new(thresholds: HealthThresholds) -> Self {
        Self { thresholds }
    }

    pub fn thresholds(&self) -> &HealthThresholds {
        &self.thresholds
    }

    pub fn evaluate(&self, observation: &HealthObservation) -> HealthSnapshot {
        evaluate_health(observation, &self.thresholds)
    }

    pub fn snapshot(&self, observation: &HealthObservation) -> HealthSnapshot {
        self.evaluate(observation)
    }
}

impl Default for FeedHealthMonitor {
    fn default() -> Self {
        Self::new(HealthThresholds::default())
    }
}
pub type FeedHealthThresholds = HealthThresholds;
pub type FeedHealthSnapshot = HealthSnapshot;
pub type HealthReason = UnhealthyReason;
pub type JournalCounters = JournalHealth;
pub type FanoutCounters = FanoutHealth;

/// Evaluate one observation without constructing a monitor.
pub fn evaluate_health(
    observation: &HealthObservation,
    thresholds: &HealthThresholds,
) -> HealthSnapshot {
    let desired = observation.subscriptions.desired();
    let acknowledged = observation.subscriptions.acknowledged();
    let pending: BTreeSet<_> = desired.symmetric_difference(acknowledged).cloned().collect();

    let mut channel_health = BTreeMap::new();
    let mut reasons = Vec::new();
    for key in desired {
        let last_event_at_ms = observation.timestamps.last_event_at(key);
        let age_ms = last_event_at_ms.map(|at| observation.now_ms.saturating_sub(at));
        let channel = ChannelHealth { last_event_at_ms, age_ms };
        if thresholds.max_event_age_ms == 0 || age_ms.is_none_or(|age| age > thresholds.max_event_age_ms) {
            reasons.push(UnhealthyReason::StaleChannel {
                key: key.clone(),
                age_ms,
                threshold_ms: thresholds.max_event_age_ms,
            });
        }
        channel_health.insert(key.clone(), channel);
    }

    if pending.len() > thresholds.max_pending_subscriptions {
        reasons.push(UnhealthyReason::SubscriptionsNotConverged {
            desired: desired.len(),
            acknowledged: acknowledged.len(),
            pending: pending.len(),
            threshold: thresholds.max_pending_subscriptions,
        });
    }
    if observation.reconnect_count > thresholds.max_reconnects {
        reasons.push(UnhealthyReason::ReconnectsExceeded {
            count: observation.reconnect_count,
            threshold: thresholds.max_reconnects,
        });
    }
    if observation.subscription_rejection_count > thresholds.max_subscription_rejections {
        reasons.push(UnhealthyReason::SubscriptionRejectionsExceeded {
            count: observation.subscription_rejection_count,
            threshold: thresholds.max_subscription_rejections,
        });
    }
    if thresholds.max_journal_queue_len > 0
        && observation.journal.queue_len > thresholds.max_journal_queue_len
    {
        reasons.push(UnhealthyReason::JournalQueueExceeded {
            len: observation.journal.queue_len,
            threshold: thresholds.max_journal_queue_len,
        });
    }
    if observation.journal.dropped > thresholds.max_journal_drops {
        reasons.push(UnhealthyReason::JournalDropsExceeded {
            dropped: observation.journal.dropped,
            threshold: thresholds.max_journal_drops,
        });
    }
    if thresholds.max_fanout_lag_ms > 0 && observation.fanout.lag_ms > thresholds.max_fanout_lag_ms {
        reasons.push(UnhealthyReason::FanoutLagExceeded {
            lag_ms: observation.fanout.lag_ms,
            threshold_ms: thresholds.max_fanout_lag_ms,
        });
    }
    if observation.fanout.dropped > thresholds.max_fanout_drops {
        reasons.push(UnhealthyReason::FanoutDropsExceeded {
            dropped: observation.fanout.dropped,
            threshold: thresholds.max_fanout_drops,
        });
    }
    if observation.feed.unknown_market_events > thresholds.max_unknown_market_events {
        reasons.push(UnhealthyReason::UnknownMarketEventsExceeded {
            count: observation.feed.unknown_market_events,
            threshold: thresholds.max_unknown_market_events,
        });
    }
    if observation.feed.sequence_gaps > thresholds.max_sequence_gaps {
        reasons.push(UnhealthyReason::SequenceGapsExceeded {
            count: observation.feed.sequence_gaps,
            threshold: thresholds.max_sequence_gaps,
        });
    }
    if observation.feed.stale_symbols > thresholds.max_stale_symbols {
        reasons.push(UnhealthyReason::StaleSymbolsExceeded {
            count: observation.feed.stale_symbols,
            threshold: thresholds.max_stale_symbols,
        });
    }

    HealthSnapshot {
        now_ms: observation.now_ms,
        feed: observation.feed.clone(),
        desired_subscriptions: desired.len(),
        acknowledged_subscriptions: acknowledged.len(),
        pending_subscriptions: pending,
        channel_health,
        reconnect_count: observation.reconnect_count,
        subscription_rejection_count: observation.subscription_rejection_count,
        journal: observation.journal,
        fanout: observation.fanout,
        healthy: reasons.is_empty(),
        unhealthy_reasons: reasons,
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::ReadinessState;

    #[test]
    fn readiness_requires_each_startup_gate() {
        let mut state = ReadinessState::default();
        assert!(!state.ready());
        assert_eq!(state.reasons(), ["startup", "metadata", "subscriptions"]);
        state.startup_complete = true;
        state.metadata_ready = true;
        assert!(!state.ready());
        assert_eq!(state.reasons(), ["subscriptions"]);
        state.subscriptions_ready = true;
        assert!(state.ready());
        assert!(state.reasons().is_empty());
    }
}
