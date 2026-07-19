//! Explicit, caller-owned orchestration for public market-data subscriptions.
//!
//! This module intentionally does not connect sockets or spawn tasks.  A runtime
//! calls one step at a time: refresh metadata, apply the resulting desired set,
//! acknowledge websocket responses, and schedule reconnects when a transport
//! disconnects or stalls.

use crate::config::{ReconnectBackoff, FeedConfig};
use crate::metrics::FeedMetrics;
use crate::refresh::{MetadataRefreshCoordinator, MetadataRefreshOutcome};
use hip3_feed_ws::{RefreshReport, SessionEvent, SessionError, SubscriptionSession, SubscriptionTransport};
use hip3_types::SubscriptionKey;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

use hip3_feed_ws::LiveWebSocketConfig;

/// Split the complete desired universe into the two independently owned
/// websocket slots. The predicates are complementary, so a key can never be
/// emitted to both transports.
pub fn partition_subscriptions(
    desired: &BTreeSet<SubscriptionKey>,
) -> (BTreeSet<SubscriptionKey>, BTreeSet<SubscriptionKey>) {
    let mut global = BTreeSet::new();
    let mut market = BTreeSet::new();
    for key in desired {
        if key.market.is_none() {
            global.insert(key.clone());
        } else {
            market.insert(key.clone());
        }
    }
    (global, market)
}

/// A cancellation handle for caller-owned orchestration loops.
///
/// Cloning this value is safe: cancellation is an atomic state transition and
/// does not create a task or otherwise take ownership of a runtime.
#[derive(Clone, Debug, Default)]
pub struct OrchestrationCancellation(Arc<AtomicBool>);

impl OrchestrationCancellation {
    pub fn new() -> Self { Self::default() }
    pub fn cancel(&self) { self.0.store(true, Ordering::Release); }
    pub fn is_cancelled(&self) -> bool { self.0.load(Ordering::Acquire) }
    pub fn cancelled(&self) -> bool { self.is_cancelled() }
}

/// Snapshot of desired, acknowledged, and pending transport state.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SubscriptionDelta {
    pub desired: BTreeSet<SubscriptionKey>,
    pub acknowledged: BTreeSet<SubscriptionKey>,
    pub pending: BTreeSet<SubscriptionKey>,
    pub pending_subscribe: BTreeSet<SubscriptionKey>,
    pub pending_unsubscribe: BTreeSet<SubscriptionKey>,
}

impl SubscriptionDelta {
    pub fn desired_delta(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn acknowledged_delta(&self) -> &BTreeSet<SubscriptionKey> { &self.acknowledged }
    pub fn pending_delta(&self) -> &BTreeSet<SubscriptionKey> { &self.pending }
    pub fn is_converged(&self) -> bool { self.pending.is_empty() && self.desired == self.acknowledged }
}

/// The result of one explicit metadata or reconnect step.
#[derive(Clone, Debug)]
pub struct OrchestrationReport {
    /// Metadata result. A stale result retains the last valid snapshot.
    pub refresh: Option<MetadataRefreshOutcome>,
    /// Requests emitted by the subscription session during this step.
    pub sent: RefreshReport,
    /// State after emitted requests and any prior acknowledgements.
    pub subscriptions: SubscriptionDelta,
    /// Whether this step observed a failed/stale metadata attempt.
    pub stale: bool,
}

impl OrchestrationReport {
    pub fn desired(&self) -> &BTreeSet<SubscriptionKey> { &self.subscriptions.desired }
    pub fn acknowledged(&self) -> &BTreeSet<SubscriptionKey> { &self.subscriptions.acknowledged }
    pub fn pending(&self) -> &BTreeSet<SubscriptionKey> { &self.subscriptions.pending }
    pub fn is_converged(&self) -> bool { self.subscriptions.is_converged() }
    pub fn subscribe_delta(&self) -> &BTreeSet<SubscriptionKey> { &self.subscriptions.pending_subscribe }
    pub fn unsubscribe_delta(&self) -> &BTreeSet<SubscriptionKey> { &self.subscriptions.pending_unsubscribe }
}

/// A bounded reconnect instruction for the caller that owns transport I/O.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconnectPlan {
    pub config: LiveWebSocketConfig,
    pub delay: Duration,
    /// One-based reconnect attempt number.
    pub attempt: u32,
    /// The complete desired set, not merely the last refresh delta.
    pub desired: BTreeSet<SubscriptionKey>,
}

impl ReconnectPlan {
    pub fn subscriptions(&self) -> &BTreeSet<SubscriptionKey> { &self.desired }
    pub fn is_immediate(&self) -> bool { self.delay.is_zero() }
}

#[derive(Debug, Error)]
pub enum OrchestrationError {
    #[error("feed orchestration was cancelled")]
    Cancelled,
    #[error("subscription session failed: {0}")]
    Session(#[from] SessionError),
}

/// Owns refresh and subscription state while leaving network I/O to its caller.
///
/// `D` is the metadata transport used by [`MetadataRefreshCoordinator`], and
/// `T` is a synchronous websocket request transport used by
/// [`SubscriptionSession`].  This split keeps every operation step-based and
/// makes reconnect behavior deterministic in tests and in binaries.
pub struct FeedOrchestrator<D, T> {
    coordinator: MetadataRefreshCoordinator<D>,
    session: SubscriptionSession<T>,
    websocket: LiveWebSocketConfig,
    backoff: ReconnectBackoff,
    metrics: FeedMetrics,
    cancellation: OrchestrationCancellation,
    reconnect_attempt: u32,
    stalls: Arc<AtomicU64>,
}

/// Configuration for one caller-owned orchestrator.
#[derive(Clone)]
pub struct OrchestratorConfig {
    pub websocket: LiveWebSocketConfig,
    pub reconnect_backoff: ReconnectBackoff,
    pub metrics: FeedMetrics,
}

impl Default for OrchestratorConfig {
    fn default() -> Self {
        Self {
            websocket: LiveWebSocketConfig::default(),
            reconnect_backoff: ReconnectBackoff::default(),
            metrics: FeedMetrics::new(),
        }
    }
}

impl OrchestratorConfig {
    pub fn new(websocket: LiveWebSocketConfig) -> Self {
        Self { websocket, ..Self::default() }
    }

    pub fn from_feed_config(config: &FeedConfig, metrics: FeedMetrics) -> Self {
        let mut websocket = LiveWebSocketConfig::url(config.feed_ws_url.clone());
        websocket.request_min_interval = config.ws_request_min_interval;
        websocket.request_burst = config.ws_request_burst;
        Self {
            websocket,
            reconnect_backoff: config.reconnect_backoff,
            metrics,
        }
    }
}

impl<D, T> FeedOrchestrator<D, T>
where
    D: crate::metadata::InfoTransport,

    T: SubscriptionTransport,
{
    pub fn new(
        coordinator: MetadataRefreshCoordinator<D>,
        session: SubscriptionSession<T>,
        websocket: LiveWebSocketConfig,
    ) -> Self {
        Self::with_options(coordinator, session, websocket, ReconnectBackoff::default(), FeedMetrics::new())
    }

    pub fn with_config(
        coordinator: MetadataRefreshCoordinator<D>,
        session: SubscriptionSession<T>,
        config: OrchestratorConfig,
    ) -> Self {
        Self::with_options(coordinator, session, config.websocket, config.reconnect_backoff, config.metrics)
    }


    pub fn with_options(
        coordinator: MetadataRefreshCoordinator<D>,
        session: SubscriptionSession<T>,
        websocket: LiveWebSocketConfig,
        backoff: ReconnectBackoff,
        metrics: FeedMetrics,
    ) -> Self {
        Self {
            coordinator,
            session,
            websocket,
            backoff,
            metrics,
            cancellation: OrchestrationCancellation::new(),
            reconnect_attempt: 0,
            stalls: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Construct using process configuration while retaining explicit state.
    pub fn from_config(
        coordinator: MetadataRefreshCoordinator<D>,
        session: SubscriptionSession<T>,
        config: &FeedConfig,
        metrics: FeedMetrics,
    ) -> Self {
        let mut websocket = LiveWebSocketConfig::url(config.feed_ws_url.clone());
        websocket.request_min_interval = config.ws_request_min_interval;
        websocket.request_burst = config.ws_request_burst;
        Self::with_options(coordinator, session, websocket, config.reconnect_backoff, metrics)
    }
    pub fn coordinator_mut(&mut self) -> &mut MetadataRefreshCoordinator<D> { &mut self.coordinator }
    pub fn session(&self) -> &SubscriptionSession<T> { &self.session }
    pub fn session_mut(&mut self) -> &mut SubscriptionSession<T> { &mut self.session }
    pub fn websocket_config(&self) -> &LiveWebSocketConfig { &self.websocket }
    pub fn backoff(&self) -> ReconnectBackoff { self.backoff }
    pub fn metrics(&self) -> &FeedMetrics { &self.metrics }
    pub fn cancellation(&self) -> OrchestrationCancellation { self.cancellation.clone() }
    pub fn reconnect_attempt(&self) -> u32 { self.reconnect_attempt }
    pub fn stall_count(&self) -> u64 { self.stalls.load(Ordering::Relaxed) }

    pub fn cancel(&self) { self.cancellation.cancel(); }
    pub fn is_cancelled(&self) -> bool { self.cancellation.is_cancelled() }

    /// Discover the complete universe and emit the initial subscription set.
    pub async fn initial_discovery(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.refresh_step().await
    }

    pub async fn initial_refresh(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.initial_discovery().await
    }

    /// Refresh metadata and reconcile add/remove deltas without losing the
    /// prior valid registry when discovery fails.
    pub async fn refresh_step(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.check_cancelled()?;
        let outcome = self.coordinator.refresh().await;
        let stale = outcome.stale;
        // A failed outcome intentionally has no snapshot change. Do not call
        // reconcile in that case: the session's last-valid desired set stays
        // intact and can continue receiving data.
        if outcome.error.is_none() {
            if let Some(snapshot) = outcome.snapshot.as_ref() {
                self.session.reconcile(&snapshot.registry);
            }
        }
        let sent = self.session.refresh()?;
        self.update_pending_metric();
        Ok(self.report(Some(outcome), sent, stale))
    }

    pub async fn refresh(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.refresh_step().await
    }

    /// Handle a subscription acknowledgement/rejection from the transport.
    pub fn handle_subscription_response(&mut self, text: &str) -> Result<SessionEvent, OrchestrationError> {
        self.check_cancelled()?;
        let event = self.session.handle_message(text)?;
        match &event {
            SessionEvent::Acknowledged(_) => self.metrics.record_subscription_ack(),
            SessionEvent::Rejected { .. } => self.metrics.record_subscription_reject(),
            SessionEvent::Ignored | SessionEvent::Unsubscribed(_) => {}
        }
        self.update_pending_metric();
        Ok(event)
    }

    pub fn on_subscription_response(&mut self, text: &str) -> Result<SessionEvent, OrchestrationError> {
        self.handle_subscription_response(text)
    }

    /// Mark transport state unavailable and return a bounded reconnect plan.
    /// Desired subscriptions survive; acknowledgements and in-flight requests
    /// are cleared before the caller reconnects.
    pub fn on_disconnect(&mut self) -> ReconnectPlan {
        self.session.prepare_reconnect();
        self.update_pending_metric();
        self.schedule_reconnect()
    }

    pub fn disconnect(&mut self) -> ReconnectPlan { self.on_disconnect() }

    /// A stall has the same transport semantics as a disconnect, but is also
    /// counted locally so health reporting can distinguish the trigger.
    pub fn on_stall(&mut self) -> ReconnectPlan {
        self.stalls.fetch_add(1, Ordering::Relaxed);
        self.on_disconnect()
    }

    pub fn stall(&mut self) -> ReconnectPlan { self.on_stall() }

    /// Emit the complete desired set after a caller has re-established a
    /// websocket. This never sends only the latest metadata delta.
    pub fn reconnect_step(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.check_cancelled()?;
        self.session.prepare_resubscribe();
        let sent = self.session.refresh()?;
        self.reconnect_attempt = 0;
        self.update_pending_metric();
        Ok(self.report(None, sent, false))
    }

    pub fn reconnect(&mut self) -> Result<OrchestrationReport, OrchestrationError> { self.reconnect_step() }
    pub fn resubscribe(&mut self) -> Result<OrchestrationReport, OrchestrationError> { self.reconnect_step() }

    /// Complete a previously scheduled plan without clearing state again.
    pub fn complete_reconnect(&mut self) -> Result<OrchestrationReport, OrchestrationError> {
        self.check_cancelled()?;
        let sent = self.session.refresh()?;
        self.reconnect_attempt = 0;
        self.update_pending_metric();
        Ok(self.report(None, sent, false))
    }

    pub fn next_reconnect_delay(&self) -> Duration {
        delay_for(self.backoff, self.reconnect_attempt)
    }

    fn schedule_reconnect(&mut self) -> ReconnectPlan {
        self.metrics.record_reconnect();
        let attempt = self.reconnect_attempt.saturating_add(1);
        let delay = delay_for(self.backoff, self.reconnect_attempt);
        self.reconnect_attempt = attempt;
        ReconnectPlan { config: self.websocket.clone(), delay, attempt, desired: self.session.desired().clone() }
    }

    fn report(&self, refresh: Option<MetadataRefreshOutcome>, sent: RefreshReport, stale: bool) -> OrchestrationReport {
        OrchestrationReport { refresh, sent, subscriptions: self.subscription_delta(), stale }
    }

    fn subscription_delta(&self) -> SubscriptionDelta {
        SubscriptionDelta {
            desired: self.session.desired().clone(),
            acknowledged: self.session.acknowledged().clone(),
            pending: self.session.pending(),
            pending_subscribe: self.session.pending_subscriptions(),
            pending_unsubscribe: self.session.pending_unsubscriptions(),
        }
    }

    fn update_pending_metric(&self) { self.metrics.set_subscription_pending(self.session.pending().len() as u64); }
    fn check_cancelled(&self) -> Result<(), OrchestrationError> {
        if self.is_cancelled() { Err(OrchestrationError::Cancelled) } else { Ok(()) }
    }
}

fn delay_for(backoff: ReconnectBackoff, attempt: u32) -> Duration {
    let shift = attempt.min(31);
    let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    backoff.initial.checked_mul(multiplier).unwrap_or(backoff.max).min(backoff.max)
}

/// Descriptive aliases for callers that use the refresh/reconnect terminology.
pub type MarketDataOrchestrator<D, T> = FeedOrchestrator<D, T>;
pub type RefreshReconnectOrchestrator<D, T> = FeedOrchestrator<D, T>;
pub type Orchestrator<D, T> = FeedOrchestrator<D, T>;
