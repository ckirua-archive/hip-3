use crate::error::MetadataError;
use crate::metadata::{MetadataDiscovery, MetadataSnapshot};
use hip3_types::{RegistryDiff, SubscriptionKey, SubscriptionState, Symbol, SymbolRegistry};
use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Notify;

/// The result of one metadata refresh attempt.
///
/// A failed attempt is reported as stale and retains the most recent valid
/// snapshot.  The `diff` and subscription deltas are empty for failed
/// attempts: callers can use [`MetadataRefreshCoordinator::subscriptions`] to
/// inspect pending work from an earlier successful refresh.
#[derive(Clone, Debug)]
pub struct MetadataRefreshOutcome {
    /// The most recent valid snapshot, including when this attempt failed.
    pub snapshot: Option<MetadataSnapshot>,
    /// The registry change observed by this successful attempt.
    pub diff: RegistryDiff,
    /// Symbols newly present in the registry.
    pub added_symbols: Vec<Symbol>,
    /// Symbols no longer present in the registry.
    pub removed_symbols: Vec<Symbol>,
    /// Subscription channels that should be sent after reconciliation.
    pub subscribe: Vec<SubscriptionKey>,
    /// Subscription channels that should be removed after reconciliation.
    pub unsubscribe: Vec<SubscriptionKey>,
    /// A human-readable discovery error, if this attempt failed.
    pub error: Option<String>,
    /// Whether the returned snapshot is stale because discovery failed.
    pub stale: bool,
}

impl MetadataRefreshOutcome {
    pub fn is_success(&self) -> bool {
        self.error.is_none()
    }

    pub fn is_stale(&self) -> bool {
        self.stale
    }

    pub fn subscribe_delta(&self) -> &[SubscriptionKey] {
        &self.subscribe
    }

    pub fn unsubscribe_delta(&self) -> &[SubscriptionKey] {
        &self.unsubscribe
    }
}

/// Alias retained for callers that refer to one refresh as a result.
pub type RefreshOutcome = MetadataRefreshOutcome;
/// Alias retained for callers that use the shorter coordinator name.
pub type RefreshCoordinator<T> = MetadataRefreshCoordinator<T>;

/// A cancellation handle for [`MetadataRefreshCoordinator::run_periodic`].
///
/// The handle is cloneable and deliberately does not spawn a task.  The owner
/// of a periodic loop controls its lifetime by calling [`Self::cancel`].
#[derive(Clone, Debug, Default)]
pub struct RefreshCancellation {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl RefreshCancellation {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    async fn cancelled(&self) {
        while !self.is_cancelled() {
            self.notify.notified().await;
        }
    }
}

/// Errors produced by the periodic loop itself.  Discovery errors are data in
/// [`MetadataRefreshOutcome`] and do not stop the loop.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum RefreshLoopError {
    #[error("metadata refresh interval must be greater than zero")]
    InvalidInterval,
}

/// Owns metadata discovery, the last valid snapshot, and subscription state.
///
/// Construction is side-effect free: the first network/fixture request only
/// occurs when [`Self::refresh`] (or the periodic loop) is explicitly called.
pub struct MetadataRefreshCoordinator<T> {
    discovery: MetadataDiscovery<T>,
    snapshot: Option<MetadataSnapshot>,
    subscriptions: SubscriptionState,
    stale: bool,
    last_error: Option<String>,
}

impl MetadataRefreshCoordinator<crate::metadata::FixtureTransport> {
    /// Construct a coordinator backed by deterministic metadata fixtures.
    pub fn from_fixtures(fixtures: crate::metadata::MetadataFixtures) -> Self {
        Self::new(MetadataDiscovery::from_fixtures(fixtures))
    }
}

impl<T: crate::metadata::InfoTransport> MetadataRefreshCoordinator<T> {
    pub fn new(discovery: MetadataDiscovery<T>) -> Self {
        Self {
            discovery,
            snapshot: None,
            subscriptions: SubscriptionState::new(),
            stale: false,
            last_error: None,
        }
    }

    pub fn with_subscription_state(
        discovery: MetadataDiscovery<T>,
        subscriptions: SubscriptionState,
    ) -> Self {
        Self {
            discovery,
            snapshot: None,
            subscriptions,
            stale: false,
            last_error: None,
        }
    }

    pub fn current_snapshot(&self) -> Option<&MetadataSnapshot> {
        self.snapshot.as_ref()
    }

    pub fn current_registry(&self) -> Option<&SymbolRegistry> {
        self.snapshot.as_ref().map(|snapshot| &snapshot.registry)
    }

    pub fn registry(&self) -> Option<&SymbolRegistry> {
        self.current_registry()
    }

    pub fn subscriptions(&self) -> &SubscriptionState {
        &self.subscriptions
    }

    pub fn subscription_state(&self) -> &SubscriptionState {
        &self.subscriptions
    }

    pub fn is_stale(&self) -> bool {
        self.stale
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Discover and atomically install a valid snapshot.
    ///
    /// Discovery errors (including incomplete metadata) leave both the
    /// snapshot and subscription state untouched.  Successful refreshes
    /// preserve symbol IDs from the previous registry, then reconcile desired
    /// subscriptions against the new registry.
    pub async fn refresh(&mut self) -> MetadataRefreshOutcome {
        let discovered = self.discovery.discover().await;
        match discovered {
            Ok(snapshot) => self.install(snapshot),
            Err(error) => self.failed(error),
        }
    }

    /// Explicit spelling for callers that distinguish a one-shot refresh from
    /// the periodic primitive.
    pub async fn refresh_once(&mut self) -> MetadataRefreshOutcome {
        self.refresh().await
    }

    fn install(&mut self, mut snapshot: MetadataSnapshot) -> MetadataRefreshOutcome {
        let previous_registry = self.snapshot.as_ref().map(|old| old.registry.clone());

        // Discovery builds a complete registry, but it has no prior registry
        // available for stable IDs. Re-normalize successful refreshes with the
        // prior metadata so insertion/removal of a HIP-3 market does not make
        // every unchanged symbol look changed.
        if let Some(previous) = previous_registry.as_ref() {
            match SymbolRegistry::from_metadata_with_previous(
                snapshot.symbols.clone(),
                Some(previous),
            ) {
                Ok(registry) => snapshot.registry = registry,
                Err(error) => return self.failed(MetadataError::Registry(error)),
            }
        }

        let diff = previous_registry
            .as_ref()
            .map(|old| SymbolRegistry::diff(old, &snapshot.registry))
            .unwrap_or_else(|| {
                RegistryDiff {
                    added: snapshot.registry.symbols().to_vec(),
                    ..RegistryDiff::default()
                }
            });
        let added_symbols = diff.added.clone();
        let removed_symbols = diff.removed.clone();

        self.subscriptions.reconcile(&snapshot.registry);
        let subscribe = self.subscriptions.subscribe_delta();
        let unsubscribe = self.subscriptions.unsubscribe_delta();
        self.snapshot = Some(snapshot);
        self.stale = false;
        self.last_error = None;

        MetadataRefreshOutcome {
            snapshot: self.snapshot.clone(),
            diff,
            added_symbols,
            removed_symbols,
            subscribe,
            unsubscribe,
            error: None,
            stale: false,
        }
    }

    fn failed(&mut self, error: MetadataError) -> MetadataRefreshOutcome {
        let message = error.to_string();
        self.stale = true;
        self.last_error = Some(message.clone());
        MetadataRefreshOutcome {
            snapshot: self.snapshot.clone(),
            diff: RegistryDiff::default(),
            added_symbols: Vec::new(),
            removed_symbols: Vec::new(),
            subscribe: Vec::new(),
            unsubscribe: Vec::new(),
            error: Some(message),
            stale: true,
        }
    }

    /// Run refreshes immediately and then at `interval` until cancelled.
    ///
    /// The loop is owned by the caller: this method awaits it rather than
    /// spawning an unowned task. Discovery failures are delivered to the
    /// consumer and do not terminate the loop.
    pub async fn run_periodic<F>(
        &mut self,
        interval: Duration,
        cancellation: RefreshCancellation,
        mut consumer: F,
    ) -> Result<(), RefreshLoopError>
    where
        F: FnMut(MetadataRefreshOutcome),
    {
        if interval.is_zero() {
            return Err(RefreshLoopError::InvalidInterval);
        }

        while !cancellation.is_cancelled() {
            let outcome = self.refresh().await;
            consumer(outcome);
            if cancellation.is_cancelled() {
                break;
            }
            tokio::select! {
                _ = cancellation.cancelled() => break,
                _ = tokio::time::sleep(interval) => {},
            }
        }
        Ok(())
    }
    /// Async-consumer variant of [`Self::run_periodic`].
    pub async fn run_periodic_async<F, Fut>(
        &mut self,
        interval: Duration,
        cancellation: RefreshCancellation,
        mut consumer: F,
    ) -> Result<(), RefreshLoopError>
    where
        F: FnMut(MetadataRefreshOutcome) -> Fut,
        Fut: Future<Output = ()>,
    {
        if interval.is_zero() {
            return Err(RefreshLoopError::InvalidInterval);
        }

        while !cancellation.is_cancelled() {
            let outcome = self.refresh().await;
            consumer(outcome).await;
            if cancellation.is_cancelled() {
                break;
            }
            tokio::select! {
                _ = cancellation.cancelled() => break,
                _ = tokio::time::sleep(interval) => {},
            }
        }
        Ok(())
    }
}
