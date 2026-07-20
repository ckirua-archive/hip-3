//! Async composition boundary for public websocket events.
//!
//! The ingestion loop owns neither reconnect policy nor subscription state.  It
//! receives one already-connected [`LiveWebSocketRunner`] event at a time,
//! records transport control events, normalizes data against the runtime's
//! current registry, and applies each resulting event in order.

use crate::{normalize_frame, FeedMetrics, FeedRuntime, IgnoredUnknown, NormalizeError, Normalized};
use hip3_feed_ws::{DecodeError, LiveWebSocketError, LiveWebSocketEvent, LiveWebSocketRunner};
use hip3_types::{FeedEvent, Heartbeat, SubscriptionAckStatus, SubscriptionStatus, WsConnectionStatus, WsStatus};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

const UNKNOWN_CHANNEL: &str = "<unknown>";

/// Errors raised while processing one inbound websocket event.
///
/// Every error carries the channel being processed.  Transport errors can occur
/// before a channel is available (for example, a socket read failure), in which
/// case [`UNKNOWN_CHANNEL`] is used.
#[derive(Debug, Error)]
pub enum IngestError {
    #[error("websocket ingest failed for channel {channel}: {source}")]
    Transport {
        channel: String,
        #[source]
        source: LiveWebSocketError,
    },
    #[error("normalization failed for channel {channel}: {source}")]
    Normalize {
        channel: String,
        #[source]
        source: NormalizeError,
    },
    #[error("runtime rejected event for channel {channel}: {source}")]
    Runtime {
        channel: String,
        #[source]
        source: crate::FeedRuntimeError,
    },
}

impl IngestError {
    fn transport(source: LiveWebSocketError) -> Self {
        let channel = match &source {
            LiveWebSocketError::Decode(DecodeError::Malformed { channel, .. }) => channel.clone(),
            _ => UNKNOWN_CHANNEL.to_owned(),
        };
        Self::Transport { channel, source }
    }

    pub fn channel(&self) -> &str {
        match self {
            Self::Transport { channel, .. } | Self::Normalize { channel, .. } | Self::Runtime { channel, .. } => channel,
        }
    }
}

/// Result of one bounded ingestion step.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IngestStep {
    /// Whether the runner produced an event. `false` means the stream ended.
    pub received: bool,
    /// Whether the runner reported a close event or end-of-stream.
    pub closed: bool,
    /// Whether a decoded data frame was received.
    pub decoded: bool,
    /// Number of normalized [`FeedEvent`] values applied to the runtime.
    pub normalized_events: usize,
    /// Number of deliberately filtered or ignored normalized items.
    pub ignored_events: usize,
    /// Number of ping, pong, and close control events recorded.
    pub control_events: usize,
}

impl IngestStep {
    pub fn event_count(&self) -> usize { self.normalized_events }
    pub fn ignored_count(&self) -> usize { self.ignored_events }
    pub fn is_closed(&self) -> bool { self.closed }
}

/// Aggregate returned by [`FeedIngestLoop::run`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IngestRun {
    pub steps: usize,
    pub normalized_events: usize,
    pub ignored_events: usize,
    pub control_events: usize,
    pub closed: bool,
}

impl IngestRun {
    pub fn event_count(&self) -> usize { self.normalized_events }
}

/// Public websocket-to-runtime ingestion loop.
///
/// A loop instance is intentionally small and reusable.  The caller supplies
/// the connected runner and mutable runtime for each call, and chooses the
/// finite step bound; reconnect and retry policy remain outside this type.
#[derive(Clone, Default)]
pub struct FeedIngestLoop {
    metrics: FeedMetrics,
}

impl FeedIngestLoop {
    pub fn new(metrics: FeedMetrics) -> Self { Self { metrics } }
    pub fn metrics(&self) -> &FeedMetrics { &self.metrics }
    pub fn into_metrics(self) -> FeedMetrics { self.metrics }

    /// Process at most one event.  End-of-stream is a successful closed step.
    pub async fn step(
        &self,
        runner: &mut LiveWebSocketRunner,
        runtime: &mut FeedRuntime,
    ) -> Result<IngestStep, IngestError> {
        let event = match runner.next().await {
            Ok(event) => event,
            Err(source) => {
                if matches!(&source, LiveWebSocketError::Decode(_)) {
                    self.metrics.record_malformed_payload();
                }
                return Err(IngestError::transport(source));
            }
        };
        let Some(event) = event else {
            return Ok(IngestStep { closed: true, ..IngestStep::default() });
        };
        let received_at_ms = now_ms();
        self.process_event(event, received_at_ms, runtime)
    }

    /// Process no more than `max_steps` runner events.  A zero bound performs
    /// no receive, while a close/end-of-stream returns a successful report.
    pub async fn run(
        &self,
        runner: &mut LiveWebSocketRunner,
        runtime: &mut FeedRuntime,
        max_steps: usize,
    ) -> Result<IngestRun, IngestError> {
        let mut report = IngestRun::default();
        for _ in 0..max_steps {
            let step = self.step(runner, runtime).await?;
            report.steps = report.steps.saturating_add(1);
            report.normalized_events = report.normalized_events.saturating_add(step.normalized_events);
            report.ignored_events = report.ignored_events.saturating_add(step.ignored_events);
            report.control_events = report.control_events.saturating_add(step.control_events);
            if step.closed {
                report.closed = true;
                break;
            }
        }
        Ok(report)
    }

    /// Apply a decoded frame directly.  This is useful for callers that own a
    /// separate receive loop while preserving exactly the same normalization and
    /// metrics behavior as [`Self::step`].
    pub fn ingest_frame(
        &self,
        frame: hip3_feed_ws::DecodedFrame,
        received_at_ms: u64,
        runtime: &mut FeedRuntime,
    ) -> Result<IngestStep, IngestError> {
        self.process_event(LiveWebSocketEvent::Frame(Box::new(frame)), received_at_ms, runtime)
    }

    fn process_event(
        &self,
        inbound: LiveWebSocketEvent,
        received_at_ms: u64,
        runtime: &mut FeedRuntime,
    ) -> Result<IngestStep, IngestError> {
        match inbound {
            LiveWebSocketEvent::Frame(frame) => {
                self.metrics.record_decoded_event();
                let channel = frame.channel.clone();
                let items = normalize_frame(*frame, runtime.registry(), received_at_ms).map_err(|source| {
                    self.metrics.record_malformed_payload();
                    IngestError::Normalize { channel: channel.clone(), source }
                })?;
                let mut result = IngestStep { received: true, decoded: true, ..IngestStep::default() };
                for item in items {
                    match item {
                        Normalized::Ignored(ignored) => {
                            record_ignored_metrics(&self.metrics, &ignored);
                            result.ignored_events = result.ignored_events.saturating_add(1);
                        }
                        Normalized::Event(event) => {
                            self.metrics.record_normalized_event();
                            record_subscription_metrics(&self.metrics, &event);
                            runtime.ingest_event(event).map_err(|source| IngestError::Runtime {
                                channel: channel.clone(),
                                source,
                            })?;
                            result.normalized_events = result.normalized_events.saturating_add(1);
                        }
                    }
                }
                Ok(result)
            }
            LiveWebSocketEvent::Ping(_) | LiveWebSocketEvent::Pong(_) => {
                self.metrics.record_normalized_event();
                runtime
                    .ingest_event(FeedEvent::Heartbeat(Heartbeat { received_at_ms, exchange_ts_ms: None }))
                    .map_err(|source| IngestError::Runtime { channel: UNKNOWN_CHANNEL.to_owned(), source })?;
                Ok(IngestStep { received: true, control_events: 1, normalized_events: 1, ..IngestStep::default() })
            }
            LiveWebSocketEvent::Close(info) => {
                self.metrics.record_normalized_event();
                let detail = match (info.code, info.reason) {
                    (Some(code), Some(reason)) => Some(format!("close code {code}: {reason}")),
                    (Some(code), None) => Some(format!("close code {code}")),
                    (None, Some(reason)) => Some(format!("close: {reason}")),
                    (None, None) => None,
                };
                runtime
                    .ingest_event(FeedEvent::WsStatus(WsStatus {
                        status: WsConnectionStatus::Disconnected,
                        received_at_ms,
                        detail,
                    }))
                    .map_err(|source| IngestError::Runtime { channel: UNKNOWN_CHANNEL.to_owned(), source })?;
                Ok(IngestStep { received: true, closed: true, control_events: 1, normalized_events: 1, ..IngestStep::default() })
            }
        }
    }
}

/// Construct a loop with the supplied shared metrics handle.
pub fn ingest_loop(metrics: FeedMetrics) -> FeedIngestLoop { FeedIngestLoop::new(metrics) }

/// Process one event using a temporary loop and the supplied metrics.
pub async fn ingest_step(
    runner: &mut LiveWebSocketRunner,
    runtime: &mut FeedRuntime,
    metrics: &FeedMetrics,
) -> Result<IngestStep, IngestError> {
    FeedIngestLoop::new(metrics.clone()).step(runner, runtime).await
}

/// Process a finite number of events using a temporary loop and the supplied metrics.
pub async fn ingest_run(
    runner: &mut LiveWebSocketRunner,
    runtime: &mut FeedRuntime,
    metrics: &FeedMetrics,
    max_steps: usize,
) -> Result<IngestRun, IngestError> {
    FeedIngestLoop::new(metrics.clone()).run(runner, runtime, max_steps).await
}

fn record_subscription_metrics(metrics: &FeedMetrics, event: &FeedEvent) {
    let FeedEvent::SubscriptionStatus(SubscriptionStatus { status, .. }) = event else { return };
    match status {
        SubscriptionAckStatus::Subscribed | SubscriptionAckStatus::Unsubscribed => metrics.record_subscription_ack(),
        SubscriptionAckStatus::Rejected => metrics.record_subscription_reject(),
    }
}

fn record_ignored_metrics(metrics: &FeedMetrics, _ignored: &IgnoredUnknown) {
    // `IgnoredUnknown` is deliberate filtering data (not a normalization
    // failure); preserve the distinction in health and Prometheus metrics.
    metrics.record_filtered_event();
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis().min(u64::MAX as u128) as u64)
}

#[cfg(test)]
mod tests {
    use super::record_ignored_metrics;
    use crate::{normalize_frame, FeedMetrics, Normalized};
    use hip3_feed_ws::{AllMidsPayload, DecodedFrame, DecodedPayload};
    use hip3_types::SymbolRegistry;
    use std::collections::BTreeMap;

    #[test]
    fn ignored_global_symbol_is_filtered_not_unknown() {
        let metrics = FeedMetrics::new();
        let mut mids = BTreeMap::new();
        mids.insert("outside-configured-universe".to_owned(), "1.0".to_owned());
        let frame = DecodedFrame {
            channel: "allMids".to_owned(),
            data: DecodedPayload::AllMids(AllMidsPayload { mids, time: None, dex: None }),
        };
        let registry = SymbolRegistry::new(Vec::new()).expect("empty test registry is valid");
        let items = normalize_frame(frame, &registry, 123).expect("global frame should normalize");
        assert!(matches!(&items[..], [Normalized::Ignored(_)]));

        let Some(Normalized::Ignored(ignored)) = items.into_iter().next() else {
            panic!("expected ignored global symbol");
        };
        record_ignored_metrics(&metrics, &ignored);

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.filtered_events, 1);
        assert_eq!(snapshot.unknown_symbols, 0);
    }
}
