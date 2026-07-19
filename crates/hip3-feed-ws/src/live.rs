//! Async public websocket transport.
//!
//! This module intentionally stops at transport and wire decoding.  Subscription
//! state, feed-core mutation, and reconnect policy remain the responsibility of a
//! runtime orchestrator.

use crate::decode::{decode_frame, DecodeError, DecodedFrame};
use futures_util::{SinkExt, StreamExt};
use std::fmt;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use thiserror::Error;

const MAX_PRESERVED_INBOUND_FRAME_BYTES: usize = 16 * 1024;
const TRUNCATION_SUFFIX: &str = "...[truncated]";

/// Preserve inbound text for diagnostics without allowing an oversized or
/// malformed frame to consume unbounded memory or split UTF-8.
fn preserve_inbound_text(text: &str) -> String {
    if text.len() <= MAX_PRESERVED_INBOUND_FRAME_BYTES {
        return text.to_owned();
    }
    let keep = MAX_PRESERVED_INBOUND_FRAME_BYTES.saturating_sub(TRUNCATION_SUFFIX.len());
    let mut end = keep.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut preserved = String::with_capacity(end + TRUNCATION_SUFFIX.len());
    preserved.push_str(&text[..end]);
    preserved.push_str(TRUNCATION_SUFFIX);
    preserved
}

pub const MAINNET_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
pub const TESTNET_WS_URL: &str = "wss://api.hyperliquid-testnet.xyz/ws";

/// Connection settings.  A URL is kept as a string because the websocket
/// library performs the authoritative URL and TLS validation during connect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveWebSocketConfig {
    pub url: String,
    /// Minimum delay between outbound subscription and unsubscription requests.
    pub request_min_interval: Duration,
    /// Number of requests allowed immediately when a connection is established.
    pub request_burst: usize,
}

impl LiveWebSocketConfig {
    pub fn mainnet() -> Self { Self::with_url(MAINNET_WS_URL) }
    pub fn testnet() -> Self { Self::with_url(TESTNET_WS_URL) }
    pub fn url(url: impl Into<String>) -> Self { Self::with_url(url) }

    fn with_url(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            request_min_interval: Duration::from_millis(50),
            request_burst: 1,
        }
    }
}

impl Default for LiveWebSocketConfig {
    fn default() -> Self { Self::mainnet() }
}

#[derive(Debug, Error)]
pub enum LiveWebSocketError {
    #[error("websocket connection failed: {0}")]
    Connect(String),
    #[error("websocket send failed: {0}")]
    Send(String),
    #[error("websocket receive failed: {0}")]
    Receive(String),
    #[error("websocket is closed")]
    Closed,
    #[error("websocket frame decode failed: {0}")]
    Decode(#[from] DecodeError),
}

/// A close indication returned by the peer.  `reason` is preserved verbatim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CloseInfo {
    pub code: Option<u16>,
    pub reason: Option<String>,
}

/// Inbound transport events. Text frames are decoded before they are returned;
/// control frames are exposed so an orchestrator can record heartbeats and close
/// transitions without depending on tungstenite types.
pub enum LiveWebSocketEvent {
    Frame(Box<DecodedFrame>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(CloseInfo),
}

/// One connected public websocket.
pub struct LiveWebSocket {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    closed: bool,
    last_text: Option<String>,
}

impl fmt::Debug for LiveWebSocket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("LiveWebSocket").field("closed", &self.closed).finish_non_exhaustive()
    }
}

impl LiveWebSocket {
    /// Connect using the supplied endpoint configuration.
    pub async fn connect(config: LiveWebSocketConfig) -> Result<Self, LiveWebSocketError> {
        let (socket, _) = connect_async(config.url.as_str())
            .await
            .map_err(|error| LiveWebSocketError::Connect(error.to_string()))?;
        Ok(Self { socket, closed: false, last_text: None })
    }

    pub async fn connect_mainnet() -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::mainnet()).await }
    pub async fn connect_testnet() -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::testnet()).await }
    pub async fn connect_url(url: impl Into<String>) -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::url(url)).await }

    pub fn is_closed(&self) -> bool { self.closed }

    /// Take the raw text associated with the most recently received text event.
    /// This is primarily used for subscription acknowledgements.
    pub fn take_last_text(&mut self) -> Option<String> { self.last_text.take() }

    /// Send one already-encoded subscription or unsubscription request.
    pub async fn send_text(&mut self, text: impl Into<String>) -> Result<(), LiveWebSocketError> {
        if self.closed { return Err(LiveWebSocketError::Closed); }
        self.socket
            .send(Message::text(text))
            .await
            .map_err(|error| LiveWebSocketError::Send(error.to_string()))
    }

    pub async fn send_subscription(&mut self, request: impl Into<String>) -> Result<(), LiveWebSocketError> {
        self.send_text(request).await
    }

    pub async fn send_ping(&mut self, payload: impl Into<Vec<u8>>) -> Result<(), LiveWebSocketError> {
        if self.closed { return Err(LiveWebSocketError::Closed); }
        self.socket
            .send(Message::Ping(payload.into()))
            .await
            .map_err(|error| LiveWebSocketError::Send(error.to_string()))
    }

    pub async fn close(&mut self) -> Result<(), LiveWebSocketError> {
        if self.closed { return Ok(()); }
        self.socket
            .send(Message::Close(None))
            .await
            .map_err(|error| LiveWebSocketError::Send(error.to_string()))?;
        self.closed = true;
        Ok(())
    }

    /// Receive and decode the next inbound frame. `None` means the underlying
    /// stream ended without a protocol close frame.
    pub async fn next_event(&mut self) -> Result<Option<LiveWebSocketEvent>, LiveWebSocketError> {
        if self.closed { return Ok(None); }
        self.last_text = None;
        let Some(message) = self.socket.next().await else {
            self.closed = true;
            return Ok(None);
        };
        match message.map_err(|error| LiveWebSocketError::Receive(error.to_string()))? {
            Message::Text(text) => {
                self.last_text = Some(preserve_inbound_text(text.as_ref()));
                Ok(Some(LiveWebSocketEvent::Frame(Box::new(decode_frame(text.as_ref())?))))
            }
            Message::Ping(payload) => {
                self.socket
                    .send(Message::Pong(payload.clone()))
                    .await
                    .map_err(|error| LiveWebSocketError::Send(error.to_string()))?;
                Ok(Some(LiveWebSocketEvent::Ping(payload.to_vec())))
            }
            Message::Pong(payload) => Ok(Some(LiveWebSocketEvent::Pong(payload.to_vec()))),
            Message::Close(frame) => {
                self.closed = true;
                let info = frame.map(|frame| CloseInfo {
                    code: Some(u16::from(frame.code)),
                    reason: Some(frame.reason.to_string()),
                }).unwrap_or(CloseInfo { code: None, reason: None });
                Ok(Some(LiveWebSocketEvent::Close(info)))
            }
            Message::Binary(_) => Err(LiveWebSocketError::Receive("unexpected binary websocket frame".to_owned())),
            Message::Frame(_) => Err(LiveWebSocketError::Receive("unexpected raw websocket frame".to_owned())),
        }
    }

    pub async fn next_frame(&mut self) -> Result<Option<LiveWebSocketEvent>, LiveWebSocketError> { self.next_event().await }
    pub async fn recv(&mut self) -> Result<Option<LiveWebSocketEvent>, LiveWebSocketError> { self.next_event().await }
}
/// Maximum number of paced writes performed before the orchestrator polls for
/// an inbound event. A value of one keeps initial subscription traffic from
/// starving the websocket reader even when the configured burst is larger.
pub const INITIAL_INTERLEAVE_BATCH_SIZE: usize = 1;

/// Paces the initial and subsequent subscription requests on one connection.
///
/// The first `request_burst` reservations are immediate. Once that initial
/// burst is consumed, reservations are spaced by `request_min_interval`.
#[derive(Debug)]
struct SubscriptionRateLimiter {
    request_min_interval: Duration,
    initial_burst_remaining: usize,
    next_allowed: Option<Instant>,
}

impl SubscriptionRateLimiter {
    fn new(request_min_interval: Duration, request_burst: usize) -> Self {
        Self {
            request_min_interval,
            initial_burst_remaining: request_burst.max(1),
            next_allowed: None,
        }
    }

    /// Reserve one request at `now`, returning the delay before it may be sent.
    ///
    /// This pure state transition is kept separate from Tokio's clock so its
    /// pacing behavior can be tested deterministically.
    fn reserve_at(&mut self, now: Instant) -> Duration {
        if self.initial_burst_remaining > 0 {
            self.initial_burst_remaining -= 1;
            if self.initial_burst_remaining == 0 {
                self.next_allowed = Some(now + self.request_min_interval);
            }
            return Duration::ZERO;
        }

        let Some(next_allowed) = self.next_allowed else {
            self.next_allowed = Some(now + self.request_min_interval);
            return Duration::ZERO;
        };
        let wait = if now < next_allowed { next_allowed - now } else { Duration::ZERO };
        self.next_allowed = Some(if now < next_allowed {
            next_allowed + self.request_min_interval
        } else {
            now + self.request_min_interval
        });
        wait
    }

    async fn wait_for_permit(&mut self) {
        let wait = self.reserve_at(Instant::now());
        if !wait.is_zero() {
            sleep(wait).await;
        }
    }
}

impl Default for SubscriptionRateLimiter {
    fn default() -> Self { Self::new(Duration::from_millis(50), 1) }
}

/// A small runner facade for orchestrators. It sends caller-provided requests,
/// then yields events one at a time; no strategy or subscription state is hidden
/// inside this type.
pub struct LiveWebSocketRunner {
    websocket: LiveWebSocket,
    request_limiter: SubscriptionRateLimiter,
}

impl fmt::Debug for LiveWebSocketRunner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("LiveWebSocketRunner").field("websocket", &self.websocket).finish()
    }
}
impl LiveWebSocketRunner {
    pub fn new(websocket: LiveWebSocket) -> Self {
        Self { websocket, request_limiter: SubscriptionRateLimiter::default() }
    }

    pub async fn connect_with_requests<I, S>(config: LiveWebSocketConfig, requests: I) -> Result<Self, LiveWebSocketError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut runner = Self::connect(config).await?;
        runner.subscribe_requests(requests).await?;
        Ok(runner)
    }

    /// Send the initial request set. Subsequent calls are allowed and simply
    /// send another set of caller-owned wire requests.
    pub async fn run<I, S>(&mut self, requests: I) -> Result<(), LiveWebSocketError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.subscribe_requests(requests).await
    }

    pub async fn connect(config: LiveWebSocketConfig) -> Result<Self, LiveWebSocketError> {
        let request_limiter = SubscriptionRateLimiter::new(config.request_min_interval, config.request_burst);
        let websocket = LiveWebSocket::connect(config).await?;
        Ok(Self { websocket, request_limiter })
    }

    pub async fn connect_mainnet() -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::mainnet()).await }
    pub async fn connect_testnet() -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::testnet()).await }
    pub async fn connect_url(url: impl Into<String>) -> Result<Self, LiveWebSocketError> { Self::connect(LiveWebSocketConfig::url(url)).await }

    pub async fn subscribe_requests<I, S>(&mut self, requests: I) -> Result<(), LiveWebSocketError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for request in requests {
            self.request_limiter.wait_for_permit().await;
            self.websocket.send_text(request).await?;
        }
        Ok(())
    }

    /// Reserve the next outbound subscription request without sleeping.
    ///
    /// Callers that need to service inbound traffic while pacing should sleep
    /// for the returned duration while polling [`Self::next`], then send via
    /// [`LiveWebSocket::send_text`]. The reservation is consumed immediately,
    /// preserving the same limiter schedule as [`Self::subscribe_requests`].
    pub fn reserve_subscription_request(&mut self) -> Duration {
        self.request_limiter.reserve_at(Instant::now())
    }

    pub async fn next(&mut self) -> Result<Option<LiveWebSocketEvent>, LiveWebSocketError> { self.websocket.next_event().await }
    pub async fn next_event(&mut self) -> Result<Option<LiveWebSocketEvent>, LiveWebSocketError> { self.next().await }
    /// Take raw text captured by the most recent receive operation.
    pub fn take_last_text(&mut self) -> Option<String> { self.websocket.take_last_text() }
    pub fn websocket(&self) -> &LiveWebSocket { &self.websocket }
    pub fn websocket_mut(&mut self) -> &mut LiveWebSocket { &mut self.websocket }
    pub fn into_websocket(self) -> LiveWebSocket { self.websocket }
}

/// Re-export the decoder error at the transport boundary for convenient runtime
/// error handling.
pub type WebSocketDecodeError = DecodeError;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_constructors_use_conservative_request_defaults() {
        for config in [LiveWebSocketConfig::mainnet(), LiveWebSocketConfig::testnet(), LiveWebSocketConfig::url("wss://example.test/ws")] {
            assert_eq!(config.request_min_interval, Duration::from_millis(50));
            assert_eq!(config.request_burst, 1);
        }
    }

    #[test]
    fn limiter_allows_only_configured_initial_burst() {
        let start = Instant::now();
        let mut limiter = SubscriptionRateLimiter::new(Duration::from_millis(50), 2);

        assert_eq!(limiter.reserve_at(start), Duration::ZERO);
        assert_eq!(limiter.reserve_at(start), Duration::ZERO);
        assert_eq!(limiter.reserve_at(start), Duration::from_millis(50));
    }

    #[test]
    fn initial_interleave_batch_is_bounded_to_one_write() {
        assert_eq!(INITIAL_INTERLEAVE_BATCH_SIZE, 1);
    }

    #[test]
    fn limiter_spaces_reserved_requests_and_recovers_after_idle_time() {
        let start = Instant::now();
        let interval = Duration::from_millis(50);
        let mut limiter = SubscriptionRateLimiter::new(interval, 1);

        let first = limiter.reserve_at(start);
        assert_eq!(first, Duration::ZERO);

        let second = limiter.reserve_at(start);
        assert_eq!(second, interval);
        let second_sent_at = start + second;

        let third = limiter.reserve_at(second_sent_at);
        assert_eq!(third, interval);
        let third_sent_at = second_sent_at + third;

        assert_eq!(limiter.reserve_at(third_sent_at + Duration::from_secs(1)), Duration::ZERO);
    }

    #[test]
    fn preserves_inbound_frame_with_utf8_safe_bound() {
        let payload = format!("{}é", "x".repeat(MAX_PRESERVED_INBOUND_FRAME_BYTES));
        let preserved = preserve_inbound_text(&payload);

        assert!(preserved.len() <= MAX_PRESERVED_INBOUND_FRAME_BYTES);
        assert!(preserved.ends_with(TRUNCATION_SUFFIX));
        assert!(std::str::from_utf8(preserved.as_bytes()).is_ok());
    }
}
