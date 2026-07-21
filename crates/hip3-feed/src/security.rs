//! Security guardrails for bind addresses, connection admission, frame limits,
//! and outbound URL validation.

use crate::config::{ConfigError, FeedConfig};
use reqwest::Url;
use std::env;
use std::fmt;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

pub const DEFAULT_FEED_MAX_CONNECTIONS: usize = 256;
pub const DEFAULT_HEALTH_MAX_CONNECTIONS: usize = 32;
pub const DEFAULT_TCP_MAX_READ_FRAME_BYTES: usize = 1024 * 1024;
pub const DEFAULT_TCP_MAX_WRITE_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Returns true when the operator explicitly opts into non-loopback binds.
pub fn allow_non_loopback_bind() -> bool {
    truthy_env("HL_ALLOW_NON_LOOPBACK")
}

/// Returns true when private or link-local egress targets are permitted.
pub fn allow_private_egress() -> bool {
    truthy_env("HL_ALLOW_PRIVATE_EGRESS")
}

/// Returns true when full websocket frame payloads may appear in logs.
pub fn debug_ws_frames_enabled() -> bool {
    truthy_env("HL_DEBUG_WS_FRAMES")
}

pub fn feed_max_connections() -> usize {
    positive_env_usize("HL_FEED_MAX_CONNECTIONS", DEFAULT_FEED_MAX_CONNECTIONS)
}

pub fn health_max_connections() -> usize {
    positive_env_usize("HL_HEALTH_MAX_CONNECTIONS", DEFAULT_HEALTH_MAX_CONNECTIONS)
}

pub fn tcp_max_read_frame_bytes() -> usize {
    positive_env_usize("HL_TCP_MAX_READ_FRAME_BYTES", DEFAULT_TCP_MAX_READ_FRAME_BYTES)
}

pub fn tcp_max_write_frame_bytes() -> usize {
    positive_env_usize("HL_TCP_MAX_WRITE_FRAME_BYTES", DEFAULT_TCP_MAX_WRITE_FRAME_BYTES)
}

pub fn http_max_response_bytes() -> usize {
    positive_env_usize("HL_HTTP_MAX_RESPONSE_BYTES", DEFAULT_HTTP_MAX_RESPONSE_BYTES)
}

/// Whether `host` is safe to bind without an explicit non-loopback opt-in.
pub fn is_loopback_bind_host(host: &str) -> bool {
    match host.trim().to_ascii_lowercase().as_str() {
        "" | "0.0.0.0" | "::" | "[::]" => false,
        "127.0.0.1" | "localhost" | "::1" => true,
        value if value.starts_with('[') && value.ends_with(']') => {
            value[1..value.len() - 1].parse::<IpAddr>().is_ok_and(is_loopback_ip)
        }
        value => value.parse::<IpAddr>().is_ok_and(is_loopback_ip),
    }
}

pub fn validate_bind_host(key: &'static str, host: &str) -> Result<(), ConfigError> {
    if is_loopback_bind_host(host) || allow_non_loopback_bind() {
        Ok(())
    } else {
        Err(ConfigError::InvalidValue {
            key,
            value: host.to_owned(),
            expected: "a loopback address (127.0.0.1, localhost, ::1) or set HL_ALLOW_NON_LOOPBACK=true",
        })
    }
}

impl FeedConfig {
    /// Validate bind and egress settings loaded from the environment.
    pub fn validate_security(&self) -> Result<(), ConfigError> {
        validate_bind_host("HL_FEED_HOST", &self.listen_host)?;
        let health_host = env::var("HL_HEALTH_HOST")
            .or_else(|_| env::var("HIP3_HEALTH_HOST"))
            .unwrap_or_else(|_| "127.0.0.1".to_owned());
        validate_bind_host("HL_HEALTH_HOST", &health_host)?;
        if self.live {
            validate_live_egress_url("HL_INFO_URL", &self.info_url, &["https"])?;
            validate_live_egress_url("HL_FEED_WS_URL", &self.feed_ws_url, &["wss"])?;
        }
        Ok(())
    }
}

pub fn validate_live_egress_url(
    key: &'static str,
    raw: &str,
    allowed_schemes: &[&str],
) -> Result<(), ConfigError> {
    let parsed = Url::parse(raw.trim()).map_err(|_| ConfigError::InvalidValue {
        key,
        value: raw.to_owned(),
        expected: "a valid URL",
    })?;
    let scheme = parsed.scheme();
    if !allowed_schemes.iter().any(|allowed| *allowed == scheme) {
        return Err(ConfigError::InvalidValue {
            key,
            value: raw.to_owned(),
            expected: "https or wss when HL_FEED_LIVE=true",
        });
    }
    if let Some(host) = parsed.host_str() {
        validate_egress_host(key, host)?;
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ConfigError::InvalidValue {
            key,
            value: raw.to_owned(),
            expected: "a URL without embedded credentials",
        });
    }
    Ok(())
}

pub fn validate_egress_host(key: &'static str, host: &str) -> Result<(), ConfigError> {
    if allow_private_egress() {
        return Ok(());
    }
    if host.parse::<IpAddr>().is_ok_and(is_restricted_egress_ip) {
        return Err(ConfigError::InvalidValue {
            key,
            value: host.to_owned(),
            expected: "a public host or set HL_ALLOW_PRIVATE_EGRESS=true",
        });
    }
    Ok(())
}

fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => v6.is_loopback(),
    }
}

fn is_restricted_egress_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_loopback() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || is_ipv6_unique_local(v6)
                || is_ipv6_link_local(v6)
                || is_ipv6_unicast_link_local(v6)
        }
    }
}

fn is_ipv6_link_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xffc0) == 0xfe80
}

fn is_ipv6_unicast_link_local(ip: Ipv6Addr) -> bool {
    ip.octets()[0] == 0xfe && (ip.octets()[1] & 0xc0) == 0x80
}

fn is_ipv6_unique_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xfe00) == 0xfc00
}

fn truthy_env(name: &str) -> bool {
    env::var(name)
        .ok()
        .is_some_and(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

fn positive_env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

/// Bounded connection admission for a TCP listener.
#[derive(Debug)]
pub struct ConnectionAdmission {
    max: usize,
    active: AtomicUsize,
    rejected: AtomicU64,
}

impl ConnectionAdmission {
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            max: max.max(1),
            active: AtomicUsize::new(0),
            rejected: AtomicU64::new(0),
        })
    }

    pub fn max(&self) -> usize {
        self.max
    }

    pub fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    pub fn try_admit(self: &Arc<Self>) -> Option<ConnectionGuard> {
        loop {
            let current = self.active.load(Ordering::Relaxed);
            if current >= self.max {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if self
                .active
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return Some(ConnectionGuard { admission: Arc::clone(self) });
            }
        }
    }
}

pub struct ConnectionGuard {
    admission: Arc<ConnectionAdmission>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.admission.active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl fmt::Debug for ConnectionGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ConnectionGuard").finish_non_exhaustive()
    }
}

/// Summarize a websocket frame for logs unless debug logging is enabled.
pub fn sanitize_ws_frame(raw: &str) -> String {
    if debug_ws_frames_enabled() {
        truncate_chars(raw, 512)
    } else {
        format!("<redacted {} bytes>", raw.len())
    }
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let mut bounded = chars.by_ref().take(max_chars).collect::<String>();
    if chars.next().is_some() {
        bounded.push_str("...");
    }
    bounded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hosts_are_recognized() {
        assert!(is_loopback_bind_host("127.0.0.1"));
        assert!(is_loopback_bind_host("localhost"));
        assert!(is_loopback_bind_host("::1"));
        assert!(!is_loopback_bind_host("0.0.0.0"));
        assert!(!is_loopback_bind_host("::"));
        assert!(!is_loopback_bind_host("192.168.1.1"));
    }

    #[test]
    fn live_mode_requires_secure_schemes() {
        assert!(validate_live_egress_url("HL_INFO_URL", "https://api.hyperliquid.xyz/info", &["https"]).is_ok());
        assert!(validate_live_egress_url("HL_FEED_WS_URL", "wss://api.hyperliquid.xyz/ws", &["wss"]).is_ok());
        assert!(validate_live_egress_url("HL_INFO_URL", "http://api.hyperliquid.xyz/info", &["https"]).is_err());
    }

    #[test]
    fn private_literal_hosts_are_blocked_without_opt_in() {
        assert!(validate_egress_host("HL_INFO_URL", "169.254.169.254").is_err());
        assert!(validate_egress_host("HL_INFO_URL", "10.0.0.1").is_err());
    }

    #[test]
    fn admission_rejects_when_full() {
        let admission = ConnectionAdmission::new(1);
        let first = admission.try_admit().expect("first connection should be admitted");
        assert!(admission.try_admit().is_none());
        assert_eq!(admission.rejected(), 1);
        drop(first);
        assert!(admission.try_admit().is_some());
    }

    #[test]
    fn sanitize_ws_frame_redacts_by_default() {
        assert_eq!(sanitize_ws_frame(r#"{"channel":"trades"}"#), "<redacted 20 bytes>");
    }
}
