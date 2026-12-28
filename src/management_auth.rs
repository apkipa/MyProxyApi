use axum::http::HeaderMap;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_FAILURES: u8 = 5;
const BAN_DURATION: Duration = Duration::from_secs(30 * 60);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60 * 60);
const MAX_IDLE: Duration = Duration::from_secs(2 * 60 * 60);
const MAX_TRACKED_IPS: usize = 16_384;

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

pub enum AuthResult {
    Allowed,
    Invalid,
    Blocked(Duration),
    Disabled,
}

pub struct ManagementAuthLimiter {
    inner: Mutex<LimiterState>,
    max_entries: usize,
}

struct LimiterState {
    attempts: HashMap<IpAddr, Attempt>,
    next_cleanup: Instant,
}

struct Attempt {
    failures: u8,
    blocked_until: Option<Instant>,
    last_activity: Instant,
}

impl ManagementAuthLimiter {
    pub fn new() -> Self {
        Self::with_cap(MAX_TRACKED_IPS)
    }

    fn with_cap(max_entries: usize) -> Self {
        Self {
            inner: Mutex::new(LimiterState {
                attempts: HashMap::new(),
                next_cleanup: Instant::now() + CLEANUP_INTERVAL,
            }),
            max_entries: max_entries.max(1),
        }
    }

    pub fn authenticate(
        &self,
        client_ip: IpAddr,
        provided: Option<&str>,
        expected: &str,
    ) -> AuthResult {
        if expected.is_empty() {
            return AuthResult::Disabled;
        }

        let now = Instant::now();
        let mut state = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        if now >= state.next_cleanup {
            prune_stale_attempts(&mut state.attempts, now);
            state.next_cleanup = now + CLEANUP_INTERVAL;
        }

        if let Some(attempt) = state.attempts.get_mut(&client_ip)
            && let Some(until) = attempt.blocked_until
        {
            if until > now {
                return AuthResult::Blocked(until.duration_since(now));
            }
            attempt.blocked_until = None;
            attempt.failures = 0;
        }

        if provided
            .is_some_and(|candidate| constant_time_eq(candidate.as_bytes(), expected.as_bytes()))
        {
            state.attempts.remove(&client_ip);
            return AuthResult::Allowed;
        }

        let attempt = state.attempts.entry(client_ip).or_insert(Attempt {
            failures: 0,
            blocked_until: None,
            last_activity: now,
        });
        attempt.failures = attempt.failures.saturating_add(1);
        attempt.last_activity = now;
        if attempt.failures >= MAX_FAILURES {
            attempt.failures = 0;
            attempt.blocked_until = Some(now + BAN_DURATION);
        }
        if state.attempts.len() > self.max_entries {
            prune_stale_attempts(&mut state.attempts, now);
            state.next_cleanup = now + CLEANUP_INTERVAL;
            if state.attempts.len() > self.max_entries {
                evict_oldest_attempts(&mut state.attempts, self.max_entries, now);
            }
        }
        AuthResult::Invalid
    }
}

fn prune_stale_attempts(attempts: &mut HashMap<IpAddr, Attempt>, now: Instant) {
    attempts.retain(|_, attempt| {
        attempt.blocked_until.is_some_and(|until| until > now)
            || now.duration_since(attempt.last_activity) <= MAX_IDLE
    });
}

fn evict_oldest_attempts(
    attempts: &mut HashMap<IpAddr, Attempt>,
    max_entries: usize,
    now: Instant,
) {
    let target = (max_entries * 9 / 10).max(1).min(max_entries);
    let evict_count = attempts.len().saturating_sub(target);
    if evict_count == 0 {
        return;
    }
    // Prefer evicting unblocked low-failure entries before active bans.
    let mut candidates: Vec<(bool, Instant, IpAddr)> = attempts
        .iter()
        .map(|(&ip, attempt)| {
            let blocked = attempt.blocked_until.is_some_and(|until| until > now);
            (blocked, attempt.last_activity, ip)
        })
        .collect();
    if evict_count < candidates.len() {
        candidates.select_nth_unstable_by_key(evict_count, |&(blocked, last_activity, _)| {
            (blocked, last_activity)
        });
    }
    for (_, _, ip) in candidates.into_iter().take(evict_count) {
        attempts.remove(&ip);
    }
}

pub fn client_ip(peer: SocketAddr, headers: &HeaderMap) -> IpAddr {
    let peer_ip = normalize_ip(peer.ip());
    if !peer_ip.is_loopback() {
        return peer_ip;
    }

    header_ip(headers, "cf-connecting-ip")
        .or_else(|| forwarded_for_ip(headers))
        .or_else(|| header_ip(headers, "x-real-ip"))
        .unwrap_or(peer_ip)
}

fn forwarded_for_ip(headers: &HeaderMap) -> Option<IpAddr> {
    headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .and_then(parse_ip)
}

fn header_ip(headers: &HeaderMap, name: &'static str) -> Option<IpAddr> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_ip)
}

fn parse_ip(value: &str) -> Option<IpAddr> {
    value.trim().parse().ok().map(normalize_ip)
}

fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(ip)),
        ip => ip,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn constant_time_eq_handles_equal_diff_and_length_mismatch() {
        assert!(constant_time_eq(b"secret-key", b"secret-key"));
        assert!(!constant_time_eq(b"secret-key", b"secret-keX"));
        assert!(!constant_time_eq(b"secret-key", b"secret-key-extra"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn client_ip_trusts_forwarded_headers_only_from_loopback() {
        let mut headers = HeaderMap::new();
        headers.insert("cf-connecting-ip", HeaderValue::from_static("203.0.113.10"));
        headers.insert("x-forwarded-for", HeaderValue::from_static("198.51.100.7"));

        let loopback_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 44321);
        assert_eq!(
            client_ip(loopback_peer, &headers),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10))
        );

        let public_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 99)), 44321);
        assert_eq!(
            client_ip(public_peer, &headers),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 99))
        );

        let mapped_loopback = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x7f00, 1)),
            1234,
        );
        assert_eq!(
            client_ip(mapped_loopback, &headers),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10))
        );
    }

    #[test]
    fn limiter_enforces_ban_and_bounds_tracked_ips() {
        let limiter = ManagementAuthLimiter::with_cap(10);
        let banned_ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1));
        for _ in 0..MAX_FAILURES {
            assert!(matches!(
                limiter.authenticate(banned_ip, Some("wrong"), "correct"),
                AuthResult::Invalid
            ));
        }
        assert!(matches!(
            limiter.authenticate(banned_ip, Some("correct"), "correct"),
            AuthResult::Blocked(_)
        ));

        for octet in 2..=30u8 {
            let ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, octet));
            assert!(matches!(
                limiter.authenticate(ip, Some("wrong"), "correct"),
                AuthResult::Invalid
            ));
        }

        let tracked = limiter.inner.lock().unwrap().attempts.len();
        assert!(tracked <= 10, "tracked IPs exceeded cap: {tracked}");
        // Active ban must survive eviction of unblocked probe IPs.
        assert!(matches!(
            limiter.authenticate(banned_ip, Some("correct"), "correct"),
            AuthResult::Blocked(_)
        ));
    }
}
