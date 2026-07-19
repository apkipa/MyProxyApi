use axum::http::HeaderMap;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_FAILURES: u8 = 5;
const BAN_DURATION: Duration = Duration::from_secs(30 * 60);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60 * 60);
const MAX_IDLE: Duration = Duration::from_secs(2 * 60 * 60);

pub enum AuthResult {
    Allowed,
    Invalid,
    Blocked(Duration),
    Disabled,
}

pub struct ManagementAuthLimiter {
    inner: Mutex<LimiterState>,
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
        Self {
            inner: Mutex::new(LimiterState {
                attempts: HashMap::new(),
                next_cleanup: Instant::now() + CLEANUP_INTERVAL,
            }),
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
            state.attempts.retain(|_, attempt| {
                attempt.blocked_until.is_some_and(|until| until > now)
                    || now.duration_since(attempt.last_activity) <= MAX_IDLE
            });
            state.next_cleanup = now + CLEANUP_INTERVAL;
        }

        if let Some(attempt) = state.attempts.get_mut(&client_ip) {
            if let Some(until) = attempt.blocked_until {
                if until > now {
                    return AuthResult::Blocked(until.duration_since(now));
                }
                attempt.blocked_until = None;
                attempt.failures = 0;
            }
        }

        if provided == Some(expected) {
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
        AuthResult::Invalid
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
