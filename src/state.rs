use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::{DebugCapture, DebugCaptureBuilder};
use crate::extractor::{ExtractedInfo, ExtractorSnapshot};
use crate::management_auth::ManagementAuthLimiter;
use crate::model_catalog::ModelCatalogStore;
use crate::usage::TokenUsage;
use arc_swap::ArcSwap;
use futures_util::future::AbortHandle;
use reqwest::header::HeaderMap;
use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder};
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify};

const RECENT_REQUEST_BUCKET_SECONDS: u64 = 10 * 60;
const RECENT_REQUEST_BUCKET_COUNT: usize = 20;
const MAX_SESSION_ENTRIES: usize = 65_536;
const SESSION_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct AppState {
    pub config_path: Arc<PathBuf>,
    pub snapshot: Arc<ArcSwap<ConfigSnapshot>>,
    pub model_catalog: Arc<ModelCatalogStore>,
    pub model_refresh_queue: Arc<RefreshQueue>,
    pub extractor_refresh_queue: Arc<RefreshQueue>,
    pub config_update_lock: Arc<Mutex<()>>,
    pub management_auth: Arc<ManagementAuthLimiter>,
    pub runtime: Arc<RuntimeStore>,
}

#[derive(Debug, Default)]
pub struct RefreshQueue {
    pending: StdMutex<PendingRefresh>,
    notify: Notify,
}

#[derive(Debug, Default)]
struct PendingRefresh {
    all: bool,
    provider_ids: HashSet<String>,
}

impl RefreshQueue {
    pub fn request_all(&self) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        pending.all = true;
        pending.provider_ids.clear();
        drop(pending);
        self.notify.notify_one();
    }

    pub fn request_providers(&self, provider_ids: impl IntoIterator<Item = String>) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !pending.all {
            pending.provider_ids.extend(provider_ids);
        }
        drop(pending);
        self.notify.notify_one();
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    pub fn take(&self) -> (bool, Vec<String>) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let all = pending.all;
        pending.all = false;
        let provider_ids = pending.provider_ids.drain().collect();
        (all, provider_ids)
    }
}

#[derive(Debug)]
pub struct ConfigSnapshot {
    pub config: AppConfig,
    pub clients: Arc<HashMap<String, Client>>,
}

impl ConfigSnapshot {
    pub fn new(config: AppConfig, clients: HashMap<String, Client>) -> Self {
        Self {
            config,
            clients: Arc::new(clients),
        }
    }
}

impl AppState {
    pub fn snapshot(&self) -> Arc<ConfigSnapshot> {
        self.snapshot.load_full()
    }

    pub async fn apply_config_update(
        &self,
        previous_snapshot: Arc<ConfigSnapshot>,
        next_snapshot: Arc<ConfigSnapshot>,
        reconcile_providers: bool,
        refresh_models: bool,
        refresh_extractors: bool,
    ) {
        let previous = &previous_snapshot.config;
        let next = &next_snapshot.config;
        if reconcile_providers {
            self.runtime
                .reconcile(
                    next.providers
                        .iter()
                        .map(|provider| (provider.id.as_str(), f64::from(provider.priority))),
                )
                .await;
        }
        self.runtime.set_history_limit(next.history_limit);
        self.runtime.set_log_limit(next.log_limit);
        self.runtime
            .configure_debug_capture(next.debug.capture_messages, next.debug.message_limit)
            .await;
        crate::priority::recompute_after_config_change_for(self, previous, next).await;
        self.snapshot.store(next_snapshot.clone());
        if refresh_models {
            crate::model_catalog::spawn_incremental_refresh(
                self.clone(),
                previous_snapshot.clone(),
                next_snapshot.clone(),
            );
        }
        if refresh_extractors {
            crate::extractor::spawn_incremental_refresh(
                self.clone(),
                previous_snapshot,
                next_snapshot,
            );
        }
    }
}

pub fn build_provider_clients_reusing(
    previous: &ConfigSnapshot,
    next: &AppConfig,
) -> Result<HashMap<String, Client>, String> {
    let previous_proxy: HashMap<&str, &str> = previous
        .config
        .providers
        .iter()
        .map(|provider| {
            (
                provider.id.as_str(),
                normalized_proxy_url(&provider.proxy_url),
            )
        })
        .collect();
    let mut clients = HashMap::with_capacity(next.providers.len());
    for provider in &next.providers {
        let next_proxy = normalized_proxy_url(&provider.proxy_url);
        if previous_proxy.get(provider.id.as_str()).copied() == Some(next_proxy)
            && let Some(existing) = previous.clients.get(&provider.id)
        {
            clients.insert(provider.id.clone(), existing.clone());
            continue;
        }
        clients.insert(provider.id.clone(), build_provider_client(provider)?);
    }
    Ok(clients)
}

pub fn build_provider_clients(config: &AppConfig) -> Result<HashMap<String, Client>, String> {
    let mut clients = HashMap::new();
    for provider in &config.providers {
        clients.insert(provider.id.clone(), build_provider_client(provider)?);
    }
    Ok(clients)
}

pub fn build_provider_client(provider: &ProviderConfig) -> Result<Client, String> {
    provider_client_builder(provider)?
        .http2_adaptive_window(true)
        .build()
        .map_err(|error| format!("创建提供商 HTTP Client 失败: {error}"))
}

pub fn build_provider_websocket_client(
    provider: &ProviderConfig,
    headers: HeaderMap,
) -> Result<Client, String> {
    provider_client_builder(provider)?
        .default_headers(headers)
        .http1_only()
        .build()
        .map_err(|error| format!("创建提供商 WebSocket Client 失败: {error}"))
}

fn normalized_proxy_url(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("direct")
        || trimmed.eq_ignore_ascii_case("none")
    {
        ""
    } else {
        trimmed
    }
}

fn provider_client_builder(provider: &ProviderConfig) -> Result<ClientBuilder, String> {
    let mut builder = Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .tcp_nodelay(true);
    let proxy_url = normalized_proxy_url(&provider.proxy_url);
    if !proxy_url.is_empty() {
        let proxy = reqwest::Proxy::all(proxy_url)
            .map_err(|error| format!("提供商代理配置无效: {error}"))?;
        builder = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .tcp_nodelay(true)
            .proxy(proxy);
    }
    Ok(builder)
}

#[derive(Debug)]
pub struct RuntimeStore {
    inner: StdMutex<RuntimeData>,
    logs: StdMutex<VecDeque<LogEntry>>,
    next_request_id: AtomicU64,
    next_log_id: AtomicU64,
    history_limit: AtomicUsize,
    log_limit: AtomicUsize,
    debug_capture_enabled: AtomicBool,
    debug_capture_limit: AtomicUsize,
}

#[derive(Debug)]
struct RuntimeData {
    gateway: GatewayStats,
    recent: RecentStatistics,
    configured_providers: Option<HashSet<String>>,
    providers: HashMap<String, ProviderRuntime>,
    sessions: HashMap<String, SessionEntry>,
    next_session_cleanup: Instant,
    active_requests: HashMap<u64, Arc<LiveRequestEntry>>,
    history: VecDeque<RequestRecord>,
    debug_captures: VecDeque<Arc<DebugCapture>>,
    next_history_sequence: u64,
    next_extractor_operation_id: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct GatewayStats {
    pub started_at: u64,
    pub requests: u64,
    pub successes: u64,
    pub failures: u64,
    pub aborted: u64,
    pub in_flight: u64,
    pub usage_reported_requests: u64,
    pub usage_missing_requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cached_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub recent_requests: Vec<RecentRequestBucketSnapshot>,
}

#[derive(Clone, Debug, Serialize)]
pub struct RecentRequestBucketSnapshot {
    pub start_time: u64,
    pub end_time: u64,
    pub success: u64,
    pub failed: u64,
    pub aborted: u64,
}

#[derive(Debug, Default)]
struct RecentStatistics {
    gateway: RecentRequestRing,
    providers: HashMap<String, RecentRequestRing>,
}

#[derive(Clone, Debug, Default)]
struct RecentRequestRing {
    buckets: [RecentRequestBucket; RECENT_REQUEST_BUCKET_COUNT],
}

#[derive(Clone, Debug, Default)]
struct RecentRequestBucket {
    bucket_id: Option<u64>,
    success: u64,
    failed: u64,
    aborted: u64,
}

#[derive(Clone, Copy)]
enum RecentRequestOutcome {
    Success,
    Failure,
    Aborted,
}

impl RecentRequestRing {
    fn record(&mut self, timestamp: u64, outcome: RecentRequestOutcome) {
        let bucket_id = timestamp / RECENT_REQUEST_BUCKET_SECONDS;
        let index = (bucket_id % RECENT_REQUEST_BUCKET_COUNT as u64) as usize;
        let bucket = &mut self.buckets[index];
        if bucket.bucket_id != Some(bucket_id) {
            bucket.bucket_id = Some(bucket_id);
            bucket.success = 0;
            bucket.failed = 0;
            bucket.aborted = 0;
        }
        match outcome {
            RecentRequestOutcome::Success => {
                bucket.success = bucket.success.saturating_add(1);
            }
            RecentRequestOutcome::Failure => {
                bucket.failed = bucket.failed.saturating_add(1);
            }
            RecentRequestOutcome::Aborted => {
                bucket.aborted = bucket.aborted.saturating_add(1);
            }
        }
    }

    fn snapshot(&self, timestamp: u64) -> Vec<RecentRequestBucketSnapshot> {
        let current_bucket_id = timestamp / RECENT_REQUEST_BUCKET_SECONDS;
        (0..RECENT_REQUEST_BUCKET_COUNT)
            .map(|index| {
                let distance = (RECENT_REQUEST_BUCKET_COUNT - 1 - index) as u64;
                let bucket_id = current_bucket_id.saturating_sub(distance);
                let stored =
                    &self.buckets[(bucket_id % RECENT_REQUEST_BUCKET_COUNT as u64) as usize];
                let (success, failed, aborted) = if stored.bucket_id == Some(bucket_id) {
                    (stored.success, stored.failed, stored.aborted)
                } else {
                    (0, 0, 0)
                };
                let start_time = bucket_id.saturating_mul(RECENT_REQUEST_BUCKET_SECONDS);
                RecentRequestBucketSnapshot {
                    start_time,
                    end_time: start_time.saturating_add(RECENT_REQUEST_BUCKET_SECONDS),
                    success,
                    failed,
                    aborted,
                }
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default)]
struct ProviderRuntime {
    effective_priority: Option<f64>,
    priority_error: Option<String>,
    attempts: u64,
    successes: u64,
    failures: u64,
    short_retries: u64,
    long_failures: u64,
    usage_reported_requests: u64,
    usage_missing_requests: u64,
    input_tokens: u64,
    output_tokens: u64,
    reasoning_tokens: u64,
    cached_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    total_tokens: u64,
    latency_total_ms: u64,
    last_latency_ms: Option<u64>,
    last_used_at: Option<u64>,
    last_status: Option<u16>,
    last_error: Option<String>,
    long_failure: Option<LongFailure>,
    extractor: ExtractorSnapshot,
    extractor_debug: Option<Arc<DebugCapture>>,
    extractor_operation_id: Option<u64>,
}

// TODO(circuit-breaker): 当前为面向低并发场景的轻量两态冷却（单请求命中规则即封禁，
// 冷却到期后直接恢复）。若未来演进至高并发多租户，可与 rules 故障分类正交分层，升级为
// 经典三态滑动窗口熔断器：Closed 按窗口失败率/最小样本数触发（401/403 等确定性错误保留
// 快速直通 Open），Open 到期后先入 Half-Open 放行少量探活防恢复惊群，并按需细化到
// (provider, model) 粒度。
#[derive(Clone, Debug)]
struct LongFailure {
    until: Instant,
    until_unix: u64,
    reason: String,
}

#[derive(Clone, Debug)]
struct SessionEntry {
    provider_id: String,
    expires_at: Instant,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderSnapshot {
    pub effective_priority: f64,
    pub priority_error: Option<String>,
    pub health: &'static str,
    pub blocked_until: Option<u64>,
    pub failure_reason: Option<String>,
    pub attempts: u64,
    pub successes: u64,
    pub failures: u64,
    pub short_retries: u64,
    pub long_failures: u64,
    pub usage_reported_requests: u64,
    pub usage_missing_requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cached_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub average_latency_ms: Option<u64>,
    pub last_latency_ms: Option<u64>,
    pub last_used_at: Option<u64>,
    pub last_status: Option<u16>,
    pub last_error: Option<String>,
    pub recent_requests: Vec<RecentRequestBucketSnapshot>,
    pub extractor: ExtractorSnapshot,
}

impl Default for ProviderSnapshot {
    fn default() -> Self {
        Self {
            effective_priority: 0.0,
            priority_error: None,
            health: "healthy",
            blocked_until: None,
            failure_reason: None,
            attempts: 0,
            successes: 0,
            failures: 0,
            short_retries: 0,
            long_failures: 0,
            usage_reported_requests: 0,
            usage_missing_requests: 0,
            input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            cached_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            total_tokens: 0,
            average_latency_ms: None,
            last_latency_ms: None,
            last_used_at: None,
            last_status: None,
            last_error: None,
            recent_requests: RecentRequestRing::default().snapshot(now_unix()),
            extractor: ExtractorSnapshot::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct RuntimeSnapshot {
    pub gateway: GatewayStats,
    pub providers: HashMap<String, ProviderSnapshot>,
}

#[derive(Clone, Debug, Serialize)]
pub struct InFlightRequestSnapshot {
    pub id: u64,
    pub started_at: u64,
    pub elapsed_ms: u64,
    pub transport: String,
    pub model: String,
    pub stream: bool,
    pub provider_id: Option<String>,
    pub phase: String,
    pub current_attempt: Option<InFlightAttemptSnapshot>,
    pub completed_attempts: usize,
    pub cancel_requested: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct InFlightAttemptSnapshot {
    pub provider_id: String,
    pub attempt: u32,
    pub phase: String,
    pub elapsed_ms: u64,
}

#[derive(Debug)]
struct LiveRequestEntry {
    state: StdMutex<LiveRequest>,
    control: StdMutex<LiveRequestControl>,
}

#[derive(Debug)]
struct LiveRequestControl {
    abort_handle: AbortHandle,
    cancel_requested: bool,
    downstream_dropped: bool,
    terminal_latched: bool,
    active: bool,
}

#[derive(Debug)]
struct LiveRequest {
    id: u64,
    started_at: u64,
    started: Instant,
    transport: String,
    model: String,
    stream: bool,
    provider_id: Option<String>,
    phase: String,
    current_attempt: Option<LiveAttempt>,
    completed_attempts: usize,
}

#[derive(Debug)]
struct LiveAttempt {
    provider_id: String,
    attempt: u32,
    phase: String,
    started: Instant,
}

impl LiveRequestEntry {
    fn lock(&self) -> std::sync::MutexGuard<'_, LiveRequest> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn set_abort_handle(&self, handle: AbortHandle) {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !control.active || control.terminal_latched {
            return;
        }
        if control.cancel_requested {
            handle.abort();
        } else {
            control.abort_handle = handle;
        }
    }

    fn request_cancel(&self) -> Option<bool> {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !control.active || control.terminal_latched {
            return None;
        }
        let already_requested = control.cancel_requested;
        control.cancel_requested = true;
        let handle = control.abort_handle.clone();
        drop(control);
        handle.abort();
        Some(!already_requested)
    }

    fn latch_terminal(&self) {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        control.terminal_latched = true;
        control.active = false;
    }

    fn deactivate(&self) -> (bool, bool) {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let state = (control.cancel_requested, control.downstream_dropped);
        control.active = false;
        state
    }

    fn mark_downstream_dropped(&self) {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if control.active {
            control.downstream_dropped = true;
        }
    }

    fn snapshot(&self) -> InFlightRequestSnapshot {
        let state = self.lock();
        let cancel_requested = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancel_requested;
        InFlightRequestSnapshot {
            id: state.id,
            started_at: state.started_at,
            elapsed_ms: state
                .started
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64,
            transport: state.transport.clone(),
            model: state.model.clone(),
            stream: state.stream,
            provider_id: state.provider_id.clone(),
            phase: state.phase.clone(),
            current_attempt: state.current_attempt.as_ref().map(|attempt| {
                InFlightAttemptSnapshot {
                    provider_id: attempt.provider_id.clone(),
                    attempt: attempt.attempt,
                    phase: attempt.phase.clone(),
                    elapsed_ms: attempt
                        .started
                        .elapsed()
                        .as_millis()
                        .min(u128::from(u64::MAX)) as u64,
                }
            }),
            completed_attempts: state.completed_attempts,
            cancel_requested,
        }
    }

    fn update_metadata(&self, model: &str, stream: bool) {
        let mut state = self.lock();
        state.model = model.to_owned();
        state.stream = stream;
    }

    fn set_provider(&self, provider_id: Option<&str>) {
        self.lock().provider_id = provider_id.map(str::to_owned);
    }

    pub fn set_phase(&self, phase: &str) {
        let mut state = self.lock();
        state.phase = phase.to_owned();
        if let Some(attempt) = state.current_attempt.as_mut() {
            attempt.phase = phase.to_owned();
        }
    }

    fn begin_attempt(&self, provider_id: &str, attempt: u32, phase: &str) {
        let mut state = self.lock();
        state.provider_id = Some(provider_id.to_owned());
        state.phase = phase.to_owned();
        state.current_attempt = Some(LiveAttempt {
            provider_id: provider_id.to_owned(),
            attempt,
            phase: phase.to_owned(),
            started: Instant::now(),
        });
    }

    fn complete_attempt(&self, attempt: &AttemptRecord) {
        let mut state = self.lock();
        if state.current_attempt.as_ref().is_some_and(|current| {
            current.provider_id == attempt.provider_id && current.attempt == attempt.attempt
        }) {
            state.current_attempt = None;
        }
        state.completed_attempts = state.completed_attempts.saturating_add(1);
        state.phase = "routing".to_owned();
    }
}

#[derive(Debug, Serialize)]
pub struct RequestRecord {
    pub id: u64,
    #[serde(rename = "cursor")]
    pub history_sequence: u64,
    pub started_at: u64,
    pub finished_at: u64,
    pub model: String,
    pub stream: bool,
    pub provider_id: Option<String>,
    pub status: u16,
    pub success: bool,
    pub aborted: bool,
    pub debug_capture_available: bool,
    pub usage_reported: bool,
    #[serde(skip)]
    pub usage_expected: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cached_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub attempts: Vec<AttemptRecord>,
    #[serde(skip)]
    pub debug_capture: Option<DebugCaptureBuilder>,
}

#[derive(Debug)]
pub struct TrackedRequest {
    runtime: Arc<RuntimeStore>,
    entry: Arc<LiveRequestEntry>,
    record: Option<RequestRecord>,
    current_attempt: Option<TrackedAttempt>,
    terminal: Option<RequestTerminal>,
}

#[derive(Clone, Debug)]
pub struct DownstreamDropMarker {
    entry: Arc<LiveRequestEntry>,
}

impl DownstreamDropMarker {
    pub fn mark_dropped(&self) {
        self.entry.mark_downstream_dropped();
    }
}

#[derive(Debug)]
struct TrackedAttempt {
    provider_id: String,
    attempt: u32,
    started: Instant,
}

#[derive(Clone, Copy, Debug)]
enum RequestTerminal {
    Success(u16),
    Failure(u16),
    Aborted(u16),
}

impl TrackedRequest {
    pub fn request_id(&self) -> u64 {
        self.record().id
    }

    pub fn replace_abort_handle(&self, handle: AbortHandle) {
        self.entry.set_abort_handle(handle);
    }

    pub fn downstream_drop_marker(&self) -> DownstreamDropMarker {
        DownstreamDropMarker {
            entry: Arc::clone(&self.entry),
        }
    }

    pub fn set_metadata(&mut self, model: &str, stream: bool) {
        let record = self.record_mut();
        record.model = model.to_owned();
        record.stream = stream;
        self.entry.update_metadata(model, stream);
    }

    pub fn set_provider(&mut self, provider_id: Option<&str>) {
        self.record_mut().provider_id = provider_id.map(str::to_owned);
        self.entry.set_provider(provider_id);
    }

    pub fn set_phase(&self, phase: &str) {
        self.entry.set_phase(phase);
    }

    pub fn begin_attempt(&mut self, provider_id: &str, attempt: u32, phase: &str) {
        self.current_attempt = Some(TrackedAttempt {
            provider_id: provider_id.to_owned(),
            attempt,
            started: Instant::now(),
        });
        self.entry.begin_attempt(provider_id, attempt, phase);
    }

    pub fn push_attempt(&mut self, attempt: AttemptRecord) {
        if self.current_attempt.as_ref().is_some_and(|current| {
            current.provider_id == attempt.provider_id && current.attempt == attempt.attempt
        }) {
            self.current_attempt = None;
        }
        self.entry.complete_attempt(&attempt);
        self.record_mut().attempts.push(attempt);
    }

    pub fn apply_usage(&mut self, usage: &TokenUsage) {
        self.record_mut().apply_usage(usage);
    }

    pub fn mark_success(&mut self, status: u16) {
        self.mark_terminal(RequestTerminal::Success(status));
    }

    pub fn mark_failure(&mut self, status: u16) {
        self.mark_terminal(RequestTerminal::Failure(status));
    }

    pub fn mark_aborted(&mut self, status: u16) {
        self.mark_terminal(RequestTerminal::Aborted(status));
    }

    fn mark_terminal(&mut self, terminal: RequestTerminal) {
        if self.terminal.is_some() {
            return;
        }
        self.entry.latch_terminal();
        let record = self.record_mut();
        record.finished_at = now_unix();
        match terminal {
            RequestTerminal::Success(status) => {
                record.status = status;
                record.success = true;
                record.aborted = false;
            }
            RequestTerminal::Failure(status) => {
                record.status = status;
                record.success = false;
                record.aborted = false;
            }
            RequestTerminal::Aborted(status) => {
                record.status = status;
                record.success = false;
                record.aborted = true;
            }
        }
        self.terminal = Some(terminal);
    }

    fn record(&self) -> &RequestRecord {
        self.record.as_ref().expect("tracked request has record")
    }

    fn record_mut(&mut self) -> &mut RequestRecord {
        self.record.as_mut().expect("tracked request has record")
    }
}

impl Deref for TrackedRequest {
    type Target = RequestRecord;

    fn deref(&self) -> &Self::Target {
        self.record()
    }
}

impl DerefMut for TrackedRequest {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.record_mut()
    }
}

impl Drop for TrackedRequest {
    fn drop(&mut self) {
        let Some(mut record) = self.record.take() else {
            return;
        };
        let (cancel_requested, downstream_dropped) = self.entry.deactivate();
        let (drop_reason, dropped_outcome) = if cancel_requested {
            ("cancelled_by_admin", "aborted")
        } else if downstream_dropped {
            ("downstream", "client_closed")
        } else {
            ("owner_dropped", "aborted")
        };
        if let Some(current) = self.current_attempt.take() {
            // TODO(request-lifecycle): Drop 目前会依据 request terminal 推断未关闭 attempt
            // 的 outcome；应由正常路径显式关闭 attempt，Drop 仅记录未完成的异常兜底。
            let (outcome, status, error_kind) = match self.terminal {
                Some(RequestTerminal::Success(status)) => ("success", Some(status), None),
                Some(RequestTerminal::Failure(status)) => ("pass_through", Some(status), None),
                Some(RequestTerminal::Aborted(status)) => {
                    ("client_closed", Some(status), Some("downstream"))
                }
                None => (dropped_outcome, Some(499), Some(drop_reason)),
            };
            record.attempts.push(AttemptRecord::new(
                &current.provider_id,
                current.attempt,
                outcome,
                status,
                error_kind,
                current
                    .started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            ));
        }
        if self.terminal.is_none() {
            // TODO(request-lifecycle): 未知 owner drop 目前统一记为 499/aborted，可能掩盖
            // 内部生命周期错误；待统一取消/下游关闭来源后再细分结果。
            if let Some(capture) = record.debug_capture.as_mut() {
                let (kind, message) = if cancel_requested {
                    ("request_aborted", "请求被管理员中断")
                } else if downstream_dropped {
                    ("downstream_closed", "下游响应体在请求完成前被关闭")
                } else {
                    ("request_owner_dropped", "请求所有者在设置终态前被释放")
                };
                capture.push_bytes(
                    "proxy_internal",
                    kind,
                    record.provider_id.as_deref(),
                    Some(499),
                    Some("text/plain; charset=utf-8"),
                    message.as_bytes(),
                );
            }
            record.finished_at = now_unix();
            record.status = 499;
            record.success = false;
            record.aborted = true;
            tracing::warn!(
                request_id = record.id,
                model = %record.model,
                provider = record.provider_id.as_deref().unwrap_or(""),
                cancel_requested,
                downstream_dropped,
                "request owner dropped before terminal outcome"
            );
        }
        self.runtime.commit_request(record);
    }
}

#[derive(Debug)]
pub struct ExtractorGuard {
    runtime: Arc<RuntimeStore>,
    provider_id: String,
    operation_id: u64,
    debug: Option<DebugCaptureBuilder>,
    outcome: Option<ExtractorOutcome>,
}

#[derive(Debug)]
enum ExtractorOutcome {
    Success {
        data: Vec<ExtractedInfo>,
        updated_at: u64,
    },
    Failure {
        error: String,
        updated_at: u64,
    },
}

impl ExtractorGuard {
    pub fn debug_mut(&mut self) -> &mut Option<DebugCaptureBuilder> {
        &mut self.debug
    }

    pub fn succeeded(mut self, data: Vec<ExtractedInfo>, updated_at: u64) {
        self.outcome = Some(ExtractorOutcome::Success { data, updated_at });
    }

    pub fn failed(mut self, error: String, updated_at: u64) {
        self.outcome = Some(ExtractorOutcome::Failure { error, updated_at });
    }
}

impl Drop for ExtractorGuard {
    fn drop(&mut self) {
        let debug = self.debug.take().map(DebugCaptureBuilder::finish);
        self.runtime.commit_extractor(
            &self.provider_id,
            self.operation_id,
            self.outcome.take(),
            debug,
        );
    }
}

impl RequestRecord {
    pub fn apply_usage(&mut self, usage: &TokenUsage) {
        self.usage_reported = usage.reported;
        self.input_tokens = usage.input_tokens;
        self.output_tokens = usage.output_tokens;
        self.reasoning_tokens = usage.reasoning_tokens;
        self.cached_tokens = usage.cached_tokens;
        self.cache_read_tokens = usage.cache_read_tokens;
        self.cache_creation_tokens = usage.cache_creation_tokens;
        self.total_tokens = usage.total_tokens;
    }
}

impl Clone for RequestRecord {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            history_sequence: self.history_sequence,
            started_at: self.started_at,
            finished_at: self.finished_at,
            model: self.model.clone(),
            stream: self.stream,
            provider_id: self.provider_id.clone(),
            status: self.status,
            success: self.success,
            aborted: self.aborted,
            debug_capture_available: self.debug_capture_available,
            usage_reported: self.usage_reported,
            usage_expected: self.usage_expected,
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            reasoning_tokens: self.reasoning_tokens,
            cached_tokens: self.cached_tokens,
            cache_read_tokens: self.cache_read_tokens,
            cache_creation_tokens: self.cache_creation_tokens,
            total_tokens: self.total_tokens,
            attempts: self.attempts.clone(),
            debug_capture: None,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AttemptRecord {
    pub provider_id: String,
    pub attempt: u32,
    pub outcome: String,
    pub status: Option<u16>,
    pub error_kind: Option<String>,
    pub latency_ms: u64,
}

impl AttemptRecord {
    pub fn new(
        provider_id: &str,
        attempt: u32,
        outcome: &str,
        status: Option<u16>,
        error_kind: Option<&str>,
        latency_ms: u64,
    ) -> Self {
        Self {
            provider_id: provider_id.to_owned(),
            attempt,
            outcome: outcome.to_owned(),
            status,
            error_kind: error_kind.map(str::to_owned),
            latency_ms,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LogEntry {
    #[serde(rename = "cursor")]
    pub sequence: u64,
    pub timestamp: u64,
    pub level: String,
    pub target: String,
    pub message: String,
    pub fields: String,
}

impl RuntimeStore {
    pub fn new(
        history_limit: usize,
        log_limit: usize,
        debug_capture_enabled: bool,
        debug_capture_limit: usize,
    ) -> Self {
        Self {
            inner: StdMutex::new(RuntimeData {
                gateway: GatewayStats {
                    started_at: now_unix(),
                    requests: 0,
                    successes: 0,
                    failures: 0,
                    aborted: 0,
                    in_flight: 0,
                    usage_reported_requests: 0,
                    usage_missing_requests: 0,
                    input_tokens: 0,
                    output_tokens: 0,
                    reasoning_tokens: 0,
                    cached_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    total_tokens: 0,
                    recent_requests: Vec::new(),
                },
                recent: RecentStatistics::default(),
                configured_providers: None,
                providers: HashMap::new(),
                sessions: HashMap::new(),
                next_session_cleanup: Instant::now() + SESSION_CLEANUP_INTERVAL,
                active_requests: HashMap::new(),
                history: VecDeque::new(),
                debug_captures: VecDeque::new(),
                next_history_sequence: 1,
                next_extractor_operation_id: 1,
            }),
            logs: StdMutex::new(VecDeque::new()),
            next_request_id: AtomicU64::new(1),
            next_log_id: AtomicU64::new(1),
            history_limit: AtomicUsize::new(history_limit),
            log_limit: AtomicUsize::new(log_limit),
            debug_capture_enabled: AtomicBool::new(debug_capture_enabled),
            debug_capture_limit: AtomicUsize::new(debug_capture_limit),
        }
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, RuntimeData> {
        self.inner.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn provider_entry_mut<'a>(
        inner: &'a mut RuntimeData,
        id: &str,
    ) -> Option<&'a mut ProviderRuntime> {
        if let Some(configured) = inner.configured_providers.as_ref()
            && !configured.contains(id)
        {
            return None;
        }
        Some(inner.providers.entry(id.to_owned()).or_default())
    }

    pub async fn reconcile<'a>(&self, providers: impl IntoIterator<Item = (&'a str, f64)>) {
        let mut ids = HashSet::new();
        let entries: Vec<(String, f64)> = providers
            .into_iter()
            .map(|(id, priority)| {
                let id = id.to_owned();
                ids.insert(id.clone());
                (id, priority)
            })
            .collect();
        let mut inner = self.lock_inner();
        inner.providers.retain(|id, _| ids.contains(id));
        inner.recent.providers.retain(|id, _| ids.contains(id));
        inner
            .sessions
            .retain(|_, entry| ids.contains(&entry.provider_id));
        for (id, priority) in entries {
            let runtime = inner.providers.entry(id).or_default();
            if runtime.effective_priority.is_none() {
                runtime.effective_priority = Some(priority);
            }
        }
        inner.configured_providers = Some(ids);
    }

    pub async fn begin_request_with_context(
        self: &Arc<Self>,
        transport: &str,
        model: &str,
        stream: bool,
        debug_capture_max_bytes: Option<usize>,
        abort_handle: AbortHandle,
    ) -> TrackedRequest {
        // Allocate request metadata and LiveRequestEntry outside the global mutex.
        let id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let started_at = now_unix();
        let entry = Arc::new(LiveRequestEntry {
            state: StdMutex::new(LiveRequest {
                id,
                started_at,
                started: Instant::now(),
                transport: transport.to_owned(),
                model: model.to_owned(),
                stream,
                provider_id: None,
                phase: "accepted".to_owned(),
                current_attempt: None,
                completed_attempts: 0,
            }),
            control: StdMutex::new(LiveRequestControl {
                abort_handle,
                cancel_requested: false,
                downstream_dropped: false,
                terminal_latched: false,
                active: true,
            }),
        });
        let debug_capture = debug_capture_max_bytes
            .map(|max_bytes| DebugCaptureBuilder::new(id, transport, max_bytes));
        {
            let mut inner = self.lock_inner();
            inner.gateway.requests += 1;
            inner.gateway.in_flight += 1;
            inner.active_requests.insert(id, Arc::clone(&entry));
        }
        TrackedRequest {
            runtime: Arc::clone(self),
            entry,
            record: Some(RequestRecord {
                id,
                history_sequence: 0,
                started_at,
                finished_at: 0,
                model: model.to_owned(),
                stream,
                provider_id: None,
                status: 0,
                success: false,
                aborted: false,
                debug_capture_available: false,
                usage_reported: false,
                usage_expected: transport != "alpha_search",
                input_tokens: 0,
                output_tokens: 0,
                reasoning_tokens: 0,
                cached_tokens: 0,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                total_tokens: 0,
                attempts: Vec::new(),
                debug_capture,
            }),
            current_attempt: None,
            terminal: None,
        }
    }

    pub async fn in_flight_requests(&self) -> Vec<InFlightRequestSnapshot> {
        let entries = {
            let inner = self.lock_inner();
            inner.active_requests.values().cloned().collect::<Vec<_>>()
        };
        let mut requests = entries
            .into_iter()
            .map(|entry| entry.snapshot())
            .collect::<Vec<_>>();
        requests.sort_by_key(|request| (request.started_at, request.id));
        requests
    }

    pub async fn cancel_request(&self, request_id: u64) -> Option<bool> {
        let entry = {
            let inner = self.lock_inner();
            inner.active_requests.get(&request_id).cloned()
        }?;
        entry.request_cancel()
    }

    fn commit_request(&self, mut record: RequestRecord) {
        let history_limit = self.history_limit.load(Ordering::Relaxed);
        let debug_builder = record.debug_capture.take();
        let debug_capture = if self.debug_capture_enabled.load(Ordering::Relaxed)
            && self.debug_capture_limit.load(Ordering::Relaxed) > 0
        {
            debug_builder.map(DebugCaptureBuilder::finish).map(Arc::new)
        } else {
            None
        };
        let mut inner = self.lock_inner();
        if inner.active_requests.remove(&record.id).is_none() {
            tracing::error!(
                request_id = record.id,
                "request committed without active entry"
            );
            return;
        }
        let debug_capture = if self.debug_capture_enabled.load(Ordering::Relaxed)
            && self.debug_capture_limit.load(Ordering::Relaxed) > 0
        {
            debug_capture
        } else {
            None
        };
        record.debug_capture_available = debug_capture.is_some();
        inner.gateway.in_flight = inner.gateway.in_flight.saturating_sub(1);
        let recent_outcome = if record.success {
            inner.gateway.successes = inner.gateway.successes.saturating_add(1);
            RecentRequestOutcome::Success
        } else if record.aborted {
            inner.gateway.aborted = inner.gateway.aborted.saturating_add(1);
            RecentRequestOutcome::Aborted
        } else {
            inner.gateway.failures = inner.gateway.failures.saturating_add(1);
            RecentRequestOutcome::Failure
        };
        if record.finished_at == 0 {
            record.finished_at = now_unix();
        }
        if record.usage_expected {
            if record.usage_reported {
                inner.gateway.usage_reported_requests =
                    inner.gateway.usage_reported_requests.saturating_add(1);
            } else if record.success {
                inner.gateway.usage_missing_requests =
                    inner.gateway.usage_missing_requests.saturating_add(1);
            }
        }
        inner.gateway.input_tokens = inner
            .gateway
            .input_tokens
            .saturating_add(record.input_tokens);
        inner.gateway.output_tokens = inner
            .gateway
            .output_tokens
            .saturating_add(record.output_tokens);
        inner.gateway.reasoning_tokens = inner
            .gateway
            .reasoning_tokens
            .saturating_add(record.reasoning_tokens);
        inner.gateway.cached_tokens = inner
            .gateway
            .cached_tokens
            .saturating_add(record.cached_tokens);
        inner.gateway.cache_read_tokens = inner
            .gateway
            .cache_read_tokens
            .saturating_add(record.cache_read_tokens);
        inner.gateway.cache_creation_tokens = inner
            .gateway
            .cache_creation_tokens
            .saturating_add(record.cache_creation_tokens);
        inner.gateway.total_tokens = inner
            .gateway
            .total_tokens
            .saturating_add(record.total_tokens);
        if let Some(provider_id) = record.provider_id.as_deref()
            && let Some(runtime) = Self::provider_entry_mut(&mut inner, provider_id)
        {
            if record.usage_expected {
                if record.usage_reported {
                    runtime.usage_reported_requests =
                        runtime.usage_reported_requests.saturating_add(1);
                } else if record.success {
                    runtime.usage_missing_requests =
                        runtime.usage_missing_requests.saturating_add(1);
                }
            }
            runtime.input_tokens = runtime.input_tokens.saturating_add(record.input_tokens);
            runtime.output_tokens = runtime.output_tokens.saturating_add(record.output_tokens);
            runtime.reasoning_tokens = runtime
                .reasoning_tokens
                .saturating_add(record.reasoning_tokens);
            runtime.cached_tokens = runtime.cached_tokens.saturating_add(record.cached_tokens);
            runtime.cache_read_tokens = runtime
                .cache_read_tokens
                .saturating_add(record.cache_read_tokens);
            runtime.cache_creation_tokens = runtime
                .cache_creation_tokens
                .saturating_add(record.cache_creation_tokens);
            runtime.total_tokens = runtime.total_tokens.saturating_add(record.total_tokens);
        }
        let finished_at = record.finished_at;
        inner.recent.gateway.record(finished_at, recent_outcome);
        for attempt in &record.attempts {
            if matches!(attempt.outcome.as_str(), "client_closed" | "aborted")
                || attempt.provider_id.is_empty()
                || inner
                    .configured_providers
                    .as_ref()
                    .is_some_and(|configured| !configured.contains(&attempt.provider_id))
            {
                continue;
            }
            inner
                .recent
                .providers
                .entry(attempt.provider_id.clone())
                .or_default()
                .record(
                    finished_at,
                    if attempt.outcome == "success" {
                        RecentRequestOutcome::Success
                    } else {
                        RecentRequestOutcome::Failure
                    },
                );
        }
        // Move evicted history/debug objects out of the critical section before dropping them.
        let mut evicted_captures = Vec::new();
        let mut evicted_history = Vec::new();
        if let Some(debug_capture) = debug_capture {
            let limit = self.debug_capture_limit.load(Ordering::Relaxed);
            inner
                .debug_captures
                .retain(|capture| capture.request_id != debug_capture.request_id);
            inner.debug_captures.push_front(debug_capture);
            while inner.debug_captures.len() > limit {
                if let Some(removed) = inner.debug_captures.pop_back() {
                    if let Some(record) = inner
                        .history
                        .iter_mut()
                        .find(|record| record.id == removed.request_id)
                    {
                        record.debug_capture_available = false;
                    }
                    evicted_captures.push(removed);
                }
            }
        }
        if history_limit > 0 {
            record.history_sequence = inner.next_history_sequence;
            inner.next_history_sequence = inner.next_history_sequence.saturating_add(1);
            inner.history.push_front(record);
            while inner.history.len() > history_limit {
                if let Some(removed) = inner.history.pop_back() {
                    if !inner.debug_captures.is_empty() {
                        inner
                            .debug_captures
                            .retain(|capture| capture.request_id != removed.id);
                    }
                    evicted_history.push(removed);
                }
            }
        }
        drop(inner);
        drop(evicted_history);
        drop(evicted_captures);
    }

    pub async fn provider_available(&self, id: &str) -> bool {
        let mut inner = self.lock_inner();
        let Some(runtime) = Self::provider_entry_mut(&mut inner, id) else {
            return false;
        };
        if runtime
            .long_failure
            .as_ref()
            .is_some_and(|failure| failure.until > Instant::now())
        {
            return false;
        }
        runtime.long_failure = None;
        true
    }

    pub async fn provider_routing_priorities<'a>(
        &self,
        providers: impl IntoIterator<Item = (&'a str, f64)>,
    ) -> Vec<Option<f64>> {
        let mut inner = self.lock_inner();
        let now = Instant::now();
        Self::provider_routing_priorities_locked(&mut inner, providers, now)
    }

    pub async fn resolve_routing<'a>(
        &self,
        session_keys: &[String],
        ttl_seconds: u64,
        providers: impl IntoIterator<Item = (&'a str, f64)>,
    ) -> (Option<String>, Vec<Option<f64>>) {
        let now = Instant::now();
        let mut inner = self.lock_inner();
        let sticky = Self::lookup_sticky_locked(&mut inner, session_keys, ttl_seconds, now);
        let priorities = Self::provider_routing_priorities_locked(&mut inner, providers, now);
        (sticky, priorities)
    }

    fn provider_routing_priorities_locked<'a>(
        inner: &mut RuntimeData,
        providers: impl IntoIterator<Item = (&'a str, f64)>,
        now: Instant,
    ) -> Vec<Option<f64>> {
        providers
            .into_iter()
            .map(|(id, fallback)| {
                let Some(runtime) = inner.providers.get_mut(id) else {
                    return Some(fallback);
                };
                if runtime
                    .long_failure
                    .as_ref()
                    .is_some_and(|failure| failure.until > now)
                {
                    return None;
                }
                runtime.long_failure = None;
                Some(runtime.effective_priority.unwrap_or(fallback))
            })
            .collect()
    }

    pub async fn provider_attempt(&self, id: &str) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.attempts += 1;
            runtime.last_used_at = Some(now_unix());
        }
    }

    pub async fn begin_provider_attempt(
        &self,
        id: &str,
        session_keys: &[String],
        ttl_seconds: u64,
    ) {
        let now = Instant::now();
        let now_ts = now_unix();
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.attempts += 1;
            runtime.last_used_at = Some(now_ts);
        }
        Self::bind_sessions_locked(
            &mut inner,
            session_keys,
            id,
            ttl_seconds,
            MAX_SESSION_ENTRIES,
            now,
        );
    }

    pub async fn provider_succeeded(&self, id: &str, status: u16, latency_ms: u64) {
        let mut inner = self.lock_inner();
        Self::record_provider_success_locked(&mut inner, id, status, latency_ms, true);
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_provider_success(
        &self,
        id: &str,
        status: u16,
        latency_ms: u64,
        manage_response_routing: bool,
        session_keys: &[String],
        response_id: Option<&str>,
        ttl_seconds: u64,
    ) {
        let now = Instant::now();
        let response_key = manage_response_routing
            .then_some(response_id)
            .flatten()
            .map(str::trim)
            .filter(|rid| !rid.is_empty())
            .map(|rid| format!("response:{rid}"));
        let mut inner = self.lock_inner();
        Self::record_provider_success_locked(
            &mut inner,
            id,
            status,
            latency_ms,
            manage_response_routing,
        );
        if manage_response_routing {
            Self::bind_sessions_locked(
                &mut inner,
                session_keys,
                id,
                ttl_seconds,
                MAX_SESSION_ENTRIES,
                now,
            );
            if let Some(key) = response_key {
                Self::bind_sessions_locked(
                    &mut inner,
                    &[key],
                    id,
                    ttl_seconds,
                    MAX_SESSION_ENTRIES,
                    now,
                );
            }
        }
    }

    fn record_provider_success_locked(
        inner: &mut RuntimeData,
        id: &str,
        status: u16,
        latency_ms: u64,
        clear_long_failure: bool,
    ) {
        if let Some(runtime) = Self::provider_entry_mut(inner, id) {
            runtime.successes += 1;
            runtime.last_status = Some(status);
            runtime.last_error = None;
            runtime.last_latency_ms = Some(latency_ms);
            runtime.latency_total_ms = runtime.latency_total_ms.saturating_add(latency_ms);
            if clear_long_failure {
                runtime.long_failure = None;
            }
        }
    }

    pub async fn provider_failed(
        &self,
        id: &str,
        status: Option<u16>,
        error: String,
        latency_ms: u64,
    ) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.failures += 1;
            runtime.last_status = status;
            runtime.last_error = Some(error);
            runtime.last_latency_ms = Some(latency_ms);
            runtime.latency_total_ms = runtime.latency_total_ms.saturating_add(latency_ms);
        }
    }

    pub async fn provider_short_retry(&self, id: &str) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.short_retries += 1;
        }
    }

    pub async fn extractor_started(
        self: &Arc<Self>,
        id: &str,
        debug_max_bytes: Option<usize>,
    ) -> ExtractorGuard {
        let mut inner = self.lock_inner();
        let operation_id = inner.next_extractor_operation_id;
        inner.next_extractor_operation_id = inner.next_extractor_operation_id.saturating_add(1);
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.extractor_operation_id = Some(operation_id);
            runtime.extractor.status = "loading";
        }
        ExtractorGuard {
            runtime: Arc::clone(self),
            provider_id: id.to_owned(),
            operation_id,
            debug: debug_max_bytes
                .map(|max_bytes| DebugCaptureBuilder::new(0, "extractor", max_bytes)),
            outcome: None,
        }
    }

    fn commit_extractor(
        &self,
        id: &str,
        operation_id: u64,
        outcome: Option<ExtractorOutcome>,
        debug: Option<DebugCapture>,
    ) {
        let mut inner = self.lock_inner();
        let Some(runtime) = inner.providers.get_mut(id) else {
            return;
        };
        if runtime.extractor_operation_id != Some(operation_id) {
            return;
        }
        runtime.extractor_operation_id = None;
        runtime.extractor_debug = debug.map(Arc::new);
        let debug_available = runtime.extractor_debug.is_some();
        match outcome {
            Some(ExtractorOutcome::Success { data, updated_at }) => {
                let extractor = &mut runtime.extractor;
                extractor.status = "success";
                extractor.data = data;
                extractor.error = None;
                extractor.updated_at = Some(updated_at);
                extractor.error_at = None;
                extractor.debug_available = debug_available;
            }
            Some(ExtractorOutcome::Failure { error, updated_at }) => {
                let extractor = &mut runtime.extractor;
                extractor.status = "error";
                extractor.error = Some(error);
                extractor.error_at = Some(updated_at);
                extractor.debug_available = debug_available;
            }
            None => {
                let extractor = &mut runtime.extractor;
                extractor.status = "error";
                extractor.error = Some("提取器任务被取消".to_owned());
                extractor.error_at = Some(now_unix());
                extractor.debug_available = debug_available;
            }
        }
    }

    pub async fn extractor_clear(&self, id: &str) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.extractor_operation_id = None;
            runtime.extractor = ExtractorSnapshot::default();
            runtime.extractor_debug = None;
        }
    }

    pub async fn extractor_suspend(&self, id: &str) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.extractor_operation_id = None;
            if runtime.extractor.status == "loading" {
                runtime.extractor.status = if runtime.extractor.error.is_some() {
                    "error"
                } else if runtime.extractor.updated_at.is_some() {
                    "success"
                } else {
                    "idle"
                };
            }
        }
    }

    pub async fn extractor_debug(&self, id: &str) -> Option<Arc<DebugCapture>> {
        self.lock_inner()
            .providers
            .get(id)
            .and_then(|runtime| runtime.extractor_debug.clone())
    }

    pub async fn extractor_snapshot(&self, id: &str) -> ExtractorSnapshot {
        self.lock_inner()
            .providers
            .get(id)
            .map(|runtime| runtime.extractor.clone())
            .unwrap_or_default()
    }

    pub async fn has_effective_priority(&self, id: &str) -> bool {
        self.lock_inner()
            .providers
            .get(id)
            .is_some_and(|runtime| runtime.effective_priority.is_some())
    }

    pub async fn set_effective_priority(
        &self,
        id: &str,
        effective_priority: f64,
        priority_error: Option<String>,
    ) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.effective_priority = Some(effective_priority);
            runtime.priority_error = priority_error;
        }
    }

    pub async fn mark_long_failure(&self, id: &str, seconds: u64, reason: String) {
        let mut inner = self.lock_inner();
        if let Some(runtime) = Self::provider_entry_mut(&mut inner, id) {
            runtime.long_failures += 1;
            runtime.long_failure = Some(LongFailure {
                until: Instant::now() + Duration::from_secs(seconds),
                until_unix: now_unix().saturating_add(seconds),
                reason,
            });
        }
    }

    pub async fn clear_failure(&self, id: &str) -> bool {
        let mut inner = self.lock_inner();
        let Some(runtime) = inner.providers.get_mut(id) else {
            return false;
        };
        runtime.long_failure = None;
        true
    }

    pub async fn sticky_provider(&self, keys: &[String], ttl_seconds: u64) -> Option<String> {
        if keys.is_empty() {
            return None;
        }
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::lookup_sticky_locked(&mut inner, keys, ttl_seconds, now)
    }

    fn lookup_sticky_locked(
        inner: &mut RuntimeData,
        keys: &[String],
        ttl_seconds: u64,
        now: Instant,
    ) -> Option<String> {
        if keys.is_empty() {
            return None;
        }
        if now >= inner.next_session_cleanup {
            inner.sessions.retain(|_, entry| entry.expires_at > now);
            inner.next_session_cleanup = now + SESSION_CLEANUP_INTERVAL;
        }
        for key in keys {
            if let Some(entry) = inner.sessions.get_mut(key) {
                if entry.expires_at > now {
                    entry.expires_at = now + Duration::from_secs(ttl_seconds);
                    return Some(entry.provider_id.clone());
                }
                inner.sessions.remove(key);
            }
        }
        None
    }

    pub async fn bind_sessions(&self, keys: &[String], provider_id: &str, ttl_seconds: u64) {
        self.bind_sessions_with_cap(keys, provider_id, ttl_seconds, MAX_SESSION_ENTRIES);
    }

    fn bind_sessions_with_cap(
        &self,
        keys: &[String],
        provider_id: &str,
        ttl_seconds: u64,
        max_entries: usize,
    ) {
        if keys.is_empty() || max_entries == 0 {
            return;
        }
        let now = Instant::now();
        let mut inner = self.lock_inner();
        Self::bind_sessions_locked(&mut inner, keys, provider_id, ttl_seconds, max_entries, now);
    }

    fn bind_sessions_locked(
        inner: &mut RuntimeData,
        keys: &[String],
        provider_id: &str,
        ttl_seconds: u64,
        max_entries: usize,
        now: Instant,
    ) {
        if keys.is_empty() || max_entries == 0 {
            return;
        }
        let expires_at = now + Duration::from_secs(ttl_seconds);
        if inner
            .configured_providers
            .as_ref()
            .is_some_and(|configured| !configured.contains(provider_id))
        {
            return;
        }
        for key in keys {
            if let Some(existing) = inner.sessions.get_mut(key) {
                if existing.provider_id != provider_id {
                    existing.provider_id.clear();
                    existing.provider_id.push_str(provider_id);
                }
                existing.expires_at = expires_at;
            } else {
                inner.sessions.insert(
                    key.clone(),
                    SessionEntry {
                        provider_id: provider_id.to_owned(),
                        expires_at,
                    },
                );
            }
        }
        if inner.sessions.len() > max_entries {
            inner.sessions.retain(|_, entry| entry.expires_at > now);
            inner.next_session_cleanup = now + SESSION_CLEANUP_INTERVAL;
            if inner.sessions.len() > max_entries {
                let target = (max_entries * 9 / 10).max(1).min(max_entries);
                let evict_count = inner.sessions.len().saturating_sub(target);
                let mut candidates: Vec<(Instant, String)> = inner
                    .sessions
                    .iter()
                    .map(|(key, entry)| (entry.expires_at, key.clone()))
                    .collect();
                if evict_count < candidates.len() {
                    candidates
                        .select_nth_unstable_by_key(evict_count, |(expires_at, _)| *expires_at);
                }
                for (_, key) in candidates.into_iter().take(evict_count) {
                    inner.sessions.remove(&key);
                }
            }
        }
    }

    pub async fn bind_response(&self, response_id: &str, provider_id: &str, ttl_seconds: u64) {
        if response_id.trim().is_empty() {
            return;
        }
        self.bind_sessions(
            &[format!("response:{}", response_id.trim())],
            provider_id,
            ttl_seconds,
        )
        .await;
    }

    pub async fn snapshot(&self) -> RuntimeSnapshot {
        let mut inner = self.lock_inner();
        let now = Instant::now();
        let snapshot_at = now_unix();
        for runtime in inner.providers.values_mut() {
            if runtime
                .long_failure
                .as_ref()
                .is_some_and(|failure| failure.until <= now)
            {
                runtime.long_failure = None;
            }
        }
        inner.sessions.retain(|_, entry| entry.expires_at > now);
        inner.next_session_cleanup = now + SESSION_CLEANUP_INTERVAL;

        let provider_recent = &inner.recent.providers;
        let providers = inner
            .providers
            .iter()
            .map(|(id, runtime)| {
                let (health, blocked_until, failure_reason) = match &runtime.long_failure {
                    Some(failure) => (
                        "long_failed",
                        Some(failure.until_unix),
                        Some(failure.reason.clone()),
                    ),
                    None => ("healthy", None, None),
                };
                let completed = runtime.successes.saturating_add(runtime.failures);
                (
                    id.clone(),
                    ProviderSnapshot {
                        effective_priority: runtime.effective_priority.unwrap_or(0.0),
                        priority_error: runtime.priority_error.clone(),
                        health,
                        blocked_until,
                        failure_reason,
                        attempts: runtime.attempts,
                        successes: runtime.successes,
                        failures: runtime.failures,
                        short_retries: runtime.short_retries,
                        long_failures: runtime.long_failures,
                        usage_reported_requests: runtime.usage_reported_requests,
                        usage_missing_requests: runtime.usage_missing_requests,
                        input_tokens: runtime.input_tokens,
                        output_tokens: runtime.output_tokens,
                        reasoning_tokens: runtime.reasoning_tokens,
                        cached_tokens: runtime.cached_tokens,
                        cache_read_tokens: runtime.cache_read_tokens,
                        cache_creation_tokens: runtime.cache_creation_tokens,
                        total_tokens: runtime.total_tokens,
                        average_latency_ms: (completed > 0)
                            .then(|| runtime.latency_total_ms / completed),
                        last_latency_ms: runtime.last_latency_ms,
                        last_used_at: runtime.last_used_at,
                        last_status: runtime.last_status,
                        last_error: runtime.last_error.clone(),
                        recent_requests: provider_recent
                            .get(id)
                            .map(|recent| recent.snapshot(snapshot_at))
                            .unwrap_or_else(|| RecentRequestRing::default().snapshot(snapshot_at)),
                        extractor: runtime.extractor.clone(),
                    },
                )
            })
            .collect();
        let mut gateway = inner.gateway.clone();
        gateway.recent_requests = inner.recent.gateway.snapshot(snapshot_at);
        RuntimeSnapshot { gateway, providers }
    }

    pub async fn history(&self) -> Vec<RequestRecord> {
        self.lock_inner().history.iter().cloned().collect()
    }

    pub async fn history_after(
        &self,
        after_cursor: u64,
    ) -> (Vec<RequestRecord>, u64, bool, Vec<u64>) {
        let inner = self.lock_inner();
        let latest_cursor = inner
            .history
            .front()
            .map_or(0, |record| record.history_sequence);
        let oldest_cursor = inner
            .history
            .back()
            .map_or(latest_cursor, |record| record.history_sequence);
        let reset = cursor_requires_reset(after_cursor, oldest_cursor, latest_cursor);
        let records = inner
            .history
            .iter()
            .filter(|record| reset || record.history_sequence > after_cursor)
            .cloned()
            .collect();
        let debug_capture_ids = inner
            .debug_captures
            .iter()
            .map(|capture| capture.request_id)
            .collect();
        (records, latest_cursor, reset, debug_capture_ids)
    }

    pub async fn configure_debug_capture(&self, enabled: bool, limit: usize) {
        let mut inner = self.lock_inner();
        self.debug_capture_enabled.store(enabled, Ordering::Relaxed);
        self.debug_capture_limit.store(limit, Ordering::Relaxed);
        if !enabled || limit == 0 {
            inner.debug_captures.clear();
            for record in &mut inner.history {
                record.debug_capture_available = false;
            }
            for runtime in inner.providers.values_mut() {
                runtime.extractor_debug = None;
                runtime.extractor.debug_available = false;
            }
            return;
        }
        while inner.debug_captures.len() > limit {
            if let Some(removed) = inner.debug_captures.pop_back()
                && let Some(record) = inner
                    .history
                    .iter_mut()
                    .find(|record| record.id == removed.request_id)
            {
                record.debug_capture_available = false;
            }
        }
    }

    pub async fn debug_capture(&self, request_id: u64) -> Option<Arc<DebugCapture>> {
        self.lock_inner()
            .debug_captures
            .iter()
            .find(|capture| capture.request_id == request_id)
            .cloned()
    }

    pub fn set_history_limit(&self, limit: usize) {
        self.history_limit.store(limit, Ordering::Relaxed);
        let mut inner = self.lock_inner();
        while inner.history.len() > limit {
            if let Some(removed) = inner.history.pop_back() {
                inner
                    .debug_captures
                    .retain(|capture| capture.request_id != removed.id);
            }
        }
    }

    pub fn set_log_limit(&self, limit: usize) {
        self.log_limit.store(limit, Ordering::Relaxed);
        let mut logs = self.logs.lock().unwrap_or_else(|error| error.into_inner());
        while logs.len() > limit {
            logs.pop_back();
        }
    }

    pub fn push_log(&self, mut entry: LogEntry) {
        let mut logs = self.logs.lock().unwrap_or_else(|error| error.into_inner());
        let limit = self.log_limit.load(Ordering::Relaxed);
        if limit == 0 {
            return;
        }
        entry.sequence = self.next_log_id.fetch_add(1, Ordering::Relaxed);
        logs.push_front(entry);
        while logs.len() > limit {
            logs.pop_back();
        }
    }

    pub fn logs(&self) -> Vec<LogEntry> {
        self.logs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    pub fn logs_after(&self, after_cursor: u64) -> (Vec<LogEntry>, u64, bool) {
        let logs = self.logs.lock().unwrap_or_else(|error| error.into_inner());
        let latest_cursor = logs.front().map_or(0, |entry| entry.sequence);
        let oldest_cursor = logs.back().map_or(latest_cursor, |entry| entry.sequence);
        let reset = cursor_requires_reset(after_cursor, oldest_cursor, latest_cursor);
        let entries = logs
            .iter()
            .filter(|entry| reset || entry.sequence > after_cursor)
            .cloned()
            .collect();
        (entries, latest_cursor, reset)
    }
}

fn cursor_requires_reset(cursor: u64, oldest: u64, latest: u64) -> bool {
    cursor > latest || (oldest > 0 && cursor.saturating_add(1) < oldest)
}

pub fn provider_by_id<'a>(config: &'a AppConfig, id: &str) -> Option<&'a ProviderConfig> {
    config.providers.iter().find(|provider| provider.id == id)
}

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AppConfig, ProviderConfig, ProviderExtractorConfig, ProviderModels};

    fn sample_provider(id: &str, priority: i32) -> ProviderConfig {
        ProviderConfig {
            id: id.to_owned(),
            name: id.to_owned(),
            base_url: "https://example.com/v1".to_owned(),
            api_key: "sk-test".to_owned(),
            priority,
            enabled: true,
            websockets: true,
            compaction_replay: false,
            proxy_url: String::new(),
            timeout_seconds: 10,
            test_model: String::new(),
            extractor: ProviderExtractorConfig::default(),
            models: ProviderModels::default(),
        }
    }

    fn test_state(config: AppConfig) -> AppState {
        let runtime = Arc::new(RuntimeStore::new(
            config.history_limit,
            config.log_limit,
            false,
            0,
        ));
        AppState {
            config_path: Arc::new(PathBuf::from("test-config.yml")),
            snapshot: Arc::new(ArcSwap::from_pointee(ConfigSnapshot::new(
                config,
                HashMap::new(),
            ))),
            model_catalog: Arc::new(ModelCatalogStore::default()),
            model_refresh_queue: Arc::new(RefreshQueue::default()),
            extractor_refresh_queue: Arc::new(RefreshQueue::default()),
            config_update_lock: Arc::new(Mutex::new(())),
            management_auth: Arc::new(ManagementAuthLimiter::new()),
            runtime,
        }
    }

    #[tokio::test]
    async fn sessions_respect_cap_and_expire_lazily() {
        let runtime = Arc::new(RuntimeStore::new(100, 100, false, 0));
        runtime.reconcile([("p1", 10.0)]).await;

        runtime.bind_sessions_with_cap(&["expired".to_owned()], "p1", 0, 10);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            runtime.sticky_provider(&["expired".to_owned()], 60).await,
            None
        );
        assert!(runtime.lock_inner().sessions.is_empty());

        for i in 0..25 {
            runtime.bind_sessions_with_cap(&[format!("k{i}")], "p1", 60 + i as u64, 10);
        }
        let len = runtime.lock_inner().sessions.len();
        assert!(len <= 10, "expected bounded session map, got {len}");
        assert_eq!(
            runtime
                .sticky_provider(&["k24".to_owned()], 60)
                .await
                .as_deref(),
            Some("p1")
        );
    }

    #[tokio::test]
    async fn deleted_provider_is_not_resurrected_after_reconcile() {
        let runtime = Arc::new(RuntimeStore::new(100, 100, false, 0));
        runtime.reconcile([("p1", 10.0), ("p2", 20.0)]).await;

        let (abort_handle, _reg) = AbortHandle::new_pair();
        let mut req = runtime
            .begin_request_with_context("http", "gpt-5", false, None, abort_handle)
            .await;
        req.set_provider(Some("p1"));

        runtime.reconcile([("p2", 20.0)]).await;
        runtime.provider_succeeded("p1", 200, 15).await;
        req.mark_success(200);
        drop(req);

        let snap = runtime.snapshot().await;
        assert!(!snap.providers.contains_key("p1"));
        assert!(snap.providers.contains_key("p2"));
    }

    #[tokio::test]
    async fn terminal_latch_blocks_subsequent_cancel() {
        let runtime = Arc::new(RuntimeStore::new(100, 100, false, 0));
        let (abort_handle, reg) = AbortHandle::new_pair();
        let mut req = runtime
            .begin_request_with_context("http", "gpt-5", true, None, abort_handle)
            .await;
        let id = req.request_id();
        req.mark_success(200);

        assert_eq!(runtime.cancel_request(id).await, None);
        assert_eq!(
            futures_util::future::Abortable::new(async { 42 }, reg).await,
            Ok(42)
        );
        drop(req);

        let snap = runtime.snapshot().await;
        assert_eq!(snap.gateway.in_flight, 0);
        assert_eq!(snap.gateway.successes, 1);
    }

    #[tokio::test]
    async fn apply_config_update_precomputes_priority_and_updates_history_limit() {
        let initial = AppConfig {
            history_limit: 10,
            providers: vec![sample_provider("p1", 10)],
            ..AppConfig::default()
        };
        let state = test_state(initial.clone());
        state.runtime.reconcile([("p1", 10.0)]).await;

        let previous = state.snapshot();
        let mut next = initial;
        next.history_limit = 2;
        next.providers.push(sample_provider("p2", 100));
        let next_snapshot = Arc::new(ConfigSnapshot::new(next, HashMap::new()));
        state
            .apply_config_update(previous, next_snapshot, true, false, false)
            .await;

        let priorities = state
            .runtime
            .provider_routing_priorities([("p1", 10.0), ("p2", 100.0)])
            .await;
        assert_eq!(priorities, vec![Some(10.0), Some(100.0)]);

        for _ in 0..4 {
            let (abort_handle, _reg) = AbortHandle::new_pair();
            let mut req = state
                .runtime
                .begin_request_with_context("http", "gpt-5", false, None, abort_handle)
                .await;
            req.mark_success(200);
        }
        assert_eq!(state.runtime.history().await.len(), 2);
    }

    #[test]
    fn normalized_proxy_url_treats_direct_and_none_as_empty() {
        assert_eq!(normalized_proxy_url(""), "");
        assert_eq!(normalized_proxy_url("  direct "), "");
        assert_eq!(normalized_proxy_url("NONE"), "");
        assert_eq!(
            normalized_proxy_url(" http://127.0.0.1:7890 "),
            "http://127.0.0.1:7890"
        );
    }

    #[test]
    fn build_provider_clients_reusing_preserves_unchanged_providers() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let initial = AppConfig {
            providers: vec![sample_provider("p1", 10), sample_provider("p2", 20)],
            ..AppConfig::default()
        };
        let initial_clients = build_provider_clients(&initial).unwrap();
        let snapshot = ConfigSnapshot::new(initial, initial_clients);

        let mut p1_updated = sample_provider("p1", 100);
        p1_updated.proxy_url = "direct".to_owned();
        let mut p2_proxy_changed = sample_provider("p2", 20);
        p2_proxy_changed.proxy_url = "http://127.0.0.1:8080".to_owned();
        let next = AppConfig {
            providers: vec![p1_updated, p2_proxy_changed, sample_provider("p3", 30)],
            ..AppConfig::default()
        };

        let next_clients = build_provider_clients_reusing(&snapshot, &next).unwrap();
        assert_eq!(next_clients.len(), 3);
        assert!(next_clients.contains_key("p1"));
        assert!(next_clients.contains_key("p2"));
        assert!(next_clients.contains_key("p3"));
    }
}
