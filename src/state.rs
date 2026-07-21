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
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify, RwLock};

const RECENT_REQUEST_BUCKET_SECONDS: u64 = 10 * 60;
const RECENT_REQUEST_BUCKET_COUNT: usize = 20;

#[derive(Clone)]
pub struct AppState {
    pub config_path: Arc<PathBuf>,
    pub snapshot: Arc<ArcSwap<ConfigSnapshot>>,
    pub model_catalog: Arc<ModelCatalogStore>,
    pub extractor_refresh_notify: Arc<Notify>,
    pub config_update_lock: Arc<Mutex<()>>,
    pub management_auth: Arc<ManagementAuthLimiter>,
    pub runtime: Arc<RuntimeStore>,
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

fn provider_client_builder(provider: &ProviderConfig) -> Result<ClientBuilder, String> {
    let mut builder = Client::builder().redirect(Policy::none()).no_proxy();
    let proxy_url = provider.proxy_url.trim();
    if !proxy_url.is_empty()
        && !proxy_url.eq_ignore_ascii_case("direct")
        && !proxy_url.eq_ignore_ascii_case("none")
    {
        let proxy = reqwest::Proxy::all(proxy_url)
            .map_err(|error| format!("提供商代理配置无效: {error}"))?;
        builder = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .proxy(proxy);
    }
    Ok(builder)
}

#[derive(Debug)]
pub struct RuntimeStore {
    inner: RwLock<RuntimeData>,
    logs: StdMutex<VecDeque<LogEntry>>,
    next_log_id: AtomicU64,
    log_limit: AtomicUsize,
    debug_capture_enabled: AtomicBool,
    debug_capture_limit: AtomicUsize,
}

#[derive(Debug)]
struct RuntimeData {
    gateway: GatewayStats,
    recent: RecentStatistics,
    providers: HashMap<String, ProviderRuntime>,
    sessions: HashMap<String, SessionEntry>,
    active_requests: HashMap<u64, Arc<LiveRequestEntry>>,
    history: VecDeque<RequestRecord>,
    debug_captures: VecDeque<Arc<DebugCapture>>,
    next_request_id: u64,
    next_history_sequence: u64,
    next_extractor_operation_id: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct GatewayStats {
    pub started_at: u64,
    pub requests: u64,
    pub successes: u64,
    pub failures: u64,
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
}

impl RecentRequestRing {
    fn record(&mut self, timestamp: u64, success: bool) {
        let bucket_id = timestamp / RECENT_REQUEST_BUCKET_SECONDS;
        let index = (bucket_id % RECENT_REQUEST_BUCKET_COUNT as u64) as usize;
        let bucket = &mut self.buckets[index];
        if bucket.bucket_id != Some(bucket_id) {
            bucket.bucket_id = Some(bucket_id);
            bucket.success = 0;
            bucket.failed = 0;
        }
        if success {
            bucket.success = bucket.success.saturating_add(1);
        } else {
            bucket.failed = bucket.failed.saturating_add(1);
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
                let (success, failed) = if stored.bucket_id == Some(bucket_id) {
                    (stored.success, stored.failed)
                } else {
                    (0, 0)
                };
                let start_time = bucket_id.saturating_mul(RECENT_REQUEST_BUCKET_SECONDS);
                RecentRequestBucketSnapshot {
                    start_time,
                    end_time: start_time.saturating_add(RECENT_REQUEST_BUCKET_SECONDS),
                    success,
                    failed,
                }
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default)]
struct ProviderRuntime {
    effective_priority: f64,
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
    finished: bool,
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
    completed_attempts: Vec<AttemptRecord>,
    usage: TokenUsage,
    usage_expected: bool,
    debug_capture_max_bytes: Option<usize>,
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
        if control.cancel_requested && !control.finished {
            handle.abort();
        } else if !control.finished {
            control.abort_handle = handle;
        }
    }

    fn request_cancel(&self) -> Option<bool> {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if control.finished {
            return None;
        }
        let already_requested = control.cancel_requested;
        control.cancel_requested = true;
        let handle = control.abort_handle.clone();
        drop(control);
        handle.abort();
        Some(!already_requested)
    }

    fn begin_finish(&self) -> bool {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if control.cancel_requested || control.finished {
            return false;
        }
        control.finished = true;
        true
    }

    fn begin_abandon(&self) -> bool {
        let mut control = self
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if control.finished {
            return false;
        }
        control.finished = true;
        true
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
            completed_attempts: state.completed_attempts.len(),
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

    fn complete_attempt(&self, attempt: AttemptRecord) {
        let mut state = self.lock();
        if state.current_attempt.as_ref().is_some_and(|current| {
            current.provider_id == attempt.provider_id && current.attempt == attempt.attempt
        }) {
            state.current_attempt = None;
        }
        state.completed_attempts.push(attempt);
        state.phase = "routing".to_owned();
    }

    fn update_usage(&self, usage: &TokenUsage) {
        let mut state = self.lock();
        state.usage = *usage;
    }

    fn abandoned_record(&self, reason: &str) -> RequestRecord {
        let state = self.lock();
        let mut attempts = state.completed_attempts.clone();
        if let Some(current) = state.current_attempt.as_ref() {
            attempts.push(AttemptRecord::new(
                &current.provider_id,
                current.attempt,
                "aborted",
                None,
                Some(reason),
                current
                    .started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
            ));
        }
        let mut debug_capture = state
            .debug_capture_max_bytes
            .map(|max_bytes| DebugCaptureBuilder::new(state.id, &state.transport, max_bytes));
        if let Some(capture) = debug_capture.as_mut() {
            capture.push_bytes(
                "proxy_internal",
                "task_cancelled",
                state.provider_id.as_deref(),
                Some(499),
                Some("text/plain"),
                "请求任务在完成前被取消".as_bytes(),
            );
        }
        RequestRecord {
            id: state.id,
            history_sequence: 0,
            started_at: state.started_at,
            finished_at: now_unix(),
            model: state.model.clone(),
            stream: state.stream,
            provider_id: state.provider_id.clone(),
            status: 499,
            success: false,
            debug_capture_available: false,
            usage_reported: state.usage.reported,
            usage_expected: state.usage_expected,
            input_tokens: state.usage.input_tokens,
            output_tokens: state.usage.output_tokens,
            reasoning_tokens: state.usage.reasoning_tokens,
            cached_tokens: state.usage.cached_tokens,
            cache_read_tokens: state.usage.cache_read_tokens,
            cache_creation_tokens: state.usage.cache_creation_tokens,
            total_tokens: state.usage.total_tokens,
            attempts,
            debug_capture,
            request_guard: None,
        }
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
    #[serde(skip)]
    pub request_guard: Option<RequestGuard>,
}

#[derive(Debug)]
pub struct RequestGuard {
    runtime: Arc<RuntimeStore>,
    request_id: u64,
    history_limit: usize,
    entry: Arc<LiveRequestEntry>,
    completed: bool,
}

impl RequestGuard {
    pub fn request_id(&self) -> u64 {
        self.request_id
    }

    fn replace_abort_handle(&self, handle: AbortHandle) {
        self.entry.set_abort_handle(handle);
    }

    fn update_metadata(&self, model: &str, stream: bool) {
        self.entry.update_metadata(model, stream);
    }

    fn set_provider(&self, provider_id: Option<&str>) {
        self.entry.set_provider(provider_id);
    }

    pub fn set_phase(&self, phase: &str) {
        self.entry.set_phase(phase);
    }

    fn begin_attempt(&self, provider_id: &str, attempt: u32, phase: &str) {
        self.entry.begin_attempt(provider_id, attempt, phase);
    }

    fn complete_attempt(&self, attempt: AttemptRecord) {
        self.entry.complete_attempt(attempt);
    }

    fn update_usage(&self, usage: &TokenUsage) {
        self.entry.update_usage(usage);
    }

    fn complete(&mut self) {
        self.completed = true;
    }

    fn begin_finish(&self) -> bool {
        self.entry.begin_finish()
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let runtime = Arc::clone(&self.runtime);
        let request_id = self.request_id;
        let history_limit = self.history_limit;
        let entry = Arc::clone(&self.entry);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                runtime
                    .abandon_request(request_id, history_limit, entry)
                    .await;
            });
        }
    }
}

#[derive(Debug)]
pub struct ExtractorGuard {
    runtime: Arc<RuntimeStore>,
    provider_id: String,
    operation_id: u64,
    completed: bool,
}

impl ExtractorGuard {
    pub async fn succeeded(
        &mut self,
        data: Vec<ExtractedInfo>,
        updated_at: u64,
        debug: Option<DebugCapture>,
    ) {
        self.runtime
            .finish_extractor_success(
                &self.provider_id,
                self.operation_id,
                data,
                updated_at,
                debug,
            )
            .await;
        self.completed = true;
    }

    pub async fn failed(&mut self, error: String, updated_at: u64, debug: Option<DebugCapture>) {
        self.runtime
            .finish_extractor_failure(
                &self.provider_id,
                self.operation_id,
                error,
                updated_at,
                debug,
            )
            .await;
        self.completed = true;
    }
}

impl Drop for ExtractorGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let runtime = Arc::clone(&self.runtime);
        let provider_id = self.provider_id.clone();
        let operation_id = self.operation_id;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle
                .spawn(async move { runtime.abandon_extractor(&provider_id, operation_id).await });
        }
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
        if let Some(guard) = self.request_guard.as_ref() {
            guard.update_usage(usage);
        }
    }

    pub fn set_metadata(&mut self, model: &str, stream: bool) {
        self.model = model.to_owned();
        self.stream = stream;
        if let Some(guard) = self.request_guard.as_ref() {
            guard.update_metadata(model, stream);
        }
    }

    pub fn replace_abort_handle(&self, handle: AbortHandle) {
        if let Some(guard) = self.request_guard.as_ref() {
            guard.replace_abort_handle(handle);
        }
    }

    pub fn set_provider(&mut self, provider_id: Option<&str>) {
        self.provider_id = provider_id.map(str::to_owned);
        if let Some(guard) = self.request_guard.as_ref() {
            guard.set_provider(provider_id);
        }
    }

    pub fn set_phase(&self, phase: &str) {
        if let Some(guard) = self.request_guard.as_ref() {
            guard.set_phase(phase);
        }
    }

    pub fn begin_attempt(&self, provider_id: &str, attempt: u32, phase: &str) {
        if let Some(guard) = self.request_guard.as_ref() {
            guard.begin_attempt(provider_id, attempt, phase);
        }
    }

    pub fn push_attempt(&mut self, attempt: AttemptRecord) {
        if let Some(guard) = self.request_guard.as_ref() {
            guard.complete_attempt(attempt.clone());
        }
        self.attempts.push(attempt);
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
            request_guard: None,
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
    pub fn new(log_limit: usize, debug_capture_enabled: bool, debug_capture_limit: usize) -> Self {
        Self {
            inner: RwLock::new(RuntimeData {
                gateway: GatewayStats {
                    started_at: now_unix(),
                    requests: 0,
                    successes: 0,
                    failures: 0,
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
                providers: HashMap::new(),
                sessions: HashMap::new(),
                active_requests: HashMap::new(),
                history: VecDeque::new(),
                debug_captures: VecDeque::new(),
                next_request_id: 1,
                next_history_sequence: 1,
                next_extractor_operation_id: 1,
            }),
            logs: StdMutex::new(VecDeque::new()),
            next_log_id: AtomicU64::new(1),
            log_limit: AtomicUsize::new(log_limit),
            debug_capture_enabled: AtomicBool::new(debug_capture_enabled),
            debug_capture_limit: AtomicUsize::new(debug_capture_limit),
        }
    }

    pub async fn reconcile<'a>(&self, provider_ids: impl IntoIterator<Item = &'a str>) {
        let ids: HashSet<String> = provider_ids.into_iter().map(str::to_owned).collect();
        let mut inner = self.inner.write().await;
        inner.providers.retain(|id, _| ids.contains(id));
        inner.recent.providers.retain(|id, _| ids.contains(id));
        inner
            .sessions
            .retain(|_, entry| ids.contains(&entry.provider_id));
        for id in ids {
            inner.providers.entry(id).or_default();
        }
    }

    pub async fn begin_request_with_context(
        self: &Arc<Self>,
        history_limit: usize,
        transport: &str,
        model: &str,
        stream: bool,
        debug_capture_max_bytes: Option<usize>,
        abort_handle: AbortHandle,
    ) -> RequestGuard {
        let mut inner = self.inner.write().await;
        let id = inner.next_request_id;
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
                completed_attempts: Vec::new(),
                usage: TokenUsage::default(),
                usage_expected: transport != "alpha_search",
                debug_capture_max_bytes,
            }),
            control: StdMutex::new(LiveRequestControl {
                abort_handle,
                cancel_requested: false,
                finished: false,
            }),
        });
        inner.next_request_id = inner.next_request_id.saturating_add(1);
        inner.gateway.requests += 1;
        inner.gateway.in_flight += 1;
        inner.active_requests.insert(id, Arc::clone(&entry));
        RequestGuard {
            runtime: Arc::clone(self),
            request_id: id,
            history_limit,
            entry,
            completed: false,
        }
    }

    pub async fn in_flight_requests(&self) -> Vec<InFlightRequestSnapshot> {
        let entries = {
            let inner = self.inner.read().await;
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
            let inner = self.inner.read().await;
            inner.active_requests.get(&request_id).cloned()
        }?;
        entry.request_cancel()
    }

    pub async fn finish_request(&self, mut record: RequestRecord, history_limit: usize) {
        let debug_builder = record.debug_capture.take();
        let debug_capture = if self.debug_capture_enabled.load(Ordering::Relaxed)
            && self.debug_capture_limit.load(Ordering::Relaxed) > 0
        {
            debug_builder.map(DebugCaptureBuilder::finish).map(Arc::new)
        } else {
            None
        };
        let mut inner = self.inner.write().await;
        if record
            .request_guard
            .as_ref()
            .is_some_and(|guard| !guard.begin_finish())
        {
            drop(inner);
            return;
        }
        if inner.active_requests.remove(&record.id).is_none() {
            if let Some(guard) = record.request_guard.as_mut() {
                guard.complete();
            }
            record.request_guard.take();
            return;
        }
        if let Some(guard) = record.request_guard.as_mut() {
            guard.complete();
        }
        record.request_guard.take();
        let debug_capture = if self.debug_capture_enabled.load(Ordering::Relaxed)
            && self.debug_capture_limit.load(Ordering::Relaxed) > 0
        {
            debug_capture
        } else {
            None
        };
        record.debug_capture_available = debug_capture.is_some();
        inner.gateway.in_flight = inner.gateway.in_flight.saturating_sub(1);
        let client_closed = record
            .attempts
            .last()
            .is_some_and(|attempt| attempt.outcome == "client_closed");
        if !client_closed {
            if record.success {
                inner.gateway.successes += 1;
            } else {
                inner.gateway.failures += 1;
            }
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
        if let Some(provider_id) = record.provider_id.as_deref() {
            let runtime = inner.providers.entry(provider_id.to_owned()).or_default();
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
        let finished_at = if record.finished_at == 0 {
            now_unix()
        } else {
            record.finished_at
        };
        if !client_closed {
            inner.recent.gateway.record(finished_at, record.success);
        }
        for attempt in &record.attempts {
            if matches!(attempt.outcome.as_str(), "client_closed" | "aborted")
                || attempt.provider_id.is_empty()
            {
                continue;
            }
            inner
                .recent
                .providers
                .entry(attempt.provider_id.clone())
                .or_default()
                .record(finished_at, attempt.outcome == "success");
        }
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
                }
            }
        }
        if history_limit > 0 {
            record.history_sequence = inner.next_history_sequence;
            inner.next_history_sequence = inner.next_history_sequence.saturating_add(1);
            inner.history.push_front(record);
            while inner.history.len() > history_limit {
                if let Some(removed) = inner.history.pop_back() {
                    inner
                        .debug_captures
                        .retain(|capture| capture.request_id != removed.id);
                }
            }
        }
    }

    async fn abandon_request(
        &self,
        request_id: u64,
        history_limit: usize,
        entry: Arc<LiveRequestEntry>,
    ) {
        let is_active = {
            let inner = self.inner.read().await;
            inner
                .active_requests
                .get(&request_id)
                .is_some_and(|active| Arc::ptr_eq(active, &entry))
        };
        if !is_active {
            return;
        }
        if !entry.begin_abandon() {
            return;
        }
        let cancel_requested = entry
            .control
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .cancel_requested;
        let reason = if cancel_requested {
            "cancelled_by_admin"
        } else {
            "task_cancelled"
        };
        let record = entry.abandoned_record(reason);
        tracing::warn!(
            request_id,
            model = %record.model,
            provider = record.provider_id.as_deref().unwrap_or(""),
            cancel_requested,
            "request task cancelled before completion"
        );
        self.finish_request(record, history_limit).await;
    }

    pub async fn provider_available(&self, id: &str) -> bool {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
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
        let mut inner = self.inner.write().await;
        let now = Instant::now();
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
                Some(runtime.effective_priority)
            })
            .collect()
    }

    pub async fn provider_attempt(&self, id: &str) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.attempts += 1;
        runtime.last_used_at = Some(now_unix());
    }

    pub async fn provider_succeeded(&self, id: &str, status: u16, latency_ms: u64) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.successes += 1;
        runtime.last_status = Some(status);
        runtime.last_error = None;
        runtime.last_latency_ms = Some(latency_ms);
        runtime.latency_total_ms = runtime.latency_total_ms.saturating_add(latency_ms);
        runtime.long_failure = None;
    }

    pub async fn provider_succeeded_without_recovery(
        &self,
        id: &str,
        status: u16,
        latency_ms: u64,
    ) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.successes += 1;
        runtime.last_status = Some(status);
        runtime.last_error = None;
        runtime.last_latency_ms = Some(latency_ms);
        runtime.latency_total_ms = runtime.latency_total_ms.saturating_add(latency_ms);
    }

    pub async fn provider_failed(
        &self,
        id: &str,
        status: Option<u16>,
        error: String,
        latency_ms: u64,
    ) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.failures += 1;
        runtime.last_status = status;
        runtime.last_error = Some(error);
        runtime.last_latency_ms = Some(latency_ms);
        runtime.latency_total_ms = runtime.latency_total_ms.saturating_add(latency_ms);
    }

    pub async fn provider_short_retry(&self, id: &str) {
        let mut inner = self.inner.write().await;
        inner
            .providers
            .entry(id.to_owned())
            .or_default()
            .short_retries += 1;
    }

    pub async fn extractor_started(self: &Arc<Self>, id: &str) -> ExtractorGuard {
        let mut inner = self.inner.write().await;
        let operation_id = inner.next_extractor_operation_id;
        inner.next_extractor_operation_id = inner.next_extractor_operation_id.saturating_add(1);
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.extractor_operation_id = Some(operation_id);
        let extractor = &mut runtime.extractor;
        extractor.status = "loading";
        ExtractorGuard {
            runtime: Arc::clone(self),
            provider_id: id.to_owned(),
            operation_id,
            completed: false,
        }
    }

    async fn finish_extractor_success(
        &self,
        id: &str,
        operation_id: u64,
        data: Vec<ExtractedInfo>,
        updated_at: u64,
        debug: Option<DebugCapture>,
    ) {
        let mut inner = self.inner.write().await;
        let Some(runtime) = inner.providers.get_mut(id) else {
            return;
        };
        if runtime.extractor_operation_id != Some(operation_id) {
            return;
        }
        runtime.extractor_operation_id = None;
        runtime.extractor_debug = debug.map(Arc::new);
        let extractor = &mut runtime.extractor;
        extractor.status = "success";
        extractor.data = data;
        extractor.error = None;
        extractor.updated_at = Some(updated_at);
        extractor.error_at = None;
        extractor.debug_available = runtime.extractor_debug.is_some();
    }

    async fn finish_extractor_failure(
        &self,
        id: &str,
        operation_id: u64,
        error: String,
        updated_at: u64,
        debug: Option<DebugCapture>,
    ) {
        let mut inner = self.inner.write().await;
        let Some(runtime) = inner.providers.get_mut(id) else {
            return;
        };
        if runtime.extractor_operation_id != Some(operation_id) {
            return;
        }
        runtime.extractor_operation_id = None;
        runtime.extractor_debug = debug.map(Arc::new);
        let extractor = &mut runtime.extractor;
        extractor.status = "error";
        extractor.error = Some(error);
        extractor.error_at = Some(updated_at);
        extractor.debug_available = runtime.extractor_debug.is_some();
    }

    async fn abandon_extractor(&self, id: &str, operation_id: u64) {
        let mut inner = self.inner.write().await;
        let Some(runtime) = inner.providers.get_mut(id) else {
            return;
        };
        if runtime.extractor_operation_id != Some(operation_id) {
            return;
        }
        runtime.extractor_operation_id = None;
        runtime.extractor.status = "error";
        runtime.extractor.error = Some("提取器任务被取消".to_owned());
        runtime.extractor.error_at = Some(now_unix());
    }

    pub async fn extractor_clear(&self, id: &str) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.extractor_operation_id = None;
        runtime.extractor = ExtractorSnapshot::default();
        runtime.extractor_debug = None;
    }

    pub async fn extractor_suspend(&self, id: &str) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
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

    pub async fn extractor_debug(&self, id: &str) -> Option<Arc<DebugCapture>> {
        self.inner
            .read()
            .await
            .providers
            .get(id)
            .and_then(|runtime| runtime.extractor_debug.clone())
    }

    pub async fn extractor_snapshot(&self, id: &str) -> ExtractorSnapshot {
        self.inner
            .read()
            .await
            .providers
            .get(id)
            .map(|runtime| runtime.extractor.clone())
            .unwrap_or_default()
    }

    pub async fn set_effective_priority(
        &self,
        id: &str,
        effective_priority: f64,
        priority_error: Option<String>,
    ) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.effective_priority = effective_priority;
        runtime.priority_error = priority_error;
    }

    pub async fn mark_long_failure(&self, id: &str, seconds: u64, reason: String) {
        let mut inner = self.inner.write().await;
        let runtime = inner.providers.entry(id.to_owned()).or_default();
        runtime.long_failures += 1;
        runtime.long_failure = Some(LongFailure {
            until: Instant::now() + Duration::from_secs(seconds),
            until_unix: now_unix().saturating_add(seconds),
            reason,
        });
    }

    pub async fn clear_failure(&self, id: &str) -> bool {
        let mut inner = self.inner.write().await;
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
        let mut inner = self.inner.write().await;
        inner.sessions.retain(|_, entry| entry.expires_at > now);
        for key in keys {
            if let Some(entry) = inner.sessions.get_mut(key) {
                entry.expires_at = now + Duration::from_secs(ttl_seconds);
                return Some(entry.provider_id.clone());
            }
        }
        None
    }

    pub async fn bind_sessions(&self, keys: &[String], provider_id: &str, ttl_seconds: u64) {
        if keys.is_empty() {
            return;
        }
        let expires_at = Instant::now() + Duration::from_secs(ttl_seconds);
        let mut inner = self.inner.write().await;
        for key in keys {
            inner.sessions.insert(
                key.clone(),
                SessionEntry {
                    provider_id: provider_id.to_owned(),
                    expires_at,
                },
            );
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
        let mut inner = self.inner.write().await;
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
                        effective_priority: runtime.effective_priority,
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
        self.inner.read().await.history.iter().cloned().collect()
    }

    pub async fn history_after(
        &self,
        after_cursor: u64,
    ) -> (Vec<RequestRecord>, u64, bool, Vec<u64>) {
        let inner = self.inner.read().await;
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
        let mut inner = self.inner.write().await;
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
            if let Some(removed) = inner.debug_captures.pop_back() {
                if let Some(record) = inner
                    .history
                    .iter_mut()
                    .find(|record| record.id == removed.request_id)
                {
                    record.debug_capture_available = false;
                }
            }
        }
    }

    pub async fn debug_capture(&self, request_id: u64) -> Option<Arc<DebugCapture>> {
        self.inner
            .read()
            .await
            .debug_captures
            .iter()
            .find(|capture| capture.request_id == request_id)
            .cloned()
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
