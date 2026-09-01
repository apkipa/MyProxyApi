use crate::config::{
    save_atomic, save_raw_atomic, AdvancedPriorityConfig, AppConfig, ExtractorSettings,
    ModelMapping, ProviderConfig, ProviderExtractorConfig, ProviderModels,
};
use crate::extractor;
use crate::management_auth::{self, AuthResult};
use crate::model_catalog::{self, ModelFetchError, ProviderModelRefresh};
use crate::rules::Rule;
use crate::state::{
    build_provider_client, build_provider_clients, provider_by_id, AppState, ConfigSnapshot,
    GatewayStats, ProviderSnapshot,
};
use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path, Query, Request, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

fn default_true() -> bool {
    true
}

#[derive(Serialize)]
pub struct ConfigView {
    extractors: ExtractorSettings,
    rules: Vec<Rule>,
    providers: Vec<ProviderView>,
}

#[derive(Serialize)]
struct ProviderView {
    id: String,
    name: String,
    base_url: String,
    api_key_set: bool,
    priority: i32,
    enabled: bool,
    websockets: bool,
    compaction_replay: bool,
    proxy_url: String,
    timeout_seconds: u64,
    test_model: String,
    extractor: ProviderExtractorConfig,
    models: ProviderModels,
}

#[derive(Serialize)]
struct ProviderExport {
    name: String,
    base_url: String,
    api_key: String,
    priority: i32,
    enabled: bool,
    websockets: bool,
    compaction_replay: bool,
    proxy_url: String,
    timeout_seconds: u64,
    test_model: String,
    extractor: ProviderExtractorConfig,
    models: ProviderModels,
}

#[derive(Deserialize)]
pub struct ConfigInput {
    #[serde(default)]
    extractors: Option<ExtractorSettings>,
    rules: Vec<Rule>,
    providers: Vec<ProviderInput>,
}

#[derive(Serialize)]
pub struct SettingsView {
    config_path: String,
    server: crate::config::ServerConfig,
    management_enabled: bool,
    management_key_set: bool,
    api_keys: Vec<ApiKeyView>,
    websocket: crate::config::WebSocketConfig,
    responses: crate::config::ResponsesConfig,
    session_affinity: crate::config::SessionAffinityConfig,
    history_limit: usize,
    log_limit: usize,
    debug: crate::config::DebugConfig,
    advanced_priority: AdvancedPriorityConfig,
    extractors: ExtractorSettings,
    extractor_builtins: Vec<crate::config::ExtractorTemplate>,
}

#[derive(Serialize)]
struct ApiKeyView {
    value: String,
}

#[derive(Deserialize)]
pub struct SettingsInput {
    server: crate::config::ServerConfig,
    management_enabled: bool,
    #[serde(default)]
    management_key: Option<String>,
    api_keys: Vec<ApiKeyInput>,
    #[serde(default)]
    websocket: crate::config::WebSocketConfig,
    #[serde(default)]
    responses: crate::config::ResponsesConfig,
    session_affinity: crate::config::SessionAffinityConfig,
    history_limit: usize,
    log_limit: usize,
    #[serde(default)]
    debug: crate::config::DebugConfig,
    #[serde(default)]
    advanced_priority: Option<AdvancedPriorityConfig>,
    #[serde(default)]
    extractors: Option<ExtractorSettings>,
}

#[derive(Serialize)]
pub struct RawConfigView {
    path: String,
    content: String,
}

#[derive(Deserialize)]
pub struct RawConfigInput {
    content: String,
}

#[derive(Deserialize)]
struct ApiKeyInput {
    value: String,
}

#[derive(Deserialize)]
struct ProviderInput {
    id: String,
    #[serde(default)]
    name: String,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    priority: i32,
    enabled: bool,
    #[serde(default = "default_true")]
    websockets: bool,
    #[serde(default)]
    compaction_replay: bool,
    #[serde(default)]
    proxy_url: String,
    timeout_seconds: u64,
    #[serde(default)]
    test_model: String,
    #[serde(default)]
    extractor: ProviderExtractorConfig,
    #[serde(default)]
    models: ProviderModelsInput,
}

#[derive(Default, Deserialize)]
struct ProviderModelsInput {
    #[serde(default)]
    mappings: Vec<ModelMapping>,
    #[serde(default)]
    excluded: Vec<String>,
}

#[derive(Deserialize)]
pub struct ModelFetchInput {
    #[serde(default)]
    id: Option<String>,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    proxy_url: String,
    timeout_seconds: u64,
}

#[derive(Deserialize)]
pub struct ProviderTestInput {
    #[serde(default)]
    id: Option<String>,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    proxy_url: String,
    timeout_seconds: u64,
    model: String,
}

#[derive(Deserialize)]
pub struct ExtractorTestInput {
    #[serde(default)]
    id: Option<String>,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    proxy_url: String,
    timeout_seconds: u64,
    extractor: ProviderExtractorConfig,
}

#[derive(Serialize)]
pub struct StatsView {
    gateway: GatewayStats,
    providers: Vec<ProviderStatsView>,
}

#[derive(Serialize)]
struct ProviderStatsView {
    id: String,
    name: String,
    priority: i32,
    enabled: bool,
    #[serde(flatten)]
    runtime: ProviderSnapshot,
}

pub async fn login() -> Response {
    Json(json!({ "ok": true })).into_response()
}

pub async fn management_auth_guard(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut request: Request,
    next: Next,
) -> Response {
    let client_ip = management_auth::client_ip(peer, request.headers());
    let provided = provided_management_key(request.headers()).map(str::to_owned);
    let snapshot = state.snapshot();
    let expected = snapshot.config.management.key.clone();
    let max_request_body_bytes = snapshot.config.server.max_request_body_bytes;
    match state
        .management_auth
        .authenticate(client_ip, provided.as_deref(), &expected)
    {
        AuthResult::Allowed => {
            let method = request.method().clone();
            let path = request.uri().path().to_owned();
            DefaultBodyLimit::max(max_request_body_bytes).apply(&mut request);
            let response = next.run(request).await;
            if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
                tracing::warn!(
                    %client_ip,
                    %method,
                    %path,
                    max_request_body_bytes,
                    "management request body exceeds configured limit"
                );
            }
            response
        }
        AuthResult::Invalid => {
            tracing::warn!(%client_ip, "management authentication failed");
            api_error(StatusCode::UNAUTHORIZED, "管理密钥无效".to_owned())
        }
        AuthResult::Blocked(remaining) => {
            let retry_after = remaining.as_secs().max(1);
            tracing::warn!(%client_ip, retry_after, "management client is rate limited");
            let mut response = api_error(
                StatusCode::TOO_MANY_REQUESTS,
                format!("登录失败次数过多，请在 {retry_after} 秒后重试"),
            );
            if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
                response.headers_mut().insert(RETRY_AFTER, value);
            }
            response
        }
        AuthResult::Disabled => api_error(StatusCode::NOT_FOUND, "Not Found".to_owned()),
    }
}

pub async fn get_config(State(state): State<AppState>) -> Response {
    let snapshot = state.snapshot();
    Json(config_view(&snapshot.config)).into_response()
}

pub async fn put_config(State(state): State<AppState>, Json(input): Json<ConfigInput>) -> Response {
    let _update_guard = state.config_update_lock.lock().await;
    let current_snapshot = state.snapshot();
    let current = &current_snapshot.config;
    let existing_keys: HashMap<&str, &str> = current
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider.api_key.as_str()))
        .collect();

    let mut providers = Vec::with_capacity(input.providers.len());
    let extractors = input
        .extractors
        .unwrap_or_else(|| current.extractors.clone());
    for provider in input.providers {
        let submitted_id = provider.id.trim();
        let id = if submitted_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            submitted_id.to_owned()
        };
        let api_key = provider
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .or_else(|| existing_keys.get(submitted_id).map(|key| (*key).to_owned()));
        let Some(api_key) = api_key else {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("新提供商 {id:?} 必须填写 API Key"),
            );
        };

        providers.push(ProviderConfig {
            name: provider.name.trim().to_owned(),
            id,
            base_url: provider.base_url.trim().trim_end_matches('/').to_owned(),
            api_key,
            priority: provider.priority,
            enabled: provider.enabled,
            websockets: provider.websockets,
            compaction_replay: provider.compaction_replay,
            proxy_url: provider.proxy_url.trim().to_owned(),
            timeout_seconds: provider.timeout_seconds,
            test_model: provider.test_model.trim().to_owned(),
            extractor: provider.extractor,
            models: ProviderModels {
                mappings: provider.models.mappings,
                excluded: provider
                    .models
                    .excluded
                    .into_iter()
                    .map(|value| value.trim().to_owned())
                    .filter(|value| !value.is_empty())
                    .collect(),
            },
        });
    }

    let mut next = AppConfig {
        server: current.server.clone(),
        management: current.management.clone(),
        api_keys: current.api_keys.clone(),
        websocket: current.websocket.clone(),
        responses: current.responses.clone(),
        session_affinity: current.session_affinity.clone(),
        history_limit: current.history_limit,
        log_limit: current.log_limit,
        debug: current.debug.clone(),
        advanced_priority: current.advanced_priority.clone(),
        extractors,
        rules: input.rules,
        providers,
    };
    next.repair_rule_value_shapes();
    if let Err(error) = next.validate() {
        return api_error(StatusCode::BAD_REQUEST, error);
    }
    let clients = match build_provider_clients(&next) {
        Ok(clients) => clients,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    if let Err(error) = save_atomic(state.config_path.as_ref(), &next) {
        tracing::error!(%error, "failed to save config");
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, "保存配置失败".to_owned());
    }

    state
        .runtime
        .reconcile(next.providers.iter().map(|provider| provider.id.as_str()))
        .await;
    state.runtime.set_log_limit(next.log_limit);
    let next_snapshot = Arc::new(ConfigSnapshot::new(next, clients));
    state.snapshot.store(next_snapshot.clone());
    crate::priority::recompute_after_config_change(&state, current).await;
    model_catalog::spawn_incremental_refresh(
        state.clone(),
        current_snapshot.clone(),
        next_snapshot.clone(),
    );
    extractor::spawn_incremental_refresh(state.clone(), current_snapshot, next_snapshot.clone());
    Json(config_view(&next_snapshot.config)).into_response()
}

pub async fn get_settings(State(state): State<AppState>) -> Response {
    let snapshot = state.snapshot();
    Json(settings_view(&state, &snapshot.config)).into_response()
}

pub async fn put_settings(
    State(state): State<AppState>,
    Json(input): Json<SettingsInput>,
) -> Response {
    let _update_guard = state.config_update_lock.lock().await;
    let current_snapshot = state.snapshot();
    let current = &current_snapshot.config;

    let management_key = if input.management_enabled {
        input
            .management_key
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                (!current.management.key.is_empty()).then(|| current.management.key.clone())
            })
    } else {
        Some(String::new())
    };
    let Some(management_key) = management_key else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "启用管理界面时必须填写管理密钥".to_owned(),
        );
    };

    let mut api_keys = Vec::with_capacity(input.api_keys.len());
    for entry in input.api_keys {
        let value = entry.value.trim();
        if value.is_empty() {
            return api_error(StatusCode::BAD_REQUEST, "API Key 不能为空".to_owned());
        }
        api_keys.push(value.to_owned());
    }

    let next = AppConfig {
        server: input.server,
        management: crate::config::ManagementConfig {
            key: management_key,
        },
        api_keys,
        websocket: input.websocket,
        responses: input.responses,
        session_affinity: input.session_affinity,
        history_limit: input.history_limit,
        log_limit: input.log_limit,
        debug: input.debug,
        advanced_priority: input
            .advanced_priority
            .unwrap_or_else(|| current.advanced_priority.clone()),
        extractors: input
            .extractors
            .unwrap_or_else(|| current.extractors.clone()),
        rules: current.rules.clone(),
        providers: current.providers.clone(),
    };
    if let Err(error) = next.validate() {
        return api_error(StatusCode::BAD_REQUEST, error);
    }
    if let Err(error) = save_atomic(state.config_path.as_ref(), &next) {
        tracing::error!(%error, "failed to save settings");
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, "保存设置失败".to_owned());
    }
    state.runtime.set_log_limit(next.log_limit);
    state
        .runtime
        .configure_debug_capture(next.debug.capture_messages, next.debug.message_limit)
        .await;
    let next_snapshot = Arc::new(ConfigSnapshot {
        config: next,
        clients: current_snapshot.clients.clone(),
    });
    state.snapshot.store(next_snapshot.clone());
    crate::priority::recompute_after_config_change(&state, current).await;
    extractor::spawn_incremental_refresh(
        state.clone(),
        current_snapshot.clone(),
        next_snapshot.clone(),
    );
    Json(settings_view(&state, &next_snapshot.config)).into_response()
}

pub async fn get_raw_config(State(state): State<AppState>) -> Response {
    match tokio::fs::read_to_string(state.config_path.as_ref()).await {
        Ok(content) => Json(RawConfigView {
            path: state.config_path.display().to_string(),
            content,
        })
        .into_response(),
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("读取配置文件失败: {error}"),
        ),
    }
}

pub async fn put_raw_config(
    State(state): State<AppState>,
    Json(input): Json<RawConfigInput>,
) -> Response {
    let _update_guard = state.config_update_lock.lock().await;
    let current_snapshot = state.snapshot();
    let current = &current_snapshot.config;
    let mut next = match serde_yaml::from_str::<AppConfig>(&input.content) {
        Ok(config) => config,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, format!("YAML 解析失败: {error}")),
    };
    let repaired = next.repair_rule_value_shapes();
    if let Err(error) = next.validate() {
        return api_error(StatusCode::BAD_REQUEST, error);
    }
    let clients = match build_provider_clients(&next) {
        Ok(clients) => clients,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    let save_result = if repaired {
        save_atomic(state.config_path.as_ref(), &next)
    } else {
        save_raw_atomic(state.config_path.as_ref(), &input.content)
    };
    if let Err(error) = save_result {
        tracing::error!(%error, "failed to save raw config");
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "保存配置文件失败".to_owned(),
        );
    }
    state
        .runtime
        .reconcile(next.providers.iter().map(|provider| provider.id.as_str()))
        .await;
    state.runtime.set_log_limit(next.log_limit);
    state
        .runtime
        .configure_debug_capture(next.debug.capture_messages, next.debug.message_limit)
        .await;
    let next_snapshot = Arc::new(ConfigSnapshot::new(next, clients));
    state.snapshot.store(next_snapshot.clone());
    crate::priority::recompute_after_config_change(&state, current).await;
    model_catalog::spawn_incremental_refresh(
        state.clone(),
        current_snapshot.clone(),
        next_snapshot.clone(),
    );
    extractor::spawn_incremental_refresh(
        state.clone(),
        current_snapshot.clone(),
        next_snapshot.clone(),
    );
    Json(json!({
        "ok": true,
        "path": state.config_path.display().to_string(),
        "management_enabled": !next_snapshot.config.management.key.is_empty(),
        "management_key_changed": current.management.key != next_snapshot.config.management.key
    }))
    .into_response()
}

pub async fn get_stats(State(state): State<AppState>) -> Response {
    let config_snapshot = state.snapshot();
    let runtime_snapshot = state.runtime.snapshot().await;
    let mut providers: Vec<_> = config_snapshot
        .config
        .providers
        .iter()
        .map(|provider| {
            let mut runtime = runtime_snapshot
                .providers
                .get(&provider.id)
                .cloned()
                .unwrap_or_default();
            if !provider.enabled {
                runtime.health = "disabled";
                runtime.blocked_until = None;
                runtime.failure_reason = None;
            }
            ProviderStatsView {
                id: provider.id.clone(),
                name: provider.display_name().to_owned(),
                priority: provider.priority,
                enabled: provider.enabled,
                runtime,
            }
        })
        .collect();
    providers.sort_by(|left, right| {
        right
            .runtime
            .effective_priority
            .total_cmp(&left.runtime.effective_priority)
            .then_with(|| left.id.cmp(&right.id))
    });
    Json(StatsView {
        gateway: runtime_snapshot.gateway,
        providers,
    })
    .into_response()
}

pub async fn get_history(State(state): State<AppState>) -> Response {
    Json(state.runtime.history().await).into_response()
}

pub async fn get_in_flight(State(state): State<AppState>) -> Response {
    Json(state.runtime.in_flight_requests().await).into_response()
}

pub async fn cancel_in_flight(State(state): State<AppState>, Path(id): Path<u64>) -> Response {
    match state.runtime.cancel_request(id).await {
        Some(requested) => Json(json!({
            "ok": true,
            "request_id": id,
            "cancel_requested": true,
            "already_requested": !requested
        }))
        .into_response(),
        None => api_error(StatusCode::NOT_FOUND, "该请求已结束或不存在".to_owned()),
    }
}

#[derive(Deserialize)]
pub struct IncrementalQuery {
    after_cursor: Option<u64>,
}

#[derive(Serialize)]
struct IncrementalResponse<T> {
    items: Vec<T>,
    latest_cursor: u64,
    reset: bool,
}

#[derive(Serialize)]
struct HistoryIncrementalResponse {
    items: Vec<crate::state::RequestRecord>,
    latest_cursor: u64,
    reset: bool,
    debug_capture_ids: Vec<u64>,
}

pub async fn get_history_incremental(
    State(state): State<AppState>,
    Query(query): Query<IncrementalQuery>,
) -> Response {
    let after_cursor = query.after_cursor.unwrap_or(0);
    let (items, latest_cursor, reset, debug_capture_ids) =
        state.runtime.history_after(after_cursor).await;
    Json(HistoryIncrementalResponse {
        items,
        latest_cursor,
        reset,
        debug_capture_ids,
    })
    .into_response()
}

pub async fn get_debug_messages(State(state): State<AppState>, Path(id): Path<u64>) -> Response {
    match state.runtime.debug_capture(id).await {
        Some(capture) => debug_stream_response(capture),
        None => api_error(StatusCode::NOT_FOUND, "该请求没有可用的调试消息".to_owned()),
    }
}

pub async fn get_extractor_debug(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    match state.runtime.extractor_debug(&id).await {
        Some(capture) => debug_stream_response(capture),
        None => api_error(
            StatusCode::NOT_FOUND,
            "该提供商没有可用的提取器调试信息".to_owned(),
        ),
    }
}

fn debug_stream_response(capture: Arc<crate::debug_capture::DebugCapture>) -> Response {
    let mut response = Response::new(Body::from_stream(capture.into_json_stream()));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn json_with_debug_response(
    value: serde_json::Value,
    debug: Option<crate::debug_capture::DebugCapture>,
) -> Response {
    let Some(debug) = debug else {
        let mut value = value;
        if let Some(object) = value.as_object_mut() {
            object.insert("debug".to_owned(), serde_json::Value::Null);
        }
        return Json(value).into_response();
    };
    let mut prefix = match serde_json::to_vec(&value) {
        Ok(prefix) => prefix,
        Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
    };
    if prefix.pop() != Some(b'}') {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "提取器测试响应不是 JSON 对象".to_owned(),
        );
    }
    if prefix.len() > 1 {
        prefix.push(b',');
    }
    prefix.extend_from_slice(b"\"debug\":");
    let stream = Arc::new(debug).into_json_stream_with(prefix, b"}".to_vec());
    let mut response = Response::new(Body::from_stream(stream));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub async fn get_logs(State(state): State<AppState>) -> Response {
    Json(state.runtime.logs()).into_response()
}

pub async fn get_logs_incremental(
    State(state): State<AppState>,
    Query(query): Query<IncrementalQuery>,
) -> Response {
    let after_cursor = query.after_cursor.unwrap_or(0);
    let (items, latest_cursor, reset) = state.runtime.logs_after(after_cursor);
    Json(IncrementalResponse {
        items,
        latest_cursor,
        reset,
    })
    .into_response()
}

pub async fn recover_provider(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let snapshot = state.snapshot();
    let exists = provider_by_id(&snapshot.config, &id).is_some();
    if !exists {
        return api_error(StatusCode::NOT_FOUND, "提供商不存在".to_owned());
    }
    state.runtime.clear_failure(&id).await;
    Json(json!({ "ok": true })).into_response()
}

pub async fn refresh_model_catalog(State(state): State<AppState>) -> Response {
    Json(model_catalog::refresh_all(&state).await).into_response()
}

pub async fn copy_provider(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let _update_guard = state.config_update_lock.lock().await;
    let current_snapshot = state.snapshot();
    let current = current_snapshot.config.clone();
    let Some(index) = current
        .providers
        .iter()
        .position(|provider| provider.id == id)
    else {
        return api_error(StatusCode::NOT_FOUND, "提供商不存在".to_owned());
    };
    let source = &current.providers[index];
    let mut duplicate = source.clone();
    duplicate.id = Uuid::new_v4().to_string();
    duplicate.name = format!("{} 副本", source.display_name());

    let mut next = current.clone();
    next.providers.insert(index + 1, duplicate);
    let clients = match build_provider_clients(&next) {
        Ok(clients) => clients,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    if let Err(error) = save_atomic(state.config_path.as_ref(), &next) {
        tracing::error!(%error, "failed to save copied provider");
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "保存提供商副本失败".to_owned(),
        );
    }
    state
        .runtime
        .reconcile(next.providers.iter().map(|provider| provider.id.as_str()))
        .await;
    let next_snapshot = Arc::new(ConfigSnapshot::new(next, clients));
    state.snapshot.store(next_snapshot.clone());
    crate::priority::recompute_after_config_change(&state, &current).await;
    model_catalog::spawn_incremental_refresh(
        state.clone(),
        current_snapshot.clone(),
        next_snapshot.clone(),
    );
    extractor::spawn_incremental_refresh(state.clone(), current_snapshot, next_snapshot.clone());
    Json(config_view(&next_snapshot.config)).into_response()
}

pub async fn export_provider(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let snapshot = state.snapshot();
    let Some(provider) = provider_by_id(&snapshot.config, &id) else {
        return api_error(StatusCode::NOT_FOUND, "提供商不存在".to_owned());
    };
    let mut portable_extractor = provider.extractor.clone();
    if let Some(template) = snapshot
        .config
        .extractors
        .templates
        .iter()
        .find(|template| template.id == portable_extractor.template_id)
    {
        portable_extractor.template_id.clear();
        portable_extractor.script = template.script.clone();
    }
    Json(ProviderExport {
        name: provider.name.clone(),
        base_url: provider.base_url.clone(),
        api_key: provider.api_key.clone(),
        priority: provider.priority,
        enabled: provider.enabled,
        websockets: provider.websockets,
        compaction_replay: provider.compaction_replay,
        proxy_url: provider.proxy_url.clone(),
        timeout_seconds: provider.timeout_seconds,
        test_model: provider.test_model.clone(),
        extractor: portable_extractor,
        models: provider.models.clone(),
    })
    .into_response()
}

pub async fn fetch_models(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let exists = state
        .snapshot()
        .config
        .providers
        .iter()
        .any(|provider| provider.id == id);
    if !exists {
        return api_error(StatusCode::NOT_FOUND, "提供商不存在".to_owned());
    }
    match model_catalog::refresh_provider(&state, &id).await {
        Ok(result) => Json(result).into_response(),
        Err(error) => Json(ProviderModelRefresh {
            ok: false,
            source: "error",
            models: Vec::new(),
            message: error.message().to_owned(),
        })
        .into_response(),
    }
}

pub async fn fetch_models_from_input(
    State(state): State<AppState>,
    Json(input): Json<ModelFetchInput>,
) -> Response {
    let provider = match draft_provider(
        &state,
        input.id,
        input.base_url,
        input.api_key,
        input.proxy_url,
        input.timeout_seconds,
        String::new(),
    )
    .await
    {
        Ok(provider) => provider,
        Err(response) => return response,
    };
    let client = match build_provider_client(&provider) {
        Ok(client) => client,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    fetch_models_response(&provider, client).await
}

pub async fn test_provider(
    State(state): State<AppState>,
    Json(input): Json<ProviderTestInput>,
) -> Response {
    let model = input.model.trim().to_owned();
    if model.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "请填写测试模型".to_owned());
    }
    let provider = match draft_provider(
        &state,
        input.id,
        input.base_url,
        input.api_key,
        input.proxy_url,
        input.timeout_seconds,
        model.clone(),
    )
    .await
    {
        Ok(provider) => provider,
        Err(response) => return response,
    };
    let client = match build_provider_client(&provider) {
        Ok(client) => client,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    let url = match provider.responses_url() {
        Ok(url) => url,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    let started = Instant::now();
    let request_body = serde_json::to_vec(&json!({
        "model": model,
        "input": "Hi",
        "stream": false
    }))
    .expect("provider test request is serializable");
    let response = match tokio::time::timeout(
        Duration::from_secs(provider.timeout_seconds),
        client
            .post(url)
            .bearer_auth(&provider.api_key)
            .header("content-type", "application/json")
            .body(request_body)
            .send(),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            return Json(json!({
                "ok": false,
                "status": null,
                "latency_ms": started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
                "message": format!("测试请求失败: {error}")
            }))
            .into_response();
        }
        Err(_) => {
            return Json(json!({
                "ok": false,
                "status": null,
                "latency_ms": started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
                "message": "测试请求超时"
            }))
            .into_response();
        }
    };
    let latency_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    let status = response.status();
    // TODO(timeout): Provider Test 的错误响应体读取目前没有独立超时，供应商只返回响应头
    // 后停住时会占住管理请求；应与代理请求使用一致的 body 读取超时策略。
    let body = response.bytes().await.unwrap_or_default();
    let preview = String::from_utf8_lossy(&body)
        .chars()
        .take(500)
        .collect::<String>();
    Json(json!({
        "ok": status.is_success(),
        "status": status.as_u16(),
        "latency_ms": latency_ms,
        "message": if status.is_success() {
            String::new()
        } else {
            format!("提供商返回 HTTP {}: {}", status.as_u16(), preview)
        }
    }))
    .into_response()
}

pub async fn test_extractor(
    State(state): State<AppState>,
    Json(input): Json<ExtractorTestInput>,
) -> Response {
    let provider = match draft_provider(
        &state,
        input.id,
        input.base_url,
        input.api_key,
        input.proxy_url,
        input.timeout_seconds,
        String::new(),
    )
    .await
    {
        Ok(mut provider) => {
            provider.extractor = input.extractor;
            provider
        }
        Err(response) => return response,
    };
    let client = match build_provider_client(&provider) {
        Ok(client) => client,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
    };
    let (templates, debug_max_bytes) = {
        let snapshot = state.snapshot();
        (
            snapshot.config.extractors.templates.clone(),
            snapshot
                .config
                .debug
                .capture_messages
                .then_some(snapshot.config.debug.max_bytes_per_request),
        )
    };
    let execution = extractor::execute(
        &provider,
        &templates,
        &provider.extractor,
        client,
        debug_max_bytes,
    )
    .await;
    let extractor::ExtractorExecution { result, debug } = execution;
    match result {
        Ok(data) => {
            if let Some(error) = extractor::result_failure(&data) {
                tracing::warn!(
                    provider = %provider.display_name(),
                    base_url = %provider.base_url,
                    %error,
                    "provider extractor test returned invalid result"
                );
                json_with_debug_response(
                    json!({ "ok": false, "error": error, "data": data }),
                    debug,
                )
            } else {
                tracing::info!(
                    provider = %provider.display_name(),
                    base_url = %provider.base_url,
                    items = data.len(),
                    "provider extractor test succeeded"
                );
                json_with_debug_response(json!({ "ok": true, "data": data }), debug)
            }
        }
        Err(error) => {
            tracing::warn!(
                provider = %provider.display_name(),
                base_url = %provider.base_url,
                %error,
                "provider extractor test failed"
            );
            json_with_debug_response(json!({ "ok": false, "error": error }), debug)
        }
    }
}

pub async fn refresh_provider(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    Json(extractor::refresh_provider(&state, &id).await).into_response()
}

pub async fn refresh_providers(State(state): State<AppState>) -> Response {
    Json(extractor::refresh_all(&state).await).into_response()
}

async fn draft_provider(
    state: &AppState,
    id: Option<String>,
    base_url: String,
    api_key: Option<String>,
    proxy_url: String,
    timeout_seconds: u64,
    test_model: String,
) -> Result<ProviderConfig, Response> {
    let existing = {
        let snapshot = state.snapshot();
        id.as_deref()
            .filter(|id| !id.is_empty())
            .and_then(|id| provider_by_id(&snapshot.config, id))
            .cloned()
    };
    let api_key = api_key
        .filter(|value| !value.trim().is_empty())
        .or_else(|| existing.as_ref().map(|provider| provider.api_key.clone()));
    let Some(api_key) = api_key else {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "请先填写 API Key".to_owned(),
        ));
    };
    if timeout_seconds == 0 {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "响应头超时必须大于 0".to_owned(),
        ));
    }
    Ok(ProviderConfig {
        id: "provider-preview".to_owned(),
        name: String::new(),
        base_url,
        api_key,
        priority: 0,
        enabled: true,
        websockets: true,
        compaction_replay: false,
        proxy_url,
        timeout_seconds,
        test_model,
        extractor: ProviderExtractorConfig::default(),
        models: ProviderModels::default(),
    })
}

async fn fetch_models_response(provider: &ProviderConfig, client: reqwest::Client) -> Response {
    match model_catalog::fetch_upstream_models(provider, client).await {
        Ok(models) => Json(json!({ "models": models })).into_response(),
        Err(error) => model_fetch_error(error),
    }
}

fn model_fetch_error(error: ModelFetchError) -> Response {
    api_error(error.status(), error.message().to_owned())
}

pub async fn health() -> impl IntoResponse {
    Json(json!({
        "ok": true,
        "service": "myproxyapi",
        "version": env!("CARGO_PKG_VERSION")
    }))
}

fn provided_management_key(headers: &HeaderMap) -> Option<&str> {
    let bearer = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, value)| value.trim());
    let management_key = headers
        .get("x-management-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    bearer.or(management_key)
}

fn config_view(config: &AppConfig) -> ConfigView {
    ConfigView {
        extractors: config.extractors.clone(),
        rules: config.rules.clone(),
        providers: config
            .providers
            .iter()
            .map(|provider| ProviderView {
                id: provider.id.clone(),
                name: provider.name.clone(),
                base_url: provider.base_url.clone(),
                api_key_set: !provider.api_key.is_empty(),
                priority: provider.priority,
                enabled: provider.enabled,
                websockets: provider.websockets,
                compaction_replay: provider.compaction_replay,
                proxy_url: provider.proxy_url.clone(),
                timeout_seconds: provider.timeout_seconds,
                test_model: provider.test_model.clone(),
                extractor: provider.extractor.clone(),
                models: provider.models.clone(),
            })
            .collect(),
    }
}

fn settings_view(state: &AppState, config: &AppConfig) -> SettingsView {
    SettingsView {
        config_path: state.config_path.display().to_string(),
        server: config.server.clone(),
        management_enabled: !config.management.key.is_empty(),
        management_key_set: !config.management.key.is_empty(),
        api_keys: config
            .api_keys
            .iter()
            .map(|value| ApiKeyView {
                value: value.clone(),
            })
            .collect(),
        websocket: config.websocket.clone(),
        responses: config.responses.clone(),
        session_affinity: config.session_affinity.clone(),
        history_limit: config.history_limit,
        log_limit: config.log_limit,
        debug: config.debug.clone(),
        advanced_priority: config.advanced_priority.clone(),
        extractors: config.extractors.clone(),
        extractor_builtins: crate::config::builtin_extractor_templates(),
    }
}

fn api_error(status: StatusCode, message: String) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}
