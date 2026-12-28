use crate::config::{AppConfig, ProviderConfig};
use crate::model::resolve_upstream_model;
use crate::proxy::authorized;
use crate::state::{AppState, ConfigSnapshot};
use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, future::join_all};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};

#[derive(Default)]
pub struct ModelCatalogStore {
    providers: RwLock<HashMap<String, CatalogEntry>>,
    refresh_lock: Mutex<()>,
}

#[derive(Clone)]
struct CatalogEntry {
    source: CatalogSource,
    models: Vec<String>,
}

#[derive(Clone, PartialEq, Eq)]
struct CatalogSource {
    base_url: String,
    api_key: String,
    proxy_url: String,
}

impl ModelCatalogStore {
    async fn snapshot(&self) -> HashMap<String, CatalogEntry> {
        self.providers.read().await.clone()
    }

    async fn replace(&self, provider: &ProviderConfig, models: Vec<String>) {
        self.providers.write().await.insert(
            provider.id.clone(),
            CatalogEntry {
                source: catalog_source(provider),
                models,
            },
        );
    }

    async fn remove(&self, provider_id: &str) {
        self.providers.write().await.remove(provider_id);
    }

    async fn retain(&self, provider_ids: &HashSet<String>) {
        self.providers
            .write()
            .await
            .retain(|provider_id, _| provider_ids.contains(provider_id));
    }
}

#[derive(Debug)]
pub enum ModelFetchError {
    Invalid(String),
    Timeout(String),
    Upstream(String),
}

impl ModelFetchError {
    pub fn message(&self) -> &str {
        match self {
            Self::Invalid(message) | Self::Timeout(message) | Self::Upstream(message) => message,
        }
    }

    pub fn status(&self) -> StatusCode {
        match self {
            Self::Invalid(_) => StatusCode::BAD_REQUEST,
            Self::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            Self::Upstream(_) => StatusCode::BAD_GATEWAY,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderModelRefresh {
    pub ok: bool,
    pub source: &'static str,
    pub models: Vec<String>,
    pub message: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ModelRefreshSummary {
    pub providers: usize,
    pub updated: usize,
    pub configured: usize,
    pub failed: usize,
    pub available_models: usize,
    pub errors: Vec<ModelRefreshFailure>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ModelRefreshFailure {
    pub provider_id: String,
    pub provider_name: String,
    pub message: String,
}

pub async fn list_models(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    if !authorized(&headers, &config.api_keys) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "message": "无效的 API Key" } })),
        )
            .into_response();
    }

    let models = available_model_ids(&state, config).await;
    Json(json!({
        "object": "list",
        "data": models.into_iter().map(|id| json!({
            "id": id,
            "object": "model",
            "owned_by": "myproxyapi"
        })).collect::<Vec<_>>()
    }))
    .into_response()
}

pub fn spawn_full_refresh(state: AppState) {
    state.model_refresh_queue.request_all();
}

pub fn spawn_incremental_refresh(
    state: AppState,
    previous: Arc<ConfigSnapshot>,
    next: Arc<ConfigSnapshot>,
) {
    let previous_by_id: HashMap<_, _> = previous
        .config
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider))
        .collect();
    let changed = next
        .config
        .providers
        .iter()
        .filter(|provider| previous_by_id.get(provider.id.as_str()).copied() != Some(*provider))
        .map(|provider| provider.id.clone());
    state.model_refresh_queue.request_providers(changed);
}

pub fn spawn_scheduler(state: AppState) {
    tokio::spawn(async move {
        loop {
            state.model_refresh_queue.notified().await;
            let (all, provider_ids) = state.model_refresh_queue.take();
            let summary = if all {
                refresh_all(&state).await
            } else {
                let ids = provider_ids.into_iter().collect::<HashSet<_>>();
                let snapshot = state.snapshot();
                let selected = snapshot
                    .config
                    .providers
                    .iter()
                    .filter(|provider| ids.contains(&provider.id))
                    .cloned()
                    .collect();
                refresh_selected(&state, selected).await
            };
            if summary.providers > 0 || all {
                tracing::info!(
                    providers = summary.providers,
                    updated = summary.updated,
                    configured = summary.configured,
                    failed = summary.failed,
                    available_models = summary.available_models,
                    "model catalog background refresh finished"
                );
            }
        }
    });
}

pub async fn refresh_all(state: &AppState) -> ModelRefreshSummary {
    let snapshot = state.snapshot();
    refresh_selected(state, snapshot.config.providers.clone()).await
}

pub async fn refresh_provider(
    state: &AppState,
    provider_id: &str,
) -> Result<ProviderModelRefresh, ModelFetchError> {
    let _guard = state.model_catalog.refresh_lock.lock().await;
    let snapshot = state.snapshot();
    let provider = snapshot
        .config
        .providers
        .iter()
        .find(|provider| provider.id == provider_id)
        .ok_or_else(|| ModelFetchError::Invalid("提供商不存在".to_owned()))?;

    if !provider.enabled {
        state.model_catalog.remove(provider_id).await;
        return Ok(ProviderModelRefresh {
            ok: true,
            source: "disabled",
            models: Vec::new(),
            message: String::new(),
        });
    }

    if !provider.models.mappings.is_empty() {
        state.model_catalog.remove(provider_id).await;
        return Ok(ProviderModelRefresh {
            ok: true,
            source: "mappings",
            models: configured_model_ids(provider),
            message: String::new(),
        });
    }

    let client = snapshot
        .clients
        .get(provider_id)
        .cloned()
        .ok_or_else(|| ModelFetchError::Upstream("提供商 HTTP Client 不存在".to_owned()))?;
    let models = fetch_upstream_models(provider, client).await?;
    if current_provider_matches(state, provider).await {
        state.model_catalog.replace(provider, models.clone()).await;
    } else {
        return Err(ModelFetchError::Upstream(
            "刷新期间提供商配置已变化，请重试".to_owned(),
        ));
    }
    Ok(ProviderModelRefresh {
        ok: true,
        source: "upstream",
        models,
        message: String::new(),
    })
}

async fn refresh_selected(state: &AppState, selected: Vec<ProviderConfig>) -> ModelRefreshSummary {
    let _guard = state.model_catalog.refresh_lock.lock().await;
    let snapshot = state.snapshot();
    let current_config = &snapshot.config;
    let provider_ids = current_config
        .providers
        .iter()
        .map(|provider| provider.id.clone())
        .collect::<HashSet<_>>();
    state.model_catalog.retain(&provider_ids).await;
    let current_by_id: HashMap<_, _> = current_config
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider))
        .collect();

    let mut summary = ModelRefreshSummary::default();
    let clients = snapshot.clients.clone();
    let mut pending = Vec::new();

    for provider in selected {
        if current_by_id.get(provider.id.as_str()).copied() != Some(&provider) {
            continue;
        }
        summary.providers += 1;
        if !provider.enabled {
            state.model_catalog.remove(&provider.id).await;
            continue;
        }
        if !provider.models.mappings.is_empty() {
            state.model_catalog.remove(&provider.id).await;
            summary.configured += 1;
            continue;
        }
        let client = clients.get(&provider.id).cloned();
        pending.push(async move {
            let result = match client {
                Some(client) => fetch_upstream_models(&provider, client).await,
                None => Err(ModelFetchError::Upstream(
                    "提供商 HTTP Client 不存在".to_owned(),
                )),
            };
            (provider, result)
        });
    }

    for (provider, result) in join_all(pending).await {
        match result {
            Ok(models) if current_provider_matches(state, &provider).await => {
                state.model_catalog.replace(&provider, models).await;
                summary.updated += 1;
            }
            Ok(_) => {
                summary.failed += 1;
                summary.errors.push(ModelRefreshFailure {
                    provider_id: provider.id.clone(),
                    provider_name: provider.display_name().to_owned(),
                    message: "刷新期间提供商配置已变化".to_owned(),
                });
            }
            Err(error) => {
                tracing::warn!(
                    provider = %provider.id,
                    error = %error.message(),
                    "model catalog refresh failed"
                );
                summary.failed += 1;
                summary.errors.push(ModelRefreshFailure {
                    provider_id: provider.id.clone(),
                    provider_name: provider.display_name().to_owned(),
                    message: error.message().to_owned(),
                });
            }
        }
    }
    let current = state.snapshot();
    summary.available_models = available_model_ids(state, &current.config).await.len();
    summary
}

async fn current_provider_matches(state: &AppState, expected: &ProviderConfig) -> bool {
    state
        .snapshot()
        .config
        .providers
        .iter()
        .find(|provider| provider.id == expected.id)
        == Some(expected)
}

async fn available_model_ids(state: &AppState, config: &AppConfig) -> Vec<String> {
    let catalogs = state.model_catalog.snapshot().await;
    let mut models = BTreeMap::<String, String>::new();
    for provider in &config.providers {
        if !provider.enabled || !state.runtime.provider_available(&provider.id).await {
            continue;
        }
        let candidates = if provider.models.mappings.is_empty() {
            catalogs
                .get(&provider.id)
                .filter(|entry| entry.source == catalog_source(provider))
                .map(|entry| entry.models.clone())
                .unwrap_or_default()
        } else {
            configured_model_ids(provider)
        };
        for model in candidates {
            if resolve_upstream_model(provider, &model).is_some() {
                models.entry(model.to_ascii_lowercase()).or_insert(model);
            }
        }
    }
    models.into_values().collect()
}

fn catalog_source(provider: &ProviderConfig) -> CatalogSource {
    CatalogSource {
        base_url: provider.base_url.clone(),
        api_key: provider.api_key.clone(),
        proxy_url: provider.proxy_url.clone(),
    }
}

fn configured_model_ids(provider: &ProviderConfig) -> Vec<String> {
    let mut models = provider
        .models
        .mappings
        .iter()
        .map(|mapping| mapping.from.trim())
        .filter(|model| !model.is_empty())
        .filter(|model| resolve_upstream_model(provider, model).is_some())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    normalize_models(&mut models);
    models
}

pub async fn fetch_upstream_models(
    provider: &ProviderConfig,
    client: reqwest::Client,
) -> Result<Vec<String>, ModelFetchError> {
    let url = provider
        .models_url()
        .map_err(|error| ModelFetchError::Invalid(error.to_owned()))?;
    let timeout = Duration::from_secs(provider.timeout_seconds);
    match tokio::time::timeout(timeout, async {
        let response = client
            .get(url)
            .bearer_auth(&provider.api_key)
            .timeout(timeout)
            .send()
            .await
            .map_err(|error| ModelFetchError::Upstream(format!("拉取模型失败: {error}")))?;
        let status = response.status();
        let body = read_model_body(response).await?;
        if !status.is_success() {
            return Err(ModelFetchError::Upstream(format!(
                "模型接口返回 HTTP {}: {}",
                status.as_u16(),
                String::from_utf8_lossy(&body)
                    .chars()
                    .take(300)
                    .collect::<String>()
            )));
        }
        let value = serde_json::from_slice::<Value>(&body).map_err(|error| {
            ModelFetchError::Upstream(format!("模型响应不是有效 JSON: {error}"))
        })?;
        let mut models = extract_model_names(&value);
        normalize_models(&mut models);
        Ok(models)
    })
    .await
    {
        Ok(result) => result,
        Err(_) => Err(ModelFetchError::Timeout("拉取模型超时".to_owned())),
    }
}

async fn read_model_body(response: reqwest::Response) -> Result<Vec<u8>, ModelFetchError> {
    const MAX_MODEL_BODY_BYTES: usize = 16 * 1024 * 1024;
    if response
        .content_length()
        .is_some_and(|length| length > MAX_MODEL_BODY_BYTES as u64)
    {
        return Err(ModelFetchError::Upstream(format!(
            "模型响应超过 {MAX_MODEL_BODY_BYTES} 字节限制"
        )));
    }
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|error| ModelFetchError::Upstream(format!("读取模型响应失败: {error}")))?;
        if body.len().saturating_add(chunk.len()) > MAX_MODEL_BODY_BYTES {
            return Err(ModelFetchError::Upstream(format!(
                "模型响应超过 {MAX_MODEL_BODY_BYTES} 字节限制"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn normalize_models(models: &mut Vec<String>) {
    models.sort_by_key(|model| model.to_ascii_lowercase());
    models.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
}

fn extract_model_names(value: &Value) -> Vec<String> {
    let mut models = Vec::new();
    let arrays = [
        value.as_array(),
        value.get("data").and_then(Value::as_array),
        value.get("models").and_then(Value::as_array),
        value.pointer("/result/data").and_then(Value::as_array),
        value.pointer("/result/models").and_then(Value::as_array),
    ];
    for items in arrays.into_iter().flatten() {
        for item in items {
            let name = item.as_str().or_else(|| {
                ["id", "name", "model"]
                    .into_iter()
                    .find_map(|field| item.get(field).and_then(Value::as_str))
            });
            if let Some(name) = name.map(str::trim).filter(|name| !name.is_empty()) {
                models.push(name.to_owned());
            }
        }
    }
    models
}
