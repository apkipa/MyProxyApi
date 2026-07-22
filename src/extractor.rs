use crate::config::{ExtractorTemplate, ProviderConfig, ProviderExtractorConfig};
use crate::debug_capture::{DebugCapture, DebugCaptureBuilder};
use crate::proxy::{content_codings, decode_body};
use crate::state::{now_unix, AppState, ConfigSnapshot};
use bytes::{Bytes, BytesMut};
use futures_util::{future::join_all, StreamExt};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, ACCEPT_ENCODING, CONTENT_TYPE};
use rquickjs::{CatchResultExt, Context, Function, Object, Runtime, Value};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map as JsonMap, Value as JsonValue};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

const EXTRACTOR_MEMORY_LIMIT: usize = 64 * 1024 * 1024;
const EXTRACTOR_STACK_LIMIT: usize = 256 * 1024;
const EXTRACTOR_TIME_LIMIT: Duration = Duration::from_millis(20);
const EXTRACTOR_MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const EXTRACTOR_MAX_RESULT_BYTES: usize = 256 * 1024;
const EXTRACTOR_MAX_RESULT_ITEMS: usize = 100;
const EXTRACTOR_MAX_REQUESTS: usize = 8;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtractedInfo {
    #[serde(default)]
    pub is_valid: Option<bool>,
    #[serde(default)]
    pub invalid_message: Option<String>,
    #[serde(default)]
    pub remaining: Option<f64>,
    #[serde(default)]
    pub balance: Option<f64>,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub plan_name: Option<String>,
    #[serde(default)]
    pub total: Option<f64>,
    #[serde(default)]
    pub used: Option<f64>,
    #[serde(default)]
    pub extra: Option<String>,
    #[serde(default)]
    pub key_multiplier: Option<f64>,
    #[serde(flatten)]
    pub fields: BTreeMap<String, JsonValue>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtractorSnapshot {
    pub status: &'static str,
    pub data: Vec<ExtractedInfo>,
    pub error: Option<String>,
    pub updated_at: Option<u64>,
    pub error_at: Option<u64>,
    pub debug_available: bool,
}

impl Default for ExtractorSnapshot {
    fn default() -> Self {
        Self {
            status: "idle",
            data: Vec::new(),
            error: None,
            updated_at: None,
            error_at: None,
            debug_available: false,
        }
    }
}

pub struct ExtractorExecution {
    pub result: Result<Vec<ExtractedInfo>, String>,
    pub debug: Option<DebugCapture>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtractorRefresh {
    pub provider_id: String,
    pub enabled: bool,
    pub ok: bool,
    pub data: Vec<ExtractedInfo>,
    pub error: Option<String>,
    pub updated_at: Option<u64>,
    pub attempted_at: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtractorRefreshSummary {
    pub refreshed: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub providers: Vec<ExtractorRefresh>,
}

pub fn result_failure(data: &[ExtractedInfo]) -> Option<String> {
    data.iter().find_map(|item| {
        (item.is_valid == Some(false)).then(|| {
            item.invalid_message
                .as_deref()
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .unwrap_or("提取结果无效")
                .to_owned()
        })
    })
}

#[derive(Debug, Serialize, Deserialize)]
struct ExtractorRequest {
    url: String,
    #[serde(default = "default_method")]
    method: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    #[serde(default)]
    body: Option<JsonValue>,
    #[serde(default)]
    optional: bool,
}

enum EvaluatedRequests {
    Single(ExtractorRequest),
    Named(BTreeMap<String, ExtractorRequest>),
}

struct ExtractorHttpResponse {
    status: u16,
    headers: JsonValue,
    content_type: Option<String>,
    body: Bytes,
    value: JsonValue,
    metadata: JsonValue,
}

fn default_method() -> String {
    "GET".to_owned()
}

pub fn valid_parameter_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub fn validate_script(source: &str) -> Result<(), String> {
    if source.trim().is_empty() {
        return Err("脚本不能为空".to_owned());
    }
    with_runtime(|context| {
        let wrapper = format!(
            "(() => {{\n\
             'use strict';\n\
             const params = new Proxy(Object.create(null), {{\n\
               get: (_, name) => `parameter_${{String(name)}}`\n\
             }});\n\
             return (\n{source}\n);\n\
             }})()"
        );
        let config: Object<'_> = context
            .eval(wrapper)
            .catch(context)
            .map_err(|error| format!("脚本语法或初始化错误: {error}"))?;
        let request: Value<'_> = config
            .get("request")
            .catch(context)
            .map_err(|error| format!("读取 request 失败: {error}"))?;
        let requests: Value<'_> = config
            .get("requests")
            .catch(context)
            .map_err(|error| format!("读取 requests 失败: {error}"))?;
        if request.is_object() == requests.is_object() {
            return Err("脚本必须且只能提供 request 或 requests 对象".to_owned());
        }
        config
            .get::<_, Function<'_>>("extractor")
            .catch(context)
            .map_err(|error| format!("缺少 extractor 函数: {error}"))?;
        Ok(())
    })
}

pub async fn execute(
    provider: &ProviderConfig,
    templates: &[ExtractorTemplate],
    extractor: &ProviderExtractorConfig,
    client: reqwest::Client,
    debug_max_bytes: Option<usize>,
) -> ExtractorExecution {
    let mut debug =
        debug_max_bytes.map(|max_bytes| DebugCaptureBuilder::new(0, "extractor", max_bytes));
    let result = execute_into(provider, templates, extractor, client, &mut debug).await;
    ExtractorExecution {
        result,
        debug: debug.map(DebugCaptureBuilder::finish),
    }
}

async fn execute_into(
    provider: &ProviderConfig,
    templates: &[ExtractorTemplate],
    extractor: &ProviderExtractorConfig,
    client: reqwest::Client,
    debug: &mut Option<DebugCaptureBuilder>,
) -> Result<Vec<ExtractedInfo>, String> {
    let result = execute_inner(provider, templates, extractor, client, debug).await;
    if let (Some(capture), Err(error)) = (debug.as_mut(), &result) {
        capture.push_bytes(
            "extractor",
            "extractor_error",
            Some(provider.display_name()),
            None,
            Some("text/plain; charset=utf-8"),
            error.as_bytes(),
        );
    }
    result
}

async fn execute_inner(
    provider: &ProviderConfig,
    templates: &[ExtractorTemplate],
    extractor: &ProviderExtractorConfig,
    client: reqwest::Client,
    debug: &mut Option<DebugCaptureBuilder>,
) -> Result<Vec<ExtractedInfo>, String> {
    let source = resolve_script(templates, extractor)?;
    let params = provider_params(provider, extractor);
    let requests = evaluate_requests(source, &params)?;
    let timeout_seconds = extractor.timeout_seconds.clamp(1, 300);
    let (response_value, metadata, result_status) = match requests {
        EvaluatedRequests::Single(request) => {
            let provider_label = provider.display_name();
            push_debug_json(
                debug,
                "proxy_to_upstream",
                "extractor_request",
                provider_label,
                None,
                &serde_json::to_value(&request).unwrap_or(JsonValue::Null),
            );
            let response = send_request(client, request, timeout_seconds).await?;
            capture_response(debug, provider_label, &response);
            (response.value, response.metadata, Some(response.status))
        }
        EvaluatedRequests::Named(requests) => {
            let mut pending = Vec::with_capacity(requests.len());
            for (name, request) in requests {
                let provider_label = format!("{} · {name}", provider.display_name());
                push_debug_json(
                    debug,
                    "proxy_to_upstream",
                    "extractor_request",
                    &provider_label,
                    None,
                    &json!({ "name": name, "request": &request }),
                );
                let request_client = client.clone();
                pending.push(async move {
                    let optional = request.optional;
                    let result = send_request(request_client, request, timeout_seconds).await;
                    (name, provider_label, optional, result)
                });
            }

            let mut responses = JsonMap::new();
            let mut metadata = JsonMap::new();
            let mut total_response_bytes = 0usize;
            for (name, provider_label, optional, result) in join_all(pending).await {
                match result {
                    Ok(response) => {
                        total_response_bytes = total_response_bytes
                            .checked_add(response.body.len())
                            .ok_or_else(|| "提取器响应总大小溢出".to_owned())?;
                        if total_response_bytes > EXTRACTOR_MAX_RESPONSE_BYTES {
                            return Err(format!(
                                "提取器响应总计超过 {} 字节限制",
                                EXTRACTOR_MAX_RESPONSE_BYTES
                            ));
                        }
                        capture_response(debug, &provider_label, &response);
                        responses.insert(name.clone(), response.value);
                        metadata.insert(name, response.metadata);
                    }
                    Err(error) if optional => {
                        if let Some(capture) = debug.as_mut() {
                            capture.push_bytes(
                                "extractor",
                                "extractor_request_error",
                                Some(&provider_label),
                                None,
                                Some("text/plain; charset=utf-8"),
                                error.as_bytes(),
                            );
                        }
                        responses.insert(name.clone(), JsonValue::Null);
                        metadata.insert(
                            name,
                            json!({
                                "status": null,
                                "ok": false,
                                "headers": {},
                                "text": "",
                                "error": error,
                            }),
                        );
                    }
                    Err(error) => {
                        return Err(format!("提取器请求 {name} 失败: {error}"));
                    }
                }
            }
            (
                JsonValue::Object(responses),
                JsonValue::Object(metadata),
                None,
            )
        }
    };

    let data = evaluate_extractor(source, &params, &response_value, &metadata)?;
    if let Some(capture) = debug.as_mut() {
        let body = serde_json::to_vec_pretty(&data).unwrap_or_default();
        capture.push_bytes(
            "extractor",
            "extractor_result",
            Some(provider.display_name()),
            result_status,
            Some("application/json"),
            &body,
        );
    }
    Ok(data)
}

async fn send_request(
    client: reqwest::Client,
    request: ExtractorRequest,
    timeout_seconds: u64,
) -> Result<ExtractorHttpResponse, String> {
    let url = reqwest::Url::parse(request.url.trim())
        .map_err(|error| format!("提取器请求 URL 无效: {error}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("提取器请求 URL 只支持 http/https".to_owned());
    }
    let method = request
        .method
        .parse::<reqwest::Method>()
        .map_err(|_| format!("提取器不支持 HTTP 方法 {}", request.method))?;
    let mut headers = HeaderMap::new();
    for (name, value) in request.headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| format!("提取器请求 Header 名称无效: {error}"))?;
        let value = HeaderValue::from_str(&value)
            .map_err(|error| format!("提取器请求 Header 值无效: {error}"))?;
        headers.insert(name, value);
    }
    if !headers.contains_key(ACCEPT) {
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    }
    headers.insert(
        ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, deflate, br, zstd"),
    );
    let has_content_type = headers.contains_key(CONTENT_TYPE);

    let mut builder = client.request(method, url).headers(headers);
    if let Some(body) = request.body {
        match body {
            JsonValue::String(body) => builder = builder.body(body),
            body => {
                if !has_content_type {
                    builder = builder.header(CONTENT_TYPE, "application/json");
                }
                builder = builder.body(
                    serde_json::to_vec(&body)
                        .map_err(|error| format!("序列化提取器请求体失败: {error}"))?,
                );
            }
        }
    }

    let timeout = Duration::from_secs(timeout_seconds);
    let response = tokio::time::timeout(timeout, builder.timeout(timeout).send())
        .await
        .map_err(|_| "提取器请求超时".to_owned())?
        .map_err(|error| format!("提取器请求失败: {error}"))?;
    let status = response.status();
    let codings = content_codings(response.headers())?;
    let response_headers = json_headers(response.headers());
    let response_content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = tokio::time::timeout(timeout, read_limited_body(response))
        .await
        .map_err(|_| "读取提取器响应超时".to_owned())??;
    let body = decode_body(body, &codings, EXTRACTOR_MAX_RESPONSE_BYTES)
        .await
        .map_err(|error| format!("解压提取器响应失败: {error}"))?;
    let text = String::from_utf8_lossy(&body).into_owned();
    let response_value = if body.is_empty() {
        JsonValue::Null
    } else {
        serde_json::from_slice(&body).unwrap_or_else(|_| JsonValue::String(text.clone()))
    };
    let metadata = json!({
        "status": status.as_u16(),
        "ok": status.is_success(),
        "headers": &response_headers,
        "text": text,
    });
    Ok(ExtractorHttpResponse {
        status: status.as_u16(),
        headers: response_headers,
        content_type: response_content_type,
        body,
        value: response_value,
        metadata,
    })
}

fn capture_response(
    debug: &mut Option<DebugCaptureBuilder>,
    provider_label: &str,
    response: &ExtractorHttpResponse,
) {
    push_debug_json(
        debug,
        "upstream_to_proxy",
        "extractor_response_headers",
        provider_label,
        Some(response.status),
        &json!({
            "status": response.status,
            "headers": &response.headers,
        }),
    );
    if let Some(capture) = debug.as_mut() {
        capture.push_bytes(
            "upstream_to_proxy",
            "extractor_response",
            Some(provider_label),
            Some(response.status),
            response.content_type.as_deref(),
            &response.body,
        );
    }
}

pub async fn refresh_provider(state: &AppState, provider_id: &str) -> ExtractorRefresh {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    let Some(provider) = config
        .providers
        .iter()
        .find(|provider| provider.id == provider_id)
    else {
        return ExtractorRefresh {
            provider_id: provider_id.to_owned(),
            enabled: false,
            ok: false,
            data: Vec::new(),
            error: Some("提供商不存在".to_owned()),
            updated_at: None,
            attempted_at: None,
        };
    };
    let debug_max_bytes = config
        .debug
        .capture_messages
        .then_some(config.debug.max_bytes_per_request);
    if !provider.enabled {
        state.runtime.extractor_suspend(provider_id).await;
        return ExtractorRefresh {
            provider_id: provider_id.to_owned(),
            enabled: false,
            ok: true,
            data: Vec::new(),
            error: None,
            updated_at: None,
            attempted_at: None,
        };
    }
    if !provider.extractor.enabled {
        state.runtime.extractor_clear(provider_id).await;
        crate::priority::recompute_provider(state, provider_id).await;
        return ExtractorRefresh {
            provider_id: provider_id.to_owned(),
            enabled: false,
            ok: true,
            data: Vec::new(),
            error: None,
            updated_at: None,
            attempted_at: None,
        };
    }
    let mut extractor_guard = state
        .runtime
        .extractor_started(provider_id, debug_max_bytes)
        .await;
    let client = snapshot.clients.get(provider_id).cloned();
    let result = match client {
        Some(client) => {
            execute_into(
                provider,
                &config.extractors.templates,
                &provider.extractor,
                client,
                extractor_guard.debug_mut(),
            )
            .await
        }
        None => {
            let error = "提供商 HTTP Client 不存在".to_owned();
            if let Some(capture) = extractor_guard.debug_mut().as_mut() {
                capture.push_bytes(
                    "extractor",
                    "extractor_error",
                    Some(provider.display_name()),
                    None,
                    Some("text/plain; charset=utf-8"),
                    error.as_bytes(),
                );
            }
            Err(error)
        }
    };
    let updated_at = now_unix();
    match result {
        Ok(data) => {
            if let Some(error) = result_failure(&data) {
                tracing::warn!(provider = %provider_id, %error, "provider extractor refresh returned invalid result");
                extractor_guard.failed(error.clone(), updated_at);
                crate::priority::recompute_provider(state, provider_id).await;
                return ExtractorRefresh {
                    provider_id: provider_id.to_owned(),
                    enabled: true,
                    ok: false,
                    data: Vec::new(),
                    error: Some(error),
                    updated_at: None,
                    attempted_at: Some(updated_at),
                };
            }
            extractor_guard.succeeded(data.clone(), updated_at);
            crate::priority::recompute_provider(state, provider_id).await;
            ExtractorRefresh {
                provider_id: provider_id.to_owned(),
                enabled: true,
                ok: true,
                data,
                error: None,
                updated_at: Some(updated_at),
                attempted_at: Some(updated_at),
            }
        }
        Err(error) => {
            tracing::warn!(provider = %provider_id, %error, "provider extractor refresh failed");
            extractor_guard.failed(error.clone(), updated_at);
            crate::priority::recompute_provider(state, provider_id).await;
            ExtractorRefresh {
                provider_id: provider_id.to_owned(),
                enabled: true,
                ok: false,
                data: Vec::new(),
                error: Some(error),
                updated_at: None,
                attempted_at: Some(updated_at),
            }
        }
    }
}

fn push_debug_json(
    debug: &mut Option<DebugCaptureBuilder>,
    direction: &str,
    kind: &str,
    provider_label: &str,
    status: Option<u16>,
    value: &JsonValue,
) {
    let Some(capture) = debug.as_mut() else {
        return;
    };
    let body = serde_json::to_vec_pretty(value).unwrap_or_default();
    capture.push_bytes(
        direction,
        kind,
        Some(provider_label),
        status,
        Some("application/json"),
        &body,
    );
}

pub async fn refresh_all(state: &AppState) -> ExtractorRefreshSummary {
    let snapshot = state.snapshot();
    let provider_ids: Vec<String> = snapshot
        .config
        .providers
        .iter()
        .map(|provider| provider.id.clone())
        .collect();
    let mut providers = Vec::new();
    for provider_id in provider_ids {
        let result = refresh_provider(state, &provider_id).await;
        if result.enabled {
            providers.push(result);
        }
    }
    let succeeded = providers.iter().filter(|result| result.ok).count();
    let failed = providers.len().saturating_sub(succeeded);
    ExtractorRefreshSummary {
        refreshed: providers.len(),
        succeeded,
        failed,
        providers,
    }
}

pub fn spawn_full_refresh(state: AppState) {
    state.extractor_refresh_queue.request_all();
}

pub fn spawn_incremental_refresh(
    state: AppState,
    previous: Arc<ConfigSnapshot>,
    next: Arc<ConfigSnapshot>,
) {
    let templates_changed =
        previous.config.extractors.templates != next.config.extractors.templates;
    let previous: HashMap<_, _> = previous
        .config
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider))
        .collect();
    let changed = next.config.providers.iter().filter_map(|provider| {
        (templates_changed
            || previous
                .get(provider.id.as_str())
                .is_none_or(|old| *old != provider))
        .then(|| provider.id.clone())
    });
    state.extractor_refresh_queue.request_providers(changed);
}

pub fn spawn_scheduler(state: AppState) {
    tokio::spawn(async move {
        loop {
            let interval = state.snapshot().config.extractors.refresh_interval_seconds;
            if interval == 0 {
                state.extractor_refresh_queue.notified().await;
                refresh_queued(&state).await;
                continue;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(interval)) => {
                    let _ = refresh_all(&state).await;
                }
                _ = state.extractor_refresh_queue.notified() => {
                    refresh_queued(&state).await;
                }
            }
        }
    });
}

async fn refresh_queued(state: &AppState) {
    let (all, provider_ids) = state.extractor_refresh_queue.take();
    let summary = if all {
        refresh_all(state).await
    } else {
        let mut providers = Vec::new();
        for provider_id in provider_ids {
            let result = refresh_provider(state, &provider_id).await;
            if result.enabled {
                providers.push(result);
            }
        }
        let succeeded = providers.iter().filter(|result| result.ok).count();
        ExtractorRefreshSummary {
            refreshed: providers.len(),
            succeeded,
            failed: providers.len().saturating_sub(succeeded),
            providers,
        }
    };
    if summary.refreshed > 0 || all {
        tracing::info!(
            refreshed = summary.refreshed,
            succeeded = summary.succeeded,
            failed = summary.failed,
            "provider extractors background refresh finished"
        );
    }
}

fn resolve_script<'a>(
    templates: &'a [ExtractorTemplate],
    extractor: &'a ProviderExtractorConfig,
) -> Result<&'a str, String> {
    if extractor.template_id.trim().is_empty() {
        if extractor.script.trim().is_empty() {
            return Err("自定义提取器脚本不能为空".to_owned());
        }
        return Ok(&extractor.script);
    }
    templates
        .iter()
        .find(|template| template.id == extractor.template_id)
        .map(|template| template.script.as_str())
        .ok_or_else(|| format!("提取器模板 {} 不存在", extractor.template_id))
}

fn provider_params(
    provider: &ProviderConfig,
    extractor: &ProviderExtractorConfig,
) -> BTreeMap<String, String> {
    let mut params = extractor.params.clone();
    params.insert(
        "baseUrl".to_owned(),
        provider.base_url.trim_end_matches('/').to_owned(),
    );
    params.insert("apiKey".to_owned(), provider.api_key.clone());
    params.insert("providerId".to_owned(), provider.id.clone());
    params.insert(
        "providerName".to_owned(),
        provider.display_name().to_owned(),
    );
    params.insert("proxyUrl".to_owned(), provider.proxy_url.clone());
    params
}

fn evaluate_requests(
    source: &str,
    params: &BTreeMap<String, String>,
) -> Result<EvaluatedRequests, String> {
    with_runtime(|context| {
        let config = evaluate_config(context, source, params)?;
        let request: Value<'_> = config
            .get("request")
            .catch(context)
            .map_err(|error| format!("读取 request 失败: {error}"))?;
        let requests: Value<'_> = config
            .get("requests")
            .catch(context)
            .map_err(|error| format!("读取 requests 失败: {error}"))?;
        if request.is_object() == requests.is_object() {
            return Err("脚本必须且只能提供 request 或 requests 对象".to_owned());
        }
        if request.is_object() {
            let request = stringify(context, request)?;
            return serde_json::from_str(&request)
                .map(EvaluatedRequests::Single)
                .map_err(|error| format!("request 格式无效: {error}"));
        }

        let requests = stringify(context, requests)?;
        let requests: BTreeMap<String, ExtractorRequest> = serde_json::from_str(&requests)
            .map_err(|error| format!("requests 格式无效: {error}"))?;
        if requests.is_empty() {
            return Err("requests 不能为空".to_owned());
        }
        if requests.len() > EXTRACTOR_MAX_REQUESTS {
            return Err(format!("requests 不能超过 {} 项", EXTRACTOR_MAX_REQUESTS));
        }
        for name in requests.keys() {
            if !valid_parameter_name(name) {
                return Err(format!("requests 名称 {name} 无效"));
            }
        }
        Ok(EvaluatedRequests::Named(requests))
    })
}

fn evaluate_extractor(
    source: &str,
    params: &BTreeMap<String, String>,
    response: &JsonValue,
    metadata: &JsonValue,
) -> Result<Vec<ExtractedInfo>, String> {
    let response =
        serde_json::to_string(response).map_err(|error| format!("序列化提取响应失败: {error}"))?;
    let metadata = serde_json::to_string(metadata)
        .map_err(|error| format!("序列化提取响应元数据失败: {error}"))?;
    with_runtime(|context| {
        let config = evaluate_config(context, source, params)?;
        let extractor: Function<'_> = config
            .get("extractor")
            .catch(context)
            .map_err(|error| format!("读取 extractor 失败: {error}"))?;
        let response = context
            .json_parse(response)
            .catch(context)
            .map_err(|error| format!("传入响应数据失败: {error}"))?;
        let metadata = context
            .json_parse(metadata)
            .catch(context)
            .map_err(|error| format!("传入响应元数据失败: {error}"))?;
        let result: rquickjs::Value<'_> = extractor
            .call((response, metadata))
            .catch(context)
            .map_err(|error| format!("执行 extractor 失败: {error}"))?;
        let result = stringify(context, result)?;
        if result.len() > EXTRACTOR_MAX_RESULT_BYTES {
            return Err(format!(
                "提取结果超过 {} 字节限制",
                EXTRACTOR_MAX_RESULT_BYTES
            ));
        }
        let value: JsonValue =
            serde_json::from_str(&result).map_err(|error| format!("提取结果不是 JSON: {error}"))?;
        let data = if value.is_array() {
            serde_json::from_value::<Vec<ExtractedInfo>>(value)
                .map_err(|error| format!("提取结果数组格式无效: {error}"))?
        } else {
            vec![serde_json::from_value::<ExtractedInfo>(value)
                .map_err(|error| format!("提取结果格式无效: {error}"))?]
        };
        if data.is_empty() {
            return Err("提取结果数组不能为空".to_owned());
        }
        if data.len() > EXTRACTOR_MAX_RESULT_ITEMS {
            return Err(format!(
                "提取结果不能超过 {} 项",
                EXTRACTOR_MAX_RESULT_ITEMS
            ));
        }
        Ok(data)
    })
}

fn evaluate_config<'js>(
    context: &rquickjs::Ctx<'js>,
    source: &str,
    params: &BTreeMap<String, String>,
) -> Result<Object<'js>, String> {
    let params = serde_json::to_string(params)
        .and_then(|value| serde_json::to_string(&value))
        .map_err(|error| format!("编码提取器参数失败: {error}"))?;
    let wrapper = format!(
        "(() => {{\n\
         'use strict';\n\
         const deepFreeze = value => {{\n\
           if (value && typeof value === 'object' && !Object.isFrozen(value)) {{\n\
             Object.freeze(value);\n\
             for (const key of Reflect.ownKeys(value)) deepFreeze(value[key]);\n\
           }}\n\
           return value;\n\
         }};\n\
         const params = deepFreeze(JSON.parse({params}));\n\
         return (\n{source}\n);\n\
         }})()"
    );
    context
        .eval(wrapper)
        .catch(context)
        .map_err(|error| format!("解析提取器脚本失败: {error}"))
}

fn with_runtime<T>(
    callback: impl for<'js> FnOnce(&rquickjs::Ctx<'js>) -> Result<T, String>,
) -> Result<T, String> {
    let runtime = Runtime::new().map_err(|error| format!("创建 QuickJS Runtime 失败: {error}"))?;
    runtime.set_memory_limit(EXTRACTOR_MEMORY_LIMIT);
    runtime.set_max_stack_size(EXTRACTOR_STACK_LIMIT);
    let started = Instant::now();
    let _interrupt_guard = crate::javascript::install_interrupt_handler(&runtime, move || {
        started.elapsed() >= EXTRACTOR_TIME_LIMIT
    });
    let context =
        Context::full(&runtime).map_err(|error| format!("创建 QuickJS Context 失败: {error}"))?;
    context.with(|context| callback(&context))
}

fn stringify<'js, V>(context: &rquickjs::Ctx<'js>, value: V) -> Result<String, String>
where
    V: rquickjs::IntoJs<'js>,
{
    context
        .json_stringify(value)
        .catch(context)
        .map_err(|error| format!("序列化 JavaScript 值失败: {error}"))?
        .ok_or_else(|| "JavaScript 值无法序列化为 JSON".to_owned())?
        .get()
        .catch(context)
        .map_err(|error| format!("读取 JavaScript JSON 字符串失败: {error}"))
}

fn json_headers(headers: &HeaderMap) -> JsonValue {
    let mut result = JsonMap::new();
    for (name, value) in headers {
        if let Ok(value) = value.to_str() {
            result.insert(
                name.as_str().to_owned(),
                JsonValue::String(value.to_owned()),
            );
        }
    }
    JsonValue::Object(result)
}

async fn read_limited_body(response: reqwest::Response) -> Result<Bytes, String> {
    if response
        .content_length()
        .is_some_and(|length| length > EXTRACTOR_MAX_RESPONSE_BYTES as u64)
    {
        return Err(format!(
            "提取器响应超过 {} 字节限制",
            EXTRACTOR_MAX_RESPONSE_BYTES
        ));
    }
    let mut body = BytesMut::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| format!("读取提取器响应失败: {error}"))?;
        if body.len().saturating_add(chunk.len()) > EXTRACTOR_MAX_RESPONSE_BYTES {
            return Err(format!(
                "提取器响应超过 {} 字节限制",
                EXTRACTOR_MAX_RESPONSE_BYTES
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}
