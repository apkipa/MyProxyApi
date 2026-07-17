use crate::config::{AppConfig, ProviderConfig};
use crate::model::resolve_upstream_model;
use crate::routing::extract_session_keys;
use crate::rules::{FailureFacts, RuleAction, DEFAULT_LONG_FAILURE_SECONDS};
use crate::state::{now_unix, AppState, AttemptRecord, RequestRecord};
use axum::body::Body;
use axum::extract::{OriginalUri, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::io::{Error as IoError, ErrorKind};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub async fn responses(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let config = state.config.read().await.clone();
    if !authorized(&headers, &config.api_keys) {
        return gateway_error(StatusCode::UNAUTHORIZED, "无效的 API Key", None, 0);
    }

    let request_id = state.runtime.begin_request().await;
    let started_at = now_unix();
    let parsed = match serde_json::from_slice::<Value>(&body) {
        Ok(value) => value,
        Err(_) => {
            let response = gateway_error(StatusCode::BAD_REQUEST, "请求体必须是 JSON", None, 0);
            let record = empty_record(request_id, started_at, "", false);
            return finish_buffered(&state, record, response, config.history_limit).await;
        }
    };
    let model = parsed
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let stream = parsed
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let session_keys = extract_session_keys(&headers, &parsed);
    let record = empty_record(request_id, started_at, &model, stream);

    proxy_inner(
        &state,
        config,
        uri.query(),
        headers,
        body,
        parsed,
        model,
        stream,
        session_keys,
        record,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn proxy_inner(
    state: &AppState,
    config: AppConfig,
    query: Option<&str>,
    headers: HeaderMap,
    original_body: Bytes,
    request_json: Value,
    model: String,
    stream_requested: bool,
    session_keys: Vec<String>,
    mut record: RequestRecord,
) -> Response {
    let sticky = state
        .runtime
        .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
        .await;
    let mut candidates = Vec::new();

    for (index, provider) in config.providers.iter().enumerate() {
        if !provider.enabled || !state.runtime.provider_available(&provider.id).await {
            continue;
        }
        if let Some(upstream_model) = resolve_upstream_model(provider, &model) {
            candidates.push(Candidate {
                provider: provider.clone(),
                upstream_model,
                config_index: index,
            });
        }
    }

    candidates.sort_by(|left, right| {
        right
            .provider
            .priority
            .cmp(&left.provider.priority)
            .then_with(|| {
                let left_sticky = sticky.as_deref() == Some(left.provider.id.as_str());
                let right_sticky = sticky.as_deref() == Some(right.provider.id.as_str());
                right_sticky.cmp(&left_sticky)
            })
            .then_with(|| left.config_index.cmp(&right.config_index))
    });

    if candidates.is_empty() {
        let response = gateway_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "无可用提供商：没有已启用、未处于长失败且支持该模型的提供商",
            None,
            0,
        );
        return finish_buffered(state, record, response, config.history_limit).await;
    }

    let mut total_attempts = 0usize;
    let mut last_failure: Option<BufferedResponse> = None;

    for candidate in candidates {
        let provider = candidate.provider;
        let mut provider_attempt = 0u32;

        loop {
            provider_attempt += 1;
            total_attempts += 1;
            state.runtime.provider_attempt(&provider.id).await;
            let started = Instant::now();

            let mut target = match provider.responses_url() {
                Ok(url) => url,
                Err(error) => {
                    let response = gateway_error(
                        StatusCode::BAD_GATEWAY,
                        &format!("提供商地址无效: {error}"),
                        Some(&provider.id),
                        total_attempts,
                    );
                    record.provider_id = Some(provider.id.clone());
                    return finish_buffered(state, record, response, config.history_limit).await;
                }
            };
            if let Some(query) = query {
                target.set_query(Some(query));
            }

            let client = match state.clients.read().await.get(&provider.id).cloned() {
                Some(client) => client,
                None => {
                    let response = gateway_error(
                        StatusCode::BAD_GATEWAY,
                        "提供商 HTTP Client 不存在",
                        Some(&provider.id),
                        total_attempts,
                    );
                    record.provider_id = Some(provider.id.clone());
                    return finish_buffered(state, record, response, config.history_limit).await;
                }
            };

            let mut upstream_headers = filtered_request_headers(&headers);
            let authorization = match HeaderValue::from_str(&format!("Bearer {}", provider.api_key))
            {
                Ok(value) => value,
                Err(_) => {
                    let response = gateway_error(
                        StatusCode::BAD_GATEWAY,
                        "提供商 API Key 无法写入请求头",
                        Some(&provider.id),
                        total_attempts,
                    );
                    record.provider_id = Some(provider.id.clone());
                    return finish_buffered(state, record, response, config.history_limit).await;
                }
            };
            upstream_headers.insert(AUTHORIZATION, authorization);
            if !upstream_headers.contains_key(CONTENT_TYPE) {
                upstream_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }

            let upstream_body = if candidate.upstream_model != model {
                let mut rewritten = request_json.clone();
                rewritten["model"] = Value::String(candidate.upstream_model.clone());
                Bytes::from(serde_json::to_vec(&rewritten).expect("request JSON is serializable"))
            } else {
                original_body.clone()
            };
            let send = client
                .post(target)
                .headers(upstream_headers)
                .body(upstream_body)
                .send();
            let result =
                tokio::time::timeout(Duration::from_secs(provider.timeout_seconds), send).await;

            let upstream = match result {
                Ok(Ok(response)) => response,
                timed_result => {
                    let latency_ms = elapsed_ms(started);
                    let (error_kind, message) = match timed_result {
                        Err(_) => ("timeout", "等待上游响应头超时".to_owned()),
                        Ok(Err(error)) => {
                            let kind = if error.is_timeout() {
                                "timeout"
                            } else if error.is_connect() {
                                "connect"
                            } else {
                                "network"
                            };
                            (kind, compact_error(&error.to_string()))
                        }
                        Ok(Ok(_)) => unreachable!(),
                    };
                    state
                        .runtime
                        .provider_failed(&provider.id, None, message.clone(), latency_ms)
                        .await;
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_priority: provider.priority,
                        model: &model,
                        stream: stream_requested,
                        attempt: provider_attempt,
                        status: None,
                        error_kind,
                        error_code: None,
                        error_type: None,
                        error_message: Some(&message),
                        http_body: None,
                        headers: None,
                    };
                    let action = first_action(&config, &facts);
                    let buffered = BufferedResponse::gateway(
                        StatusCode::BAD_GATEWAY,
                        format!("上游请求失败: {message}"),
                        provider.id.clone(),
                        total_attempts,
                    );

                    match action {
                        RuleAction::ShortFailure {
                            interval_seconds,
                            max_attempts,
                            long_failure_seconds: _,
                        } if provider_attempt < max_attempts => {
                            state.runtime.provider_short_retry(&provider.id).await;
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "short_retry",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            tokio::time::sleep(Duration::from_secs(interval_seconds)).await;
                            continue;
                        }
                        RuleAction::ShortFailure {
                            long_failure_seconds,
                            ..
                        } => {
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "long_failure",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(
                                    &provider.id,
                                    long_failure_seconds,
                                    message.clone(),
                                )
                                .await;
                            last_failure = Some(buffered);
                            break;
                        }
                        RuleAction::LongFailure { duration_seconds } => {
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "long_failure",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(&provider.id, duration_seconds, message.clone())
                                .await;
                            last_failure = Some(buffered);
                            break;
                        }
                        RuleAction::PassThrough { duration_seconds } => {
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "pass_through",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(&provider.id, duration_seconds, message)
                                .await;
                            record.provider_id = Some(provider.id.clone());
                            return finish_buffered(
                                state,
                                record,
                                buffered.into_response(),
                                config.history_limit,
                            )
                            .await;
                        }
                    }
                }
            };

            let status = upstream.status();
            let latency_ms = elapsed_ms(started);
            if status.is_success() {
                state
                    .runtime
                    .provider_succeeded(&provider.id, status.as_u16(), latency_ms)
                    .await;
                state
                    .runtime
                    .bind_sessions(
                        &session_keys,
                        &provider.id,
                        config.session_affinity.ttl_seconds,
                    )
                    .await;
                record.provider_id = Some(provider.id.clone());
                record.attempts.push(attempt_record(
                    &provider.id,
                    provider_attempt,
                    "success",
                    Some(status.as_u16()),
                    None,
                    latency_ms,
                ));
                tracing::info!(
                    provider = %provider.id,
                    total_attempts,
                    status = status.as_u16(),
                    latency_ms,
                    "proxied responses request"
                );
                return stream_response(
                    upstream,
                    state.clone(),
                    provider.id,
                    total_attempts,
                    config.session_affinity.ttl_seconds,
                    config.history_limit,
                    record,
                );
            }

            let response_headers = filtered_response_headers(upstream.headers());
            let response_body = match upstream.bytes().await {
                Ok(body) => body,
                Err(error) => {
                    let latency_ms = elapsed_ms(started);
                    let message = compact_error(&error.to_string());
                    state
                        .runtime
                        .provider_failed(
                            &provider.id,
                            Some(status.as_u16()),
                            message.clone(),
                            latency_ms,
                        )
                        .await;
                    let buffered = BufferedResponse::gateway(
                        StatusCode::BAD_GATEWAY,
                        format!("读取上游错误响应失败: {message}"),
                        provider.id.clone(),
                        total_attempts,
                    );
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "pass_through",
                        Some(status.as_u16()),
                        Some("body"),
                        latency_ms,
                    ));
                    state
                        .runtime
                        .mark_long_failure(&provider.id, DEFAULT_LONG_FAILURE_SECONDS, message)
                        .await;
                    record.provider_id = Some(provider.id.clone());
                    return finish_buffered(
                        state,
                        record,
                        buffered.into_response(),
                        config.history_limit,
                    )
                    .await;
                }
            };
            let error_info = extract_error_info(&response_body);
            let body_text = String::from_utf8_lossy(&response_body);
            let message = error_info
                .message
                .clone()
                .unwrap_or_else(|| format!("上游返回 HTTP {}", status.as_u16()));
            state
                .runtime
                .provider_failed(
                    &provider.id,
                    Some(status.as_u16()),
                    compact_error(&message),
                    latency_ms,
                )
                .await;
            let facts = FailureFacts {
                provider_id: &provider.id,
                provider_name: provider.display_name(),
                provider_priority: provider.priority,
                model: &model,
                stream: stream_requested,
                attempt: provider_attempt,
                status: Some(status.as_u16()),
                error_kind: "http",
                error_code: error_info.code.as_deref(),
                error_type: error_info.error_type.as_deref(),
                error_message: error_info.message.as_deref(),
                http_body: Some(&body_text),
                headers: Some(&response_headers),
            };
            let action = first_action(&config, &facts);
            let buffered = BufferedResponse {
                status,
                headers: response_headers,
                body: response_body,
                provider_id: provider.id.clone(),
                attempts: total_attempts,
            };

            match action {
                RuleAction::ShortFailure {
                    interval_seconds,
                    max_attempts,
                    ..
                } if provider_attempt < max_attempts => {
                    state.runtime.provider_short_retry(&provider.id).await;
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "short_retry",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    tokio::time::sleep(Duration::from_secs(interval_seconds)).await;
                }
                RuleAction::ShortFailure {
                    long_failure_seconds,
                    ..
                } => {
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "long_failure",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    state
                        .runtime
                        .mark_long_failure(&provider.id, long_failure_seconds, message)
                        .await;
                    last_failure = Some(buffered);
                    break;
                }
                RuleAction::LongFailure { duration_seconds } => {
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "long_failure",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    state
                        .runtime
                        .mark_long_failure(&provider.id, duration_seconds, message)
                        .await;
                    last_failure = Some(buffered);
                    break;
                }
                RuleAction::PassThrough { duration_seconds } => {
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "pass_through",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    state
                        .runtime
                        .mark_long_failure(&provider.id, duration_seconds, message)
                        .await;
                    record.provider_id = Some(provider.id.clone());
                    return finish_buffered(
                        state,
                        record,
                        buffered.into_response(),
                        config.history_limit,
                    )
                    .await;
                }
            }
        }
    }

    let last_status = last_failure.as_ref().map(|failure| failure.status.as_u16());
    let response = gateway_error(
        StatusCode::SERVICE_UNAVAILABLE,
        &match last_status {
            Some(status) => format!(
                "无可用提供商：所有候选提供商均已失败或进入长失败状态，最后上游状态为 HTTP {status}"
            ),
            None => "无可用提供商：所有候选提供商均已失败或进入长失败状态".to_owned(),
        },
        None,
        total_attempts,
    );
    record.status = response.status().as_u16();
    finish_buffered(state, record, response, config.history_limit).await
}

fn first_action(config: &AppConfig, facts: &FailureFacts<'_>) -> RuleAction {
    config
        .rules
        .iter()
        .find(|rule| rule.matches(facts))
        .map(|rule| rule.action.clone())
        .unwrap_or_else(RuleAction::implicit_pass_through)
}

fn stream_response(
    upstream: reqwest::Response,
    state: AppState,
    provider_id: String,
    attempts: usize,
    session_ttl_seconds: u64,
    history_limit: usize,
    mut record: RequestRecord,
) -> Response {
    let status = upstream.status();
    let headers = filtered_response_headers(upstream.headers());
    let is_sse = upstream
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    let mut stream = upstream.bytes_stream();
    let (sender, receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);

    let task_provider_id = provider_id.clone();
    tokio::spawn(async move {
        let mut capture = UsageCapture::new(is_sse);
        let mut completed = true;
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) => {
                    capture.push(&chunk);
                    if sender.send(Ok(chunk)).await.is_err() {
                        completed = false;
                        break;
                    }
                }
                Err(error) => {
                    completed = false;
                    let _ = sender
                        .send(Err(IoError::new(ErrorKind::Other, error.to_string())))
                        .await;
                    break;
                }
            }
        }

        let captured = capture.finish();
        if let Some(response_id) = captured.response_id.as_deref() {
            state
                .runtime
                .bind_response(response_id, &task_provider_id, session_ttl_seconds)
                .await;
        }
        state
            .runtime
            .record_usage(
                &task_provider_id,
                captured.usage.input_tokens,
                captured.usage.output_tokens,
                captured.usage.total_tokens,
            )
            .await;
        record.finished_at = now_unix();
        record.status = status.as_u16();
        record.success = completed && status.is_success();
        record.input_tokens = captured.usage.input_tokens;
        record.output_tokens = captured.usage.output_tokens;
        record.total_tokens = captured.usage.total_tokens;
        state.runtime.finish_request(record, history_limit).await;
    });

    let mut response = Response::builder().status(status);
    copy_headers(response.headers_mut().expect("response headers"), &headers);
    add_proxy_headers(
        response.headers_mut().expect("response headers"),
        &provider_id,
        attempts,
    );
    response
        .body(Body::from_stream(ReceiverStream::new(receiver)))
        .expect("valid upstream response")
}

async fn finish_buffered(
    state: &AppState,
    mut record: RequestRecord,
    response: Response,
    history_limit: usize,
) -> Response {
    record.finished_at = now_unix();
    record.status = response.status().as_u16();
    record.success = response.status().is_success();
    state.runtime.finish_request(record, history_limit).await;
    response
}

fn empty_record(id: u64, started_at: u64, model: &str, stream: bool) -> RequestRecord {
    RequestRecord {
        id,
        started_at,
        finished_at: 0,
        model: model.to_owned(),
        stream,
        provider_id: None,
        status: 0,
        success: false,
        input_tokens: 0,
        output_tokens: 0,
        total_tokens: 0,
        attempts: Vec::new(),
    }
}

fn attempt_record(
    provider_id: &str,
    attempt: u32,
    outcome: &str,
    status: Option<u16>,
    error_kind: Option<&str>,
    latency_ms: u64,
) -> AttemptRecord {
    AttemptRecord {
        provider_id: provider_id.to_owned(),
        attempt,
        outcome: outcome.to_owned(),
        status,
        error_kind: error_kind.map(str::to_owned),
        latency_ms,
    }
}

struct Candidate {
    provider: ProviderConfig,
    upstream_model: String,
    config_index: usize,
}

struct BufferedResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    provider_id: String,
    attempts: usize,
}

impl BufferedResponse {
    fn gateway(status: StatusCode, message: String, provider_id: String, attempts: usize) -> Self {
        let body = serde_json::to_vec(&json!({ "error": { "message": message } }))
            .expect("gateway error is serializable");
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Self {
            status,
            headers,
            body: Bytes::from(body),
            provider_id,
            attempts,
        }
    }

    fn into_response(self) -> Response {
        let mut response = Response::builder().status(self.status);
        copy_headers(
            response.headers_mut().expect("response headers"),
            &self.headers,
        );
        add_proxy_headers(
            response.headers_mut().expect("response headers"),
            &self.provider_id,
            self.attempts,
        );
        response
            .body(Body::from(self.body))
            .expect("valid buffered response")
    }
}

fn gateway_error(
    status: StatusCode,
    message: &str,
    provider_id: Option<&str>,
    attempts: usize,
) -> Response {
    let mut response = (status, Json(json!({ "error": { "message": message } }))).into_response();
    if let Some(provider_id) = provider_id {
        add_proxy_headers(response.headers_mut(), provider_id, attempts);
    }
    response
}

pub(crate) fn authorized(headers: &HeaderMap, keys: &[String]) -> bool {
    if keys.is_empty() {
        return false;
    }
    let bearer = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, key)| key.trim());
    let api_key = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    bearer
        .or(api_key)
        .is_some_and(|candidate| keys.iter().any(|key| key == candidate))
}

fn filtered_request_headers(source: &HeaderMap) -> HeaderMap {
    source
        .iter()
        .filter(|(name, _)| {
            **name != HOST
                && **name != AUTHORIZATION
                && **name != CONTENT_LENGTH
                && name.as_str() != "x-api-key"
                && !is_hop_by_hop(name)
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn filtered_response_headers(source: &HeaderMap) -> HeaderMap {
    source
        .iter()
        .filter(|(name, _)| !is_hop_by_hop(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn is_hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn copy_headers(target: &mut HeaderMap, source: &HeaderMap) {
    for (name, value) in source {
        target.append(name, value.clone());
    }
}

fn add_proxy_headers(headers: &mut HeaderMap, provider_id: &str, attempts: usize) {
    if let Ok(value) = HeaderValue::from_str(provider_id) {
        headers.insert(HeaderName::from_static("x-myproxy-provider"), value);
    }
    if let Ok(value) = HeaderValue::from_str(&attempts.to_string()) {
        headers.insert(HeaderName::from_static("x-myproxy-attempts"), value);
    }
}

#[derive(Default)]
struct ErrorInfo {
    code: Option<String>,
    error_type: Option<String>,
    message: Option<String>,
}

fn extract_error_info(body: &[u8]) -> ErrorInfo {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return ErrorInfo::default();
    };
    let error = value.get("error").unwrap_or(&value);
    ErrorInfo {
        code: error.get("code").and_then(value_as_string),
        error_type: error.get("type").and_then(value_as_string),
        message: error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
    }
}

fn value_as_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_i64().map(|value| value.to_string()))
        .or_else(|| value.as_u64().map(|value| value.to_string()))
}

#[derive(Clone, Copy, Debug, Default)]
struct Usage {
    input_tokens: u64,
    output_tokens: u64,
    total_tokens: u64,
}

#[derive(Default)]
struct CapturedResponse {
    usage: Usage,
    response_id: Option<String>,
}

struct UsageCapture {
    bytes: Vec<u8>,
    is_sse: bool,
}

impl UsageCapture {
    fn new(is_sse: bool) -> Self {
        Self {
            bytes: Vec::new(),
            is_sse,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        const JSON_LIMIT: usize = 8 * 1024 * 1024;
        const SSE_TAIL_LIMIT: usize = 2 * 1024 * 1024;
        if self.is_sse {
            self.bytes.extend_from_slice(chunk);
            if self.bytes.len() > SSE_TAIL_LIMIT {
                let overflow = self.bytes.len() - SSE_TAIL_LIMIT;
                self.bytes.drain(..overflow);
            }
        } else if self.bytes.len() < JSON_LIMIT {
            let remaining = JSON_LIMIT - self.bytes.len();
            self.bytes
                .extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        }
    }

    fn finish(self) -> CapturedResponse {
        if self.is_sse {
            let mut captured = CapturedResponse::default();
            for value in String::from_utf8_lossy(&self.bytes)
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim)
                .filter(|data| !data.is_empty() && *data != "[DONE]")
                .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            {
                merge_capture(&mut captured, &value);
            }
            captured
        } else {
            let mut captured = CapturedResponse::default();
            if let Ok(value) = serde_json::from_slice::<Value>(&self.bytes) {
                merge_capture(&mut captured, &value);
            }
            captured
        }
    }
}

fn merge_capture(captured: &mut CapturedResponse, value: &Value) {
    let response = value.get("response").unwrap_or(value);
    if let Some(id) = response.get("id").and_then(Value::as_str) {
        captured.response_id = Some(id.to_owned());
    }
    let Some(usage) = response.get("usage").or_else(|| value.get("usage")) else {
        return;
    };
    let input_tokens = usage
        .get("input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = usage
        .get("output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_tokens = usage
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| input_tokens.saturating_add(output_tokens));
    captured.usage = Usage {
        input_tokens,
        output_tokens,
        total_tokens,
    };
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

fn compact_error(message: &str) -> String {
    const MAX_CHARS: usize = 240;
    let mut compact = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.chars().count() > MAX_CHARS {
        compact = compact.chars().take(MAX_CHARS).collect();
        compact.push('…');
    }
    compact
}
