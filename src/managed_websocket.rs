use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::model::resolve_upstream_model;
use crate::proxy::{content_codings, decode_body, decoded_reader, MAX_DECODED_ERROR_BYTES};
use crate::routing::extract_session_keys;
use crate::rules::{FailureFacts, RuleAction};
use crate::state::{now_unix, AppState, AttemptRecord, RequestRecord};
use crate::usage::TokenUsage;
use axum::extract::ws::{Message as DownstreamMessage, WebSocket};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Version};
use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use reqwest_websocket::{
    Error as WebSocketError, HandshakeError, Message as UpstreamMessage, RequestBuilderExt,
};
use serde_json::{json, Value};
use std::io::{Error as IoError, ErrorKind};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;

pub async fn handle(
    mut downstream: WebSocket,
    state: AppState,
    headers: HeaderMap,
    query: Option<String>,
    protocols: Vec<String>,
) {
    let mut session = ManagedSession {
        affinity_keys: vec![format!("websocket:{}", uuid::Uuid::new_v4())],
        ..ManagedSession::default()
    };
    loop {
        let message = match downstream.next().await {
            Some(Ok(DownstreamMessage::Ping(payload))) => {
                if downstream
                    .send(DownstreamMessage::Pong(payload))
                    .await
                    .is_err()
                {
                    return;
                }
                continue;
            }
            Some(Ok(DownstreamMessage::Pong(_))) => continue,
            Some(Ok(message @ DownstreamMessage::Text(_)))
            | Some(Ok(message @ DownstreamMessage::Binary(_))) => message,
            Some(Ok(DownstreamMessage::Close(_))) | None | Some(Err(_)) => return,
        };
        let bytes = match &message {
            DownstreamMessage::Text(text) => text.as_str().as_bytes(),
            DownstreamMessage::Binary(bytes) => bytes.as_ref(),
            _ => continue,
        };
        let raw = match serde_json::from_slice::<Value>(bytes) {
            Ok(value) => value,
            Err(error) => {
                if !send_error_event(
                    &mut downstream,
                    &format!("WebSocket 消息不是有效 JSON: {error}"),
                )
                .await
                {
                    return;
                }
                continue;
            }
        };
        session.add_affinity_keys(extract_session_keys(&headers, &raw));
        let normalized = match normalize_request(&session, &raw) {
            Ok(value) => value,
            Err(message) => {
                if !send_error_event(&mut downstream, &message).await {
                    return;
                }
                continue;
            }
        };
        if !process_turn(
            &mut downstream,
            &state,
            &headers,
            query.as_deref(),
            &protocols,
            &mut session,
            raw,
            normalized,
        )
        .await
        {
            return;
        }
    }
}

#[derive(Default)]
struct ManagedSession {
    affinity_keys: Vec<String>,
    last_request: Option<Value>,
    last_output: Vec<Value>,
}

impl ManagedSession {
    fn add_affinity_keys(&mut self, keys: Vec<String>) {
        for key in keys {
            if !self.affinity_keys.contains(&key) {
                self.affinity_keys.push(key);
            }
        }
    }

    fn complete(&mut self, request: Value, capture: &TurnCapture) {
        self.last_request = Some(request);
        self.last_output = capture.output.clone();
    }
}

fn normalize_request(session: &ManagedSession, raw: &Value) -> Result<Value, String> {
    let raw_object = raw
        .as_object()
        .ok_or_else(|| "WebSocket 请求必须是 JSON 对象".to_owned())?;
    let request_type = raw_object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !matches!(request_type, "response.create" | "response.append") {
        return Err(format!("不支持的 WebSocket 请求类型: {request_type}"));
    }
    let next_input = raw_object
        .get("input")
        .cloned()
        .unwrap_or_else(|| Value::Array(Vec::new()));
    if !next_input.is_array() {
        return Err("WebSocket 请求的 input 必须是数组".to_owned());
    }

    let is_subsequent = session.last_request.is_some();
    let mut normalized = if let Some(last_request) = session.last_request.as_ref() {
        if should_replace_transcript(request_type, &next_input) {
            inherit_request_fields(raw.clone(), last_request)
        } else {
            let mut merged = last_request.clone();
            let mut input = last_request
                .get("input")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            input.extend(session.last_output.iter().cloned());
            input.extend(next_input.as_array().into_iter().flatten().cloned());
            if let Some(object) = merged.as_object_mut() {
                for (key, value) in raw_object {
                    if !matches!(key.as_str(), "type" | "input") {
                        object.insert(key.clone(), value.clone());
                    }
                }
                object.insert("input".to_owned(), Value::Array(input));
            }
            merged
        }
    } else {
        if request_type == "response.append" {
            return Err("response.append 之前必须先发送 response.create".to_owned());
        }
        raw.clone()
    };

    let object = normalized
        .as_object_mut()
        .ok_or_else(|| "WebSocket 请求必须是 JSON 对象".to_owned())?;
    object.remove("type");
    if is_subsequent {
        object.remove("previous_response_id");
    }
    object.insert("stream".to_owned(), Value::Bool(true));
    if !object.contains_key("input") {
        object.insert("input".to_owned(), Value::Array(Vec::new()));
    }
    let model = object
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    if model.is_empty() {
        return Err("response.create 缺少 model".to_owned());
    }
    Ok(normalized)
}

fn inherit_request_fields(mut current: Value, previous: &Value) -> Value {
    let Some(current_object) = current.as_object_mut() else {
        return current;
    };
    current_object.remove("type");
    for field in [
        "model",
        "instructions",
        "tools",
        "tool_choice",
        "parallel_tool_calls",
        "reasoning",
        "metadata",
        "store",
    ] {
        if !current_object.contains_key(field) {
            if let Some(value) = previous.get(field) {
                current_object.insert(field.to_owned(), value.clone());
            }
        }
    }
    current
}

fn should_replace_transcript(request_type: &str, input: &Value) -> bool {
    matches!(request_type, "response.create" | "response.append")
        && input.as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item.get("role").and_then(Value::as_str) == Some("assistant")
                    || matches!(
                        item.get("type").and_then(Value::as_str),
                        Some("compaction" | "reasoning")
                    )
            })
        })
}

async fn process_turn(
    downstream: &mut WebSocket,
    state: &AppState,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    protocols: &[String],
    session: &mut ManagedSession,
    raw_request: Value,
    request: Value,
) -> bool {
    let model = request
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let config = state.config.read().await.clone();
    let session_keys = session.affinity_keys.clone();
    let sticky = state
        .runtime
        .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
        .await;
    let candidates = candidates(state, &config, &model, sticky.as_deref()).await;
    let request_id = state.runtime.begin_request().await;
    let mut debug_capture = config.debug.capture_messages.then(|| {
        DebugCaptureBuilder::new(
            request_id,
            "websocket_managed",
            config.debug.max_bytes_per_request,
        )
    });
    if let Some(capture) = debug_capture.as_mut() {
        let body = serde_json::to_vec(&raw_request).expect("managed request JSON is serializable");
        capture.push_bytes(
            "client_to_proxy",
            "websocket_text",
            None,
            None,
            Some("application/json"),
            &body,
        );
    }
    let mut record = RequestRecord {
        id: request_id,
        started_at: now_unix(),
        finished_at: 0,
        model: model.clone(),
        stream: true,
        provider_id: None,
        status: 0,
        success: false,
        debug_capture_available: false,
        usage_reported: false,
        input_tokens: 0,
        output_tokens: 0,
        reasoning_tokens: 0,
        cached_tokens: 0,
        cache_read_tokens: 0,
        cache_creation_tokens: 0,
        total_tokens: 0,
        attempts: Vec::new(),
        debug_capture,
    };

    if candidates.is_empty() {
        let message = "无可用提供商：没有已启用、未处于长失败且支持该模型的提供商";
        let alive = send_error_event(downstream, message).await;
        finish_failed_record(state, record, config.history_limit, 503).await;
        return alive;
    }

    let mut last_error = "所有候选提供商均失败".to_owned();
    for candidate in candidates {
        let provider = candidate.provider;
        let mut provider_attempt = 0u32;
        loop {
            provider_attempt += 1;
            state.runtime.provider_attempt(&provider.id).await;
            let mut upstream_request = request.clone();
            upstream_request["model"] = Value::String(candidate.upstream_model.clone());
            let result = if provider.websockets {
                execute_websocket_turn(
                    downstream,
                    state,
                    &provider,
                    incoming_headers,
                    query,
                    protocols,
                    upstream_request,
                    record.debug_capture.as_mut(),
                )
                .await
            } else {
                execute_http_turn(
                    downstream,
                    state,
                    &provider,
                    incoming_headers,
                    query,
                    upstream_request,
                    record.debug_capture.as_mut(),
                )
                .await
            };
            match result {
                Ok(success) => {
                    state
                        .runtime
                        .provider_succeeded(&provider.id, success.status, success.latency_ms)
                        .await;
                    state
                        .runtime
                        .bind_sessions(
                            &session_keys,
                            &provider.id,
                            config.session_affinity.ttl_seconds,
                        )
                        .await;
                    if let Some(response_id) = success.capture.response_id.as_deref() {
                        state
                            .runtime
                            .bind_response(
                                response_id,
                                &provider.id,
                                config.session_affinity.ttl_seconds,
                            )
                            .await;
                    }
                    record.provider_id = Some(provider.id.clone());
                    record.attempts.push(attempt_record(
                        &provider.id,
                        provider_attempt,
                        "success",
                        Some(success.status),
                        None,
                        success.latency_ms,
                    ));
                    record.finished_at = now_unix();
                    record.status = success.status;
                    record.success = true;
                    record.usage_reported = success.capture.usage.reported;
                    record.input_tokens = success.capture.usage.input_tokens;
                    record.output_tokens = success.capture.usage.output_tokens;
                    record.reasoning_tokens = success.capture.usage.reasoning_tokens;
                    record.cached_tokens = success.capture.usage.cached_tokens;
                    record.cache_read_tokens = success.capture.usage.cache_read_tokens;
                    record.cache_creation_tokens = success.capture.usage.cache_creation_tokens;
                    record.total_tokens = success.capture.usage.total_tokens;
                    state
                        .runtime
                        .finish_request(record, config.history_limit)
                        .await;
                    session.complete(request, &success.capture);
                    return true;
                }
                Err(failure) => {
                    last_error = failure.message.clone();
                    if failure.body.is_empty() {
                        if let Some(capture) = record.debug_capture.as_mut() {
                            capture.push_bytes(
                                "upstream_to_proxy",
                                "transport_error",
                                Some(provider.display_name()),
                                failure.status,
                                Some("text/plain"),
                                failure.message.as_bytes(),
                            );
                        }
                    }
                    state
                        .runtime
                        .provider_failed(
                            &provider.id,
                            failure.status,
                            failure.message.clone(),
                            failure.latency_ms,
                        )
                        .await;
                    let error_info = extract_error_info(&failure.body);
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_priority: provider.priority,
                        model: &model,
                        stream: true,
                        attempt: provider_attempt,
                        status: failure.status,
                        error_kind: failure.kind,
                        error_code: error_info.code.as_deref(),
                        error_type: error_info.error_type.as_deref(),
                        error_message: Some(&failure.message),
                        http_body: (!failure.body.is_empty()).then_some(failure.body.as_str()),
                        headers: failure.headers.as_ref(),
                    };
                    let action = first_action(&config, &facts);
                    if failure.downstream_closed {
                        record.attempts.push(attempt_record(
                            &provider.id,
                            provider_attempt,
                            "pass_through",
                            failure.status,
                            Some(failure.kind),
                            failure.latency_ms,
                        ));
                        finish_failed_record(state, record, config.history_limit, 499).await;
                        return false;
                    }
                    if failure.emitted {
                        let duration = long_failure_duration(&action);
                        state
                            .runtime
                            .mark_long_failure(&provider.id, duration, failure.message.clone())
                            .await;
                        record.attempts.push(attempt_record(
                            &provider.id,
                            provider_attempt,
                            "pass_through",
                            failure.status,
                            Some(failure.kind),
                            failure.latency_ms,
                        ));
                        record.provider_id = Some(provider.id.clone());
                        let alive = send_error_event(downstream, &failure.message).await;
                        finish_failed_record(
                            state,
                            record,
                            config.history_limit,
                            failure.status.unwrap_or(502),
                        )
                        .await;
                        return alive;
                    }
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
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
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
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(
                                    &provider.id,
                                    long_failure_seconds,
                                    failure.message,
                                )
                                .await;
                            break;
                        }
                        RuleAction::LongFailure { duration_seconds } => {
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "long_failure",
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(&provider.id, duration_seconds, failure.message)
                                .await;
                            break;
                        }
                        RuleAction::PassThrough { duration_seconds } => {
                            record.attempts.push(attempt_record(
                                &provider.id,
                                provider_attempt,
                                "pass_through",
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            state
                                .runtime
                                .mark_long_failure(
                                    &provider.id,
                                    duration_seconds,
                                    failure.message.clone(),
                                )
                                .await;
                            record.provider_id = Some(provider.id.clone());
                            let alive = send_error_event(downstream, &failure.message).await;
                            finish_failed_record(
                                state,
                                record,
                                config.history_limit,
                                failure.status.unwrap_or(502),
                            )
                            .await;
                            return alive;
                        }
                    }
                }
            }
        }
    }

    let message =
        format!("无可用提供商：所有候选提供商均已失败或进入长失败状态；最后错误：{last_error}");
    let alive = send_error_event(downstream, &message).await;
    finish_failed_record(state, record, config.history_limit, 503).await;
    alive
}

async fn candidates(
    state: &AppState,
    config: &AppConfig,
    model: &str,
    sticky: Option<&str>,
) -> Vec<Candidate> {
    let mut candidates = Vec::new();
    for (index, provider) in config.providers.iter().enumerate() {
        if !provider.enabled || !state.runtime.provider_available(&provider.id).await {
            continue;
        }
        if let Some(upstream_model) = resolve_upstream_model(provider, model) {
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
                let left_sticky = sticky == Some(left.provider.id.as_str());
                let right_sticky = sticky == Some(right.provider.id.as_str());
                right_sticky.cmp(&left_sticky)
            })
            .then_with(|| left.config_index.cmp(&right.config_index))
    });
    candidates
}

async fn execute_websocket_turn(
    downstream: &mut WebSocket,
    state: &AppState,
    provider: &ProviderConfig,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    protocols: &[String],
    mut request: Value,
    mut debug_capture: Option<&mut DebugCaptureBuilder>,
) -> Result<TurnSuccess, TurnFailure> {
    let started = Instant::now();
    let mut upstream = connect_upstream(state, provider, query, incoming_headers, protocols)
        .await
        .map_err(|failure| TurnFailure {
            kind: failure.kind,
            status: failure.status,
            message: failure.message,
            body: String::new(),
            headers: None,
            emitted: false,
            downstream_closed: false,
            latency_ms: elapsed_ms(started),
        })?;
    request["type"] = Value::String("response.create".to_owned());
    let payload =
        serde_json::to_string(&request).map_err(|error| TurnFailure::local(error.to_string()))?;
    upstream
        .send(UpstreamMessage::Text(payload))
        .await
        .map_err(|error| TurnFailure::network("network", error.to_string(), elapsed_ms(started)))?;

    let mut capture = TurnCapture::default();
    let mut emitted = false;
    loop {
        let message = match upstream.next().await {
            Some(Ok(message)) => message,
            Some(Err(error)) => {
                return Err(TurnFailure::stream(
                    "network",
                    error.to_string(),
                    emitted,
                    elapsed_ms(started),
                ))
            }
            None => {
                return Err(TurnFailure::stream(
                    "network",
                    "上游 WebSocket 在 response.completed 前关闭".to_owned(),
                    emitted,
                    elapsed_ms(started),
                ))
            }
        };
        match message {
            UpstreamMessage::Text(text) => {
                if let Some(capture) = debug_capture.as_mut() {
                    capture.push_bytes(
                        "upstream_to_proxy",
                        "websocket_text",
                        Some(provider.display_name()),
                        Some(101),
                        None,
                        text.as_bytes(),
                    );
                }
                let value = serde_json::from_str::<Value>(&text).ok();
                if value.as_ref().is_some_and(is_error_event) {
                    return Err(TurnFailure::event(
                        value.as_ref().expect("checked"),
                        emitted,
                        elapsed_ms(started),
                    ));
                }
                if let Some(value) = value.as_ref() {
                    capture.observe(value);
                }
                if downstream
                    .send(DownstreamMessage::Text(text.into()))
                    .await
                    .is_err()
                {
                    return Err(TurnFailure::downstream(emitted, elapsed_ms(started)));
                }
                emitted = true;
                if capture.terminal {
                    return Ok(TurnSuccess {
                        status: 101,
                        latency_ms: elapsed_ms(started),
                        capture,
                    });
                }
            }
            UpstreamMessage::Binary(bytes) => {
                if let Some(capture) = debug_capture.as_mut() {
                    capture.push_bytes(
                        "upstream_to_proxy",
                        "websocket_binary",
                        Some(provider.display_name()),
                        Some(101),
                        None,
                        &bytes,
                    );
                }
                let value = serde_json::from_slice::<Value>(&bytes).ok();
                if value.as_ref().is_some_and(is_error_event) {
                    return Err(TurnFailure::event(
                        value.as_ref().expect("checked"),
                        emitted,
                        elapsed_ms(started),
                    ));
                }
                if let Some(value) = value.as_ref() {
                    capture.observe(value);
                }
                if downstream
                    .send(DownstreamMessage::Binary(bytes))
                    .await
                    .is_err()
                {
                    return Err(TurnFailure::downstream(emitted, elapsed_ms(started)));
                }
                emitted = true;
                if capture.terminal {
                    return Ok(TurnSuccess {
                        status: 101,
                        latency_ms: elapsed_ms(started),
                        capture,
                    });
                }
            }
            UpstreamMessage::Ping(bytes) => {
                if upstream.send(UpstreamMessage::Pong(bytes)).await.is_err() {
                    return Err(TurnFailure::stream(
                        "network",
                        "回复上游 WebSocket Ping 失败".to_owned(),
                        emitted,
                        elapsed_ms(started),
                    ));
                }
            }
            UpstreamMessage::Pong(_) => {}
            UpstreamMessage::Close { code, reason } => {
                return Err(TurnFailure::stream(
                    "network",
                    format!("上游 WebSocket 已关闭: {code:?} {reason}"),
                    emitted,
                    elapsed_ms(started),
                ))
            }
        }
    }
}

async fn execute_http_turn(
    downstream: &mut WebSocket,
    state: &AppState,
    provider: &ProviderConfig,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    request: Value,
    mut debug_capture: Option<&mut DebugCaptureBuilder>,
) -> Result<TurnSuccess, TurnFailure> {
    let started = Instant::now();
    let client = state
        .clients
        .read()
        .await
        .get(&provider.id)
        .cloned()
        .ok_or_else(|| {
            TurnFailure::network("connect", "提供商 HTTP Client 不存在".to_owned(), 0)
        })?;
    let mut url = provider
        .responses_url()
        .map_err(|error| TurnFailure::network("connect", error, 0))?;
    if let Some(query) = query {
        url.set_query(Some(query));
    }
    let body =
        serde_json::to_vec(&request).map_err(|error| TurnFailure::local(error.to_string()))?;
    let mut headers = upstream_headers(incoming_headers);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let response = match tokio::time::timeout(
        Duration::from_secs(provider.timeout_seconds),
        client
            .post(url)
            .headers(headers)
            .bearer_auth(&provider.api_key)
            .body(body)
            .send(),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            let kind = if error.is_timeout() {
                "timeout"
            } else if error.is_connect() {
                "connect"
            } else {
                "network"
            };
            return Err(TurnFailure::network(
                kind,
                compact_error(&error.to_string()),
                elapsed_ms(started),
            ));
        }
        Err(_) => {
            return Err(TurnFailure::network(
                "timeout",
                "等待上游响应头超时".to_owned(),
                elapsed_ms(started),
            ))
        }
    };
    let status = response.status();
    let response_content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let response_headers = response.headers().clone();
    let response_codings = match content_codings(&response_headers) {
        Ok(codings) => codings,
        Err(message) => {
            return Err(TurnFailure {
                kind: "body",
                status: Some(status.as_u16()),
                message,
                body: String::new(),
                headers: Some(response_headers),
                emitted: false,
                downstream_closed: false,
                latency_ms: elapsed_ms(started),
            })
        }
    };
    if !status.is_success() {
        let body = response.bytes().await.unwrap_or_default();
        let body = decode_body(body, &response_codings, MAX_DECODED_ERROR_BYTES)
            .await
            .map_err(|message| TurnFailure {
                kind: "body",
                status: Some(status.as_u16()),
                message: format!("上游错误响应压缩解码失败: {message}"),
                body: String::new(),
                headers: Some(response_headers.clone()),
                emitted: false,
                downstream_closed: false,
                latency_ms: elapsed_ms(started),
            })?;
        if let Some(capture) = debug_capture.as_mut() {
            capture.push_bytes(
                "upstream_to_proxy",
                "response",
                Some(provider.display_name()),
                Some(status.as_u16()),
                response_content_type.as_deref(),
                &body,
            );
        }
        let body_text = String::from_utf8_lossy(&body).to_string();
        let info = extract_error_info(&body_text);
        return Err(TurnFailure {
            kind: "http",
            status: Some(status.as_u16()),
            message: info
                .message
                .unwrap_or_else(|| format!("上游返回 HTTP {}", status.as_u16())),
            body: body_text,
            headers: Some(response_headers),
            emitted: false,
            downstream_closed: false,
            latency_ms: elapsed_ms(started),
        });
    }
    let is_sse = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    if !is_sse {
        let body = response.bytes().await.map_err(|error| {
            TurnFailure::network("network", error.to_string(), elapsed_ms(started))
        })?;
        let body = decode_body(body, &response_codings, MAX_DECODED_ERROR_BYTES)
            .await
            .map_err(|message| {
                TurnFailure::network(
                    "body",
                    format!("上游响应压缩解码失败: {message}"),
                    elapsed_ms(started),
                )
            })?;
        if let Some(capture) = debug_capture.as_mut() {
            capture.push_bytes(
                "upstream_to_proxy",
                "response",
                Some(provider.display_name()),
                Some(status.as_u16()),
                response_content_type.as_deref(),
                &body,
            );
        }
        let response_value = serde_json::from_slice::<Value>(&body).map_err(|error| {
            TurnFailure::network(
                "body",
                format!("上游响应不是有效 JSON: {error}"),
                elapsed_ms(started),
            )
        })?;
        let event = if response_value.get("type").is_some() {
            response_value
        } else {
            json!({ "type": "response.completed", "response": response_value })
        };
        let mut capture = TurnCapture::default();
        capture.observe(&event);
        if downstream
            .send(DownstreamMessage::Text(event.to_string().into()))
            .await
            .is_err()
        {
            return Err(TurnFailure::downstream(false, elapsed_ms(started)));
        }
        return Ok(TurnSuccess {
            status: status.as_u16(),
            latency_ms: elapsed_ms(started),
            capture,
        });
    }

    let mut decoder = SseDecoder::default();
    let stream = response
        .bytes_stream()
        .map(|item| item.map_err(|error| IoError::new(ErrorKind::Other, error.to_string())));
    let reader = StreamReader::new(stream);
    let mut reader = decoded_reader(reader, &response_codings);
    let mut read_buffer = BytesMut::with_capacity(16 * 1024);
    let debug_response_index = debug_capture.as_mut().and_then(|capture| {
        capture.start_message(
            "upstream_to_proxy",
            "response",
            Some(provider.display_name()),
            Some(status.as_u16()),
            response_content_type.as_deref(),
        )
    });
    let mut capture = TurnCapture::default();
    let mut emitted = false;
    loop {
        if read_buffer.capacity() == 0 {
            read_buffer.reserve(16 * 1024);
        }
        let read = reader.read_buf(&mut read_buffer).await.map_err(|error| {
            TurnFailure::stream("body", error.to_string(), emitted, elapsed_ms(started))
        })?;
        if read == 0 {
            break;
        }
        let chunk = read_buffer.split().freeze();
        if let (Some(capture), Some(index)) = (debug_capture.as_mut(), debug_response_index) {
            capture.append_bytes(index, &chunk);
        }
        for data in decoder.push(&chunk) {
            if data == "[DONE]" {
                continue;
            }
            let value = serde_json::from_str::<Value>(&data).ok();
            if value.as_ref().is_some_and(is_error_event) {
                return Err(TurnFailure::event(
                    value.as_ref().expect("checked"),
                    emitted,
                    elapsed_ms(started),
                ));
            }
            if let Some(value) = value.as_ref() {
                capture.observe(value);
            }
            if downstream
                .send(DownstreamMessage::Text(data.into()))
                .await
                .is_err()
            {
                return Err(TurnFailure::downstream(emitted, elapsed_ms(started)));
            }
            emitted = true;
            if capture.terminal {
                return Ok(TurnSuccess {
                    status: status.as_u16(),
                    latency_ms: elapsed_ms(started),
                    capture,
                });
            }
        }
    }
    for data in decoder.finish() {
        if data != "[DONE]" {
            let value = serde_json::from_str::<Value>(&data).ok();
            if value.as_ref().is_some_and(is_error_event) {
                return Err(TurnFailure::event(
                    value.as_ref().expect("checked"),
                    emitted,
                    elapsed_ms(started),
                ));
            }
            if let Some(value) = value.as_ref() {
                capture.observe(&value);
            }
            if downstream
                .send(DownstreamMessage::Text(data.into()))
                .await
                .is_err()
            {
                return Err(TurnFailure::downstream(emitted, elapsed_ms(started)));
            }
            emitted = true;
            if capture.terminal {
                return Ok(TurnSuccess {
                    status: status.as_u16(),
                    latency_ms: elapsed_ms(started),
                    capture,
                });
            }
        }
    }
    let message = if emitted {
        "上游 SSE 在 response.completed 前结束"
    } else {
        "上游 SSE 未返回事件"
    };
    Err(TurnFailure::stream(
        "body",
        message.to_owned(),
        emitted,
        elapsed_ms(started),
    ))
}

async fn connect_upstream(
    state: &AppState,
    provider: &ProviderConfig,
    query: Option<&str>,
    incoming_headers: &HeaderMap,
    protocols: &[String],
) -> Result<reqwest_websocket::WebSocket, ConnectFailure> {
    let mut url = provider.responses_url().map_err(|message| ConnectFailure {
        kind: "connect",
        status: None,
        message,
    })?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme).map_err(|_| ConnectFailure {
        kind: "connect",
        status: None,
        message: "无法生成上游 WebSocket 地址".to_owned(),
    })?;
    if let Some(query) = query {
        url.set_query(Some(query));
    }
    let client = state
        .clients
        .read()
        .await
        .get(&provider.id)
        .cloned()
        .ok_or_else(|| ConnectFailure {
            kind: "connect",
            status: None,
            message: "提供商 HTTP Client 不存在".to_owned(),
        })?;
    let mut request = client
        .get(url)
        .version(Version::HTTP_11)
        .headers(upstream_headers(incoming_headers))
        .bearer_auth(&provider.api_key)
        .upgrade();
    if !protocols.is_empty() {
        request = request.protocols(protocols.iter().cloned());
    }
    match tokio::time::timeout(Duration::from_secs(provider.timeout_seconds), async {
        request.send().await?.into_websocket().await
    })
    .await
    {
        Ok(Ok(websocket)) => Ok(websocket),
        Err(_) => Err(ConnectFailure {
            kind: "timeout",
            status: None,
            message: "WebSocket 上游握手超时".to_owned(),
        }),
        Ok(Err(error)) => Err(websocket_failure(error)),
    }
}

fn upstream_headers(source: &HeaderMap) -> HeaderMap {
    source
        .iter()
        .filter(|(name, _)| !excluded_header(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn excluded_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host"
            | "authorization"
            | "x-api-key"
            | "connection"
            | "upgrade"
            | "content-length"
            | "sec-websocket-key"
            | "sec-websocket-version"
            | "sec-websocket-protocol"
            | "sec-websocket-extensions"
            | "transfer-encoding"
    )
}

fn websocket_failure(error: WebSocketError) -> ConnectFailure {
    let status = match &error {
        WebSocketError::Handshake(HandshakeError::UnexpectedStatusCode(status)) => {
            Some(status.as_u16())
        }
        _ => None,
    };
    ConnectFailure {
        kind: if status.is_some() { "http" } else { "connect" },
        status,
        message: compact_error(&error.to_string()),
    }
}

#[derive(Default)]
struct TurnCapture {
    usage: TokenUsage,
    response_id: Option<String>,
    output: Vec<Value>,
    terminal: bool,
}

impl TurnCapture {
    fn observe(&mut self, value: &Value) {
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let response = value.get("response").unwrap_or(value);
        if let Some(id) = response.get("id").and_then(Value::as_str) {
            self.response_id = Some(id.to_owned());
        }
        self.usage.observe_event(value);
        if let Some(output) = response.get("output").and_then(Value::as_array) {
            self.output = output.clone();
        } else if event_type == "response.output_item.done" {
            if let Some(item) = value.get("item") {
                self.output.push(item.clone());
            }
        }
        if matches!(
            event_type,
            "response.completed" | "response.done" | "response.incomplete"
        ) {
            self.terminal = true;
        }
    }
}

struct TurnSuccess {
    status: u16,
    latency_ms: u64,
    capture: TurnCapture,
}

struct TurnFailure {
    kind: &'static str,
    status: Option<u16>,
    message: String,
    body: String,
    headers: Option<HeaderMap>,
    emitted: bool,
    downstream_closed: bool,
    latency_ms: u64,
}

impl TurnFailure {
    fn local(message: String) -> Self {
        Self::network("body", message, 0)
    }

    fn network(kind: &'static str, message: String, latency_ms: u64) -> Self {
        Self {
            kind,
            status: None,
            message: compact_error(&message),
            body: String::new(),
            headers: None,
            emitted: false,
            downstream_closed: false,
            latency_ms,
        }
    }

    fn stream(kind: &'static str, message: String, emitted: bool, latency_ms: u64) -> Self {
        Self {
            emitted,
            ..Self::network(kind, message, latency_ms)
        }
    }

    fn downstream(emitted: bool, latency_ms: u64) -> Self {
        Self {
            downstream_closed: true,
            emitted,
            ..Self::network("downstream", "下游 WebSocket 已关闭".to_owned(), latency_ms)
        }
    }

    fn event(value: &Value, emitted: bool, latency_ms: u64) -> Self {
        let body = value.to_string();
        let info = extract_error_info(&body);
        Self {
            kind: "event",
            status: None,
            message: info
                .message
                .unwrap_or_else(|| "上游返回 WebSocket error 事件".to_owned()),
            body,
            headers: None,
            emitted,
            downstream_closed: false,
            latency_ms,
        }
    }
}

struct Candidate {
    provider: ProviderConfig,
    upstream_model: String,
    config_index: usize,
}

struct ConnectFailure {
    kind: &'static str,
    status: Option<u16>,
    message: String,
}

#[derive(Default)]
struct ErrorInfo {
    code: Option<String>,
    error_type: Option<String>,
    message: Option<String>,
}

fn extract_error_info(body: &str) -> ErrorInfo {
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return ErrorInfo::default();
    };
    let error = value
        .get("error")
        .or_else(|| {
            value
                .get("response")
                .and_then(|response| response.get("error"))
        })
        .unwrap_or(&value);
    ErrorInfo {
        code: error.get("code").and_then(value_as_string),
        error_type: error.get("type").and_then(value_as_string),
        message: error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| error.as_str().map(str::to_owned)),
    }
}

fn value_as_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_i64().map(|value| value.to_string()))
        .or_else(|| value.as_u64().map(|value| value.to_string()))
}

fn is_error_event(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("error" | "response.failed")
    )
}

fn first_action(config: &AppConfig, facts: &FailureFacts<'_>) -> RuleAction {
    config
        .rules
        .iter()
        .find(|rule| rule.matches(facts))
        .map(|rule| rule.action.clone())
        .unwrap_or_else(RuleAction::implicit_pass_through)
}

fn long_failure_duration(action: &RuleAction) -> u64 {
    match action {
        RuleAction::ShortFailure {
            long_failure_seconds,
            ..
        } => *long_failure_seconds,
        RuleAction::LongFailure { duration_seconds }
        | RuleAction::PassThrough { duration_seconds } => *duration_seconds,
    }
}

async fn send_error_event(downstream: &mut WebSocket, message: &str) -> bool {
    downstream
        .send(DownstreamMessage::Text(
            json!({ "type": "error", "error": { "message": message } })
                .to_string()
                .into(),
        ))
        .await
        .is_ok()
}

async fn finish_failed_record(
    state: &AppState,
    mut record: RequestRecord,
    history_limit: usize,
    status: u16,
) {
    record.finished_at = now_unix();
    record.status = status;
    record.success = false;
    state.runtime.finish_request(record, history_limit).await;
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

#[derive(Default)]
struct SseDecoder {
    buffer: Vec<u8>,
}

impl SseDecoder {
    fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some((index, delimiter_len)) = find_sse_delimiter(&self.buffer) {
            let block = self.buffer.drain(..index).collect::<Vec<_>>();
            self.buffer.drain(..delimiter_len);
            if let Some(data) = sse_data(&block) {
                events.push(data);
            }
        }
        events
    }

    fn finish(mut self) -> Vec<String> {
        if self.buffer.is_empty() {
            Vec::new()
        } else {
            sse_data(&std::mem::take(&mut self.buffer))
                .into_iter()
                .collect()
        }
    }
}

fn find_sse_delimiter(buffer: &[u8]) -> Option<(usize, usize)> {
    let lf = buffer.windows(2).position(|window| window == b"\n\n");
    let crlf = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    match (lf, crlf) {
        (Some(left), Some(right)) if left <= right => Some((left, 2)),
        (Some(_), Some(right)) => Some((right, 4)),
        (Some(index), None) => Some((index, 2)),
        (None, Some(index)) => Some((index, 4)),
        (None, None) => None,
    }
}

fn sse_data(block: &[u8]) -> Option<String> {
    let data = String::from_utf8_lossy(block)
        .lines()
        .filter_map(|line| line.trim_end_matches('\r').strip_prefix("data:"))
        .map(str::trim_start)
        .collect::<Vec<_>>()
        .join("\n");
    (!data.is_empty()).then_some(data)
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
