use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::model::resolve_upstream_model;
use crate::proxy::{content_codings, decode_body, decoded_reader, MAX_DECODED_ERROR_BYTES};
use crate::routing::extract_session_keys;
use crate::rules::{retry_interval_duration, FailureFacts, RuleAction};
use crate::state::{
    build_provider_websocket_client, now_unix, AppState, AttemptRecord, RequestRecord,
};
use crate::usage::TokenUsage;
use crate::websocket::{
    acknowledge_received_close, upstream_websocket_protocols, websocket_options,
    WEBSOCKET_MAX_MESSAGE_BYTES,
};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, SEC_WEBSOCKET_PROTOCOL};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use bytes::BytesMut;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::Error as IoError;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;
use yawc::close::CloseCode;
use yawc::{Frame, HttpWebSocket, OpCode, WebSocket, WebSocketError};

type DownstreamSender = SplitSink<HttpWebSocket, Frame>;
type DownstreamReceiver = SplitStream<HttpWebSocket>;
const MAX_PENDING_MESSAGES: usize = 64;
const CODEX_LOCAL_COMPACTION_SUMMARY_PREFIX: &str = "Another language model started to solve this problem and produced a summary of its thinking process. You also have access to the state of the tools that were used by that language model. Use this to build on the work that has already been done and avoid duplicating work. Here is the summary produced by the other language model, use the information in this summary to assist with your own analysis:";

pub async fn handle(
    downstream: HttpWebSocket,
    state: AppState,
    headers: HeaderMap,
    query: Option<String>,
    protocols: Vec<String>,
) {
    let (mut downstream_tx, mut downstream_rx) = downstream.split();
    let mut session = ManagedSession {
        affinity_keys: vec![format!("websocket:{}", uuid::Uuid::new_v4())],
        ..ManagedSession::default()
    };
    let mut upstream_session: Option<ManagedUpstream> = None;
    loop {
        let message = match session.take_pending() {
            Some(message) => message,
            None => loop {
                let Some(mut upstream) = upstream_session.take() else {
                    match downstream_rx.next().await {
                        Some(message)
                            if matches!(message.opcode(), OpCode::Text | OpCode::Binary) =>
                        {
                            break message;
                        }
                        Some(message) if message.opcode() == OpCode::Close => {
                            acknowledge_split_close(&mut downstream_rx).await;
                            return;
                        }
                        Some(_) => continue,
                        None => return,
                    }
                };
                tokio::select! {
                    downstream_message = downstream_rx.next() => match downstream_message {
                        Some(message) if matches!(message.opcode(), OpCode::Text | OpCode::Binary) => {
                            upstream_session = Some(upstream);
                            break message;
                        }
                        Some(message) if message.opcode() == OpCode::Close => {
                            acknowledge_split_close(&mut downstream_rx).await;
                            close_socket(&mut upstream.socket).await;
                            return;
                        }
                        Some(_) => upstream_session = Some(upstream),
                        None => {
                            close_socket(&mut upstream.socket).await;
                            return;
                        }
                    },
                    upstream_message = upstream.socket.next_frame() => match upstream_message {
                        Ok(message) if message.opcode() == OpCode::Close => {
                            acknowledge_received_close(&mut upstream.socket).await;
                        }
                        Ok(message) if matches!(message.opcode(), OpCode::Text | OpCode::Binary) => {
                            let reason = "上游 WebSocket 在没有活动 turn 时发送业务帧".to_owned();
                            let model = session
                                .last_request
                                .as_ref()
                                .and_then(|request| request.get("model"))
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let config = state.config.read().await.clone();
                            let facts = FailureFacts {
                                provider_id: &upstream.provider.id,
                                provider_name: upstream.provider.display_name(),
                                provider_base_url: &upstream.provider.base_url,
                                provider_priority: upstream.provider.priority,
                                model,
                                stream: true,
                                attempt: 0,
                                status: None,
                                error_kind: "protocol",
                                error_code: None,
                                error_type: None,
                                error_message: Some(&reason),
                                http_body: None,
                                headers: None,
                            };
                            let duration = long_failure_duration(&first_action(&config, &facts));
                            tracing::warn!(
                                provider = %upstream.provider.id,
                                bytes = message.payload().len(),
                                duration_seconds = duration,
                                "idle upstream websocket sent a business frame"
                            );
                            state
                                .runtime
                                .mark_long_failure(&upstream.provider.id, duration, reason)
                                .await;
                            close_socket_with_code(&mut upstream.socket, CloseCode::Protocol).await;
                        }
                        Ok(_) => upstream_session = Some(upstream),
                        Err(error) => {
                            tracing::debug!(%error, "idle upstream websocket closed");
                        }
                    }
                }
            },
        };
        if message.payload().len() > WEBSOCKET_MAX_MESSAGE_BYTES {
            let _ = send_error_event(&mut downstream_tx, "WebSocket 消息解压后大小超过限制").await;
            close_upstream(&mut upstream_session).await;
            return;
        }
        let bytes = message.payload();
        let raw = match serde_json::from_slice::<Value>(bytes) {
            Ok(value) => value,
            Err(error) => {
                if !send_error_event(
                    &mut downstream_tx,
                    &format!("WebSocket 消息不是有效 JSON: {error}"),
                )
                .await
                {
                    close_upstream(&mut upstream_session).await;
                    return;
                }
                continue;
            }
        };
        session.add_affinity_keys(extract_session_keys(&headers, &raw));
        let normalized = match normalize_request(&session, &raw) {
            Ok(value) => value,
            Err(message) => {
                if !send_error_event(&mut downstream_tx, &message).await {
                    close_upstream(&mut upstream_session).await;
                    return;
                }
                continue;
            }
        };
        if !process_turn(
            &mut downstream_tx,
            &mut downstream_rx,
            &state,
            &headers,
            query.as_deref(),
            &protocols,
            &mut session,
            &mut upstream_session,
            raw,
            normalized,
        )
        .await
        {
            close_upstream(&mut upstream_session).await;
            return;
        }
    }
}

struct ManagedUpstream {
    provider: ProviderConfig,
    socket: HttpWebSocket,
}

async fn close_upstream(upstream: &mut Option<ManagedUpstream>) {
    if let Some(mut upstream) = upstream.take() {
        close_socket(&mut upstream.socket).await;
    }
}

async fn close_socket(socket: &mut HttpWebSocket) {
    close_socket_with_code(socket, CloseCode::Normal).await;
}

async fn close_socket_with_code(socket: &mut HttpWebSocket, code: CloseCode) {
    let _ = tokio::time::timeout(Duration::from_secs(1), socket.send(Frame::close(code, ""))).await;
}

#[derive(Default)]
struct ManagedSession {
    affinity_keys: Vec<String>,
    last_request: Option<Value>,
    last_output: Vec<Value>,
    pending: VecDeque<Frame>,
    pending_bytes: usize,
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

    fn queue_pending(&mut self, message: Frame) -> bool {
        let next_bytes = self.pending_bytes.saturating_add(message.payload().len());
        if self.pending.len() >= MAX_PENDING_MESSAGES || next_bytes > WEBSOCKET_MAX_MESSAGE_BYTES {
            return false;
        }
        self.pending_bytes = next_bytes;
        self.pending.push_back(message);
        true
    }

    fn take_pending(&mut self) -> Option<Frame> {
        let message = self.pending.pop_front()?;
        self.pending_bytes = self.pending_bytes.saturating_sub(message.payload().len());
        Some(message)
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
    let is_subsequent = session.last_request.is_some();
    if !is_subsequent && request_type == "response.append" {
        return Err("response.append 之前必须先发送 response.create".to_owned());
    }
    let next_input = match raw_object.get("input") {
        Some(input) => input.clone(),
        None if !is_subsequent => Value::Array(Vec::new()),
        None => return Err("后续 WebSocket 请求必须包含 input 数组".to_owned()),
    };
    if !next_input.is_array() {
        return Err("WebSocket 请求的 input 必须是数组".to_owned());
    }

    let mut normalized = if let Some(last_request) = session.last_request.as_ref() {
        if should_replace_transcript(raw, &next_input) {
            inherit_request_fields(raw.clone(), last_request)
        } else {
            let mut merged = inherit_request_fields(raw.clone(), last_request);
            let mut input = last_request
                .get("input")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            input.extend(session.last_output.iter().cloned());
            input.extend(next_input.as_array().into_iter().flatten().cloned());
            merged["input"] = Value::Array(input);
            merged
        }
    } else {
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
    for field in ["model", "instructions"] {
        if !current_object.contains_key(field) {
            if let Some(value) = previous.get(field) {
                current_object.insert(field.to_owned(), value.clone());
            }
        }
    }
    current
}

fn should_replace_transcript(request: &Value, input: &Value) -> bool {
    let request_type = request.get("type").and_then(Value::as_str);
    if !matches!(request_type, Some("response.create" | "response.append"))
        || request
            .get("previous_response_id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.trim().is_empty())
    {
        return false;
    }
    if request_type == Some("response.create")
        && request.get("previous_response_id").is_none()
        && input_has_codex_local_compaction_summary(input)
    {
        return true;
    }

    input.as_array().is_some_and(|items| {
        items.iter().any(|item| {
            item.get("role")
                .and_then(Value::as_str)
                .is_some_and(|role| role.trim() == "assistant")
                || matches!(
                    item.get("type").and_then(Value::as_str).map(str::trim),
                    Some("function_call" | "custom_tool_call")
                )
        })
    })
}

fn input_has_codex_local_compaction_summary(input: &Value) -> bool {
    let Some(items) = input.as_array() else {
        return false;
    };
    let mut has_summary = false;
    for (index, item) in items.iter().enumerate() {
        let item_type = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if item_type == "additional_tools" {
            let tools = item.get("tools").and_then(Value::as_array);
            if index != 0
                || item
                    .get("role")
                    .and_then(Value::as_str)
                    .is_none_or(|role| role.trim() != "developer")
                || tools.is_none_or(|tools| {
                    tools.iter().any(|tool| {
                        !tool.is_object()
                            || tool
                                .get("type")
                                .and_then(Value::as_str)
                                .is_none_or(|value| value.trim().is_empty())
                    })
                })
            {
                return false;
            }
            continue;
        }
        if !item_type.is_empty() && item_type != "message" {
            return false;
        }
        let role = item
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();
        if !matches!(role, "user" | "developer") {
            return false;
        }
        if role == "user" {
            let text = codex_local_compaction_message_text(item);
            if text
                .strip_prefix(CODEX_LOCAL_COMPACTION_SUMMARY_PREFIX)
                .is_some_and(|suffix| suffix.starts_with('\n'))
            {
                has_summary = true;
            }
        }
    }
    has_summary
}

fn codex_local_compaction_message_text(message: &Value) -> String {
    let Some(content) = message.get("content") else {
        return String::new();
    };
    if let Some(content) = content.as_str() {
        return content.to_owned();
    }
    let Some(parts) = content.as_array() else {
        return String::new();
    };
    let mut text = String::new();
    for part in parts {
        if part
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|value| value.trim() == "input_text")
        {
            if let Some(value) = part.get("text").and_then(Value::as_str) {
                text.push_str(value);
            }
        }
    }
    text
}

fn incremental_request(raw_request: &Value, full_request: &Value) -> Option<Value> {
    let mut incremental = raw_request.clone();
    let object = incremental.as_object_mut()?;
    object.insert("stream".to_owned(), Value::Bool(true));
    if !object.contains_key("input") {
        object.insert("input".to_owned(), Value::Array(Vec::new()));
    }
    if !object.contains_key("model") {
        object.insert("model".to_owned(), full_request.get("model")?.clone());
    }
    Some(incremental)
}

fn input_has_explicit_compaction(request: &Value) -> bool {
    request
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                matches!(
                    item.get("type").and_then(Value::as_str).map(str::trim),
                    Some("compaction" | "compaction_summary")
                )
            })
        })
}

fn without_explicit_compaction(mut request: Value) -> Value {
    if let Some(input) = request.get_mut("input").and_then(Value::as_array_mut) {
        input.retain(|item| {
            !matches!(
                item.get("type").and_then(Value::as_str).map(str::trim),
                Some("compaction" | "compaction_summary")
            )
        });
    }
    request
}

fn compaction_replay_request(raw_request: &Value, full_request: &Value) -> Value {
    let mut replay = inherit_request_fields(raw_request.clone(), full_request);
    if let Some(object) = replay.as_object_mut() {
        object.remove("previous_response_id");
        object.insert("stream".to_owned(), Value::Bool(true));
        if !object.contains_key("input") {
            object.insert("input".to_owned(), Value::Array(Vec::new()));
        }
    }
    replay
}

#[allow(clippy::too_many_arguments)]
async fn process_turn(
    downstream: &mut DownstreamSender,
    downstream_rx: &mut DownstreamReceiver,
    state: &AppState,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    protocols: &[String],
    session: &mut ManagedSession,
    upstream_session: &mut Option<ManagedUpstream>,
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
        history_sequence: 0,
        started_at: now_unix(),
        finished_at: 0,
        model: model.clone(),
        stream: true,
        provider_id: None,
        status: 0,
        success: false,
        debug_capture_available: false,
        usage_reported: false,
        usage_expected: true,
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
        close_upstream(upstream_session).await;
        finish_failed_record(state, record, config.history_limit, 503).await;
        return alive;
    }

    let mut last_error = "所有候选提供商均失败".to_owned();
    let has_explicit_compaction = input_has_explicit_compaction(&raw_request);
    for candidate in candidates {
        let provider = candidate.provider;
        let mut provider_attempt = 0u32;
        loop {
            provider_attempt += 1;
            state.runtime.provider_attempt(&provider.id).await;
            state
                .runtime
                .bind_sessions(
                    &session_keys,
                    &provider.id,
                    config.session_affinity.ttl_seconds,
                )
                .await;
            let has_reusable_upstream = upstream_session
                .as_ref()
                .is_some_and(|upstream| upstream.provider == provider);
            let provider_request = if has_explicit_compaction {
                if provider.compaction_replay {
                    compaction_replay_request(&raw_request, &request)
                } else {
                    without_explicit_compaction(request.clone())
                }
            } else {
                request.clone()
            };
            let raw_request_type = raw_request.get("type").and_then(Value::as_str);
            let has_previous_response_id = raw_request
                .get("previous_response_id")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.trim().is_empty());
            let used_incremental = provider_attempt == 1
                && has_reusable_upstream
                && (!has_explicit_compaction || provider.compaction_replay)
                && (raw_request_type == Some("response.append")
                    || (raw_request_type == Some("response.create") && has_previous_response_id));
            let request_type = if used_incremental {
                if raw_request_type == Some("response.append") {
                    "response.append"
                } else {
                    "response.create"
                }
            } else {
                "response.create"
            };
            let mut upstream_request = if used_incremental {
                incremental_request(&raw_request, &provider_request)
                    .unwrap_or_else(|| provider_request.clone())
            } else {
                provider_request.clone()
            };
            upstream_request["model"] = Value::String(candidate.upstream_model.clone());
            let upstream_debug_kind = if provider.websockets {
                match (used_incremental, request_type, has_reusable_upstream) {
                    (true, "response.append", _) => "websocket_append_reused",
                    (true, _, _) => "websocket_create_incremental_reused",
                    (false, _, true) => "websocket_create_replay_reused",
                    (false, _, false) => "websocket_create_replay_new",
                }
            } else {
                "http_create_replay"
            };
            let mut emitted = false;
            let result = if provider.websockets {
                let reusable = if has_reusable_upstream {
                    upstream_session.take().map(|upstream| upstream.socket)
                } else {
                    close_upstream(upstream_session).await;
                    None
                };
                execute_websocket_turn(
                    downstream,
                    downstream_rx,
                    session,
                    &provider,
                    incoming_headers,
                    query,
                    protocols,
                    upstream_request,
                    request_type,
                    upstream_debug_kind,
                    reusable,
                    record.debug_capture.as_mut(),
                    config.responses.retry_before_output,
                    &mut emitted,
                )
                .await
            } else {
                close_upstream(upstream_session).await;
                execute_http_turn(
                    downstream,
                    downstream_rx,
                    session,
                    state,
                    &provider,
                    incoming_headers,
                    query,
                    upstream_request,
                    record.debug_capture.as_mut(),
                    config.responses.retry_before_output,
                    &mut emitted,
                )
                .await
            };
            match result {
                Ok(success) => {
                    if let Some(socket) = success.upstream {
                        *upstream_session = Some(ManagedUpstream {
                            provider: provider.clone(),
                            socket,
                        });
                    }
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
                    session.complete(provider_request, &success.capture);
                    return true;
                }
                Err(mut failure) => {
                    if failure.downstream_closed {
                        if let Some(capture) = failure.capture.take() {
                            if capture.terminal {
                                let status = capture.status.unwrap_or(if provider.websockets {
                                    101
                                } else {
                                    200
                                });
                                let latency_ms =
                                    capture.terminal_latency_ms.unwrap_or(failure.latency_ms);
                                state
                                    .runtime
                                    .provider_succeeded(&provider.id, status, latency_ms)
                                    .await;
                                state
                                    .runtime
                                    .bind_sessions(
                                        &session_keys,
                                        &provider.id,
                                        config.session_affinity.ttl_seconds,
                                    )
                                    .await;
                                if let Some(response_id) = capture.response_id.as_deref() {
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
                                    Some(status),
                                    None,
                                    latency_ms,
                                ));
                                record.finished_at = now_unix();
                                record.status = status;
                                record.success = true;
                                apply_turn_capture(&mut record, &capture);
                                state
                                    .runtime
                                    .finish_request(record, config.history_limit)
                                    .await;
                                session.complete(provider_request, &capture);
                                return false;
                            }
                            apply_turn_capture(&mut record, &capture);
                        }
                        record.provider_id = Some(provider.id.clone());
                        record.attempts.push(attempt_record(
                            &provider.id,
                            provider_attempt,
                            "client_closed",
                            failure.status,
                            Some(failure.kind),
                            failure.latency_ms,
                        ));
                        finish_failed_record(state, record, config.history_limit, 499).await;
                        return false;
                    }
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
                        provider_base_url: &provider.base_url,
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
                        if let Some(capture) = failure.capture.take() {
                            apply_turn_capture(&mut record, &capture);
                        }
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
                            tokio::time::sleep(retry_interval_duration(interval_seconds)).await;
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
                            if let Some(capture) = failure.capture.take() {
                                apply_turn_capture(&mut record, &capture);
                            }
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
                            if let Some(capture) = failure.capture.take() {
                                apply_turn_capture(&mut record, &capture);
                            }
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
                            if let Some(capture) = failure.capture.take() {
                                apply_turn_capture(&mut record, &capture);
                            }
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
        if !provider.enabled {
            continue;
        }
        if let Some(upstream_model) = resolve_upstream_model(provider, model) {
            candidates.push(Candidate {
                effective_priority: f64::from(provider.priority),
                provider: provider.clone(),
                upstream_model,
                config_index: index,
            });
        }
    }
    let priorities = state
        .runtime
        .provider_routing_priorities(
            candidates
                .iter()
                .map(|candidate| (candidate.provider.id.as_str(), candidate.effective_priority)),
        )
        .await;
    let mut priorities = priorities.into_iter();
    candidates.retain_mut(|candidate| {
        let priority = priorities
            .next()
            .expect("routing priority count matches candidates");
        let Some(priority) = priority else {
            return false;
        };
        candidate.effective_priority = priority;
        true
    });
    candidates.sort_by(|left, right| {
        right
            .effective_priority
            .total_cmp(&left.effective_priority)
            .then_with(|| {
                let left_sticky = sticky == Some(left.provider.id.as_str());
                let right_sticky = sticky == Some(right.provider.id.as_str());
                right_sticky.cmp(&left_sticky)
            })
            .then_with(|| left.config_index.cmp(&right.config_index))
    });
    candidates
}

#[allow(clippy::too_many_arguments)]
async fn execute_websocket_turn(
    downstream: &mut DownstreamSender,
    downstream_rx: &mut DownstreamReceiver,
    session: &mut ManagedSession,
    provider: &ProviderConfig,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    protocols: &[String],
    mut request: Value,
    request_type: &'static str,
    request_debug_kind: &'static str,
    reusable: Option<HttpWebSocket>,
    mut debug_capture: Option<&mut DebugCaptureBuilder>,
    retry_before_output: bool,
    emitted: &mut bool,
) -> Result<TurnSuccess, TurnFailure> {
    let started = Instant::now();
    let deadline = started + Duration::from_secs(provider.timeout_seconds);
    let mut upstream = match reusable {
        Some(upstream) => upstream,
        None => await_with_downstream(
            connect_upstream(provider, query, incoming_headers, protocols),
            downstream,
            downstream_rx,
            session,
            *emitted,
            started,
            deadline,
        )
        .await?
        .map_err(|failure| TurnFailure {
            kind: failure.kind,
            status: failure.status,
            message: failure.message,
            body: String::new(),
            headers: None,
            capture: None,
            emitted: false,
            downstream_closed: false,
            latency_ms: elapsed_ms(started),
        })?,
    };
    request["type"] = Value::String(request_type.to_owned());
    let payload =
        serde_json::to_string(&request).map_err(|error| TurnFailure::local(error.to_string()))?;
    if let Some(capture) = debug_capture.as_mut() {
        capture.push_bytes(
            "proxy_to_upstream",
            request_debug_kind,
            Some(provider.display_name()),
            None,
            Some("application/json"),
            payload.as_bytes(),
        );
    }
    await_with_downstream(
        upstream.send(Frame::text(payload)),
        downstream,
        downstream_rx,
        session,
        *emitted,
        started,
        deadline,
    )
    .await?
    .map_err(|error| TurnFailure::network("network", error.to_string(), elapsed_ms(started)))?;

    let mut capture = TurnCapture {
        status: Some(101),
        ..TurnCapture::default()
    };
    let mut pending = Vec::new();
    let mut pending_bytes = 0usize;
    loop {
        let next = match await_with_downstream(
            upstream.next_frame(),
            downstream,
            downstream_rx,
            session,
            *emitted,
            started,
            deadline,
        )
        .await
        {
            Ok(next) => next,
            Err(failure) => return Err(failure.with_capture(capture)),
        };
        let message = match next {
            Ok(message) => message,
            Err(error) => {
                return Err(TurnFailure::stream(
                    "network",
                    format!("上游 WebSocket 在 response.completed 前关闭: {error}"),
                    *emitted,
                    elapsed_ms(started),
                )
                .with_capture(capture))
            }
        };
        match message.opcode() {
            OpCode::Text | OpCode::Binary => {
                if message.payload().len() > WEBSOCKET_MAX_MESSAGE_BYTES {
                    return Err(TurnFailure::stream(
                        "body",
                        "上游 WebSocket 消息解压后大小超过限制".to_owned(),
                        *emitted,
                        elapsed_ms(started),
                    )
                    .with_capture(capture));
                }
                let bytes = message.payload();
                let kind = if message.opcode() == OpCode::Text {
                    "websocket_text"
                } else {
                    "websocket_binary"
                };
                if let Some(capture) = debug_capture.as_mut() {
                    capture.push_bytes(
                        "upstream_to_proxy",
                        kind,
                        Some(provider.display_name()),
                        Some(101),
                        None,
                        bytes,
                    );
                }
                let value = serde_json::from_slice::<Value>(bytes).ok();
                if let Some(value) = value.as_ref() {
                    capture.observe(value, elapsed_ms(started));
                    if is_error_event(value) {
                        return Err(TurnFailure::event(value, *emitted, elapsed_ms(started))
                            .with_capture(capture));
                    }
                }
                if retry_before_output
                    && !*emitted
                    && value.as_ref().is_some_and(is_lifecycle_event)
                    && pending_bytes.saturating_add(message.payload().len()) <= 1024 * 1024
                {
                    pending_bytes = pending_bytes.saturating_add(message.payload().len());
                    pending.push(message);
                    continue;
                }
                for pending_message in pending.drain(..) {
                    if let Err(timed_out) =
                        send_downstream_until(downstream, pending_message, deadline).await
                    {
                        return Err(TurnFailure::downstream_write(
                            *emitted,
                            elapsed_ms(started),
                            timed_out,
                        )
                        .with_capture(capture));
                    }
                    *emitted = true;
                }
                if let Err(timed_out) = send_downstream_until(downstream, message, deadline).await {
                    return Err(TurnFailure::downstream_write(
                        *emitted,
                        elapsed_ms(started),
                        timed_out,
                    )
                    .with_capture(capture));
                }
                *emitted = true;
                if capture.terminal {
                    return Ok(TurnSuccess {
                        status: 101,
                        latency_ms: capture
                            .terminal_latency_ms
                            .unwrap_or_else(|| elapsed_ms(started)),
                        capture,
                        upstream: Some(upstream),
                    });
                }
            }
            OpCode::Close => {
                let code = message.close_code();
                let reason = message.close_reason().ok().flatten().unwrap_or_default();
                acknowledge_received_close(&mut upstream).await;
                return Err(TurnFailure::stream(
                    "network",
                    format!("上游 WebSocket 已关闭: {code:?} {reason}"),
                    *emitted,
                    elapsed_ms(started),
                )
                .with_capture(capture));
            }
            OpCode::Ping | OpCode::Pong | OpCode::Continuation => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_http_turn(
    downstream: &mut DownstreamSender,
    downstream_rx: &mut DownstreamReceiver,
    session: &mut ManagedSession,
    state: &AppState,
    provider: &ProviderConfig,
    incoming_headers: &HeaderMap,
    query: Option<&str>,
    request: Value,
    mut debug_capture: Option<&mut DebugCaptureBuilder>,
    retry_before_output: bool,
    emitted: &mut bool,
) -> Result<TurnSuccess, TurnFailure> {
    let started = Instant::now();
    let deadline = started + Duration::from_secs(provider.timeout_seconds);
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
    if let Some(capture) = debug_capture.as_mut() {
        capture.push_bytes(
            "proxy_to_upstream",
            "http_create_replay",
            Some(provider.display_name()),
            None,
            Some("application/json"),
            &body,
        );
    }
    let mut headers = upstream_headers(incoming_headers);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let response = match await_with_downstream(
        client
            .post(url)
            .headers(headers)
            .bearer_auth(&provider.api_key)
            .body(body)
            .send(),
        downstream,
        downstream_rx,
        session,
        *emitted,
        started,
        deadline,
    )
    .await?
    {
        Ok(response) => response,
        Err(error) => {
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
                capture: None,
                emitted: false,
                downstream_closed: false,
                latency_ms: elapsed_ms(started),
            })
        }
    };
    if !status.is_success() {
        let body = await_with_downstream(
            response.bytes(),
            downstream,
            downstream_rx,
            session,
            *emitted,
            started,
            deadline,
        )
        .await?
        .unwrap_or_default();
        let body = decode_body(body, &response_codings, MAX_DECODED_ERROR_BYTES)
            .await
            .map_err(|message| TurnFailure {
                kind: "body",
                status: Some(status.as_u16()),
                message: format!("上游错误响应压缩解码失败: {message}"),
                body: String::new(),
                headers: Some(response_headers.clone()),
                capture: None,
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
            capture: None,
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
        let body = await_with_downstream(
            response.bytes(),
            downstream,
            downstream_rx,
            session,
            *emitted,
            started,
            deadline,
        )
        .await?
        .map_err(|error| TurnFailure::network("network", error.to_string(), elapsed_ms(started)))?;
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
        if is_error_event(&response_value) {
            return Err(TurnFailure::event(
                &response_value,
                *emitted,
                elapsed_ms(started),
            ));
        }
        let event = if response_value.get("type").is_some() {
            response_value
        } else {
            json!({ "type": "response.completed", "response": response_value })
        };
        let mut capture = TurnCapture {
            status: Some(status.as_u16()),
            ..TurnCapture::default()
        };
        capture.observe(&event, elapsed_ms(started));
        if let Err(timed_out) =
            send_downstream_until(downstream, Frame::text(event.to_string()), deadline).await
        {
            return Err(
                TurnFailure::downstream_write(*emitted, elapsed_ms(started), timed_out)
                    .with_capture(capture),
            );
        }
        *emitted = true;
        return Ok(TurnSuccess {
            status: status.as_u16(),
            latency_ms: capture
                .terminal_latency_ms
                .unwrap_or_else(|| elapsed_ms(started)),
            capture,
            upstream: None,
        });
    }

    let mut decoder = SseDecoder::default();
    let stream = response
        .bytes_stream()
        .map(|item| item.map_err(|error| IoError::other(error.to_string())));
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
    let mut capture = TurnCapture {
        status: Some(status.as_u16()),
        ..TurnCapture::default()
    };
    let mut pending = Vec::new();
    let mut pending_bytes = 0usize;
    loop {
        if read_buffer.capacity() == 0 {
            read_buffer.reserve(16 * 1024);
        }
        let read = match await_with_downstream(
            reader.read_buf(&mut read_buffer),
            downstream,
            downstream_rx,
            session,
            *emitted,
            started,
            deadline,
        )
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(error)) => {
                return Err(TurnFailure::stream(
                    "body",
                    error.to_string(),
                    *emitted,
                    elapsed_ms(started),
                )
                .with_capture(capture))
            }
            Err(failure) => return Err(failure.with_capture(capture)),
        };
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
            if let Some(value) = value.as_ref() {
                capture.observe(value, elapsed_ms(started));
                if is_error_event(value) {
                    return Err(TurnFailure::event(value, *emitted, elapsed_ms(started))
                        .with_capture(capture));
                }
            }
            if retry_before_output
                && !*emitted
                && value.as_ref().is_some_and(is_lifecycle_event)
                && pending_bytes.saturating_add(data.len()) <= 1024 * 1024
            {
                pending_bytes = pending_bytes.saturating_add(data.len());
                pending.push(data);
                continue;
            }
            for pending_data in pending.drain(..) {
                if let Err(timed_out) =
                    send_downstream_until(downstream, Frame::text(pending_data), deadline).await
                {
                    return Err(TurnFailure::downstream_write(
                        *emitted,
                        elapsed_ms(started),
                        timed_out,
                    )
                    .with_capture(capture));
                }
                *emitted = true;
            }
            if let Err(timed_out) =
                send_downstream_until(downstream, Frame::text(data), deadline).await
            {
                return Err(TurnFailure::downstream_write(
                    *emitted,
                    elapsed_ms(started),
                    timed_out,
                )
                .with_capture(capture));
            }
            *emitted = true;
            if capture.terminal {
                return Ok(TurnSuccess {
                    status: status.as_u16(),
                    latency_ms: capture
                        .terminal_latency_ms
                        .unwrap_or_else(|| elapsed_ms(started)),
                    capture,
                    upstream: None,
                });
            }
        }
    }
    for data in decoder.finish() {
        if data != "[DONE]" {
            let value = serde_json::from_str::<Value>(&data).ok();
            if let Some(value) = value.as_ref() {
                capture.observe(value, elapsed_ms(started));
                if is_error_event(value) {
                    return Err(TurnFailure::event(value, *emitted, elapsed_ms(started))
                        .with_capture(capture));
                }
            }
            if retry_before_output
                && !*emitted
                && value.as_ref().is_some_and(is_lifecycle_event)
                && pending_bytes.saturating_add(data.len()) <= 1024 * 1024
            {
                pending_bytes = pending_bytes.saturating_add(data.len());
                pending.push(data);
                continue;
            }
            for pending_data in pending.drain(..) {
                if let Err(timed_out) =
                    send_downstream_until(downstream, Frame::text(pending_data), deadline).await
                {
                    return Err(TurnFailure::downstream_write(
                        *emitted,
                        elapsed_ms(started),
                        timed_out,
                    )
                    .with_capture(capture));
                }
                *emitted = true;
            }
            if let Err(timed_out) =
                send_downstream_until(downstream, Frame::text(data), deadline).await
            {
                return Err(TurnFailure::downstream_write(
                    *emitted,
                    elapsed_ms(started),
                    timed_out,
                )
                .with_capture(capture));
            }
            *emitted = true;
            if capture.terminal {
                return Ok(TurnSuccess {
                    status: status.as_u16(),
                    latency_ms: capture
                        .terminal_latency_ms
                        .unwrap_or_else(|| elapsed_ms(started)),
                    capture,
                    upstream: None,
                });
            }
        }
    }
    let message = if *emitted {
        "上游 SSE 在 response.completed 前结束"
    } else {
        "上游 SSE 未返回事件"
    };
    Err(
        TurnFailure::stream("body", message.to_owned(), *emitted, elapsed_ms(started))
            .with_capture(capture),
    )
}

async fn connect_upstream(
    provider: &ProviderConfig,
    query: Option<&str>,
    incoming_headers: &HeaderMap,
    protocols: &[String],
) -> Result<HttpWebSocket, ConnectFailure> {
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
    let mut headers = upstream_headers(incoming_headers);
    let authorization =
        HeaderValue::from_str(&format!("Bearer {}", provider.api_key)).map_err(|_| {
            ConnectFailure {
                kind: "connect",
                status: None,
                message: "提供商 API Key 无法写入请求头".to_owned(),
            }
        })?;
    headers.insert(AUTHORIZATION, authorization);
    let upstream_protocols = upstream_websocket_protocols(protocols, &provider.api_key);
    if !upstream_protocols.is_empty() {
        let value =
            HeaderValue::from_str(&upstream_protocols.join(", ")).map_err(|_| ConnectFailure {
                kind: "connect",
                status: None,
                message: "WebSocket 子协议无法写入请求头".to_owned(),
            })?;
        headers.insert(SEC_WEBSOCKET_PROTOCOL, value);
    }
    let client =
        build_provider_websocket_client(provider, headers).map_err(|message| ConnectFailure {
            kind: "connect",
            status: None,
            message,
        })?;
    match tokio::time::timeout(
        Duration::from_secs(provider.timeout_seconds),
        WebSocket::reqwest(url, client, websocket_options()),
    )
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
        WebSocketError::InvalidStatusCode(status) => Some(*status),
        WebSocketError::Reqwest(error) => error.status().map(|status| status.as_u16()),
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
    status: Option<u16>,
    terminal_latency_ms: Option<u64>,
    output: Vec<Value>,
    output_by_index: BTreeMap<i64, Value>,
    output_fallback: Vec<Value>,
    terminal: bool,
}

impl TurnCapture {
    fn observe(&mut self, value: &Value, at_ms: u64) {
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let response = value.get("response").unwrap_or(value);
        if let Some(id) = response.get("id").and_then(Value::as_str) {
            self.response_id = Some(id.to_owned());
        }
        self.usage.observe_event(value);
        if let Some(output) = response
            .get("output")
            .and_then(Value::as_array)
            .filter(|output| !output.is_empty())
        {
            self.output = output.clone();
        } else if event_type == "response.output_item.done" {
            if let Some(item) = value.get("item") {
                if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                    self.output_by_index.insert(index, item.clone());
                } else {
                    self.output_fallback.push(item.clone());
                }
            }
        }
        if matches!(
            event_type,
            "response.completed" | "response.done" | "response.incomplete"
        ) {
            if !self.terminal {
                self.terminal_latency_ms = Some(at_ms);
            }
            if self.output.is_empty() {
                self.output = self
                    .output_by_index
                    .values()
                    .cloned()
                    .chain(self.output_fallback.iter().cloned())
                    .collect();
            }
            self.terminal = true;
        }
    }
}

fn apply_turn_capture(record: &mut RequestRecord, capture: &TurnCapture) {
    record.usage_reported = capture.usage.reported;
    record.input_tokens = capture.usage.input_tokens;
    record.output_tokens = capture.usage.output_tokens;
    record.reasoning_tokens = capture.usage.reasoning_tokens;
    record.cached_tokens = capture.usage.cached_tokens;
    record.cache_read_tokens = capture.usage.cache_read_tokens;
    record.cache_creation_tokens = capture.usage.cache_creation_tokens;
    record.total_tokens = capture.usage.total_tokens;
}

struct TurnSuccess {
    status: u16,
    latency_ms: u64,
    capture: TurnCapture,
    upstream: Option<HttpWebSocket>,
}

struct TurnFailure {
    kind: &'static str,
    status: Option<u16>,
    message: String,
    body: String,
    headers: Option<HeaderMap>,
    capture: Option<TurnCapture>,
    emitted: bool,
    downstream_closed: bool,
    latency_ms: u64,
}

async fn send_downstream_until(
    downstream: &mut DownstreamSender,
    frame: Frame,
    deadline: Instant,
) -> Result<(), bool> {
    match tokio::time::timeout_at(deadline.into(), downstream.send(frame)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(false),
        Err(_) => Err(true),
    }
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
            capture: None,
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

    fn downstream_write(emitted: bool, latency_ms: u64, timed_out: bool) -> Self {
        if timed_out {
            Self {
                downstream_closed: true,
                emitted,
                ..Self::network(
                    "downstream",
                    "向下游 WebSocket 发送数据超时".to_owned(),
                    latency_ms,
                )
            }
        } else {
            Self::downstream(emitted, latency_ms)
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
            capture: None,
            emitted,
            downstream_closed: false,
            latency_ms,
        }
    }

    fn with_capture(mut self, capture: TurnCapture) -> Self {
        self.capture = Some(capture);
        self
    }
}

struct Candidate {
    effective_priority: f64,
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
        .filter(|error| !error.is_null())
        .or_else(|| {
            value
                .get("response")
                .and_then(|response| response.get("error"))
                .filter(|error| !error.is_null())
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

fn is_lifecycle_event(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("response.created" | "response.in_progress" | "keepalive")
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

async fn await_with_downstream<F, T>(
    future: F,
    downstream: &mut DownstreamSender,
    downstream_rx: &mut DownstreamReceiver,
    session: &mut ManagedSession,
    emitted: bool,
    started: Instant,
    deadline: Instant,
) -> Result<T, TurnFailure>
where
    F: Future<Output = T>,
{
    tokio::pin!(future);
    let timeout = tokio::time::sleep_until(deadline.into());
    tokio::pin!(timeout);
    loop {
        tokio::select! {
            output = &mut future => return Ok(output),
            _ = &mut timeout => {
                return Err(TurnFailure::stream(
                    "timeout",
                    "等待上游完整响应超时".to_owned(),
                    emitted,
                    elapsed_ms(started),
                ));
            }
            message = downstream_rx.next() => {
                handle_downstream_during_turn(
                    message,
                    downstream,
                    downstream_rx,
                    session,
                    emitted,
                    started,
                )
                .await?;
            }
        }
    }
}

async fn handle_downstream_during_turn(
    message: Option<Frame>,
    downstream: &mut DownstreamSender,
    downstream_rx: &mut DownstreamReceiver,
    session: &mut ManagedSession,
    emitted: bool,
    started: Instant,
) -> Result<(), TurnFailure> {
    match message {
        Some(message) if matches!(message.opcode(), OpCode::Text | OpCode::Binary) => {
            if session.queue_pending(message) {
                Ok(())
            } else {
                let _ =
                    send_error_event(downstream, "等待处理的 WebSocket 消息数量或总大小超过限制")
                        .await;
                Err(TurnFailure::downstream(emitted, elapsed_ms(started)))
            }
        }
        Some(message) if message.opcode() == OpCode::Close => {
            acknowledge_split_close(downstream_rx).await;
            Err(TurnFailure::downstream(emitted, elapsed_ms(started)))
        }
        Some(_) => Ok(()),
        None => Err(TurnFailure::downstream(emitted, elapsed_ms(started))),
    }
}

async fn acknowledge_split_close(downstream_rx: &mut DownstreamReceiver) {
    let _ = tokio::time::timeout(Duration::from_secs(1), downstream_rx.next()).await;
}

async fn send_error_event(downstream: &mut DownstreamSender, message: &str) -> bool {
    // TODO: 评估是否需要将失败后的下游错误事件发送上限改为独立的全局配置。
    matches!(
        tokio::time::timeout(
            Duration::from_secs(1),
            downstream.send(Frame::text(
                json!({ "type": "error", "error": { "message": message } }).to_string(),
            )),
        )
        .await,
        Ok(Ok(()))
    )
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
