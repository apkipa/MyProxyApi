use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::proxy::authorized;
use crate::response_event::{ResponseErrorInfo as ErrorInfo, ResponseEventKind};
use crate::routing::{extract_session_keys, ranked_candidates};
use crate::rules::{
    failure_disposition, first_action, long_failure_duration, FailureDisposition, FailureFacts,
};
use crate::state::{build_provider_websocket_client, AppState, AttemptRecord, TrackedRequest};
use crate::usage::TokenUsage;
use axum::extract::{OriginalUri, State};
use axum::http::header::{AUTHORIZATION, CONNECTION, SEC_WEBSOCKET_PROTOCOL, UPGRADE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use futures_util::future::{AbortHandle, Abortable};
use futures_util::SinkExt;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::future::pending;
use std::time::{Duration, Instant};
use yawc::close::CloseCode;
use yawc::{
    CompressionLevel, Frame, HttpWebSocket, IncomingUpgrade, OpCode, Options, WebSocket,
    WebSocketError,
};

const WEBSOCKET_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const WEBSOCKET_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
// TODO(request-lifecycle): 透明 WS 当前预读并排队后续 response.create/append；CPA 按
// 当前 turn 完成后再读取下一条。应评估移除该队列，避免把一个连接复杂化为多个并行生命周期。
const MAX_PENDING_PASSTHROUGH_TURNS: usize = 64;
const WEBSOCKET_CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);

pub async fn responses(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    upgrade: IncomingUpgrade,
) -> Response {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    if !valid_websocket_upgrade(&headers) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": { "message": "无效的 WebSocket Upgrade 请求" } })),
        )
            .into_response();
    }
    let protocols = websocket_protocols(&headers);
    if !websocket_authorized(&headers, &protocols, &config.api_keys) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "message": "无效的 API Key" } })),
        )
            .into_response();
    }

    let (response, socket) = match upgrade.upgrade(websocket_options()) {
        Ok(upgrade) => upgrade,
        Err(error) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": { "message": error.to_string() } })),
            )
                .into_response()
        }
    };
    let query = uri.query().map(str::to_owned);
    let managed = config.websocket.managed;
    let (connection_abort, connection_registration) = AbortHandle::new_pair();
    tokio::spawn(Abortable::new(
        async move {
            match socket.await {
                Ok(socket) => {
                    if managed {
                        crate::managed_websocket::handle(socket, state, headers, query, protocols)
                            .await;
                    } else {
                        handle_passthrough_socket(
                            socket,
                            state,
                            headers,
                            query,
                            protocols,
                            connection_abort,
                        )
                        .await;
                    }
                }
                Err(error) => tracing::warn!(%error, "downstream websocket upgrade failed"),
            }
        },
        connection_registration,
    ));
    response.into_response()
}

async fn handle_passthrough_socket(
    mut downstream: HttpWebSocket,
    state: AppState,
    headers: HeaderMap,
    query: Option<String>,
    protocols: Vec<String>,
    connection_abort: AbortHandle,
) {
    let first_message = loop {
        match downstream.next_frame().await {
            Ok(message) if matches!(message.opcode(), OpCode::Text | OpCode::Binary) => {
                break message
            }
            Ok(message) if message.opcode() == OpCode::Close => {
                acknowledge_received_close(&mut downstream).await;
                return;
            }
            Ok(_) => {}
            Err(_) => return,
        }
    };

    let first_bytes = first_message.payload();
    if first_bytes.len() > WEBSOCKET_MAX_MESSAGE_BYTES {
        send_error(&mut downstream, "WebSocket 消息解压后大小超过限制").await;
        return;
    }
    let request_json = match serde_json::from_slice::<Value>(first_bytes) {
        Ok(value) => value,
        Err(_) => {
            send_error(&mut downstream, "首个 WebSocket 消息必须是 JSON").await;
            return;
        }
    };
    let model = request_json
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let session_keys = extract_session_keys(&headers, &request_json);
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    let sticky = state
        .runtime
        .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
        .await;
    let candidates = ranked_candidates(&state, config, &model, sticky.as_deref(), true).await;
    let record = state
        .runtime
        .begin_request_with_context(
            config.history_limit,
            "websocket_passthrough",
            &model,
            true,
            config
                .debug
                .capture_messages
                .then_some(config.debug.max_bytes_per_request),
            connection_abort.clone(),
        )
        .await;
    let mut active_record = Some(passthrough_record(record, None, &first_message));

    if candidates.is_empty() {
        active_record
            .as_mut()
            .expect("websocket request has an active record")
            .mark_failure(503);
        send_error(
            &mut downstream,
            "无可用提供商：没有已启用、未处于长失败且支持该模型的提供商",
        )
        .await;
        return;
    }

    let mut total_attempts = 0usize;
    let mut last_error = "WebSocket 上游连接失败".to_owned();

    for candidate in candidates {
        let provider = &config.providers[candidate.provider_index];
        let mut provider_attempt = 0u32;
        loop {
            provider_attempt += 1;
            total_attempts += 1;
            if let Some(record) = active_record.as_mut() {
                record.set_provider(Some(&provider.id));
                record.begin_attempt(&provider.id, provider_attempt, "upstream_request");
            }
            state.runtime.provider_attempt(&provider.id).await;
            state
                .runtime
                .bind_sessions(
                    &session_keys,
                    &provider.id,
                    config.session_affinity.ttl_seconds,
                )
                .await;
            let started = Instant::now();
            let outcome =
                match connect_upstream(provider, query.as_deref(), &headers, &protocols).await {
                    Ok(mut upstream) => {
                        let mut upstream_request = request_json.clone();
                        upstream_request["model"] = Value::String(candidate.upstream_model.clone());
                        let rewritten = serde_json::to_string(&upstream_request)
                            .expect("websocket request JSON is serializable");
                        let first_upstream = match first_message.opcode() {
                            OpCode::Binary => Frame::binary(rewritten.into_bytes()),
                            _ => Frame::text(rewritten),
                        };
                        match send_websocket_until(
                            &mut upstream,
                            first_upstream,
                            Some(started + Duration::from_secs(provider.timeout_seconds)),
                        )
                        .await
                        {
                            Ok(()) => {
                                tracing::info!(
                                    provider = %provider.id,
                                    total_attempts,
                                    "responses websocket connected"
                                );
                                relay(
                                    &mut downstream,
                                    &mut upstream,
                                    &state,
                                    config,
                                    provider,
                                    &headers,
                                    &model,
                                    &session_keys,
                                    provider_attempt,
                                    &mut active_record,
                                    started,
                                    &connection_abort,
                                )
                                .await
                            }
                            Err((kind, error)) => AttemptOutcome::Failed {
                                capture: WebSocketCapture::default(),
                                failure: AttemptFailure::transport(
                                    kind,
                                    format!("发送首个 WebSocket 消息失败: {error}"),
                                    true,
                                    elapsed_ms(started),
                                ),
                            },
                        }
                    }
                    Err(failure) => AttemptOutcome::Failed {
                        capture: WebSocketCapture::default(),
                        failure: AttemptFailure {
                            kind: failure.kind,
                            status: failure.status,
                            message: failure.message,
                            body: String::new(),
                            event: None,
                            replayable: true,
                            attempt: None,
                            latency_ms: elapsed_ms(started),
                        },
                    },
                };

            match outcome {
                AttemptOutcome::Handled => return,
                AttemptOutcome::Failed {
                    capture,
                    mut failure,
                } => {
                    let mut record = active_record
                        .take()
                        .expect("websocket failure has an active request");
                    let failure_attempt = failure.attempt.unwrap_or(provider_attempt);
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
                    let error_info = ErrorInfo::from_json_str(&failure.body);
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_base_url: &provider.base_url,
                        provider_priority: provider.priority,
                        model: &record.model,
                        stream: true,
                        attempt: failure_attempt,
                        status: failure.status,
                        error_kind: failure.kind,
                        error_code: error_info.code.as_deref(),
                        error_type: error_info.error_type.as_deref(),
                        error_message: Some(&failure.message),
                        http_body: (!failure.body.is_empty()).then_some(failure.body.as_str()),
                        headers: None,
                    };
                    let action = first_action(&config.rules, &facts);

                    if !failure.replayable {
                        record.push_attempt(AttemptRecord::new(
                            &provider.id,
                            failure_attempt,
                            "pass_through",
                            failure.status,
                            Some(failure.kind),
                            failure.latency_ms,
                        ));
                        record.set_provider(Some(&provider.id));
                        apply_capture(&mut record, &capture);
                        record.mark_failure(failure.status.unwrap_or(502));
                        state
                            .runtime
                            .provider_failed(
                                &provider.id,
                                failure.status,
                                failure.message.clone(),
                                failure.latency_ms,
                            )
                            .await;
                        if config.responses.stream_error_marks_long_failure {
                            if let Some(duration_seconds) = long_failure_duration(&action) {
                                state
                                    .runtime
                                    .mark_long_failure(
                                        &provider.id,
                                        duration_seconds,
                                        failure.message.clone(),
                                    )
                                    .await;
                            }
                        }
                        send_attempt_failure(&mut downstream, &mut failure).await;
                        return;
                    }

                    match failure_disposition(&action, failure_attempt) {
                        FailureDisposition::Retry { interval } => {
                            state
                                .runtime
                                .provider_failed(
                                    &provider.id,
                                    failure.status,
                                    failure.message.clone(),
                                    failure.latency_ms,
                                )
                                .await;
                            state.runtime.provider_short_retry(&provider.id).await;
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                failure_attempt,
                                "short_retry",
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            record.set_phase("retry_wait");
                            active_record = Some(record);
                            tokio::time::sleep(interval).await;
                            continue;
                        }
                        FailureDisposition::LongFailure { duration_seconds } => {
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                failure_attempt,
                                if duration_seconds > 0 {
                                    "long_failure"
                                } else {
                                    "skip_provider"
                                },
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            state
                                .runtime
                                .provider_failed(
                                    &provider.id,
                                    failure.status,
                                    failure.message.clone(),
                                    failure.latency_ms,
                                )
                                .await;
                            if duration_seconds > 0 {
                                state
                                    .runtime
                                    .mark_long_failure(
                                        &provider.id,
                                        duration_seconds,
                                        failure.message,
                                    )
                                    .await;
                            }
                            active_record = Some(record);
                            break;
                        }
                        FailureDisposition::PassThrough {
                            long_failure_seconds,
                        } => {
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                failure_attempt,
                                "pass_through",
                                failure.status,
                                Some(failure.kind),
                                failure.latency_ms,
                            ));
                            record.set_provider(Some(&provider.id));
                            apply_capture(&mut record, &capture);
                            record.mark_failure(failure.status.unwrap_or(502));
                            state
                                .runtime
                                .provider_failed(
                                    &provider.id,
                                    failure.status,
                                    failure.message.clone(),
                                    failure.latency_ms,
                                )
                                .await;
                            if let Some(duration_seconds) = long_failure_seconds {
                                state
                                    .runtime
                                    .mark_long_failure(
                                        &provider.id,
                                        duration_seconds,
                                        failure.message.clone(),
                                    )
                                    .await;
                            }
                            send_attempt_failure(&mut downstream, &mut failure).await;
                            return;
                        }
                    }
                }
            }
        }
    }

    finish_failed_websocket(
        &state,
        &mut downstream,
        active_record
            .take()
            .expect("failed websocket request remains active"),
        &format!("无可用提供商：所有候选提供商均已失败或进入长失败状态；最后错误：{last_error}"),
        config.history_limit,
    )
    .await;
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
    let websocket_scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(websocket_scheme)
        .map_err(|_| ConnectFailure {
            kind: "connect",
            status: None,
            message: "无法生成上游 WebSocket 地址".to_owned(),
        })?;
    if let Some(query) = query {
        url.set_query(Some(query));
    }
    let mut headers = websocket_headers(incoming_headers);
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

    let result = tokio::time::timeout(
        Duration::from_secs(provider.timeout_seconds),
        WebSocket::reqwest(url, client, websocket_options()),
    )
    .await;
    match result {
        Ok(Ok(websocket)) => Ok(websocket),
        Err(_) => Err(ConnectFailure {
            kind: "timeout",
            status: None,
            message: "WebSocket 上游握手超时".to_owned(),
        }),
        Ok(Err(error)) => Err(websocket_failure(error)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn relay(
    downstream: &mut HttpWebSocket,
    upstream: &mut HttpWebSocket,
    state: &AppState,
    config: &AppConfig,
    provider: &ProviderConfig,
    incoming_headers: &HeaderMap,
    initial_model: &str,
    initial_session_keys: &[String],
    initial_attempt: u32,
    active_record: &mut Option<TrackedRequest>,
    initial_started: Instant,
    connection_abort: &AbortHandle,
) -> AttemptOutcome {
    let mut active_capture = WebSocketCapture::default();
    let mut active_session_keys = initial_session_keys.to_vec();
    let mut active_attempt = initial_attempt;
    let mut active_started = initial_started;
    let mut active_deadline = Some(initial_started + Duration::from_secs(provider.timeout_seconds));
    let mut active_emitted = false;
    let mut active_replayable = true;
    let mut connection_committed = false;
    let mut current_model = initial_model.to_owned();
    let mut pending_turns = VecDeque::new();
    let mut pending_turn_bytes = 0usize;

    loop {
        let deadline = active_deadline;
        let timeout = async move {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => pending::<()>().await,
            }
        };
        tokio::pin!(timeout);
        tokio::select! {
            _ = &mut timeout => {
                let replayable = !connection_committed
                    && active_replayable
                    && !active_emitted
                    && pending_turns.is_empty();
                latch_unreplayable_failure(
                    active_record,
                    provider,
                    &active_capture,
                    replayable,
                );
                let _ = send_websocket_until(
                    upstream,
                    Frame::close(CloseCode::Normal, ""),
                    None,
                )
                .await;
                finish_pending_passthrough_turns(
                    state,
                    config.history_limit,
                    provider,
                    &mut pending_turns,
                    false,
                    504,
                    "timeout",
                    "等待上游完整 WebSocket 响应超时",
                )
                .await;
                let mut failure = AttemptFailure::transport(
                    "timeout",
                    "等待上游完整 WebSocket 响应超时".to_owned(),
                    replayable,
                    elapsed_ms(active_started),
                );
                failure.attempt = Some(active_attempt);
                return AttemptOutcome::Failed {
                    capture: active_capture,
                    failure,
                };
            }
            downstream_message = downstream.next_frame() => {
                match downstream_message {
                    Ok(message) => {
                        match message.opcode() {
                            OpCode::Text | OpCode::Binary => {
                                if message.payload().len() > WEBSOCKET_MAX_MESSAGE_BYTES {
                                    let _ = send_websocket_until(
                                        upstream,
                                        Frame::close(CloseCode::Normal, ""),
                                        None,
                                    )
                                    .await;
                                    send_error(downstream, "WebSocket 消息解压后大小超过限制").await;
                                    finish_active_passthrough_client_closed(
                                        state,
                                        config.history_limit,
                                        provider,
                                        active_record,
                                        &active_capture,
                                        active_attempt,
                                        active_started,
                                    )
                                    .await;
                                    finish_pending_passthrough_turns(
                                        state,
                                        config.history_limit,
                                        provider,
                                        &mut pending_turns,
                                        true,
                                        499,
                                        "downstream",
                                        "下游 WebSocket 消息超过限制",
                                    )
                                    .await;
                                    return AttemptOutcome::Handled;
                                }
                                let request = websocket_json(&message)
                                    .filter(is_passthrough_turn_request);
                                if let Some(request) = request {
                                    if active_record.is_some()
                                        && (pending_turns.len() >= MAX_PENDING_PASSTHROUGH_TURNS
                                            || pending_turn_bytes
                                                .saturating_add(message.payload().len())
                                                > WEBSOCKET_MAX_MESSAGE_BYTES)
                                    {
                                        let _ = send_websocket_until(
                                            upstream,
                                            Frame::close(CloseCode::Normal, ""),
                                            None,
                                        )
                                        .await;
                                        send_error(
                                            downstream,
                                            "等待处理的 WebSocket 请求数量或总大小超过限制",
                                        )
                                        .await;
                                        finish_active_passthrough_client_closed(
                                            state,
                                            config.history_limit,
                                            provider,
                                            active_record,
                                            &active_capture,
                                            active_attempt,
                                            active_started,
                                        )
                                        .await;
                                        finish_pending_passthrough_turns(
                                            state,
                                            config.history_limit,
                                            provider,
                                            &mut pending_turns,
                                            true,
                                            499,
                                            "downstream",
                                            "下游 WebSocket 请求队列超过限制",
                                        )
                                        .await;
                                        return AttemptOutcome::Handled;
                                    }
                                    let requested_model = request
                                        .get("model")
                                        .and_then(Value::as_str)
                                        .map(str::trim)
                                        .filter(|model| !model.is_empty())
                                        .unwrap_or(&current_model)
                                        .to_owned();
                                    current_model = requested_model.clone();
                                    let record = state
                                        .runtime
                                        .begin_request_with_context(
                                            config.history_limit,
                                            "websocket_passthrough",
                                            &requested_model,
                                            true,
                                            config
                                                .debug
                                                .capture_messages
                                                .then_some(config.debug.max_bytes_per_request),
                                            connection_abort.clone(),
                                        )
                                        .await;
                                    state.runtime.provider_attempt(&provider.id).await;
                                    let turn_session_keys =
                                        extract_session_keys(incoming_headers, &request);
                                    state
                                        .runtime
                                        .bind_sessions(
                                            &turn_session_keys,
                                            &provider.id,
                                            config.session_affinity.ttl_seconds,
                                        )
                                        .await;
                                    let started = Instant::now();
                                    let mut turn = PendingPassthroughTurn {
                                        record: passthrough_record(
                                            record,
                                            Some(&provider.id),
                                            &message,
                                        ),
                                        session_keys: turn_session_keys,
                                        attempt: 1,
                                        started,
                                        deadline: started
                                            + Duration::from_secs(provider.timeout_seconds),
                                        queued_bytes: message.payload().len(),
                                    };
                                    turn.record.begin_attempt(&provider.id, 1, "queued");
                                    if active_record.is_some() {
                                        active_replayable = false;
                                        pending_turn_bytes = pending_turn_bytes
                                            .saturating_add(turn.queued_bytes);
                                        pending_turns.push_back(turn);
                                    } else {
                                        *active_record = Some(turn.record);
                                        active_session_keys = turn.session_keys;
                                        active_attempt = turn.attempt;
                                        active_started = turn.started;
                                        active_deadline = Some(turn.deadline);
                                        active_capture = WebSocketCapture::default();
                                        active_emitted = false;
                                        active_replayable = !connection_committed;
                                    }
                                } else if let Some(record) = active_record.as_mut() {
                                    capture_downstream_message(
                                        record.debug_capture.as_mut(),
                                        provider.display_name(),
                                        &message,
                                    );
                                    active_replayable = false;
                                }
                                if let Err((kind, error)) =
                                    send_websocket_until(upstream, message, active_deadline).await
                                {
                                    if active_record.is_none() {
                                        send_error(
                                            downstream,
                                            &format!("向上游发送 WebSocket 消息失败: {error}"),
                                        )
                                        .await;
                                        return AttemptOutcome::Handled;
                                    }
                                    let replayable = !connection_committed
                                        && active_replayable
                                        && !active_emitted
                                        && pending_turns.is_empty();
                                    latch_unreplayable_failure(
                                        active_record,
                                        provider,
                                        &active_capture,
                                        replayable,
                                    );
                                    finish_pending_passthrough_turns(
                                        state,
                                        config.history_limit,
                                        provider,
                                        &mut pending_turns,
                                        false,
                                        502,
                                        kind,
                                        &format!("向上游发送 WebSocket 消息失败: {error}"),
                                    )
                                    .await;
                                    let mut failure = AttemptFailure::transport(
                                        kind,
                                        format!("向上游发送 WebSocket 消息失败: {error}"),
                                        replayable,
                                        elapsed_ms(active_started),
                                    );
                                    failure.attempt = Some(active_attempt);
                                    return AttemptOutcome::Failed {
                                        capture: active_capture,
                                        failure,
                                    };
                                }
                            }
                            OpCode::Close => {
                                let _ = send_websocket_until(upstream, message, None).await;
                                acknowledge_received_close(downstream).await;
                                finish_active_passthrough_client_closed(
                                    state,
                                    config.history_limit,
                                    provider,
                                    active_record,
                                    &active_capture,
                                    active_attempt,
                                    active_started,
                                )
                                .await;
                                finish_pending_passthrough_turns(
                                    state,
                                    config.history_limit,
                                    provider,
                                    &mut pending_turns,
                                    true,
                                    499,
                                    "downstream",
                                    "下游 WebSocket 已关闭",
                                )
                                .await;
                                return AttemptOutcome::Handled;
                            }
                            OpCode::Ping | OpCode::Pong | OpCode::Continuation => {}
                        }
                    }
                    Err(_) => {
                        let _ = send_websocket_until(
                            upstream,
                            Frame::close(CloseCode::Normal, ""),
                            None,
                        )
                        .await;
                        finish_active_passthrough_client_closed(
                            state,
                            config.history_limit,
                            provider,
                            active_record,
                            &active_capture,
                            active_attempt,
                            active_started,
                        )
                        .await;
                        finish_pending_passthrough_turns(
                            state,
                            config.history_limit,
                            provider,
                            &mut pending_turns,
                            true,
                            499,
                            "downstream",
                            "下游 WebSocket 已关闭",
                        )
                        .await;
                        return AttemptOutcome::Handled;
                    }
                }
            }
            upstream_message = upstream.next_frame() => {
                match upstream_message {
                    Ok(message) => {
                        if matches!(message.opcode(), OpCode::Text | OpCode::Binary)
                            && message.payload().len() > WEBSOCKET_MAX_MESSAGE_BYTES
                        {
                            let replayable = !connection_committed
                                && active_replayable
                                && !active_emitted
                                && pending_turns.is_empty();
                            latch_unreplayable_failure(
                                active_record,
                                provider,
                                &active_capture,
                                replayable,
                            );
                            let _ = send_websocket_until(
                                upstream,
                                Frame::close(CloseCode::Size, ""),
                                None,
                            )
                            .await;
                            if active_record.is_none() {
                                send_error(
                                    downstream,
                                    "上游 WebSocket 消息解压后大小超过限制",
                                )
                                .await;
                                return AttemptOutcome::Handled;
                            }
                            finish_pending_passthrough_turns(
                                state,
                                config.history_limit,
                                provider,
                                &mut pending_turns,
                                false,
                                502,
                                "body",
                                "上游 WebSocket 消息解压后大小超过限制",
                            )
                            .await;
                            let mut failure = AttemptFailure::transport(
                                "body",
                                "上游 WebSocket 消息解压后大小超过限制".to_owned(),
                                replayable,
                                elapsed_ms(active_started),
                            );
                            failure.attempt = Some(active_attempt);
                            return AttemptOutcome::Failed {
                                capture: active_capture,
                                failure,
                            };
                        }
                        if let Some(record) = active_record.as_mut() {
                            capture_upstream_message(
                                record.debug_capture.as_mut(),
                                provider.display_name(),
                                &message,
                            );
                            active_capture.observe(&message);
                        }
                        match message.opcode() {
                            OpCode::Text | OpCode::Binary => {
                                if let Some(value) = websocket_json(&message) {
                                    if ResponseEventKind::from_value(&value).is_failure() {
                                        if active_record.is_none() {
                                            let _ =
                                                send_websocket_until(downstream, message, None).await;
                                            let _ = send_websocket_until(
                                                upstream,
                                                Frame::close(CloseCode::Normal, ""),
                                                None,
                                            )
                                            .await;
                                            return AttemptOutcome::Handled;
                                        }
                                        let body = value.to_string();
                                        let info = ErrorInfo::from_json_str(&body);
                                        let replayable = !connection_committed
                                            && active_replayable
                                            && !active_emitted
                                            && pending_turns.is_empty();
                                        latch_unreplayable_failure(
                                            active_record,
                                            provider,
                                            &active_capture,
                                            replayable,
                                        );
                                        let _ = send_websocket_until(
                                            upstream,
                                            Frame::close(CloseCode::Normal, ""),
                                            None,
                                        )
                                        .await;
                                        finish_pending_passthrough_turns(
                                            state,
                                            config.history_limit,
                                            provider,
                                            &mut pending_turns,
                                            false,
                                            502,
                                            "event",
                                            info.message.as_deref().unwrap_or(
                                                "上游返回 WebSocket error 事件",
                                            ),
                                        )
                                        .await;
                                        return AttemptOutcome::Failed {
                                            capture: active_capture,
                                            failure: AttemptFailure {
                                                kind: "event",
                                                status: None,
                                                message: info.message.unwrap_or_else(|| {
                                                    "上游返回 WebSocket error 事件".to_owned()
                                                }),
                                                body,
                                                event: Some((message.opcode(), message.payload().clone())),
                                                replayable,
                                                attempt: Some(active_attempt),
                                                latency_ms: elapsed_ms(active_started),
                                            },
                                        };
                                    }
                                }
                                let completed_record = active_capture
                                    .terminal
                                    .then(|| {
                                        active_record
                                            .take()
                                            .map(|record| (record, elapsed_ms(active_started)))
                                    })
                                    .flatten();
                                let completed_turn = completed_record.is_some();
                                if let Some((record, upstream_latency_ms)) = completed_record {
                                    finish_passthrough_success(
                                        state,
                                        config,
                                        provider,
                                        record,
                                        &active_capture,
                                        &active_session_keys,
                                        active_attempt,
                                        upstream_latency_ms,
                                    )
                                    .await;
                                    connection_committed = true;
                                }
                                let downstream_result =
                                    send_websocket_until(downstream, message, active_deadline).await;
                                if downstream_result.is_err() {
                                    let _ = send_websocket_until(
                                        upstream,
                                        Frame::close(CloseCode::Normal, ""),
                                        None,
                                    )
                                    .await;
                                    finish_active_passthrough_client_closed(
                                        state,
                                        config.history_limit,
                                        provider,
                                        active_record,
                                        &active_capture,
                                        active_attempt,
                                        active_started,
                                    )
                                    .await;
                                    finish_pending_passthrough_turns(
                                        state,
                                        config.history_limit,
                                        provider,
                                        &mut pending_turns,
                                        true,
                                        499,
                                        "downstream",
                                        "下游 WebSocket 已关闭",
                                    )
                                    .await;
                                    return AttemptOutcome::Handled;
                                }
                                if active_record.is_some() {
                                    active_emitted = true;
                                }
                                if completed_turn {
                                    if let Some(turn) = pending_turns.pop_front() {
                                        pending_turn_bytes = pending_turn_bytes
                                            .saturating_sub(turn.queued_bytes);
                                        *active_record = Some(turn.record);
                                        active_session_keys = turn.session_keys;
                                        active_attempt = turn.attempt;
                                        active_started = turn.started;
                                        active_deadline = Some(turn.deadline);
                                        active_capture = WebSocketCapture::default();
                                        active_emitted = false;
                                        active_replayable = false;
                                    } else {
                                        active_deadline = None;
                                        active_capture = WebSocketCapture::default();
                                        active_emitted = false;
                                        active_replayable = false;
                                    }
                                }
                            }
                            OpCode::Close => {
                                let code = message.close_code();
                                let reason = message.close_reason().ok().flatten().unwrap_or_default();
                                if active_record.is_none() {
                                    let _ = send_websocket_until(downstream, message, None).await;
                                    acknowledge_received_close(upstream).await;
                                    return AttemptOutcome::Handled;
                                }
                                let replayable = !connection_committed
                                    && active_replayable
                                    && !active_emitted
                                    && pending_turns.is_empty();
                                latch_unreplayable_failure(
                                    active_record,
                                    provider,
                                    &active_capture,
                                    replayable,
                                );
                                acknowledge_received_close(upstream).await;
                                finish_pending_passthrough_turns(
                                    state,
                                    config.history_limit,
                                    provider,
                                    &mut pending_turns,
                                    false,
                                    502,
                                    "network",
                                    &format!("上游 WebSocket 已关闭: {code:?} {reason}"),
                                )
                                .await;
                                let mut failure = AttemptFailure::transport(
                                    "network",
                                    format!("上游 WebSocket 在响应完成前关闭: {code:?} {reason}"),
                                    replayable,
                                    elapsed_ms(active_started),
                                );
                                failure.attempt = Some(active_attempt);
                                return AttemptOutcome::Failed {
                                    capture: active_capture,
                                    failure,
                                };
                            }
                            OpCode::Ping | OpCode::Pong | OpCode::Continuation => {}
                        }
                    }
                    Err(error) => {
                        if active_record.is_none() {
                            send_error(
                                downstream,
                                &format!("读取上游 WebSocket 失败: {error}"),
                            )
                            .await;
                            return AttemptOutcome::Handled;
                        }
                        let replayable = !connection_committed
                            && active_replayable
                            && !active_emitted
                            && pending_turns.is_empty();
                        latch_unreplayable_failure(
                            active_record,
                            provider,
                            &active_capture,
                            replayable,
                        );
                        finish_pending_passthrough_turns(
                            state,
                            config.history_limit,
                            provider,
                            &mut pending_turns,
                            false,
                            502,
                            "network",
                            &format!("读取上游 WebSocket 失败: {error}"),
                        )
                        .await;
                        let mut failure = AttemptFailure::transport(
                            "network",
                            format!("读取上游 WebSocket 失败: {error}"),
                            replayable,
                            elapsed_ms(active_started),
                        );
                        failure.attempt = Some(active_attempt);
                        return AttemptOutcome::Failed {
                            capture: active_capture,
                            failure,
                        };
                    }
                }
            }
        }
    }
}

struct PendingPassthroughTurn {
    // TODO(request-lifecycle): 透明 WS 不应提前登记多个 pending turn；若保留队列，需明确
    // 每个 queued tracker 的取消/关闭归属和结算时机。
    record: TrackedRequest,
    session_keys: Vec<String>,
    attempt: u32,
    started: Instant,
    deadline: Instant,
    queued_bytes: usize,
}

fn passthrough_record(
    mut record: TrackedRequest,
    provider_id: Option<&str>,
    message: &Frame,
) -> TrackedRequest {
    if let Some(capture) = record.debug_capture.as_mut() {
        capture.push_bytes(
            "client_to_proxy",
            websocket_message_kind(message),
            None,
            None,
            Some("application/json"),
            message.payload(),
        );
    }
    record.set_provider(provider_id);
    record
}

#[allow(clippy::too_many_arguments)]
async fn finish_passthrough_success(
    state: &AppState,
    config: &AppConfig,
    provider: &ProviderConfig,
    mut record: TrackedRequest,
    capture: &WebSocketCapture,
    session_keys: &[String],
    attempt: u32,
    latency_ms: u64,
) {
    record.set_provider(Some(&provider.id));
    record.push_attempt(AttemptRecord::new(
        &provider.id,
        attempt,
        "success",
        Some(101),
        None,
        latency_ms,
    ));
    apply_capture(&mut record, capture);
    record.mark_success(101);
    state
        .runtime
        .provider_succeeded(&provider.id, 101, latency_ms)
        .await;
    state
        .runtime
        .bind_sessions(
            session_keys,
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
}

async fn finish_active_passthrough_client_closed(
    _state: &AppState,
    _history_limit: usize,
    provider: &ProviderConfig,
    active_record: &mut Option<TrackedRequest>,
    capture: &WebSocketCapture,
    attempt: u32,
    started: Instant,
) {
    let Some(mut record) = active_record.take() else {
        return;
    };
    record.set_provider(Some(&provider.id));
    record.push_attempt(AttemptRecord::new(
        &provider.id,
        attempt,
        "client_closed",
        None,
        Some("downstream"),
        elapsed_ms(started),
    ));
    apply_capture(&mut record, capture);
    record.mark_aborted(499);
}

#[allow(clippy::too_many_arguments)]
async fn finish_pending_passthrough_turns(
    state: &AppState,
    _history_limit: usize,
    provider: &ProviderConfig,
    pending_turns: &mut VecDeque<PendingPassthroughTurn>,
    client_closed: bool,
    status: u16,
    error_kind: &str,
    message: &str,
) {
    while let Some(mut turn) = pending_turns.pop_front() {
        let latency_ms = elapsed_ms(turn.started);
        if !client_closed {
            if let Some(capture) = turn.record.debug_capture.as_mut() {
                capture.push_bytes(
                    "upstream_to_proxy",
                    "transport_error",
                    Some(provider.display_name()),
                    Some(status),
                    Some("text/plain"),
                    message.as_bytes(),
                );
            }
        }
        turn.record.set_provider(Some(&provider.id));
        turn.record.push_attempt(AttemptRecord::new(
            &provider.id,
            turn.attempt,
            if client_closed {
                "client_closed"
            } else {
                "pass_through"
            },
            (!client_closed).then_some(status),
            Some(error_kind),
            latency_ms,
        ));
        if client_closed {
            turn.record.mark_aborted(499);
        } else {
            turn.record.mark_failure(status);
            state
                .runtime
                .provider_failed(&provider.id, Some(status), message.to_owned(), latency_ms)
                .await;
        }
    }
}

fn is_passthrough_turn_request(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("response.create" | "response.append")
    )
}

fn apply_capture(record: &mut TrackedRequest, capture: &WebSocketCapture) {
    record.apply_usage(&capture.usage);
}

fn latch_unreplayable_failure(
    active_record: &mut Option<TrackedRequest>,
    provider: &ProviderConfig,
    capture: &WebSocketCapture,
    replayable: bool,
) {
    if replayable {
        return;
    }
    if let Some(record) = active_record.as_mut() {
        record.set_provider(Some(&provider.id));
        apply_capture(record, capture);
        record.mark_failure(502);
    }
}

async fn send_websocket_until(
    socket: &mut HttpWebSocket,
    frame: Frame,
    deadline: Option<Instant>,
) -> Result<(), (&'static str, String)> {
    let result = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), socket.send(frame)).await,
        None => tokio::time::timeout(WEBSOCKET_CLEANUP_TIMEOUT, socket.send(frame)).await,
    };
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(("network", error.to_string())),
        Err(_) => Err(("timeout", "WebSocket 发送超时".to_owned())),
    }
}

async fn send_attempt_failure(socket: &mut HttpWebSocket, failure: &mut AttemptFailure) {
    if let Some((opcode, payload)) = failure.event.take() {
        let frame = if opcode == OpCode::Binary {
            Frame::binary(payload)
        } else {
            Frame::text(payload)
        };
        let _ = send_websocket_until(socket, frame, None).await;
    } else {
        let payload = json!({
            "type": "error",
            "error": { "message": failure.message }
        })
        .to_string();
        let _ = send_websocket_until(socket, Frame::text(payload), None).await;
    }
    let _ = send_websocket_until(socket, Frame::close(CloseCode::Normal, ""), None).await;
}

async fn finish_failed_websocket(
    _state: &AppState,
    downstream: &mut HttpWebSocket,
    mut record: TrackedRequest,
    message: &str,
    _history_limit: usize,
) {
    record.mark_failure(502);
    send_error(downstream, message).await;
}

async fn send_error(socket: &mut HttpWebSocket, message: &str) {
    let payload = json!({
        "type": "error",
        "error": { "message": message }
    })
    .to_string();
    let _ = send_websocket_until(socket, Frame::text(payload), None).await;
    let _ = send_websocket_until(socket, Frame::close(CloseCode::Normal, ""), None).await;
}

fn websocket_protocols(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
        })
        .collect()
}

fn valid_websocket_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        && headers
            .get_all(UPGRADE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .any(|value| value.trim().eq_ignore_ascii_case("websocket"))
}

const API_KEY_PROTOCOL_PREFIX: &str = "openai-insecure-api-key.";

fn websocket_authorized(headers: &HeaderMap, protocols: &[String], keys: &[String]) -> bool {
    authorized(headers, keys)
        || protocols.iter().any(|protocol| {
            protocol
                .strip_prefix(API_KEY_PROTOCOL_PREFIX)
                .is_some_and(|candidate| keys.iter().any(|key| key == candidate))
        })
}

fn is_api_key_protocol(protocol: &str) -> bool {
    protocol.starts_with(API_KEY_PROTOCOL_PREFIX)
}

pub(crate) fn upstream_websocket_protocols(protocols: &[String], api_key: &str) -> Vec<String> {
    protocols
        .iter()
        .map(|protocol| {
            if is_api_key_protocol(protocol) {
                format!("{API_KEY_PROTOCOL_PREFIX}{api_key}")
            } else {
                protocol.clone()
            }
        })
        .collect()
}

pub(crate) async fn acknowledge_received_close(socket: &mut HttpWebSocket) {
    let _ = tokio::time::timeout(Duration::from_secs(1), socket.next_frame()).await;
}

// TODO(yawc-0.3.3): Its reqwest handshake does not validate Sec-WebSocket-Accept,
// the selected subprotocol, or the returned extension against the client offer. It also
// requires Connection to equal "Upgrade" exactly and does not enforce max_message_size
// while inflating a compressed message. Revisit when upstream exposes strict handshake
// validation and bounded decompression.
pub(crate) fn websocket_options() -> Options {
    Options::default()
        .with_compression_level(CompressionLevel::fast())
        .with_max_payload_read(WEBSOCKET_MAX_FRAME_BYTES)
        .with_max_read_buffer(WEBSOCKET_MAX_MESSAGE_BYTES)
        .with_utf8()
        .with_fragment_timeout(Duration::from_secs(30))
        .with_max_fragment_size(64 * 1024)
        .with_backpressure_boundary(256 * 1024)
}

fn websocket_headers(source: &HeaderMap) -> HeaderMap {
    source
        .iter()
        .filter(|(name, _)| !websocket_handshake_header(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn websocket_handshake_header(name: &HeaderName) -> bool {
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
    )
}

fn websocket_failure(error: WebSocketError) -> ConnectFailure {
    let status = match &error {
        WebSocketError::InvalidStatusCode(status) => Some(*status),
        WebSocketError::Reqwest(error) => error.status().map(|status| status.as_u16()),
        _ => None,
    };
    let kind = if status.is_some() { "http" } else { "connect" };
    ConnectFailure {
        kind,
        status,
        message: compact_error(&error.to_string()),
    }
}

fn capture_downstream_message(
    capture: Option<&mut DebugCaptureBuilder>,
    provider_name: &str,
    message: &Frame,
) {
    let Some(capture) = capture else {
        return;
    };
    if !matches!(message.opcode(), OpCode::Text | OpCode::Binary) {
        return;
    }
    capture.push_bytes(
        "client_to_proxy",
        websocket_message_kind(message),
        Some(provider_name),
        None,
        None,
        message.payload(),
    );
}

fn capture_upstream_message(
    capture: Option<&mut DebugCaptureBuilder>,
    provider_name: &str,
    message: &Frame,
) {
    let Some(capture) = capture else {
        return;
    };
    let kind = match message.opcode() {
        OpCode::Text => "websocket_text",
        OpCode::Binary => "websocket_binary",
        _ => return,
    };
    capture.push_bytes(
        "upstream_to_proxy",
        kind,
        Some(provider_name),
        Some(101),
        None,
        message.payload(),
    );
}

fn websocket_message_kind(message: &Frame) -> &'static str {
    match message.opcode() {
        OpCode::Text => "websocket_text",
        OpCode::Binary => "websocket_binary",
        _ => "websocket_control",
    }
}

#[derive(Default)]
struct WebSocketCapture {
    usage: TokenUsage,
    response_id: Option<String>,
    terminal: bool,
}

impl WebSocketCapture {
    fn observe(&mut self, message: &Frame) {
        if !matches!(message.opcode(), OpCode::Text | OpCode::Binary) {
            return;
        }
        let Ok(value) = serde_json::from_slice::<Value>(message.payload()) else {
            return;
        };
        let response = value.get("response").unwrap_or(&value);
        if let Some(id) = response.get("id").and_then(Value::as_str) {
            self.response_id = Some(id.to_owned());
        }
        self.usage.observe_event(&value);
        self.terminal |= ResponseEventKind::from_value(&value).is_terminal();
    }
}

#[allow(clippy::large_enum_variant)]
enum AttemptOutcome {
    Handled,
    Failed {
        capture: WebSocketCapture,
        failure: AttemptFailure,
    },
}

struct AttemptFailure {
    kind: &'static str,
    status: Option<u16>,
    message: String,
    body: String,
    event: Option<(OpCode, Bytes)>,
    replayable: bool,
    attempt: Option<u32>,
    latency_ms: u64,
}

impl AttemptFailure {
    fn transport(kind: &'static str, message: String, replayable: bool, latency_ms: u64) -> Self {
        Self {
            kind,
            status: None,
            message: compact_error(&message),
            body: String::new(),
            event: None,
            replayable,
            attempt: None,
            latency_ms,
        }
    }
}

fn websocket_json(message: &Frame) -> Option<Value> {
    matches!(message.opcode(), OpCode::Text | OpCode::Binary)
        .then(|| serde_json::from_slice(message.payload()).ok())
        .flatten()
}

struct ConnectFailure {
    kind: &'static str,
    status: Option<u16>,
    message: String,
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
