use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::model::resolve_upstream_model;
use crate::proxy::authorized;
use crate::routing::extract_session_keys;
use crate::rules::{FailureFacts, RuleAction};
use crate::state::{now_unix, AppState, AttemptRecord, RequestRecord};
use crate::usage::TokenUsage;
use axum::extract::ws::{CloseFrame, Message as DownstreamMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{OriginalUri, State};
use axum::http::{HeaderMap, HeaderName, StatusCode, Version};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use reqwest_websocket::{
    CloseCode, Error as WebSocketError, HandshakeError, Message as UpstreamMessage,
    RequestBuilderExt,
};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

pub async fn responses(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let config = state.config.read().await.clone();
    if !authorized(&headers, &config.api_keys) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "message": "无效的 API Key" } })),
        )
            .into_response();
    }

    let protocols = websocket_protocols(&headers);
    let upgrade = if protocols.is_empty() {
        upgrade
    } else {
        upgrade.protocols(protocols.clone())
    };
    let query = uri.query().map(str::to_owned);
    let managed = config.websocket.managed;
    upgrade
        .on_upgrade(move |socket| async move {
            if managed {
                crate::managed_websocket::handle(socket, state, headers, query, protocols).await;
            } else {
                handle_passthrough_socket(socket, state, headers, query, protocols).await;
            }
        })
        .into_response()
}

async fn handle_passthrough_socket(
    mut downstream: WebSocket,
    state: AppState,
    headers: HeaderMap,
    query: Option<String>,
    protocols: Vec<String>,
) {
    let first_message = loop {
        match downstream.next().await {
            Some(Ok(message @ DownstreamMessage::Text(_)))
            | Some(Ok(message @ DownstreamMessage::Binary(_))) => break message,
            Some(Ok(DownstreamMessage::Ping(payload))) => {
                if downstream
                    .send(DownstreamMessage::Pong(payload))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Some(Ok(DownstreamMessage::Close(_))) | None | Some(Err(_)) => return,
            Some(Ok(DownstreamMessage::Pong(_))) => {}
        }
    };

    let first_bytes = match &first_message {
        DownstreamMessage::Text(text) => text.as_str().as_bytes(),
        DownstreamMessage::Binary(bytes) => bytes.as_ref(),
        _ => return,
    };
    let mut request_json = match serde_json::from_slice::<Value>(first_bytes) {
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
    let config = state.config.read().await.clone();
    let sticky = state
        .runtime
        .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
        .await;
    let mut candidates = Vec::new();

    for (index, provider) in config.providers.iter().enumerate() {
        if !provider.enabled
            || !provider.websockets
            || !state.runtime.provider_available(&provider.id).await
        {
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
        send_error(
            &mut downstream,
            "无可用提供商：没有已启用、未处于长失败且支持该模型的提供商",
        )
        .await;
        return;
    }

    let request_id = state.runtime.begin_request().await;
    let mut debug_capture = config.debug.capture_messages.then(|| {
        DebugCaptureBuilder::new(
            request_id,
            "websocket_passthrough",
            config.debug.max_bytes_per_request,
        )
    });
    if let Some(capture) = debug_capture.as_mut() {
        capture.push_bytes(
            "client_to_proxy",
            websocket_message_kind(&first_message),
            None,
            None,
            Some("application/json"),
            first_bytes,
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
    let mut total_attempts = 0usize;
    let mut last_error = "WebSocket 上游连接失败".to_owned();

    for candidate in candidates {
        let provider = candidate.provider;
        let mut provider_attempt = 0u32;
        loop {
            provider_attempt += 1;
            total_attempts += 1;
            state.runtime.provider_attempt(&provider.id).await;
            let started = Instant::now();
            match connect_upstream(&state, &provider, query.as_deref(), &headers, &protocols).await
            {
                Ok(mut upstream) => {
                    let latency_ms = elapsed_ms(started);
                    state
                        .runtime
                        .provider_succeeded(&provider.id, 101, latency_ms)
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
                        Some(101),
                        None,
                        latency_ms,
                    ));

                    if candidate.upstream_model != model {
                        request_json["model"] = Value::String(candidate.upstream_model);
                    }
                    let rewritten = serde_json::to_string(&request_json)
                        .expect("websocket request JSON is serializable");
                    let first_upstream = match first_message {
                        DownstreamMessage::Binary(_) => {
                            UpstreamMessage::Binary(rewritten.into_bytes().into())
                        }
                        _ => UpstreamMessage::Text(rewritten),
                    };
                    if upstream.send(first_upstream).await.is_err() {
                        last_error = "发送首个 WebSocket 消息失败".to_owned();
                        break;
                    }

                    tracing::info!(
                        provider = %provider.id,
                        total_attempts,
                        "responses websocket connected"
                    );
                    relay(
                        &mut downstream,
                        &mut upstream,
                        &state,
                        &provider.id,
                        provider.display_name(),
                        config.session_affinity.ttl_seconds,
                        config.history_limit,
                        record,
                    )
                    .await;
                    return;
                }
                Err(failure) => {
                    let latency_ms = elapsed_ms(started);
                    last_error = failure.message.clone();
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
                    state
                        .runtime
                        .provider_failed(
                            &provider.id,
                            failure.status,
                            failure.message.clone(),
                            latency_ms,
                        )
                        .await;
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_priority: provider.priority,
                        model: &model,
                        stream: true,
                        attempt: provider_attempt,
                        status: failure.status,
                        error_kind: failure.kind,
                        error_code: None,
                        error_type: None,
                        error_message: Some(&failure.message),
                        http_body: None,
                        headers: None,
                    };
                    let action = first_action(&config, &facts);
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
                                failure.status,
                                Some(failure.kind),
                                latency_ms,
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
                                latency_ms,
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
                                latency_ms,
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
                            finish_failed_websocket(
                                &state,
                                &mut downstream,
                                record,
                                &failure.message,
                                config.history_limit,
                            )
                            .await;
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
        record,
        &format!("无可用提供商：所有候选提供商均已失败或进入长失败状态；最后错误：{last_error}"),
        config.history_limit,
    )
    .await;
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
        .headers(websocket_headers(incoming_headers))
        .bearer_auth(&provider.api_key)
        .upgrade();
    if !protocols.is_empty() {
        request = request.protocols(protocols.iter().cloned());
    }

    let result = tokio::time::timeout(Duration::from_secs(provider.timeout_seconds), async {
        request.send().await?.into_websocket().await
    })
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

async fn relay(
    downstream: &mut WebSocket,
    upstream: &mut reqwest_websocket::WebSocket,
    state: &AppState,
    provider_id: &str,
    provider_name: &str,
    session_ttl_seconds: u64,
    history_limit: usize,
    mut record: RequestRecord,
) {
    let mut capture = WebSocketCapture::default();
    let mut success = true;

    loop {
        tokio::select! {
            downstream_message = downstream.next() => {
                match downstream_message {
                    Some(Ok(message)) => {
                        capture_downstream_message(
                            record.debug_capture.as_mut(),
                            provider_name,
                            &message,
                        );
                        let closing = matches!(message, DownstreamMessage::Close(_));
                        if let Some(message) = to_upstream(message) {
                            if upstream.send(message).await.is_err() {
                                success = false;
                                break;
                            }
                        }
                        if closing { break; }
                    }
                    Some(Err(_)) => { success = false; break; }
                    None => break,
                }
            }
            upstream_message = upstream.next() => {
                match upstream_message {
                    Some(Ok(message)) => {
                        capture_upstream_message(
                            record.debug_capture.as_mut(),
                            provider_name,
                            &message,
                        );
                        capture.observe(&message);
                        let closing = matches!(message, UpstreamMessage::Close { .. });
                        if downstream.send(to_downstream(message)).await.is_err() {
                            success = false;
                            break;
                        }
                        if closing { break; }
                    }
                    Some(Err(_)) => { success = false; break; }
                    None => break,
                }
            }
        }
    }

    if let Some(response_id) = capture.response_id.as_deref() {
        state
            .runtime
            .bind_response(response_id, provider_id, session_ttl_seconds)
            .await;
    }
    record.finished_at = now_unix();
    record.status = 101;
    record.success = success;
    record.usage_reported = capture.usage.reported;
    record.input_tokens = capture.usage.input_tokens;
    record.output_tokens = capture.usage.output_tokens;
    record.reasoning_tokens = capture.usage.reasoning_tokens;
    record.cached_tokens = capture.usage.cached_tokens;
    record.cache_read_tokens = capture.usage.cache_read_tokens;
    record.cache_creation_tokens = capture.usage.cache_creation_tokens;
    record.total_tokens = capture.usage.total_tokens;
    state.runtime.finish_request(record, history_limit).await;
    tracing::info!(
        provider = provider_id,
        success,
        "responses websocket closed"
    );
}

async fn finish_failed_websocket(
    state: &AppState,
    downstream: &mut WebSocket,
    mut record: RequestRecord,
    message: &str,
    history_limit: usize,
) {
    send_error(downstream, message).await;
    record.finished_at = now_unix();
    record.status = 502;
    record.success = false;
    state.runtime.finish_request(record, history_limit).await;
}

async fn send_error(socket: &mut WebSocket, message: &str) {
    let payload = json!({
        "type": "error",
        "error": { "message": message }
    })
    .to_string();
    let _ = socket.send(DownstreamMessage::Text(payload.into())).await;
    let _ = socket.send(DownstreamMessage::Close(None)).await;
}

fn first_action(config: &AppConfig, facts: &FailureFacts<'_>) -> RuleAction {
    config
        .rules
        .iter()
        .find(|rule| rule.matches(facts))
        .map(|rule| rule.action.clone())
        .unwrap_or_else(RuleAction::implicit_pass_through)
}

fn websocket_protocols(headers: &HeaderMap) -> Vec<String> {
    headers
        .get("sec-websocket-protocol")
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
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
        WebSocketError::Handshake(HandshakeError::UnexpectedStatusCode(status)) => {
            Some(status.as_u16())
        }
        _ => None,
    };
    let kind = if status.is_some() { "http" } else { "connect" };
    ConnectFailure {
        kind,
        status,
        message: compact_error(&error.to_string()),
    }
}

fn to_upstream(message: DownstreamMessage) -> Option<UpstreamMessage> {
    Some(match message {
        DownstreamMessage::Text(text) => UpstreamMessage::Text(text.to_string()),
        DownstreamMessage::Binary(bytes) => UpstreamMessage::Binary(bytes),
        DownstreamMessage::Ping(bytes) => UpstreamMessage::Ping(bytes),
        DownstreamMessage::Pong(bytes) => UpstreamMessage::Pong(bytes),
        DownstreamMessage::Close(Some(frame)) => UpstreamMessage::Close {
            code: CloseCode::from(frame.code),
            reason: frame.reason.to_string(),
        },
        DownstreamMessage::Close(None) => UpstreamMessage::Close {
            code: CloseCode::Normal,
            reason: String::new(),
        },
    })
}

fn to_downstream(message: UpstreamMessage) -> DownstreamMessage {
    match message {
        UpstreamMessage::Text(text) => DownstreamMessage::Text(text.into()),
        UpstreamMessage::Binary(bytes) => DownstreamMessage::Binary(bytes),
        UpstreamMessage::Ping(bytes) => DownstreamMessage::Ping(bytes),
        UpstreamMessage::Pong(bytes) => DownstreamMessage::Pong(bytes),
        UpstreamMessage::Close { code, reason } => DownstreamMessage::Close(Some(CloseFrame {
            code: code.into(),
            reason: reason.into(),
        })),
    }
}

fn capture_downstream_message(
    capture: Option<&mut DebugCaptureBuilder>,
    provider_name: &str,
    message: &DownstreamMessage,
) {
    let Some(capture) = capture else {
        return;
    };
    let body = match message {
        DownstreamMessage::Text(text) => text.as_str().as_bytes(),
        DownstreamMessage::Binary(bytes) => bytes.as_ref(),
        _ => return,
    };
    capture.push_bytes(
        "client_to_proxy",
        websocket_message_kind(message),
        Some(provider_name),
        None,
        None,
        body,
    );
}

fn capture_upstream_message(
    capture: Option<&mut DebugCaptureBuilder>,
    provider_name: &str,
    message: &UpstreamMessage,
) {
    let Some(capture) = capture else {
        return;
    };
    let (kind, body) = match message {
        UpstreamMessage::Text(text) => ("websocket_text", text.as_bytes()),
        UpstreamMessage::Binary(bytes) => ("websocket_binary", bytes.as_ref()),
        _ => return,
    };
    capture.push_bytes(
        "upstream_to_proxy",
        kind,
        Some(provider_name),
        Some(101),
        None,
        body,
    );
}

fn websocket_message_kind(message: &DownstreamMessage) -> &'static str {
    match message {
        DownstreamMessage::Text(_) => "websocket_text",
        DownstreamMessage::Binary(_) => "websocket_binary",
        _ => "websocket_control",
    }
}

#[derive(Default)]
struct WebSocketCapture {
    usage: TokenUsage,
    response_id: Option<String>,
}

impl WebSocketCapture {
    fn observe(&mut self, message: &UpstreamMessage) {
        let data = match message {
            UpstreamMessage::Text(text) => text.as_bytes(),
            UpstreamMessage::Binary(bytes) => bytes.as_ref(),
            _ => return,
        };
        let Ok(value) = serde_json::from_slice::<Value>(data) else {
            return;
        };
        let response = value.get("response").unwrap_or(&value);
        if let Some(id) = response.get("id").and_then(Value::as_str) {
            self.response_id = Some(id.to_owned());
        }
        self.usage.observe_event(&value);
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
