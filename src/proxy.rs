use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::model::resolve_upstream_model;
use crate::routing::extract_session_keys;
use crate::rules::{FailureFacts, RuleAction, DEFAULT_LONG_FAILURE_SECONDS};
use crate::state::{now_unix, AppState, AttemptRecord, RequestRecord};
use crate::usage::TokenUsage;
use async_compression::tokio::bufread::{BrotliDecoder, GzipDecoder, ZlibDecoder, ZstdDecoder};
use axum::body::Body;
use axum::extract::{OriginalUri, State};
use axum::http::header::{
    ACCEPT_ENCODING, ACCEPT_RANGES, AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, HOST,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::io::{Cursor, Error as IoError, ErrorKind};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::StreamReader;

pub(crate) const MAX_DECODED_ERROR_BYTES: usize = 16 * 1024 * 1024;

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
    let mut debug_capture = config
        .debug
        .capture_messages
        .then(|| DebugCaptureBuilder::new(request_id, "http", config.debug.max_bytes_per_request));
    if let Some(capture) = debug_capture.as_mut() {
        let content_type = header_content_type(&headers);
        capture.push_bytes(
            "client_to_proxy",
            "request",
            None,
            None,
            content_type.as_deref(),
            &body,
        );
    }
    let parsed = match serde_json::from_slice::<Value>(&body) {
        Ok(value) => value,
        Err(_) => {
            let response = gateway_error(StatusCode::BAD_REQUEST, "请求体必须是 JSON", None, 0);
            let record = empty_record(request_id, started_at, "", false, debug_capture);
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
    let record = empty_record(request_id, started_at, &model, stream, debug_capture);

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
                    if let Some(capture) = record.debug_capture.as_mut() {
                        capture.push_bytes(
                            "upstream_to_proxy",
                            "transport_error",
                            Some(provider.display_name()),
                            None,
                            Some("text/plain"),
                            message.as_bytes(),
                        );
                    }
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
                let content_codings = match content_codings(upstream.headers()) {
                    Ok(codings) => codings,
                    Err(message) => {
                        state
                            .runtime
                            .provider_failed(
                                &provider.id,
                                Some(status.as_u16()),
                                message.clone(),
                                latency_ms,
                            )
                            .await;
                        record.attempts.push(attempt_record(
                            &provider.id,
                            provider_attempt,
                            "long_failure",
                            Some(status.as_u16()),
                            Some("content_encoding"),
                            latency_ms,
                        ));
                        state
                            .runtime
                            .mark_long_failure(
                                &provider.id,
                                DEFAULT_LONG_FAILURE_SECONDS,
                                message.clone(),
                            )
                            .await;
                        last_failure = Some(BufferedResponse::gateway(
                            StatusCode::BAD_GATEWAY,
                            format!("无法处理上游响应压缩: {message}"),
                            provider.id.clone(),
                            total_attempts,
                        ));
                        break;
                    }
                };
                let preserve_content_encoding =
                    client_accepts_content_codings(&headers, &content_codings);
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
                    provider.id.clone(),
                    provider.display_name().to_owned(),
                    total_attempts,
                    config.session_affinity.ttl_seconds,
                    config.history_limit,
                    content_codings,
                    preserve_content_encoding,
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
            let content_codings = content_codings(&response_headers);
            let decoded_body = match content_codings.as_ref() {
                Ok(codings) => decode_body(response_body.clone(), codings, MAX_DECODED_ERROR_BYTES)
                    .await
                    .map_err(|message| format!("响应压缩解码失败: {message}")),
                Err(message) => Err(message.clone()),
            };
            let inspected_body = decoded_body.as_ref().unwrap_or(&response_body);
            let error_info = extract_error_info(inspected_body);
            if let Some(capture) = record.debug_capture.as_mut() {
                let content_type = header_content_type(&response_headers);
                capture.push_bytes(
                    "upstream_to_proxy",
                    "response",
                    Some(provider.display_name()),
                    Some(status.as_u16()),
                    content_type.as_deref(),
                    inspected_body,
                );
            }
            let body_text = String::from_utf8_lossy(inspected_body);
            let message =
                error_info
                    .message
                    .clone()
                    .unwrap_or_else(|| match decoded_body.as_ref() {
                        Ok(_) => format!("上游返回 HTTP {}", status.as_u16()),
                        Err(error) => format!("上游返回 HTTP {}，且{error}", status.as_u16()),
                    });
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
            let (client_headers, client_body) = match (&content_codings, &decoded_body) {
                (Ok(codings), Ok(decoded))
                    if !client_accepts_content_codings(&headers, codings) =>
                {
                    let mut headers = response_headers.clone();
                    strip_content_encoding_headers(&mut headers);
                    (headers, decoded.clone())
                }
                _ => (response_headers.clone(), response_body),
            };
            let buffered = BufferedResponse {
                status,
                headers: client_headers,
                body: client_body,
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
    provider_name: String,
    attempts: usize,
    session_ttl_seconds: u64,
    history_limit: usize,
    content_codings: Vec<ContentCoding>,
    preserve_content_encoding: bool,
    mut record: RequestRecord,
) -> Response {
    let status = upstream.status();
    let mut headers = filtered_response_headers(upstream.headers());
    if !preserve_content_encoding {
        strip_content_encoding_headers(&mut headers);
    }
    let is_sse = upstream
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    let response_content_type = header_content_type(upstream.headers());
    let mut stream = upstream.bytes_stream();
    let (sender, receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);

    let task_provider_id = provider_id.clone();
    tokio::spawn(async move {
        let debug_response_index = record.debug_capture.as_mut().and_then(|debug| {
            debug.start_message(
                "upstream_to_proxy",
                "response",
                Some(&provider_name),
                Some(status.as_u16()),
                response_content_type.as_deref(),
            )
        });
        let mut completed = true;
        let captured = if content_codings.is_empty() {
            let mut capture = UsageCapture::new(is_sse);
            while let Some(item) = stream.next().await {
                match item {
                    Ok(chunk) => {
                        capture.push(&chunk);
                        if let (Some(debug), Some(index)) =
                            (record.debug_capture.as_mut(), debug_response_index)
                        {
                            debug.append_bytes(index, &chunk);
                        }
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
            capture.finish()
        } else {
            let (encoded_sender, encoded_receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);
            let decoded_output = (!preserve_content_encoding).then(|| sender.clone());
            let decode_task = tokio::spawn(decode_response_stream(
                encoded_receiver,
                content_codings,
                decoded_output,
                is_sse,
                record.debug_capture.take(),
                debug_response_index,
            ));

            while let Some(item) = stream.next().await {
                match item {
                    Ok(chunk) => {
                        if encoded_sender.send(Ok(chunk.clone())).await.is_err() {
                            completed = false;
                            break;
                        }
                        if preserve_content_encoding && sender.send(Ok(chunk)).await.is_err() {
                            completed = false;
                            break;
                        }
                    }
                    Err(error) => {
                        let message = error.to_string();
                        let _ = encoded_sender
                            .send(Err(IoError::new(ErrorKind::Other, message.clone())))
                            .await;
                        if preserve_content_encoding {
                            let _ = sender
                                .send(Err(IoError::new(ErrorKind::Other, message)))
                                .await;
                        }
                        completed = false;
                        break;
                    }
                }
            }
            drop(encoded_sender);
            let source_completed = completed;

            match decode_task.await {
                Ok(outcome) => {
                    completed &= outcome.completed;
                    record.debug_capture = outcome.debug_capture;
                    if let Some(message) = outcome.error.as_deref() {
                        tracing::warn!(provider = %task_provider_id, %message, "failed to decode upstream response body");
                    }
                    if preserve_content_encoding && source_completed {
                        if let Some(message) = outcome.error {
                            let _ = sender
                                .send(Err(IoError::new(ErrorKind::InvalidData, message)))
                                .await;
                        }
                    }
                    outcome.captured
                }
                Err(error) => {
                    completed = false;
                    tracing::error!(%error, "response decoder task failed");
                    let _ = sender
                        .send(Err(IoError::new(ErrorKind::Other, error.to_string())))
                        .await;
                    CapturedResponse::default()
                }
            }
        };

        if let Some(response_id) = captured.response_id.as_deref() {
            state
                .runtime
                .bind_response(response_id, &task_provider_id, session_ttl_seconds)
                .await;
        }
        record.finished_at = now_unix();
        record.status = status.as_u16();
        record.success = completed && status.is_success();
        record.usage_reported = captured.usage.reported;
        record.input_tokens = captured.usage.input_tokens;
        record.output_tokens = captured.usage.output_tokens;
        record.reasoning_tokens = captured.usage.reasoning_tokens;
        record.cached_tokens = captured.usage.cached_tokens;
        record.cache_read_tokens = captured.usage.cache_read_tokens;
        record.cache_creation_tokens = captured.usage.cache_creation_tokens;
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

struct DecodedStreamOutcome {
    captured: CapturedResponse,
    debug_capture: Option<DebugCaptureBuilder>,
    completed: bool,
    error: Option<String>,
}

async fn decode_response_stream(
    receiver: mpsc::Receiver<Result<Bytes, IoError>>,
    content_codings: Vec<ContentCoding>,
    mut output: Option<mpsc::Sender<Result<Bytes, IoError>>>,
    is_sse: bool,
    mut debug_capture: Option<DebugCaptureBuilder>,
    debug_response_index: Option<usize>,
) -> DecodedStreamOutcome {
    let stream = ReceiverStream::new(receiver);
    let reader = StreamReader::new(stream);
    let mut reader = decoded_reader(reader, &content_codings);
    let mut capture = UsageCapture::new(is_sse);
    let mut buffer = BytesMut::with_capacity(16 * 1024);
    let mut completed = true;
    let mut failure = None;

    loop {
        if buffer.capacity() == 0 {
            buffer.reserve(16 * 1024);
        }
        match reader.read_buf(&mut buffer).await {
            Ok(0) => break,
            Ok(_) => {
                let chunk = buffer.split().freeze();
                capture.push(&chunk);
                if let (Some(debug), Some(index)) = (debug_capture.as_mut(), debug_response_index) {
                    debug.append_bytes(index, &chunk);
                }
                if let Some(sender) = output.as_mut() {
                    if sender.send(Ok(chunk)).await.is_err() {
                        completed = false;
                        break;
                    }
                }
            }
            Err(error) => {
                let message = compact_error(&error.to_string());
                if let Some(sender) = output.as_mut() {
                    let _ = sender
                        .send(Err(IoError::new(ErrorKind::InvalidData, message.clone())))
                        .await;
                }
                completed = false;
                failure = Some(message);
                break;
            }
        }
    }

    DecodedStreamOutcome {
        captured: capture.finish(),
        debug_capture,
        completed,
        error: failure,
    }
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

fn empty_record(
    id: u64,
    started_at: u64,
    model: &str,
    stream: bool,
    debug_capture: Option<DebugCaptureBuilder>,
) -> RequestRecord {
    RequestRecord {
        id,
        started_at,
        finished_at: 0,
        model: model.to_owned(),
        stream,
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

fn header_content_type(headers: &HeaderMap) -> Option<String> {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ContentCoding {
    Gzip,
    Deflate,
    Brotli,
    Zstd,
}

impl ContentCoding {
    fn matches(self, name: &str) -> bool {
        match self {
            Self::Gzip => name.eq_ignore_ascii_case("gzip") || name.eq_ignore_ascii_case("x-gzip"),
            Self::Deflate => name.eq_ignore_ascii_case("deflate"),
            Self::Brotli => name.eq_ignore_ascii_case("br"),
            Self::Zstd => name.eq_ignore_ascii_case("zstd"),
        }
    }
}

pub(crate) fn content_codings(headers: &HeaderMap) -> Result<Vec<ContentCoding>, String> {
    let mut codings = Vec::new();
    for value in headers.get_all(CONTENT_ENCODING).iter() {
        let value = value
            .to_str()
            .map_err(|_| "上游 Content-Encoding 不是有效 ASCII".to_owned())?;
        for name in value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            let coding = if name.eq_ignore_ascii_case("identity") {
                continue;
            } else if name.eq_ignore_ascii_case("gzip") || name.eq_ignore_ascii_case("x-gzip") {
                ContentCoding::Gzip
            } else if name.eq_ignore_ascii_case("deflate") {
                ContentCoding::Deflate
            } else if name.eq_ignore_ascii_case("br") {
                ContentCoding::Brotli
            } else if name.eq_ignore_ascii_case("zstd") {
                ContentCoding::Zstd
            } else {
                return Err(format!("不支持的上游 Content-Encoding: {name}"));
            };
            codings.push(coding);
        }
    }
    Ok(codings)
}

fn client_accepts_content_codings(headers: &HeaderMap, codings: &[ContentCoding]) -> bool {
    if codings.is_empty() || !headers.contains_key(ACCEPT_ENCODING) {
        return true;
    }
    codings
        .iter()
        .all(|coding| accepted_encoding_quality(headers, *coding) > 0.0)
}

fn accepted_encoding_quality(headers: &HeaderMap, coding: ContentCoding) -> f32 {
    let mut exact: Option<f32> = None;
    let mut wildcard: Option<f32> = None;
    for value in headers.get_all(ACCEPT_ENCODING).iter() {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for item in value.split(',') {
            let mut parts = item.trim().split(';');
            let name = parts.next().unwrap_or_default().trim();
            if name.is_empty() {
                continue;
            }
            let mut quality = 1.0_f32;
            for parameter in parts {
                let Some((key, value)) = parameter.trim().split_once('=') else {
                    continue;
                };
                if key.trim().eq_ignore_ascii_case("q") {
                    quality = value.trim().parse::<f32>().unwrap_or(0.0).clamp(0.0, 1.0);
                }
            }
            if coding.matches(name) {
                exact = Some(exact.map_or(quality, |current| current.max(quality)));
            } else if name == "*" {
                wildcard = Some(wildcard.map_or(quality, |current| current.max(quality)));
            }
        }
    }
    exact.or(wildcard).unwrap_or(0.0)
}

fn strip_content_encoding_headers(headers: &mut HeaderMap) {
    headers.remove(CONTENT_ENCODING);
    headers.remove(CONTENT_LENGTH);
    headers.remove(CONTENT_RANGE);
    headers.remove(ACCEPT_RANGES);
    headers.remove(ETAG);
    headers.remove("content-md5");
    headers.remove("digest");
}

pub(crate) type BoxAsyncRead = Box<dyn AsyncRead + Send + Unpin>;

pub(crate) fn decoded_reader<R>(reader: R, codings: &[ContentCoding]) -> BoxAsyncRead
where
    R: AsyncRead + Send + Unpin + 'static,
{
    let mut reader: BoxAsyncRead = Box::new(reader);
    for coding in codings.iter().rev() {
        let buffered = BufReader::with_capacity(32 * 1024, reader);
        reader = match coding {
            ContentCoding::Gzip => Box::new(GzipDecoder::new(buffered)),
            ContentCoding::Deflate => Box::new(ZlibDecoder::new(buffered)),
            ContentCoding::Brotli => Box::new(BrotliDecoder::new(buffered)),
            ContentCoding::Zstd => Box::new(ZstdDecoder::new(buffered)),
        };
    }
    reader
}

pub(crate) async fn decode_body(
    body: Bytes,
    codings: &[ContentCoding],
    max_decoded_bytes: usize,
) -> Result<Bytes, String> {
    if codings.is_empty() {
        return Ok(body);
    }
    let reader = decoded_reader(Cursor::new(body), codings);
    let mut reader = reader.take(max_decoded_bytes.saturating_add(1) as u64);
    let mut decoded = Vec::with_capacity(16 * 1024);
    reader
        .read_to_end(&mut decoded)
        .await
        .map_err(|error| compact_error(&error.to_string()))?;
    if decoded.len() > max_decoded_bytes {
        return Err(format!("解压后正文超过 {} 字节限制", max_decoded_bytes));
    }
    Ok(Bytes::from(decoded))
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

#[derive(Default)]
struct CapturedResponse {
    usage: TokenUsage,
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
            let prefix = self
                .bytes
                .iter()
                .position(|byte| !byte.is_ascii_whitespace())
                .map(|index| &self.bytes[index..])
                .unwrap_or_default();
            if prefix.starts_with(b"data:") || prefix.starts_with(b"event:") {
                self.is_sse = true;
                if self.bytes.len() > SSE_TAIL_LIMIT {
                    let overflow = self.bytes.len() - SSE_TAIL_LIMIT;
                    self.bytes.drain(..overflow);
                }
            }
        }
    }

    fn finish(self) -> CapturedResponse {
        let mut captured = CapturedResponse::default();
        if let Ok(value) = serde_json::from_slice::<Value>(&self.bytes) {
            merge_capture(&mut captured, &value);
        }
        for value in String::from_utf8_lossy(&self.bytes)
            .lines()
            .filter_map(|line| line.trim_start().strip_prefix("data:"))
            .map(str::trim)
            .filter(|data| !data.is_empty() && *data != "[DONE]")
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
        {
            merge_capture(&mut captured, &value);
        }
        captured
    }
}

fn merge_capture(captured: &mut CapturedResponse, value: &Value) {
    let response = value.get("response").unwrap_or(value);
    if let Some(id) = response.get("id").and_then(Value::as_str) {
        captured.response_id = Some(id.to_owned());
    }
    captured.usage.observe_event(value);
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
