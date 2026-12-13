use crate::model::resolve_upstream_model;
use crate::response_event::{ResponseErrorInfo as ErrorInfo, ResponseEventKind};
use crate::routing::{extract_session_keys, ranked_candidates, Candidate};
use crate::rules::{
    failure_disposition, first_action, long_failure_duration, FailureDisposition, FailureFacts,
    RuleAction, DEFAULT_LONG_FAILURE_SECONDS,
};
use crate::state::{AppState, AttemptRecord, ConfigSnapshot, DownstreamDropMarker, TrackedRequest};
use crate::usage::TokenUsage;
use async_compression::tokio::bufread::{BrotliDecoder, GzipDecoder, ZlibDecoder, ZstdDecoder};
use axum::body::{to_bytes, Body};
use axum::extract::{OriginalUri, State};
use axum::http::header::{
    ACCEPT_ENCODING, ACCEPT_RANGES, AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, HOST,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::{Bytes, BytesMut};
use futures_util::future::{AbortHandle, Abortable};
use futures_util::{stream, Stream, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::io::{Cursor, Error as IoError, ErrorKind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tokio_util::io::StreamReader;
use tokio_util::task::AbortOnDropHandle;

pub(crate) const MAX_DECODED_ERROR_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProxyEndpoint {
    Responses,
    AlphaSearch,
}

pub async fn responses(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    proxy_http_endpoint(ProxyEndpoint::Responses, state, uri, headers, body).await
}

pub async fn alpha_search(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    proxy_http_endpoint(ProxyEndpoint::AlphaSearch, state, uri, headers, body).await
}

async fn proxy_http_endpoint(
    endpoint: ProxyEndpoint,
    state: AppState,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    if !authorized(&headers, &config.api_keys) {
        return gateway_error(StatusCode::UNAUTHORIZED, "无效的 API Key", None, 0);
    }

    let transport = match endpoint {
        ProxyEndpoint::Responses => "http",
        ProxyEndpoint::AlphaSearch => "alpha_search",
    };
    let debug_capture_max_bytes = config
        .debug
        .capture_messages
        .then_some(config.debug.max_bytes_per_request);
    let (abort_handle, abort_registration) = AbortHandle::new_pair();
    let record = state
        .runtime
        .begin_request_with_context(
            transport,
            "",
            false,
            debug_capture_max_bytes,
            abort_handle,
        )
        .await;
    match Abortable::new(
        proxy_http_task(endpoint, state, uri, headers, body, snapshot, record),
        abort_registration,
    )
    .await
    {
        Ok(response) => response,
        Err(_) => cancelled_response(),
    }
}

async fn proxy_http_task(
    endpoint: ProxyEndpoint,
    state: AppState,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Body,
    snapshot: Arc<ConfigSnapshot>,
    mut record: TrackedRequest,
) -> Response {
    let config = &snapshot.config;
    let request_id = record.request_id();
    record.set_phase("reading_body");
    let body_started = Instant::now();
    let body = match to_bytes(body, config.server.max_request_body_bytes).await {
        Ok(body) => body,
        Err(error) => {
            let limit_exceeded = StdError::source(&error)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
            let (status, error_kind, message) = if limit_exceeded {
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "body_limit",
                    format!(
                        "请求体超过配置上限（{} 字节）",
                        config.server.max_request_body_bytes
                    ),
                )
            } else {
                (
                    StatusCode::BAD_REQUEST,
                    "body",
                    format!("读取请求体失败: {}", compact_error(&error.to_string())),
                )
            };
            let latency_ms = elapsed_ms(body_started);
            tracing::warn!(
                request_id,
                path = %uri.path(),
                status = status.as_u16(),
                max_request_body_bytes = config.server.max_request_body_bytes,
                %error,
                "client request body rejected"
            );
            if let Some(capture) = record.debug_capture.as_mut() {
                capture.push_bytes(
                    "client_to_proxy",
                    "request_body_error",
                    None,
                    Some(status.as_u16()),
                    Some("text/plain"),
                    message.as_bytes(),
                );
            }
            record.usage_expected = false;
            record.push_attempt(AttemptRecord::new(
                "",
                0,
                "body_rejected",
                Some(status.as_u16()),
                Some(error_kind),
                latency_ms,
            ));
            let response = gateway_error(status, &message, None, 0);
            return finish_buffered(record, response);
        }
    };
    if let Some(capture) = record.debug_capture.as_mut() {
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
            return finish_buffered(record, response);
        }
    };
    let model = parsed
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let stream = endpoint == ProxyEndpoint::Responses
        && parsed
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false);
    let mut session_keys = extract_session_keys(&headers, &parsed);
    if endpoint == ProxyEndpoint::AlphaSearch {
        session_keys.retain(|key| key.starts_with("header:") || key.starts_with("codex:"));
        if let Some(id) = parsed
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            let aliases = [
                format!("request:{id}"),
                format!("codex:{id}"),
                format!("header:{id}"),
            ];
            session_keys.retain(|existing| !aliases.contains(existing));
            for key in aliases.into_iter().rev() {
                session_keys.insert(0, key);
            }
        }
    }
    record.set_metadata(&model, stream);
    record.usage_expected = endpoint == ProxyEndpoint::Responses;
    let (forward_body, forward_json) = match endpoint {
        ProxyEndpoint::Responses => (body, parsed),
        ProxyEndpoint::AlphaSearch => sanitize_alpha_search_body(parsed),
    };

    proxy_inner(
        &state,
        snapshot,
        endpoint,
        (endpoint == ProxyEndpoint::Responses)
            .then(|| uri.query())
            .flatten(),
        headers,
        forward_body,
        forward_json,
        model,
        stream,
        session_keys,
        record,
    )
    .await
}

fn sanitize_alpha_search_body(mut parsed: Value) -> (Bytes, Value) {
    if let Some(object) = parsed.as_object_mut() {
        object.remove("prompt_cache_key");
        object.remove("prompt_cache_retention");
    }
    let body = Bytes::from(serde_json::to_vec(&parsed).expect("search JSON is serializable"));
    (body, parsed)
}

#[allow(clippy::too_many_arguments)]
async fn proxy_inner(
    state: &AppState,
    snapshot: Arc<ConfigSnapshot>,
    endpoint: ProxyEndpoint,
    query: Option<&str>,
    headers: HeaderMap,
    original_body: Bytes,
    request_json: Value,
    model: String,
    stream_requested: bool,
    session_keys: Vec<String>,
    mut record: TrackedRequest,
) -> Response {
    let config = &snapshot.config;
    record.set_phase("routing");
    let sticky = state
        .runtime
        .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
        .await;
    let mut candidates = Vec::new();

    if endpoint == ProxyEndpoint::AlphaSearch {
        let Some(provider_id) = sticky.as_deref() else {
            let response = gateway_error(
                StatusCode::CONFLICT,
                "Alpha Search 必须绑定到已有 Responses 会话，当前请求未找到提供商绑定",
                None,
                0,
            );
            return finish_buffered(record, response);
        };
        let Some((index, provider)) = config
            .providers
            .iter()
            .enumerate()
            .find(|(_, provider)| provider.id == provider_id)
        else {
            record.set_provider(Some(provider_id));
            let response = gateway_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Alpha Search 对应的 Responses 提供商已被删除",
                Some(provider_id),
                0,
            );
            return finish_buffered(record, response);
        };
        if !provider.enabled {
            record.set_provider(Some(&provider.id));
            let response = gateway_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Alpha Search 对应的 Responses 提供商已被禁用",
                Some(&provider.id),
                0,
            );
            return finish_buffered(record, response);
        }
        let upstream_model = if model.trim().is_empty() {
            String::new()
        } else {
            let Some(upstream_model) = resolve_upstream_model(provider, &model) else {
                record.set_provider(Some(&provider.id));
                let response = gateway_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Alpha Search 对应的 Responses 提供商不支持该模型",
                    Some(&provider.id),
                    0,
                );
                return finish_buffered(record, response);
            };
            upstream_model
        };
        candidates.push(Candidate {
            effective_priority: f64::from(provider.priority),
            provider_index: index,
            upstream_model,
        });
    } else {
        candidates = ranked_candidates(state, config, &model, sticky.as_deref(), false).await;
    }

    if candidates.is_empty() {
        let response = gateway_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "无可用提供商：没有已启用、未处于长失败且支持该模型的提供商",
            None,
            0,
        );
        return finish_buffered(record, response);
    }

    let mut total_attempts = 0usize;
    let mut last_failure: Option<BufferedResponse> = None;

    for candidate in candidates {
        let provider = &config.providers[candidate.provider_index];
        let mut provider_attempt = 0u32;

        loop {
            provider_attempt += 1;
            total_attempts += 1;
            record.set_provider(Some(&provider.id));
            record.begin_attempt(&provider.id, provider_attempt, "upstream_request");
            state.runtime.provider_attempt(&provider.id).await;
            if endpoint == ProxyEndpoint::Responses {
                state
                    .runtime
                    .bind_sessions(
                        &session_keys,
                        &provider.id,
                        config.session_affinity.ttl_seconds,
                    )
                    .await;
            }
            let started = Instant::now();

            let target_result = match endpoint {
                ProxyEndpoint::Responses => provider.responses_url(),
                ProxyEndpoint::AlphaSearch => provider.alpha_search_url(),
            };
            let mut target = match target_result {
                Ok(url) => url,
                Err(error) => {
                    let response = gateway_error(
                        StatusCode::BAD_GATEWAY,
                        &format!("提供商地址无效: {error}"),
                        Some(&provider.id),
                        total_attempts,
                    );
                    record.set_provider(Some(&provider.id));
                    return finish_buffered(record, response);
                }
            };
            if let Some(query) = query {
                target.set_query(Some(query));
            }

            let client = match snapshot.clients.get(&provider.id).cloned() {
                Some(client) => client,
                None => {
                    let response = gateway_error(
                        StatusCode::BAD_GATEWAY,
                        "提供商 HTTP Client 不存在",
                        Some(&provider.id),
                        total_attempts,
                    );
                    record.set_provider(Some(&provider.id));
                    return finish_buffered(record, response);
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
                    record.set_provider(Some(&provider.id));
                    return finish_buffered(record, response);
                }
            };
            upstream_headers.insert(AUTHORIZATION, authorization);
            if !upstream_headers.contains_key(CONTENT_TYPE) {
                upstream_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            if endpoint == ProxyEndpoint::AlphaSearch {
                upstream_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                upstream_headers.insert("accept", HeaderValue::from_static("application/json"));
                upstream_headers.insert("originator", HeaderValue::from_static("codex_cli_rs"));
            }

            let upstream_body = if candidate.upstream_model != model {
                let mut rewritten = request_json.clone();
                rewritten["model"] = Value::String(candidate.upstream_model.clone());
                Bytes::from(serde_json::to_vec(&rewritten).expect("request JSON is serializable"))
            } else {
                original_body.clone()
            };
            if let Some(capture) = record.debug_capture.as_mut() {
                capture.push_bytes(
                    "proxy_to_upstream",
                    match endpoint {
                        ProxyEndpoint::Responses => "http_responses_request",
                        ProxyEndpoint::AlphaSearch => "http_alpha_search_request",
                    },
                    Some(provider.display_name()),
                    None,
                    Some("application/json"),
                    &upstream_body,
                );
            }
            let send = client
                .post(target)
                .headers(upstream_headers)
                .body(upstream_body)
                .send();
            let result =
                tokio::time::timeout(Duration::from_secs(provider.timeout_seconds), send).await;

            let mut upstream = match result {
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
                    let buffered = BufferedResponse::gateway(
                        StatusCode::BAD_GATEWAY,
                        format!("上游请求失败: {message}"),
                        provider.id.clone(),
                        total_attempts,
                    );
                    if endpoint == ProxyEndpoint::AlphaSearch {
                        record.push_attempt(AttemptRecord::new(
                            &provider.id,
                            provider_attempt,
                            "pass_through",
                            None,
                            Some(error_kind),
                            latency_ms,
                        ));
                        record.set_provider(Some(&provider.id));
                        return finish_buffered(record, buffered.into_response());
                    }
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_base_url: &provider.base_url,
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
                    let action = first_action(&config.rules, &facts);

                    match failure_disposition(&action, provider_attempt) {
                        FailureDisposition::Retry { interval } => {
                            state.runtime.provider_short_retry(&provider.id).await;
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                provider_attempt,
                                "short_retry",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            record.set_phase("retry_wait");
                            tokio::time::sleep(interval).await;
                            continue;
                        }
                        FailureDisposition::LongFailure { duration_seconds } => {
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                provider_attempt,
                                if duration_seconds > 0 {
                                    "long_failure"
                                } else {
                                    "skip_provider"
                                },
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            if duration_seconds > 0 {
                                state
                                    .runtime
                                    .mark_long_failure(
                                        &provider.id,
                                        duration_seconds,
                                        message.clone(),
                                    )
                                    .await;
                            }
                            last_failure = Some(buffered);
                            break;
                        }
                        FailureDisposition::PassThrough {
                            long_failure_seconds,
                        } => {
                            record.push_attempt(AttemptRecord::new(
                                &provider.id,
                                provider_attempt,
                                "pass_through",
                                None,
                                Some(error_kind),
                                latency_ms,
                            ));
                            if let Some(duration_seconds) = long_failure_seconds {
                                state
                                    .runtime
                                    .mark_long_failure(&provider.id, duration_seconds, message)
                                    .await;
                            }
                            record.set_provider(Some(&provider.id));
                            return finish_buffered(record, buffered.into_response());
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
                        record.push_attempt(AttemptRecord::new(
                            &provider.id,
                            provider_attempt,
                            if endpoint == ProxyEndpoint::AlphaSearch {
                                "pass_through"
                            } else {
                                "long_failure"
                            },
                            Some(status.as_u16()),
                            Some("content_encoding"),
                            latency_ms,
                        ));
                        let buffered = BufferedResponse::gateway(
                            StatusCode::BAD_GATEWAY,
                            format!("无法处理上游响应压缩: {message}"),
                            provider.id.clone(),
                            total_attempts,
                        );
                        if endpoint == ProxyEndpoint::AlphaSearch {
                            record.set_provider(Some(&provider.id));
                            return finish_buffered(record, buffered.into_response());
                        }
                        state
                            .runtime
                            .mark_long_failure(
                                &provider.id,
                                DEFAULT_LONG_FAILURE_SECONDS,
                                message.clone(),
                            )
                            .await;
                        last_failure = Some(buffered);
                        break;
                    }
                };
                let preserve_content_encoding =
                    client_accepts_content_codings(&headers, &content_codings);
                tracing::info!(
                    provider = %provider.id,
                    total_attempts,
                    status = status.as_u16(),
                    latency_ms,
                    "upstream responses stream started"
                );
                let output_timeout =
                    Duration::from_secs(provider.timeout_seconds).saturating_sub(started.elapsed());
                let idle_timeout = Duration::from_secs(provider.timeout_seconds);
                let (initial_chunks, first_output_timeout) = if endpoint == ProxyEndpoint::Responses
                    && stream_requested
                    && config.responses.retry_before_output
                {
                    match preflight_response(&mut upstream, &content_codings, output_timeout).await
                    {
                        StreamPreflight::Ready {
                            chunks,
                            output_started,
                        } => (
                            chunks,
                            (!output_started).then(|| {
                                Duration::from_secs(provider.timeout_seconds)
                                    .saturating_sub(started.elapsed())
                            }),
                        ),
                        StreamPreflight::Failed {
                            chunks,
                            observed,
                            kind,
                            error,
                        } => {
                            let message = error
                                .message
                                .clone()
                                .unwrap_or_else(|| "上游返回 response.failed".to_owned());
                            let latency_ms = elapsed_ms(started);
                            let facts = FailureFacts {
                                provider_id: &provider.id,
                                provider_name: provider.display_name(),
                                provider_base_url: &provider.base_url,
                                provider_priority: provider.priority,
                                model: &model,
                                stream: true,
                                attempt: provider_attempt,
                                status: Some(status.as_u16()),
                                error_kind: kind,
                                error_code: error.code.as_deref(),
                                error_type: error.error_type.as_deref(),
                                error_message: error.message.as_deref(),
                                http_body: None,
                                headers: Some(upstream.headers()),
                            };
                            let action = first_action(&config.rules, &facts);
                            if kind != "response"
                                || !matches!(&action, RuleAction::PassThrough { .. })
                            {
                                if let Some(capture) = record.debug_capture.as_mut() {
                                    capture.push_bytes(
                                        "upstream_to_proxy",
                                        "response",
                                        Some(provider.display_name()),
                                        Some(status.as_u16()),
                                        Some("text/event-stream"),
                                        &observed,
                                    );
                                }
                            }
                            match failure_disposition(&action, provider_attempt) {
                                FailureDisposition::Retry { interval } => {
                                    state
                                        .runtime
                                        .provider_failed(
                                            &provider.id,
                                            Some(status.as_u16()),
                                            message.clone(),
                                            latency_ms,
                                        )
                                        .await;
                                    state.runtime.provider_short_retry(&provider.id).await;
                                    record.push_attempt(AttemptRecord::new(
                                        &provider.id,
                                        provider_attempt,
                                        "short_retry",
                                        Some(status.as_u16()),
                                        Some(kind),
                                        latency_ms,
                                    ));
                                    record.set_phase("retry_wait");
                                    tokio::time::sleep(interval).await;
                                    continue;
                                }
                                FailureDisposition::LongFailure { duration_seconds } => {
                                    state
                                        .runtime
                                        .provider_failed(
                                            &provider.id,
                                            Some(status.as_u16()),
                                            message.clone(),
                                            latency_ms,
                                        )
                                        .await;
                                    record.push_attempt(AttemptRecord::new(
                                        &provider.id,
                                        provider_attempt,
                                        if duration_seconds > 0 {
                                            "long_failure"
                                        } else {
                                            "skip_provider"
                                        },
                                        Some(status.as_u16()),
                                        Some(kind),
                                        latency_ms,
                                    ));
                                    if duration_seconds > 0 {
                                        state
                                            .runtime
                                            .mark_long_failure(
                                                &provider.id,
                                                duration_seconds,
                                                message.clone(),
                                            )
                                            .await;
                                    }
                                    last_failure = Some(BufferedResponse::gateway(
                                        StatusCode::BAD_GATEWAY,
                                        message,
                                        provider.id.clone(),
                                        total_attempts,
                                    ));
                                    break;
                                }
                                FailureDisposition::PassThrough {
                                    long_failure_seconds,
                                } => {
                                    if kind == "response" {
                                        return stream_response(
                                            upstream,
                                            chunks,
                                            state.clone(),
                                            candidate.provider_index,
                                            provider_attempt,
                                            total_attempts,
                                            started,
                                            session_keys,
                                            snapshot.clone(),
                                            content_codings,
                                            preserve_content_encoding,
                                            true,
                                            None,
                                            idle_timeout,
                                            record,
                                        );
                                    }
                                    state
                                        .runtime
                                        .provider_failed(
                                            &provider.id,
                                            Some(status.as_u16()),
                                            message.clone(),
                                            latency_ms,
                                        )
                                        .await;
                                    record.push_attempt(AttemptRecord::new(
                                        &provider.id,
                                        provider_attempt,
                                        "pass_through",
                                        Some(status.as_u16()),
                                        Some(kind),
                                        latency_ms,
                                    ));
                                    if let Some(duration_seconds) = long_failure_seconds {
                                        state
                                            .runtime
                                            .mark_long_failure(
                                                &provider.id,
                                                duration_seconds,
                                                message.clone(),
                                            )
                                            .await;
                                    }
                                    record.set_provider(Some(&provider.id));
                                    let response = BufferedResponse::gateway(
                                        StatusCode::BAD_GATEWAY,
                                        message,
                                        provider.id.clone(),
                                        total_attempts,
                                    );
                                    return finish_failed_buffered(
                                        record,
                                        response.into_response(),
                                    );
                                }
                            }
                        }
                    }
                } else if endpoint == ProxyEndpoint::Responses {
                    (Vec::new(), Some(output_timeout))
                } else {
                    (Vec::new(), None)
                };
                return stream_response(
                    upstream,
                    initial_chunks,
                    state.clone(),
                    candidate.provider_index,
                    provider_attempt,
                    total_attempts,
                    started,
                    session_keys,
                    snapshot.clone(),
                    content_codings,
                    preserve_content_encoding,
                    endpoint == ProxyEndpoint::Responses,
                    first_output_timeout,
                    idle_timeout,
                    record,
                );
            }

            let response_headers = filtered_response_headers(upstream.headers());
            let error_body_timeout = Duration::from_secs(provider.timeout_seconds);
            let response_body = match read_limited_response_body(
                upstream,
                MAX_DECODED_ERROR_BYTES,
                error_body_timeout,
            )
            .await
            {
                Ok(body) => body,
                Err((error_kind, message)) => {
                    let latency_ms = elapsed_ms(started);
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
                    record.push_attempt(AttemptRecord::new(
                        &provider.id,
                        provider_attempt,
                        "pass_through",
                        Some(status.as_u16()),
                        Some(error_kind),
                        latency_ms,
                    ));
                    record.set_provider(Some(&provider.id));
                    return finish_buffered(record, buffered.into_response());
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
            let error_info = ErrorInfo::from_json_bytes(inspected_body);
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
            let body_text = String::from_utf8_lossy(inspected_body).into_owned();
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
            if endpoint == ProxyEndpoint::AlphaSearch {
                record.push_attempt(AttemptRecord::new(
                    &provider.id,
                    provider_attempt,
                    "pass_through",
                    Some(status.as_u16()),
                    Some("http"),
                    latency_ms,
                ));
                record.set_provider(Some(&provider.id));
                return finish_buffered(record, buffered.into_response());
            }
            let facts = FailureFacts {
                provider_id: &provider.id,
                provider_name: provider.display_name(),
                provider_base_url: &provider.base_url,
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
            let action = first_action(&config.rules, &facts);

            match failure_disposition(&action, provider_attempt) {
                FailureDisposition::Retry { interval } => {
                    state.runtime.provider_short_retry(&provider.id).await;
                    record.push_attempt(AttemptRecord::new(
                        &provider.id,
                        provider_attempt,
                        "short_retry",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    record.set_phase("retry_wait");
                    tokio::time::sleep(interval).await;
                }
                FailureDisposition::LongFailure { duration_seconds } => {
                    record.push_attempt(AttemptRecord::new(
                        &provider.id,
                        provider_attempt,
                        if duration_seconds > 0 {
                            "long_failure"
                        } else {
                            "skip_provider"
                        },
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    if duration_seconds > 0 {
                        state
                            .runtime
                            .mark_long_failure(&provider.id, duration_seconds, message)
                            .await;
                    }
                    last_failure = Some(buffered);
                    break;
                }
                FailureDisposition::PassThrough {
                    long_failure_seconds,
                } => {
                    record.push_attempt(AttemptRecord::new(
                        &provider.id,
                        provider_attempt,
                        "pass_through",
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
                    ));
                    if let Some(duration_seconds) = long_failure_seconds {
                        state
                            .runtime
                            .mark_long_failure(&provider.id, duration_seconds, message)
                            .await;
                    }
                    record.set_provider(Some(&provider.id));
                    return finish_buffered(record, buffered.into_response());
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
    finish_buffered(record, response)
}

enum StreamPreflight {
    Ready {
        chunks: Vec<Bytes>,
        output_started: bool,
    },
    Failed {
        chunks: Vec<Bytes>,
        observed: Bytes,
        kind: &'static str,
        error: ErrorInfo,
    },
}

async fn preflight_response(
    upstream: &mut reqwest::Response,
    content_codings: &[ContentCoding],
    timeout: Duration,
) -> StreamPreflight {
    const LIMIT: usize = 1024 * 1024;
    let mut chunks = Vec::new();
    let mut observed = BytesMut::new();
    let mut scanner = BootstrapSseScanner::default();
    let deadline = tokio::time::Instant::now() + timeout;

    if content_codings.is_empty() {
        loop {
            let item = match tokio::time::timeout_at(deadline, upstream.chunk()).await {
                Ok(item) => item,
                Err(_) => {
                    return StreamPreflight::Failed {
                        chunks,
                        observed: observed.freeze(),
                        kind: "timeout",
                        error: ErrorInfo {
                            message: Some("等待上游首次实际输出超时".to_owned()),
                            ..ErrorInfo::default()
                        },
                    }
                }
            };
            match item {
                Ok(Some(chunk)) => {
                    observed.extend_from_slice(&chunk);
                    let decision = scanner.push(&chunk);
                    chunks.push(chunk);
                    match decision {
                        Some(Ok(())) => {
                            return StreamPreflight::Ready {
                                chunks,
                                output_started: true,
                            }
                        }
                        Some(Err(error)) => {
                            return StreamPreflight::Failed {
                                chunks,
                                observed: observed.freeze(),
                                kind: "response",
                                error,
                            }
                        }
                        None if observed.len() < LIMIT => {}
                        None => {
                            return StreamPreflight::Ready {
                                chunks,
                                output_started: false,
                            }
                        }
                    }
                }
                Ok(None) => {
                    match scanner
                        .finish()
                        .or_else(|| inspect_bootstrap_event(&observed))
                    {
                        Some(Ok(())) => {
                            return StreamPreflight::Ready {
                                chunks,
                                output_started: true,
                            }
                        }
                        Some(Err(error)) => {
                            return StreamPreflight::Failed {
                                chunks,
                                observed: observed.freeze(),
                                kind: "response",
                                error,
                            }
                        }
                        None => {}
                    }
                    return StreamPreflight::Failed {
                        chunks,
                        observed: observed.freeze(),
                        kind: "premature_eof",
                        error: ErrorInfo {
                            message: Some("上游 SSE 在首次实际输出前结束".to_owned()),
                            ..ErrorInfo::default()
                        },
                    };
                }
                Err(error) => {
                    return StreamPreflight::Failed {
                        chunks,
                        observed: observed.freeze(),
                        kind: if error.is_timeout() {
                            "timeout"
                        } else {
                            "network"
                        },
                        error: ErrorInfo {
                            message: Some(compact_error(&error.to_string())),
                            ..ErrorInfo::default()
                        },
                    }
                }
            }
        }
    }

    let (encoded_sender, encoded_receiver) = mpsc::unbounded_channel::<Result<Bytes, IoError>>();
    let (decoded_sender, mut decoded_receiver) = mpsc::channel::<Result<Bytes, String>>(8);
    let codings = content_codings.to_vec();
    let decode_task = AbortOnDropHandle::new(tokio::spawn(async move {
        let stream = UnboundedReceiverStream::new(encoded_receiver);
        let reader = StreamReader::new(stream);
        let mut reader = decoded_reader(reader, &codings);
        let mut buffer = BytesMut::with_capacity(16 * 1024);
        loop {
            if buffer.capacity() == 0 {
                buffer.reserve(16 * 1024);
            }
            match reader.read_buf(&mut buffer).await {
                Ok(0) => break,
                Ok(_) => {
                    if decoded_sender
                        .send(Ok(buffer.split().freeze()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(error) => {
                    let _ = decoded_sender
                        .send(Err(compact_error(&error.to_string())))
                        .await;
                    break;
                }
            }
        }
    }));
    let mut encoded_sender = Some(encoded_sender);
    let mut upstream_ended = false;
    let mut encoded_bytes = 0usize;

    loop {
        enum Next {
            Upstream(Result<Option<Bytes>, reqwest::Error>),
            Decoded(Option<Result<Bytes, String>>),
        }
        let next = match tokio::time::timeout_at(deadline, async {
            if upstream_ended {
                Next::Decoded(decoded_receiver.recv().await)
            } else {
                tokio::select! {
                    item = upstream.chunk() => Next::Upstream(item),
                    item = decoded_receiver.recv() => Next::Decoded(item),
                }
            }
        })
        .await
        {
            Ok(next) => next,
            Err(_) => {
                decode_task.abort();
                return StreamPreflight::Failed {
                    chunks,
                    observed: observed.freeze(),
                    kind: "timeout",
                    error: ErrorInfo {
                        message: Some("等待上游首次实际输出超时".to_owned()),
                        ..ErrorInfo::default()
                    },
                };
            }
        };
        match next {
            Next::Upstream(Ok(Some(chunk))) => {
                encoded_bytes = encoded_bytes.saturating_add(chunk.len());
                chunks.push(chunk.clone());
                if encoded_bytes > LIMIT {
                    decode_task.abort();
                    return StreamPreflight::Ready {
                        chunks,
                        output_started: false,
                    };
                }
                if encoded_sender
                    .as_ref()
                    .is_none_or(|sender| sender.send(Ok(chunk)).is_err())
                {
                    decode_task.abort();
                    return StreamPreflight::Failed {
                        chunks,
                        observed: observed.freeze(),
                        kind: "body",
                        error: ErrorInfo {
                            message: Some("上游响应解码任务提前结束".to_owned()),
                            ..ErrorInfo::default()
                        },
                    };
                }
            }
            Next::Upstream(Ok(None)) => {
                upstream_ended = true;
                encoded_sender.take();
            }
            Next::Upstream(Err(error)) => {
                decode_task.abort();
                return StreamPreflight::Failed {
                    chunks,
                    observed: observed.freeze(),
                    kind: if error.is_timeout() {
                        "timeout"
                    } else {
                        "network"
                    },
                    error: ErrorInfo {
                        message: Some(compact_error(&error.to_string())),
                        ..ErrorInfo::default()
                    },
                };
            }
            Next::Decoded(Some(Ok(chunk))) => {
                observed.extend_from_slice(&chunk);
                match scanner.push(&chunk) {
                    Some(Ok(())) => {
                        decode_task.abort();
                        return StreamPreflight::Ready {
                            chunks,
                            output_started: true,
                        };
                    }
                    Some(Err(error)) => {
                        decode_task.abort();
                        return StreamPreflight::Failed {
                            chunks,
                            observed: observed.freeze(),
                            kind: "response",
                            error,
                        };
                    }
                    None if observed.len() < LIMIT => {}
                    None => {
                        decode_task.abort();
                        return StreamPreflight::Ready {
                            chunks,
                            output_started: false,
                        };
                    }
                }
            }
            Next::Decoded(Some(Err(message))) => {
                decode_task.abort();
                return StreamPreflight::Failed {
                    chunks,
                    observed: observed.freeze(),
                    kind: "body",
                    error: ErrorInfo {
                        message: Some(message),
                        ..ErrorInfo::default()
                    },
                };
            }
            Next::Decoded(None) => {
                match scanner
                    .finish()
                    .or_else(|| inspect_bootstrap_event(&observed))
                {
                    Some(Ok(())) => {
                        return StreamPreflight::Ready {
                            chunks,
                            output_started: true,
                        }
                    }
                    Some(Err(error)) => {
                        return StreamPreflight::Failed {
                            chunks,
                            observed: observed.freeze(),
                            kind: "response",
                            error,
                        }
                    }
                    None => {}
                }
                return StreamPreflight::Failed {
                    chunks,
                    observed: observed.freeze(),
                    kind: "premature_eof",
                    error: ErrorInfo {
                        message: Some("上游 SSE 在首次实际输出前结束".to_owned()),
                        ..ErrorInfo::default()
                    },
                };
            }
        }
    }
}

#[derive(Default)]
struct BootstrapSseScanner {
    line: Vec<u8>,
    data: Vec<u8>,
    previous_was_cr: bool,
}

impl BootstrapSseScanner {
    fn push(&mut self, bytes: &[u8]) -> Option<Result<(), ErrorInfo>> {
        for &byte in bytes {
            if byte == b'\r' {
                if let Some(result) = self.finish_line() {
                    return Some(result);
                }
                self.previous_was_cr = true;
                continue;
            }
            if byte == b'\n' {
                if self.previous_was_cr {
                    self.previous_was_cr = false;
                } else if let Some(result) = self.finish_line() {
                    return Some(result);
                }
                continue;
            }
            self.previous_was_cr = false;
            self.line.push(byte);
        }
        None
    }

    fn finish(&mut self) -> Option<Result<(), ErrorInfo>> {
        if !self.line.is_empty() {
            if let Some(result) = self.finish_line() {
                return Some(result);
            }
        }
        self.finish_event()
    }

    fn finish_line(&mut self) -> Option<Result<(), ErrorInfo>> {
        if self.line.is_empty() {
            return self.finish_event();
        }
        let line = self
            .line
            .iter()
            .position(|byte| !matches!(byte, b' ' | b'\t'))
            .map(|index| &self.line[index..])
            .unwrap_or_default();
        if let Some(payload) = line.strip_prefix(b"data:") {
            if !self.data.is_empty() {
                self.data.push(b'\n');
            }
            self.data
                .extend_from_slice(payload.strip_prefix(b" ").unwrap_or(payload));
        }
        self.line.clear();
        None
    }

    fn finish_event(&mut self) -> Option<Result<(), ErrorInfo>> {
        if self.data.is_empty() {
            return None;
        }
        let result = inspect_bootstrap_event(&self.data);
        self.data.clear();
        result
    }
}

#[derive(Default)]
struct ResponseSseScanner {
    data: Vec<u8>,
    json: JsonTypeScanner,
    event_type: Option<&'static str>,
    event_overflow: bool,
    line_state: SseLineState,
    line_prefix_index: usize,
    line_has_content: bool,
    skip_payload_space: bool,
    event_has_data: bool,
    previous_was_cr: bool,
    completed: bool,
    completed_at_ms: Option<u64>,
    output_started: bool,
    failure: Option<ErrorInfo>,
    usage: TokenUsage,
    response_id: Option<String>,
}

impl ResponseSseScanner {
    fn push(&mut self, bytes: &[u8], at_ms: u64) {
        const DATA_PREFIX: &[u8] = b"data:";
        for &byte in bytes {
            if byte == b'\r' {
                self.finish_line(at_ms);
                self.previous_was_cr = true;
                continue;
            }
            if byte == b'\n' {
                if self.previous_was_cr {
                    self.previous_was_cr = false;
                } else {
                    self.finish_line(at_ms);
                }
                continue;
            }
            self.previous_was_cr = false;
            self.line_has_content = true;
            match self.line_state {
                SseLineState::Prefix => {
                    if self.line_prefix_index == 0 && matches!(byte, b' ' | b'\t') {
                        continue;
                    }
                    if DATA_PREFIX.get(self.line_prefix_index) == Some(&byte) {
                        self.line_prefix_index += 1;
                        if self.line_prefix_index == DATA_PREFIX.len() {
                            self.line_state = SseLineState::Payload;
                            self.skip_payload_space = true;
                            if self.event_has_data {
                                self.push_data_byte(b'\n');
                            }
                            self.event_has_data = true;
                        }
                    } else {
                        self.line_state = SseLineState::Ignore;
                    }
                }
                SseLineState::Payload => {
                    if self.skip_payload_space {
                        self.skip_payload_space = false;
                        if byte == b' ' {
                            continue;
                        }
                    }
                    self.push_data_byte(byte);
                }
                SseLineState::Ignore => {}
            }
        }
    }

    fn finish(&mut self, at_ms: u64) {
        if self.line_has_content {
            self.finish_line(at_ms);
        }
        self.finish_event(at_ms);
    }

    fn finish_line(&mut self, at_ms: u64) {
        if !self.line_has_content {
            self.finish_event(at_ms);
        }
        self.line_state = SseLineState::Prefix;
        self.line_prefix_index = 0;
        self.line_has_content = false;
        self.skip_payload_space = false;
    }

    fn push_data_byte(&mut self, byte: u8) {
        if self.event_type.is_none() {
            self.event_type = self.json.push(byte);
        } else {
            let _ = self.json.push(byte);
        }
        if self.data.len() < MAX_DECODED_ERROR_BYTES {
            self.data.push(byte);
        } else {
            self.event_overflow = true;
        }
    }

    fn finish_event(&mut self, at_ms: u64) {
        if !self.event_has_data {
            return;
        }
        if !self.event_overflow && self.data == b"[DONE]" {
            self.output_started = true;
            self.reset_event();
            return;
        }
        let value = (!self.event_overflow)
            .then(|| serde_json::from_slice::<Value>(&self.data).ok())
            .flatten();
        if let Some(value) = value.as_ref() {
            self.usage.observe_event(value);
            let response = value.get("response").unwrap_or(value);
            if let Some(id) = response.get("id").and_then(Value::as_str) {
                self.response_id = Some(id.to_owned());
            }
        }
        let event_kind = value
            .as_ref()
            .map(ResponseEventKind::from_value)
            .filter(|kind| *kind != ResponseEventKind::Unknown)
            .unwrap_or_else(|| ResponseEventKind::from_type(self.event_type));
        match event_kind {
            ResponseEventKind::Lifecycle => {}
            ResponseEventKind::Completed | ResponseEventKind::Incomplete => {
                self.output_started = true;
                if !self.completed {
                    self.completed = true;
                    self.completed_at_ms = Some(at_ms);
                    self.failure = None;
                }
            }
            ResponseEventKind::Failed if !self.completed => {
                self.failure = Some(
                    value
                        .as_ref()
                        .map(|value| {
                            value
                                .get("error")
                                .filter(|error| !error.is_null())
                                .or_else(|| {
                                    value
                                        .get("response")
                                        .and_then(|response| response.get("error"))
                                        .filter(|error| !error.is_null())
                                })
                                .map(ErrorInfo::from_error_value)
                                .unwrap_or_default()
                        })
                        .unwrap_or_default(),
                );
            }
            ResponseEventKind::Failed => {}
            ResponseEventKind::Output | ResponseEventKind::Unknown => self.output_started = true,
        }
        self.reset_event();
    }

    fn reset_event(&mut self) {
        self.data.clear();
        self.json.reset();
        self.event_type = None;
        self.event_overflow = false;
        self.event_has_data = false;
    }
}

fn inspect_bootstrap_event(data: &[u8]) -> Option<Result<(), ErrorInfo>> {
    if data == b"[DONE]" {
        return Some(Ok(()));
    }
    let Ok(value) = serde_json::from_slice::<Value>(data) else {
        return None;
    };
    if value.get("type").is_none() {
        return Some(Ok(()));
    }
    match ResponseEventKind::from_value(&value) {
        ResponseEventKind::Lifecycle => None,
        ResponseEventKind::Failed => {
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
            Some(Err(ErrorInfo::from_error_value(error)))
        }
        // TODO: 评估是否需要只将文本、reasoning、output item 和 tool call 等
        // 语义输出视为关闭重试窗口；目前任何其他有 type 的事件都会开始透传。
        ResponseEventKind::Completed
        | ResponseEventKind::Incomplete
        | ResponseEventKind::Output => Some(Ok(())),
        ResponseEventKind::Unknown => None,
    }
}

async fn send_body_with_timeout(
    sender: &mpsc::Sender<Result<Bytes, IoError>>,
    item: Result<Bytes, IoError>,
    timeout: Duration,
) -> bool {
    matches!(
        tokio::time::timeout(timeout, sender.send(item)).await,
        Ok(Ok(()))
    )
}

#[allow(clippy::too_many_arguments)]
fn stream_response(
    upstream: reqwest::Response,
    initial_chunks: Vec<Bytes>,
    state: AppState,
    provider_index: usize,
    provider_attempt: u32,
    attempts: usize,
    started: Instant,
    session_keys: Vec<String>,
    snapshot: Arc<ConfigSnapshot>,
    content_codings: Vec<ContentCoding>,
    preserve_content_encoding: bool,
    manage_response_routing: bool,
    first_output_timeout: Option<Duration>,
    idle_timeout: Duration,
    mut record: TrackedRequest,
) -> Response {
    let status = upstream.status();
    let rule_headers = upstream.headers().clone();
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
    let mut stream = stream::iter(initial_chunks.into_iter().map(Ok::<Bytes, reqwest::Error>))
        .chain(upstream.bytes_stream());
    let (sender, receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);
    let response_provider_id = snapshot.config.providers[provider_index].id.clone();
    let first_output_deadline =
        first_output_timeout.map(|timeout| tokio::time::Instant::now() + timeout);

    record.set_phase("streaming");
    let (stream_abort, stream_registration) = AbortHandle::new_pair();
    record.replace_abort_handle(stream_abort);
    let downstream_drop_marker = record.downstream_drop_marker();
    let stream_task = AbortOnDropHandle::new(tokio::spawn(async move {
        let _ = Abortable::new(
            async move {
            let config = &snapshot.config;
            let provider = &config.providers[provider_index];
            let provider_id = provider.id.clone();
            let provider_name = provider.display_name().to_owned();
            let debug_response_index = record.debug_capture.as_mut().and_then(|debug| {
                debug.start_message(
                    "upstream_to_proxy",
                    "response",
                    Some(&provider_name),
                    Some(status.as_u16()),
                    response_content_type.as_deref(),
                )
            });
            let mut stream_trace = record.debug_capture.as_ref().map(|_| {
                StreamTraceBuilder::new(
                    status,
                    &rule_headers,
                    &content_codings,
                    preserve_content_encoding,
                    is_sse,
                )
            });
            let mut failure: Option<(&'static str, String)> = None;
            let mut client_closed = false;
            // Separate semantic model output from bytes already accepted by the downstream
            // body channel. Lifecycle events may be visible before model output exists.
            let mut downstream_output_started = false;
            let mut success_committer = StreamSuccessCommitter {
                state: &state,
                provider_id: &provider_id,
                provider_attempt,
                status: status.as_u16(),
                manage_response_routing,
                session_keys: &session_keys,
                session_ttl_seconds: config.session_affinity.ttl_seconds,
                committed: false,
            };
            let captured = if content_codings.is_empty() {
                let mut capture = UsageCapture::new(is_sse);
                loop {
                    let item = if !capture.output_started {
                        if let Some(deadline) = first_output_deadline {
                            match tokio::time::timeout_at(deadline, stream.next()).await {
                                Ok(item) => item,
                                Err(_) => {
                                    let message = "等待上游首次实际输出超时".to_owned();
                                    failure = Some(("timeout", message.clone()));
                                    let _ = send_body_with_timeout(
                                        &sender,
                                        Err(IoError::other(message)),
                                        idle_timeout,
                                    )
                                    .await;
                                    break;
                                }
                            }
                        } else {
                            match tokio::time::timeout(idle_timeout, stream.next()).await {
                                Ok(item) => item,
                                Err(_) => {
                                    let message = "上游响应流静默超时".to_owned();
                                    failure = Some(("timeout", message.clone()));
                                    if !capture.completed() {
                                        let _ = send_body_with_timeout(
                                            &sender,
                                            Err(IoError::other(message)),
                                            idle_timeout,
                                        )
                                        .await;
                                    }
                                    break;
                                }
                            }
                        }
                    } else {
                        match tokio::time::timeout(idle_timeout, stream.next()).await {
                            Ok(item) => item,
                            Err(_) => {
                                let message = "上游响应流静默超时".to_owned();
                                failure = Some(("timeout", message.clone()));
                                if !capture.completed() {
                                    let _ = send_body_with_timeout(
                                        &sender,
                                        Err(IoError::other(message)),
                                        idle_timeout,
                                    )
                                    .await;
                                }
                                break;
                            }
                        }
                    };
                    let Some(item) = item else { break };
                    match item {
                        Ok(chunk) => {
                            let chunk_at_ms = elapsed_ms(started);
                            if chunk.is_empty() {
                                if let Some(trace) = stream_trace.as_mut() {
                                    trace.chunks.record(
                                        "upstream_to_downstream",
                                        chunk_at_ms,
                                        0,
                                        &[],
                                        "ignored_empty",
                                    );
                                }
                                continue;
                            }
                            capture.push(&chunk, chunk_at_ms);
                            if let Some(terminal) = capture.terminal_snapshot() {
                                success_committer
                                    .commit_if_needed(&mut record, &terminal, started)
                                    .await;
                            }
                            if let (Some(debug), Some(index)) =
                                (record.debug_capture.as_mut(), debug_response_index)
                            {
                                debug.append_bytes(index, &chunk);
                            }
                            let chunk_bytes = chunk.len();
                            if let Some(trace) = stream_trace.as_mut() {
                                let closed = !send_body_with_timeout(
                                    &sender,
                                    Ok(chunk.clone()),
                                    idle_timeout,
                                )
                                .await;
                                if !closed {
                                    downstream_output_started = true;
                                }
                                trace.chunks.record(
                                    "upstream_to_downstream",
                                    chunk_at_ms,
                                    chunk_bytes,
                                    &chunk,
                                    if closed { "closed" } else { "sent" },
                                );
                                if closed {
                                    client_closed = true;
                                    break;
                                }
                            } else {
                                let sent =
                                    send_body_with_timeout(&sender, Ok(chunk), idle_timeout).await;
                                if sent {
                                    downstream_output_started = true;
                                } else {
                                    client_closed = true;
                                    break;
                                }
                            }
                        }
                        Err(error) => {
                            let kind = if error.is_timeout() {
                                "timeout"
                            } else {
                                "network"
                            };
                            let message = compact_error(&error.to_string());
                            failure = Some((kind, message.clone()));
                            if !capture.completed() {
                                let _ = send_body_with_timeout(
                                    &sender,
                                    Err(IoError::other(message)),
                                    idle_timeout,
                                )
                                .await;
                            }
                            break;
                        }
                    }
                }
                capture.finish(elapsed_ms(started))
            } else {
                let (encoded_sender, encoded_receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);
                let decoded_output = (!preserve_content_encoding).then(|| sender.clone());
                let decoded_trace = stream_trace
                    .as_ref()
                    .map(|_| StreamChunkCollector::new(is_sse));
                let mut decode_future = Box::pin(decode_response_stream(
                    encoded_receiver,
                    content_codings,
                    decoded_output,
                    is_sse,
                    &mut record,
                    &mut success_committer,
                    debug_response_index,
                    started,
                    decoded_trace,
                    first_output_deadline,
                    idle_timeout,
                ));
                let mut decoder_stopped = false;
                let mut early_decode_outcome = None;

                loop {
                    let item = match tokio::time::timeout(idle_timeout, async {
                        tokio::select! {
                            outcome = &mut decode_future => {
                                early_decode_outcome = Some(outcome);
                                None
                            }
                            item = stream.next() => item,
                        }
                    })
                    .await
                    {
                        Ok(item) => item,
                        Err(_) => {
                            let message = "上游响应流静默超时".to_owned();
                            failure = Some(("timeout", message.clone()));
                            let _ = encoded_sender.try_send(Err(IoError::other(message)));
                            break;
                        }
                    };
                    if early_decode_outcome.is_some() {
                        break;
                    }
                    let Some(item) = item else { break };
                    match item {
                        Ok(chunk) => {
                            let chunk_at_ms = elapsed_ms(started);
                            let chunk_bytes = chunk.len();
                            if chunk.is_empty() {
                                if let Some(trace) = stream_trace.as_mut() {
                                    trace.chunks.record(
                                        "upstream_encoded",
                                        chunk_at_ms,
                                        0,
                                        &[],
                                        "ignored_empty",
                                    );
                                }
                                continue;
                            }
                            let send = encoded_sender.send(Ok(chunk.clone()));
                            tokio::pin!(send);
                            let sent = tokio::time::timeout(idle_timeout, async {
                                tokio::select! {
                                    outcome = &mut decode_future => {
                                        early_decode_outcome = Some(outcome);
                                        None
                                    }
                                    result = &mut send => Some(result),
                                }
                            })
                            .await;
                            match sent {
                                Ok(Some(Ok(()))) => {}
                                Ok(Some(Err(_))) => {
                                    if let Some(trace) = stream_trace.as_mut() {
                                        trace.chunks.record(
                                            "upstream_encoded",
                                            chunk_at_ms,
                                            chunk_bytes,
                                            &[],
                                            "decoder_closed",
                                        );
                                    }
                                    decoder_stopped = true;
                                    break;
                                }
                                Ok(None) => break,
                                Err(_) => {
                                    if let Some(trace) = stream_trace.as_mut() {
                                        trace.chunks.record(
                                            "upstream_encoded",
                                            chunk_at_ms,
                                            chunk_bytes,
                                            &[],
                                            "downstream_timeout",
                                        );
                                    }
                                    client_closed = true;
                                    break;
                                }
                            }
                            if preserve_content_encoding {
                                let sent =
                                    send_body_with_timeout(&sender, Ok(chunk), idle_timeout).await;
                                if sent {
                                    downstream_output_started = true;
                                } else {
                                    if let Some(trace) = stream_trace.as_mut() {
                                        trace.chunks.record(
                                            "upstream_encoded",
                                            chunk_at_ms,
                                            chunk_bytes,
                                            &[],
                                            "closed",
                                        );
                                    }
                                    client_closed = true;
                                    break;
                                }
                            }
                            if let Some(trace) = stream_trace.as_mut() {
                                trace.chunks.record(
                                    "upstream_encoded",
                                    chunk_at_ms,
                                    chunk_bytes,
                                    &[],
                                    if preserve_content_encoding {
                                        "sent"
                                    } else {
                                        "decoder"
                                    },
                                );
                            }
                        }
                        Err(error) => {
                            let kind = if error.is_timeout() {
                                "timeout"
                            } else {
                                "network"
                            };
                            let message = compact_error(&error.to_string());
                            failure = Some((kind, message.clone()));
                            let _ = encoded_sender
                                .try_send(Err(IoError::other(message.clone())));
                            break;
                        }
                    }
                }
                drop(encoded_sender);

                let decode_outcome = match early_decode_outcome {
                    Some(outcome) => outcome,
                    None => (&mut decode_future).await,
                };
                drop(decode_future);
                let DecodedStreamOutcome {
                    captured,
                    client_closed: decoder_client_closed,
                    downstream_output_started: decoder_output_started,
                    error,
                    stream_trace: decoded_trace,
                } = decode_outcome;
                downstream_output_started |= decoder_output_started;
                if let (Some(trace), Some(decoded_trace)) =
                    (stream_trace.as_mut(), decoded_trace)
                {
                    trace.merge(decoded_trace);
                }
                if let Some((kind, message)) = error {
                    tracing::warn!(provider = %provider_id, %message, "failed to decode upstream response body");
                    if failure.is_none() {
                        failure = Some((kind, message.clone()));
                    }
                    if preserve_content_encoding && !client_closed && !captured.completed {
                        let _ = send_body_with_timeout(
                            &sender,
                            Err(IoError::new(ErrorKind::InvalidData, message)),
                            idle_timeout,
                        )
                        .await;
                    }
                } else if decoder_client_closed && failure.is_none() {
                    client_closed = true;
                } else if decoder_stopped && failure.is_none() && !client_closed {
                    let message = "上游响应解码任务提前结束".to_owned();
                    failure = Some(("body", message.clone()));
                    let _ = send_body_with_timeout(
                        &sender,
                        Err(IoError::new(ErrorKind::InvalidData, message)),
                        idle_timeout,
                    )
                    .await;
                }
                captured
            };

            if record.usage_expected {
                record.apply_usage(&captured.usage);
            }
            record.set_provider(Some(&provider_id));

            if failure.is_none() && !captured.completed {
                if let Some(error) = captured.failure.as_ref() {
                    failure = Some((
                        "response",
                        error
                            .message
                            .clone()
                            .unwrap_or_else(|| "上游返回 response.failed".to_owned()),
                    ));
                } else if is_sse {
                    failure = Some((
                        "premature_eof",
                        if captured.output_started {
                            "上游 SSE 在 response.completed 前结束".to_owned()
                        } else {
                            "上游 SSE 在首次实际输出前结束".to_owned()
                        },
                    ));
                }
            }

            if let (Some(debug), Some(trace)) = (record.debug_capture.as_mut(), stream_trace) {
                let failure = failure
                    .as_ref()
                    .map(|(kind, message)| (*kind, message.as_str()));
                let body = serde_json::to_vec_pretty(&trace.finish(client_closed, failure))
                    .unwrap_or_default();
                debug.push_bytes(
                    "proxy_internal",
                    "stream_trace",
                    Some(&provider_name),
                    Some(status.as_u16()),
                    Some("application/json"),
                    &body,
                );
            }

            if captured.completed {
                if let Some((kind, message)) = failure.as_ref() {
                    tracing::warn!(provider = %provider_id, %kind, %message, "stream issue after terminal response event; keeping successful result");
                } else if client_closed {
                    tracing::info!(provider = %provider_id, "downstream closed after terminal response event; keeping successful result");
                }
                failure = None;
                client_closed = false;
            }

            if let Some((kind, message)) = failure {
                let latency_ms = elapsed_ms(started);
                record.mark_failure(status.as_u16());
                state
                    .runtime
                    .provider_failed(
                        &provider_id,
                        Some(status.as_u16()),
                        message.clone(),
                        latency_ms,
                    )
                    .await;
                if manage_response_routing {
                    let facts = FailureFacts {
                        provider_id: &provider_id,
                        provider_name: &provider_name,
                        provider_base_url: &provider.base_url,
                        provider_priority: provider.priority,
                        model: &record.model,
                        stream: record.stream,
                        attempt: provider_attempt,
                        status: Some(status.as_u16()),
                        error_kind: kind,
                        error_code: captured
                            .failure
                            .as_ref()
                            .and_then(|error| error.code.as_deref()),
                        error_type: captured
                            .failure
                            .as_ref()
                            .and_then(|error| error.error_type.as_deref()),
                        error_message: captured
                            .failure
                            .as_ref()
                            .and_then(|error| error.message.as_deref())
                            .or(Some(&message)),
                        http_body: None,
                        headers: Some(&rule_headers),
                    };
                    let action = first_action(&config.rules, &facts);
                    if !is_sse
                        || !downstream_output_started
                        || config.responses.stream_error_marks_long_failure
                    {
                        if let Some(duration_seconds) = long_failure_duration(&action) {
                            state
                                .runtime
                                .mark_long_failure(
                                    &provider_id,
                                    duration_seconds,
                                    message.clone(),
                                )
                                .await;
                        }
                    }
                }
                record.push_attempt(AttemptRecord::new(
                    &provider_id,
                    provider_attempt,
                    "pass_through",
                    Some(status.as_u16()),
                    Some(kind),
                    latency_ms,
                ));
                tracing::warn!(provider = %provider_id, %message, "upstream responses stream failed");
            } else if client_closed {
                record.mark_aborted(499);
                record.push_attempt(AttemptRecord::new(
                    &provider_id,
                    provider_attempt,
                    "client_closed",
                    None,
                    Some("downstream"),
                    elapsed_ms(started),
                ));
            } else {
                let latency_ms = captured
                    .completed_at_ms
                    .unwrap_or_else(|| elapsed_ms(started));
                success_committer
                    .commit_if_needed(&mut record, &captured, started)
                    .await;
                tracing::info!(provider = %provider_id, status = status.as_u16(), latency_ms, "proxied responses stream completed");
            }
            },
            stream_registration,
        )
        .await;
    }));

    let mut response = Response::builder().status(status);
    copy_headers(response.headers_mut().expect("response headers"), &headers);
    add_proxy_headers(
        response.headers_mut().expect("response headers"),
        &response_provider_id,
        attempts,
    );
    response
        .body(Body::from_stream(ResponseBodyStream {
            receiver: ReceiverStream::new(receiver),
            _task: stream_task,
            downstream_drop_marker,
        }))
        .expect("valid upstream response")
}

struct ResponseBodyStream {
    receiver: ReceiverStream<Result<Bytes, IoError>>,
    _task: AbortOnDropHandle<()>,
    downstream_drop_marker: DownstreamDropMarker,
}

impl Drop for ResponseBodyStream {
    fn drop(&mut self) {
        self.downstream_drop_marker.mark_dropped();
    }
}

impl Stream for ResponseBodyStream {
    type Item = Result<Bytes, IoError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.receiver).poll_next(context)
    }
}

struct DecodedStreamOutcome {
    captured: CapturedResponse,
    client_closed: bool,
    downstream_output_started: bool,
    error: Option<(&'static str, String)>,
    stream_trace: Option<StreamChunkCollector>,
}

struct StreamSuccessCommitter<'a> {
    state: &'a AppState,
    provider_id: &'a str,
    provider_attempt: u32,
    status: u16,
    manage_response_routing: bool,
    session_keys: &'a [String],
    session_ttl_seconds: u64,
    committed: bool,
}

impl StreamSuccessCommitter<'_> {
    async fn commit_if_needed(
        &mut self,
        record: &mut TrackedRequest,
        captured: &CapturedResponse,
        started: Instant,
    ) {
        if record.usage_expected {
            record.apply_usage(&captured.usage);
        }
        record.set_provider(Some(self.provider_id));
        if self.manage_response_routing {
            if let Some(response_id) = captured.response_id.as_deref() {
                self.state
                    .runtime
                    .bind_response(response_id, self.provider_id, self.session_ttl_seconds)
                    .await;
            }
        }
        if self.committed {
            return;
        }
        self.committed = true;
        let latency_ms = captured
            .completed_at_ms
            .unwrap_or_else(|| elapsed_ms(started));
        record.mark_success(self.status);
        if self.manage_response_routing {
            self.state
                .runtime
                .provider_succeeded(self.provider_id, self.status, latency_ms)
                .await;
            self.state
                .runtime
                .bind_sessions(
                    self.session_keys,
                    self.provider_id,
                    self.session_ttl_seconds,
                )
                .await;
        } else {
            self.state
                .runtime
                .provider_succeeded_without_recovery(self.provider_id, self.status, latency_ms)
                .await;
        }
        record.push_attempt(AttemptRecord::new(
            self.provider_id,
            self.provider_attempt,
            "success",
            Some(self.status),
            None,
            latency_ms,
        ));
    }
}

#[allow(clippy::too_many_arguments)]
async fn decode_response_stream(
    receiver: mpsc::Receiver<Result<Bytes, IoError>>,
    content_codings: Vec<ContentCoding>,
    mut output: Option<mpsc::Sender<Result<Bytes, IoError>>>,
    is_sse: bool,
    record: &mut TrackedRequest,
    success_committer: &mut StreamSuccessCommitter<'_>,
    debug_response_index: Option<usize>,
    started: Instant,
    mut stream_trace: Option<StreamChunkCollector>,
    first_output_deadline: Option<tokio::time::Instant>,
    downstream_timeout: Duration,
) -> DecodedStreamOutcome {
    let stream = ReceiverStream::new(receiver);
    let reader = StreamReader::new(stream);
    let mut reader = decoded_reader(reader, &content_codings);
    let mut capture = UsageCapture::new(is_sse);
    let mut buffer = BytesMut::with_capacity(16 * 1024);
    let mut client_closed = false;
    let mut downstream_output_started = false;
    let mut failure = None;

    loop {
        if buffer.capacity() == 0 {
            buffer.reserve(16 * 1024);
        }
        let read = if !capture.output_started {
            if let Some(deadline) = first_output_deadline {
                match tokio::time::timeout_at(deadline, reader.read_buf(&mut buffer)).await {
                    Ok(read) => read,
                    Err(_) => {
                        let message = "等待上游首次实际输出超时".to_owned();
                        if let Some(sender) = output.as_mut() {
                            let _ = send_body_with_timeout(
                                sender,
                                Err(IoError::other(message.clone())),
                                downstream_timeout,
                            )
                            .await;
                        }
                        failure = Some(("timeout", message));
                        break;
                    }
                }
            } else {
                reader.read_buf(&mut buffer).await
            }
        } else {
            reader.read_buf(&mut buffer).await
        };
        match read {
            Ok(0) => break,
            Ok(_) => {
                let chunk_at_ms = elapsed_ms(started);
                let chunk = buffer.split().freeze();
                capture.push(&chunk, chunk_at_ms);
                if let Some(terminal) = capture.terminal_snapshot() {
                    success_committer
                        .commit_if_needed(record, &terminal, started)
                        .await;
                }
                if let (Some(debug), Some(index)) =
                    (record.debug_capture.as_mut(), debug_response_index)
                {
                    debug.append_bytes(index, &chunk);
                }
                if let Some(sender) = output.as_mut() {
                    let chunk_bytes = chunk.len();
                    if let Some(trace) = stream_trace.as_mut() {
                        let closed =
                            !send_body_with_timeout(sender, Ok(chunk.clone()), downstream_timeout)
                                .await;
                        if !closed {
                            downstream_output_started = true;
                        }
                        trace.record(
                            "decoded_to_downstream",
                            chunk_at_ms,
                            chunk_bytes,
                            &chunk,
                            if closed { "closed" } else { "sent" },
                        );
                        if closed {
                            client_closed = true;
                            break;
                        }
                    } else {
                        let sent =
                            send_body_with_timeout(sender, Ok(chunk), downstream_timeout).await;
                        if sent {
                            downstream_output_started = true;
                        } else {
                            client_closed = true;
                            break;
                        }
                    }
                } else if let Some(trace) = stream_trace.as_mut() {
                    trace.record(
                        "decoded_observation",
                        chunk_at_ms,
                        chunk.len(),
                        &chunk,
                        "encoded_passthrough",
                    );
                }
            }
            Err(error) => {
                let message = compact_error(&error.to_string());
                if !capture.completed() {
                    if let Some(sender) = output.as_mut() {
                        let _ = send_body_with_timeout(
                            sender,
                            Err(IoError::new(ErrorKind::InvalidData, message.clone())),
                            downstream_timeout,
                        )
                        .await;
                    }
                }
                failure = Some(("body", message));
                break;
            }
        }
    }

    DecodedStreamOutcome {
        captured: capture.finish(elapsed_ms(started)),
        client_closed,
        downstream_output_started,
        error: failure,
        stream_trace,
    }
}

fn finish_buffered(mut record: TrackedRequest, response: Response) -> Response {
    if response.status().is_success() {
        record.mark_success(response.status().as_u16());
    } else {
        record.mark_failure(response.status().as_u16());
    }
    response
}

fn finish_failed_buffered(mut record: TrackedRequest, response: Response) -> Response {
    record.mark_failure(response.status().as_u16());
    response
}

pub(crate) async fn read_limited_response_body(
    response: reqwest::Response,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, (&'static str, String)> {
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes as u64)
    {
        return Err(("body", format!("上游响应体超过 {} 字节限制", max_bytes)));
    }
    tokio::time::timeout(timeout, async {
        let mut body = BytesMut::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                let kind = if error.is_timeout() {
                    "timeout"
                } else {
                    "body"
                };
                (kind, compact_error(&error.to_string()))
            })?;
            if body.len().saturating_add(chunk.len()) > max_bytes {
                return Err(("body", format!("上游响应体超过 {} 字节限制", max_bytes)));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body.freeze())
    })
    .await
    .map_err(|_| ("timeout", "读取上游响应体超时".to_owned()))?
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

fn cancelled_response() -> Response {
    gateway_error(
        StatusCode::from_u16(499).expect("499 is a valid HTTP status code"),
        "请求已被管理员中断",
        None,
        0,
    )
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
    fn name(self) -> &'static str {
        match self {
            Self::Gzip => "gzip",
            Self::Deflate => "deflate",
            Self::Brotli => "br",
            Self::Zstd => "zstd",
        }
    }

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

const STREAM_TRACE_CHUNK_LIMIT: usize = 4096;
const STREAM_TRACE_EVENT_LIMIT: usize = 4096;

#[derive(Serialize)]
struct StreamTrace {
    status: u16,
    headers: BTreeMap<String, Vec<String>>,
    content_codings: Vec<&'static str>,
    preserve_content_encoding: bool,
    is_sse: bool,
    chunks: Vec<StreamChunkTrace>,
    omitted_chunks: u64,
    omitted_bytes: u64,
    terminal_events: Vec<&'static str>,
    omitted_terminal_events: u64,
    client_closed: bool,
    failure: Option<StreamTraceFailure>,
}

struct StreamTraceBuilder {
    status: u16,
    headers: BTreeMap<String, Vec<String>>,
    content_codings: Vec<&'static str>,
    preserve_content_encoding: bool,
    is_sse: bool,
    chunks: StreamChunkCollector,
}

#[derive(Serialize)]
struct StreamChunkTrace {
    stage: &'static str,
    sequence: u64,
    at_ms: u64,
    bytes: usize,
    terminal_events: Vec<&'static str>,
    downstream: &'static str,
}

#[derive(Serialize)]
struct StreamTraceFailure {
    kind: &'static str,
    message: String,
}

#[derive(Default)]
struct StreamChunkCollector {
    chunks: Vec<StreamChunkTrace>,
    omitted_chunks: u64,
    omitted_bytes: u64,
    sequences: BTreeMap<&'static str, u64>,
    terminal_scanner: Option<SseEventScanner>,
    terminal_events: Vec<&'static str>,
    omitted_terminal_events: u64,
}

#[derive(Default)]
struct SseEventScanner {
    capture_events: bool,
    prefix_index: usize,
    line_state: SseLineState,
    line_has_content: bool,
    previous_was_cr: bool,
    event_has_data: bool,
    json: JsonTypeScanner,
}

#[derive(Default)]
struct SseScanResult {
    events: Vec<&'static str>,
    omitted_events: u64,
    completed: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum SseLineState {
    #[default]
    Prefix,
    Payload,
    Ignore,
}

#[derive(Default)]
struct JsonTypeScanner {
    depth: usize,
    expect_key: bool,
    type_key: bool,
    expect_type_value: bool,
    string: Option<JsonStringKind>,
    escaped: bool,
    token: JsonToken,
}

#[derive(Clone, Copy)]
enum JsonStringKind {
    Key,
    TypeValue,
    Other,
}

#[derive(Default)]
struct JsonToken {
    bytes: [u8; 32],
    len: usize,
    overflow: bool,
}

impl StreamTraceBuilder {
    fn new(
        status: StatusCode,
        headers: &HeaderMap,
        content_codings: &[ContentCoding],
        preserve_content_encoding: bool,
        is_sse: bool,
    ) -> Self {
        Self {
            status: status.as_u16(),
            headers: trace_headers(headers),
            content_codings: content_codings.iter().map(|coding| coding.name()).collect(),
            preserve_content_encoding,
            is_sse,
            chunks: StreamChunkCollector::new(content_codings.is_empty() && is_sse),
        }
    }

    fn merge(&mut self, other: StreamChunkCollector) {
        self.chunks.merge(other);
    }

    fn finish(mut self, client_closed: bool, failure: Option<(&'static str, &str)>) -> StreamTrace {
        self.chunks.chunks.sort_by(|left, right| {
            left.at_ms
                .cmp(&right.at_ms)
                .then_with(|| left.stage.cmp(right.stage))
                .then_with(|| left.sequence.cmp(&right.sequence))
        });
        StreamTrace {
            status: self.status,
            headers: self.headers,
            content_codings: self.content_codings,
            preserve_content_encoding: self.preserve_content_encoding,
            is_sse: self.is_sse,
            chunks: self.chunks.chunks,
            omitted_chunks: self.chunks.omitted_chunks,
            omitted_bytes: self.chunks.omitted_bytes,
            terminal_events: self.chunks.terminal_events,
            omitted_terminal_events: self.chunks.omitted_terminal_events,
            client_closed,
            failure: failure.map(|(kind, message)| StreamTraceFailure {
                kind,
                message: message.to_owned(),
            }),
        }
    }
}

impl StreamChunkCollector {
    fn new(scan_terminal: bool) -> Self {
        Self {
            terminal_scanner: scan_terminal.then(|| SseEventScanner::new(true)),
            ..Self::default()
        }
    }

    fn record(
        &mut self,
        stage: &'static str,
        at_ms: u64,
        bytes: usize,
        body: &[u8],
        downstream: &'static str,
    ) {
        let sequence = {
            let sequence = self.sequences.entry(stage).or_default();
            *sequence = sequence.saturating_add(1);
            *sequence
        };
        let scan = self
            .terminal_scanner
            .as_mut()
            .map(|scanner| scanner.push(body))
            .unwrap_or_default();
        let stored_events = self.append_terminal_events(&scan.events, scan.omitted_events);
        if self.chunks.len() < STREAM_TRACE_CHUNK_LIMIT {
            self.chunks.push(StreamChunkTrace {
                stage,
                sequence,
                at_ms,
                bytes,
                terminal_events: scan.events.into_iter().take(stored_events).collect(),
                downstream,
            });
        } else {
            self.omitted_chunks = self.omitted_chunks.saturating_add(1);
            self.omitted_bytes = self.omitted_bytes.saturating_add(bytes as u64);
        }
    }

    fn merge(&mut self, mut other: Self) {
        let remaining = STREAM_TRACE_CHUNK_LIMIT.saturating_sub(self.chunks.len());
        if other.chunks.len() > remaining {
            for chunk in other.chunks.drain(remaining..) {
                other.omitted_chunks = other.omitted_chunks.saturating_add(1);
                other.omitted_bytes = other.omitted_bytes.saturating_add(chunk.bytes as u64);
            }
        }
        self.chunks.extend(other.chunks);
        self.omitted_chunks = self.omitted_chunks.saturating_add(other.omitted_chunks);
        self.omitted_bytes = self.omitted_bytes.saturating_add(other.omitted_bytes);
        self.append_terminal_events(&other.terminal_events, other.omitted_terminal_events);
    }

    fn append_terminal_events(&mut self, events: &[&'static str], omitted: u64) -> usize {
        let remaining = STREAM_TRACE_EVENT_LIMIT.saturating_sub(self.terminal_events.len());
        let stored = events.len().min(remaining);
        self.terminal_events
            .extend(events.iter().take(stored).copied());
        self.omitted_terminal_events = self
            .omitted_terminal_events
            .saturating_add(omitted)
            .saturating_add(events.len().saturating_sub(stored) as u64);
        stored
    }
}

impl SseEventScanner {
    fn new(capture_events: bool) -> Self {
        Self {
            capture_events,
            ..Self::default()
        }
    }

    fn push(&mut self, bytes: &[u8]) -> SseScanResult {
        const DATA_PREFIX: &[u8] = b"data:";
        let mut result = SseScanResult::default();
        for &byte in bytes {
            if byte == b'\r' {
                self.finish_line();
                self.previous_was_cr = true;
                continue;
            }
            if byte == b'\n' {
                if self.previous_was_cr {
                    self.previous_was_cr = false;
                } else {
                    self.finish_line();
                }
                continue;
            }
            self.previous_was_cr = false;
            self.line_has_content = true;
            match self.line_state {
                SseLineState::Prefix => {
                    if self.prefix_index == 0 && matches!(byte, b' ' | b'\t') {
                        continue;
                    }
                    if DATA_PREFIX.get(self.prefix_index) == Some(&byte) {
                        self.prefix_index += 1;
                        if self.prefix_index == DATA_PREFIX.len() {
                            self.line_state = SseLineState::Payload;
                            if self.event_has_data {
                                let _ = self.json.push(b'\n');
                            }
                            self.event_has_data = true;
                        }
                    } else {
                        self.line_state = SseLineState::Ignore;
                    }
                }
                SseLineState::Payload => {
                    if let Some(event) = self.json.push(byte) {
                        result.completed |= ResponseEventKind::from_type(Some(event)).is_terminal();
                        if self.capture_events {
                            if result.events.len() < STREAM_TRACE_EVENT_LIMIT {
                                result.events.push(event);
                            } else {
                                result.omitted_events = result.omitted_events.saturating_add(1);
                            }
                        }
                    }
                }
                SseLineState::Ignore => {}
            }
        }
        result
    }

    fn finish_line(&mut self) {
        if !self.line_has_content {
            self.event_has_data = false;
            self.json.reset();
        }
        self.prefix_index = 0;
        self.line_state = SseLineState::Prefix;
        self.line_has_content = false;
    }
}

impl JsonTypeScanner {
    fn reset(&mut self) {
        *self = Self::default();
    }

    fn push(&mut self, byte: u8) -> Option<&'static str> {
        if let Some(kind) = self.string {
            if self.escaped {
                // TODO: 增量解码 JSON escape 与 \uXXXX，使转义后的 type 字段和值也可识别。
                self.escaped = false;
                self.token.invalidate();
                return None;
            }
            if byte == b'\\' {
                self.escaped = true;
                self.token.invalidate();
                return None;
            }
            if byte != b'"' {
                if matches!(kind, JsonStringKind::Key | JsonStringKind::TypeValue) {
                    self.token.push(byte);
                }
                return None;
            }
            self.string = None;
            return match kind {
                JsonStringKind::Key => {
                    self.type_key = self.token.matches(b"type");
                    None
                }
                JsonStringKind::TypeValue => {
                    self.expect_type_value = false;
                    self.event_type()
                }
                JsonStringKind::Other => None,
            };
        }

        if byte.is_ascii_whitespace() {
            return None;
        }
        if byte == b'"' {
            let kind = if self.depth == 1 && self.expect_key {
                self.expect_key = false;
                JsonStringKind::Key
            } else if self.depth == 1 && self.expect_type_value {
                JsonStringKind::TypeValue
            } else {
                JsonStringKind::Other
            };
            self.token.clear();
            self.string = Some(kind);
            return None;
        }

        match byte {
            b'{' | b'[' => {
                self.depth = self.depth.saturating_add(1);
                if self.depth == 1 {
                    self.expect_key = byte == b'{';
                }
                if self.expect_type_value {
                    self.expect_type_value = false;
                }
            }
            b'}' | b']' => {
                self.depth = self.depth.saturating_sub(1);
                self.expect_type_value = false;
            }
            b':' if self.depth == 1 => {
                self.expect_type_value = self.type_key;
                self.type_key = false;
            }
            b',' if self.depth == 1 => {
                self.expect_key = true;
                self.type_key = false;
                self.expect_type_value = false;
            }
            _ if self.expect_type_value => self.expect_type_value = false,
            _ => {}
        }
        None
    }

    fn event_type(&self) -> Option<&'static str> {
        if self.token.matches(b"response.completed") {
            Some("response.completed")
        } else if self.token.matches(b"response.done") {
            Some("response.done")
        } else if self.token.matches(b"response.incomplete") {
            Some("response.incomplete")
        } else if self.token.matches(b"response.failed") {
            Some("response.failed")
        } else if self.token.matches(b"error") {
            Some("error")
        } else {
            None
        }
    }
}

impl JsonToken {
    fn clear(&mut self) {
        self.len = 0;
        self.overflow = false;
    }

    fn invalidate(&mut self) {
        self.overflow = true;
    }

    fn push(&mut self, byte: u8) {
        if self.len < self.bytes.len() {
            self.bytes[self.len] = byte;
            self.len += 1;
        } else {
            self.overflow = true;
        }
    }

    fn matches(&self, expected: &[u8]) -> bool {
        !self.overflow && self.len == expected.len() && &self.bytes[..self.len] == expected
    }
}

fn trace_headers(headers: &HeaderMap) -> BTreeMap<String, Vec<String>> {
    let mut result = BTreeMap::new();
    for name in headers.keys() {
        let values: Vec<_> = headers
            .get_all(name)
            .iter()
            .filter_map(|value| value.to_str().ok().map(str::to_owned))
            .collect();
        if !values.is_empty() {
            result.insert(name.as_str().to_owned(), values);
        }
    }
    result
}

#[derive(Default)]
struct CapturedResponse {
    usage: TokenUsage,
    response_id: Option<String>,
    completed: bool,
    completed_at_ms: Option<u64>,
    output_started: bool,
    failure: Option<ErrorInfo>,
}

struct UsageCapture {
    bytes: Vec<u8>,
    response_scanner: Option<ResponseSseScanner>,
    sse_json_fallback_eligible: bool,
    output_started: bool,
}

impl UsageCapture {
    fn new(is_sse: bool) -> Self {
        Self {
            bytes: Vec::new(),
            response_scanner: is_sse.then(ResponseSseScanner::default),
            sse_json_fallback_eligible: is_sse,
            output_started: false,
        }
    }

    fn completed(&self) -> bool {
        self.response_scanner
            .as_ref()
            .is_some_and(|scanner| scanner.completed)
    }

    fn terminal_snapshot(&self) -> Option<CapturedResponse> {
        let scanner = self
            .response_scanner
            .as_ref()
            .filter(|scanner| scanner.completed)?;
        Some(CapturedResponse {
            usage: scanner.usage,
            response_id: scanner.response_id.clone(),
            completed: true,
            completed_at_ms: scanner.completed_at_ms,
            output_started: scanner.output_started,
            failure: None,
        })
    }

    fn push(&mut self, chunk: &[u8], at_ms: u64) {
        const JSON_LIMIT: usize = 8 * 1024 * 1024;
        const SSE_JSON_FALLBACK_LIMIT: usize = 2 * 1024 * 1024;
        if let Some(scanner) = self.response_scanner.as_mut() {
            scanner.push(chunk, at_ms);
            self.output_started |= scanner.output_started;
            if self.sse_json_fallback_eligible {
                if scanner.event_has_data || scanner.completed || scanner.output_started {
                    self.sse_json_fallback_eligible = false;
                    self.bytes.clear();
                } else {
                    if self.bytes.is_empty() {
                        if let Some(&first_non_ws) =
                            chunk.iter().find(|byte| !byte.is_ascii_whitespace())
                        {
                            if first_non_ws != b'{' {
                                self.sse_json_fallback_eligible = false;
                            }
                        }
                    }
                    if self.sse_json_fallback_eligible {
                        if self.bytes.len().saturating_add(chunk.len()) <= SSE_JSON_FALLBACK_LIMIT {
                            self.bytes.extend_from_slice(chunk);
                        } else {
                            self.sse_json_fallback_eligible = false;
                            self.bytes.clear();
                        }
                    }
                }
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
            if !prefix.is_empty() {
                self.output_started = true;
            }
        }
    }

    fn finish(mut self, at_ms: u64) -> CapturedResponse {
        if let Some(scanner) = self.response_scanner.as_mut() {
            scanner.finish(at_ms);
        }
        let mut captured = CapturedResponse {
            output_started: self.output_started,
            ..CapturedResponse::default()
        };
        if let Some(scanner) = self.response_scanner {
            captured.completed = scanner.completed;
            captured.completed_at_ms = scanner.completed_at_ms;
            captured.output_started |= scanner.output_started;
            captured.failure = scanner.failure;
            captured.usage = scanner.usage;
            captured.response_id = scanner.response_id;
        }
        if !self.bytes.is_empty() {
            if let Ok(value) = serde_json::from_slice::<Value>(&self.bytes) {
                merge_capture(&mut captured, &value);
            }
        }
        if captured.completed && captured.completed_at_ms.is_none() {
            captured.completed_at_ms = Some(at_ms);
        }
        captured
    }
}

fn merge_capture(captured: &mut CapturedResponse, value: &Value) {
    let event_type = value.get("type").and_then(Value::as_str);
    let event_kind = ResponseEventKind::from_type(event_type);
    let response = value.get("response").unwrap_or(value);
    captured.completed |= event_kind.is_terminal()
        || matches!(
            response.get("status").and_then(Value::as_str),
            Some("completed" | "incomplete")
        );
    let failed = event_kind.is_failure();
    captured.output_started |= matches!(
        event_kind,
        ResponseEventKind::Completed
            | ResponseEventKind::Incomplete
            | ResponseEventKind::Output
            | ResponseEventKind::Unknown
    );
    if !captured.completed && failed {
        let error = if event_type == Some("response.failed") {
            value
                .get("response")
                .and_then(|response| response.get("error"))
                .filter(|error| !error.is_null())
                .or_else(|| value.get("error").filter(|error| !error.is_null()))
        } else {
            response
                .get("error")
                .filter(|error| !error.is_null())
                .or_else(|| value.get("error").filter(|error| !error.is_null()))
                .or(Some(value))
        };
        if let Some(error) = error {
            captured.failure = Some(ErrorInfo::from_error_value(error));
        }
    }
    if let Some(id) = response.get("id").and_then(Value::as_str) {
        captured.response_id = Some(id.to_owned());
    }
    captured.usage.observe_event(value);
}

pub(crate) fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

pub(crate) fn compact_error(message: &str) -> String {
    const MAX_CHARS: usize = 240;
    let mut compact = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.chars().count() > MAX_CHARS {
        compact = compact.chars().take(MAX_CHARS).collect();
        compact.push('…');
    }
    compact
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AppConfig, ProviderConfig, ProviderExtractorConfig, ProviderModels};
    use crate::rules::{Condition, Operator, Predicate, Rule, RuleAction};
    use crate::state::{build_provider_clients, RefreshQueue, RuntimeStore};
    use axum::routing::post;
    use axum::Router;
    use http_body_util::BodyExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, Notify};

    fn test_provider(id: &str, base_url: String, priority: i32, timeout_seconds: u64) -> ProviderConfig {
        ProviderConfig {
            id: id.to_owned(),
            name: id.to_owned(),
            base_url,
            api_key: "sk-upstream".to_owned(),
            priority,
            enabled: true,
            websockets: true,
            compaction_replay: false,
            proxy_url: String::new(),
            timeout_seconds,
            test_model: String::new(),
            extractor: ProviderExtractorConfig::default(),
            models: ProviderModels::default(),
        }
    }

    async fn build_test_state(config: AppConfig) -> AppState {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let runtime = Arc::new(RuntimeStore::new(
            config.history_limit,
            config.log_limit,
            config.debug.capture_messages,
            config.debug.message_limit,
        ));
        runtime
            .reconcile(
                config
                    .providers
                    .iter()
                    .map(|provider| (provider.id.as_str(), f64::from(provider.priority))),
            )
            .await;
        let clients = build_provider_clients(&config).unwrap();
        let state = AppState {
            config_path: Arc::new(PathBuf::from("test-config.yml")),
            snapshot: Arc::new(arc_swap::ArcSwap::from_pointee(ConfigSnapshot::new(
                config, clients,
            ))),
            model_catalog: Arc::new(crate::model_catalog::ModelCatalogStore::default()),
            model_refresh_queue: Arc::new(RefreshQueue::default()),
            extractor_refresh_queue: Arc::new(RefreshQueue::default()),
            config_update_lock: Arc::new(Mutex::new(())),
            management_auth: Arc::new(crate::management_auth::ManagementAuthLimiter::new()),
            runtime,
        };
        crate::priority::recompute_all(&state).await;
        state
    }

    async fn spawn_mock_router(router: Router) -> (String, AbortOnDropHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = AbortOnDropHandle::new(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }));
        (format!("http://{addr}/v1"), handle)
    }

    async fn wait_for_in_flight_zero(runtime: &RuntimeStore) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if runtime.snapshot().await.gateway.in_flight == 0 {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for in_flight to reach 0"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn content_encoding_negotiation_and_bounded_decode() {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd, gzip;q=0.5, br;q=0"));
        assert!(client_accepts_content_codings(&headers, &[ContentCoding::Zstd]));
        assert!(client_accepts_content_codings(&headers, &[ContentCoding::Gzip]));
        assert!(!client_accepts_content_codings(&headers, &[ContentCoding::Brotli]));
        assert!(!client_accepts_content_codings(
            &headers,
            &[ContentCoding::Gzip, ContentCoding::Brotli]
        ));

        let mut wildcard = HeaderMap::new();
        wildcard.insert(ACCEPT_ENCODING, HeaderValue::from_static("*;q=0.8, gzip;q=0"));
        assert!(client_accepts_content_codings(&wildcard, &[ContentCoding::Zstd]));
        assert!(!client_accepts_content_codings(&wildcard, &[ContentCoding::Gzip]));

        let payload = b"hello myproxyapi compression test".repeat(32);
        let compressed = Bytes::from(zstd::stream::encode_all(Cursor::new(&payload), 1).unwrap());
        let decoded = decode_body(compressed.clone(), &[ContentCoding::Zstd], payload.len())
            .await
            .unwrap();
        assert_eq!(decoded.as_ref(), payload.as_slice());

        let too_big = decode_body(compressed, &[ContentCoding::Zstd], 16).await;
        assert!(too_big.is_err());
    }

    #[tokio::test]
    async fn sse_early_disconnect_after_completed_commits_provider_stats_and_response_binding() {
        let sse_body = concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_abc\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_abc\",\"usage\":{\"input_tokens\":12,\"output_tokens\":8,\"total_tokens\":20}}}\n\n",
        );
        let upstream_router = Router::new().route(
            "/v1/responses",
            post(move || async move {
                let stream = async_stream::stream! {
                    yield Ok::<Bytes, IoError>(Bytes::from_static(sse_body.as_bytes()));
                    // Hold upstream stream open to simulate slow FIN after response.completed.
                    tokio::time::sleep(Duration::from_secs(30)).await;
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        );
        let (base_url, _server) = spawn_mock_router(upstream_router).await;

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", base_url, 100, 10)],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        let mut response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        // Read until response.completed arrives, then drop response immediately without waiting for EOF.
        let mut collected = Vec::new();
        while let Some(frame) = response.body_mut().frame().await {
            if let Ok(data) = frame.unwrap().into_data() {
                collected.extend_from_slice(&data);
                if String::from_utf8_lossy(&collected).contains("response.completed") {
                    break;
                }
            }
        }
        drop(response);

        wait_for_in_flight_zero(&state.runtime).await;
        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.gateway.successes, 1);
        assert_eq!(snap.gateway.aborted, 0);
        assert_eq!(snap.gateway.total_tokens, 20);
        let p1 = snap.providers.get("p1").unwrap();
        assert_eq!(p1.successes, 1);
        assert_eq!(p1.total_tokens, 20);
        assert_eq!(
            state
                .runtime
                .sticky_provider(&["response:resp_abc".to_owned()], 60)
                .await
                .as_deref(),
            Some("p1")
        );
    }

    #[tokio::test]
    async fn client_disconnect_mid_stream_aborts_upstream_and_releases_in_flight() {
        let upstream_dropped = Arc::new(AtomicBool::new(false));
        let dropped_notify = Arc::new(Notify::new());
        let flag = Arc::clone(&upstream_dropped);
        let notify = Arc::clone(&dropped_notify);

        struct DropSignal {
            flag: Arc<AtomicBool>,
            notify: Arc<Notify>,
        }
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.flag.store(true, Ordering::SeqCst);
                self.notify.notify_waiters();
            }
        }

        let upstream_router = Router::new().route(
            "/v1/responses",
            post(move || {
                let flag = Arc::clone(&flag);
                let notify = Arc::clone(&notify);
                async move {
                    let stream = async_stream::stream! {
                        let _guard = DropSignal { flag, notify };
                        yield Ok::<Bytes, IoError>(Bytes::from_static(
                            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"chunk1\"}\n\n"
                        ));
                        loop {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            yield Ok::<Bytes, IoError>(Bytes::from_static(
                                b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"more\"}\n\n"
                            ));
                        }
                    };
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, "text/event-stream")
                        .body(Body::from_stream(stream))
                        .unwrap()
                }
            }),
        );
        let (base_url, _server) = spawn_mock_router(upstream_router).await;

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", base_url, 100, 10)],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        let mut response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        // Consume first chunk then disconnect mid-stream.
        let first = response.body_mut().frame().await.unwrap().unwrap();
        assert!(!first.into_data().unwrap().is_empty());
        drop(response);

        wait_for_in_flight_zero(&state.runtime).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !upstream_dropped.load(Ordering::SeqCst) {
                dropped_notify.notified().await;
            }
        })
        .await
        .expect("upstream stream should be closed promptly after client disconnect");

        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.gateway.aborted, 1);
        assert_eq!(snap.gateway.successes, 0);
        let history = state.runtime.history().await;
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].status, 499);
        assert!(history[0].aborted);
    }

    #[tokio::test]
    async fn retry_before_output_fails_over_after_response_failed() {
        let primary_hits = Arc::new(AtomicUsize::new(0));
        let primary_hits_clone = Arc::clone(&primary_hits);
        let primary_router = Router::new().route(
            "/v1/responses",
            post(move || {
                let hits = Arc::clone(&primary_hits_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    let body = concat!(
                        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bad\"}}\n\n",
                        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"overloaded\"}}}\n\n",
                    );
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, "text/event-stream")
                        .body(Body::from(body))
                        .unwrap()
                }
            }),
        );
        let backup_router = Router::new().route(
            "/v1/responses",
            post(|| async {
                let body = concat!(
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ok\",\"usage\":{\"input_tokens\":3,\"output_tokens\":4,\"total_tokens\":7}}}\n\n",
                );
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "text/event-stream")
                    .body(Body::from(body))
                    .unwrap()
            }),
        );
        let (primary_url, _s1) = spawn_mock_router(primary_router).await;
        let (backup_url, _s2) = spawn_mock_router(backup_router).await;

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            responses: crate::config::ResponsesConfig {
                retry_before_output: true,
                ..Default::default()
            },
            rules: vec![Rule {
                name: "failover-response-error".to_owned(),
                when: Condition::Predicate(Predicate {
                    field: "error.kind".to_owned(),
                    op: Operator::Eq,
                    value: serde_yaml::Value::String("response".to_owned()),
                }),
                action: RuleAction::LongFailure {
                    duration_seconds: 60,
                },
            }],
            providers: vec![
                test_provider("primary", primary_url, 100, 10),
                test_provider("backup", backup_url, 50, 10),
            ],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        let response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("x-myproxy-provider").unwrap(),
            "backup"
        );
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("resp_ok"));

        wait_for_in_flight_zero(&state.runtime).await;
        assert_eq!(primary_hits.load(Ordering::SeqCst), 1);
        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.providers["primary"].health, "long_failed");
        assert_eq!(snap.providers["backup"].successes, 1);
        assert_eq!(snap.gateway.total_tokens, 7);
    }

    #[tokio::test]
    async fn non_2xx_stalled_error_body_times_out_and_releases_in_flight() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = AbortOnDropHandle::new(tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\npart")
                    .await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        }));

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", format!("http://{addr}/v1"), 100, 1)],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        let started = Instant::now();
        let response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":false,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "stalled error body should time out quickly"
        );
        wait_for_in_flight_zero(&state.runtime).await;
        let history = state.runtime.history().await;
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].attempts[0].error_kind.as_deref(), Some("timeout"));
    }

    #[tokio::test]
    async fn zstd_encoded_sse_preserves_encoding_on_match_and_decodes_on_mismatch() {
        let raw_sse = concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_zstd\",\"usage\":{\"input_tokens\":5,\"output_tokens\":6,\"total_tokens\":11}}}\n\n",
        );
        let compressed = Bytes::from(zstd::stream::encode_all(Cursor::new(raw_sse.as_bytes()), 1).unwrap());
        let compressed_for_router = compressed.clone();
        let upstream_router = Router::new().route(
            "/v1/responses",
            post(move || {
                let body = compressed_for_router.clone();
                async move {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, "text/event-stream")
                        .header(CONTENT_ENCODING, "zstd")
                        .body(Body::from(body))
                        .unwrap()
                }
            }),
        );
        let (base_url, _server) = spawn_mock_router(upstream_router).await;

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", base_url, 100, 10)],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        // 1. Client accepts zstd -> transparent compressed passthrough + async usage extraction.
        let mut accept_zstd = HeaderMap::new();
        accept_zstd.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        accept_zstd.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd"));
        let resp1 = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            accept_zstd,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        assert_eq!(resp1.headers().get(CONTENT_ENCODING).unwrap(), "zstd");
        let body1 = to_bytes(resp1.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(body1, compressed);
        wait_for_in_flight_zero(&state.runtime).await;
        assert_eq!(state.runtime.snapshot().await.gateway.total_tokens, 11);

        // 2. Client rejects zstd -> proxy strips Content-Encoding and streams decoded plaintext.
        let mut reject_zstd = HeaderMap::new();
        reject_zstd.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        reject_zstd.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        let resp2 = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            reject_zstd,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::OK);
        assert!(resp2.headers().get(CONTENT_ENCODING).is_none());
        let body2 = to_bytes(resp2.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(body2.as_ref(), raw_sse.as_bytes());
        wait_for_in_flight_zero(&state.runtime).await;
        assert_eq!(state.runtime.snapshot().await.gateway.total_tokens, 22);
    }

    #[test]
    fn usage_capture_skips_raw_buffer_for_normal_sse_but_falls_back_for_json_body() {
        let mut sse = UsageCapture::new(true);
        sse.push(
            b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"total_tokens\":9}}}\n\n",
            10,
        );
        assert!(sse.bytes.is_empty(), "normal SSE should not copy into fallback buffer");
        let captured = sse.finish(10);
        assert!(captured.completed);
        assert_eq!(captured.usage.total_tokens, 9);

        let mut json_as_sse = UsageCapture::new(true);
        json_as_sse.push(
            b"{\"id\":\"resp_2\",\"status\":\"completed\",\"usage\":{\"input_tokens\":4,\"output_tokens\":5,\"total_tokens\":9}}",
            12,
        );
        let captured = json_as_sse.finish(12);
        assert!(captured.completed);
        assert_eq!(captured.response_id.as_deref(), Some("resp_2"));
        assert_eq!(captured.usage.total_tokens, 9);
    }
}
