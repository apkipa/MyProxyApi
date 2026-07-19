use crate::config::{AppConfig, ProviderConfig};
use crate::debug_capture::DebugCaptureBuilder;
use crate::model::resolve_upstream_model;
use crate::routing::extract_session_keys;
use crate::rules::{
    retry_interval_duration, FailureFacts, RuleAction, DEFAULT_LONG_FAILURE_SECONDS,
};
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
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{Cursor, Error as IoError, ErrorKind};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::StreamReader;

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
    body: Bytes,
) -> Response {
    proxy_http_endpoint(ProxyEndpoint::Responses, state, uri, headers, body).await
}

pub async fn alpha_search(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    proxy_http_endpoint(ProxyEndpoint::AlphaSearch, state, uri, headers, body).await
}

async fn proxy_http_endpoint(
    endpoint: ProxyEndpoint,
    state: AppState,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let config = state.config.read().await.clone();
    if !authorized(&headers, &config.api_keys) {
        return gateway_error(StatusCode::UNAUTHORIZED, "无效的 API Key", None, 0);
    }

    let request_id = state.runtime.begin_request().await;
    let started_at = now_unix();
    let mut debug_capture = config.debug.capture_messages.then(|| {
        DebugCaptureBuilder::new(
            request_id,
            match endpoint {
                ProxyEndpoint::Responses => "http",
                ProxyEndpoint::AlphaSearch => "alpha_search",
            },
            config.debug.max_bytes_per_request,
        )
    });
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
    let mut record = empty_record(request_id, started_at, &model, stream, debug_capture);
    record.usage_expected = endpoint == ProxyEndpoint::Responses;
    let (forward_body, forward_json) = match endpoint {
        ProxyEndpoint::Responses => (body, parsed),
        ProxyEndpoint::AlphaSearch => sanitize_alpha_search_body(parsed),
    };

    proxy_inner(
        &state,
        config,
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
    config: AppConfig,
    endpoint: ProxyEndpoint,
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

    if endpoint == ProxyEndpoint::AlphaSearch {
        let Some(provider_id) = sticky.as_deref() else {
            let response = gateway_error(
                StatusCode::CONFLICT,
                "Alpha Search 必须绑定到已有 Responses 会话，当前请求未找到提供商绑定",
                None,
                0,
            );
            return finish_buffered(state, record, response, config.history_limit).await;
        };
        let Some((index, provider)) = config
            .providers
            .iter()
            .enumerate()
            .find(|(_, provider)| provider.id == provider_id)
        else {
            record.provider_id = Some(provider_id.to_owned());
            let response = gateway_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Alpha Search 对应的 Responses 提供商已被删除",
                Some(provider_id),
                0,
            );
            return finish_buffered(state, record, response, config.history_limit).await;
        };
        if !provider.enabled {
            record.provider_id = Some(provider.id.clone());
            let response = gateway_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Alpha Search 对应的 Responses 提供商已被禁用",
                Some(&provider.id),
                0,
            );
            return finish_buffered(state, record, response, config.history_limit).await;
        }
        let upstream_model = if model.trim().is_empty() {
            String::new()
        } else {
            let Some(upstream_model) = resolve_upstream_model(provider, &model) else {
                record.provider_id = Some(provider.id.clone());
                let response = gateway_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Alpha Search 对应的 Responses 提供商不支持该模型",
                    Some(&provider.id),
                    0,
                );
                return finish_buffered(state, record, response, config.history_limit).await;
            };
            upstream_model
        };
        candidates.push(Candidate {
            effective_priority: f64::from(provider.priority),
            provider: provider.clone(),
            upstream_model,
            config_index: index,
        });
    } else {
        for (index, provider) in config.providers.iter().enumerate() {
            if !provider.enabled {
                continue;
            }
            if let Some(upstream_model) = resolve_upstream_model(provider, &model) {
                candidates.push(Candidate {
                    effective_priority: f64::from(provider.priority),
                    provider: provider.clone(),
                    upstream_model,
                    config_index: index,
                });
            }
        }

        let priorities =
            state
                .runtime
                .provider_routing_priorities(candidates.iter().map(|candidate| {
                    (candidate.provider.id.as_str(), candidate.effective_priority)
                }))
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
                    let left_sticky = sticky.as_deref() == Some(left.provider.id.as_str());
                    let right_sticky = sticky.as_deref() == Some(right.provider.id.as_str());
                    right_sticky.cmp(&left_sticky)
                })
                .then_with(|| left.config_index.cmp(&right.config_index))
        });
    }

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
                    let buffered = BufferedResponse::gateway(
                        StatusCode::BAD_GATEWAY,
                        format!("上游请求失败: {message}"),
                        provider.id.clone(),
                        total_attempts,
                    );
                    if endpoint == ProxyEndpoint::AlphaSearch {
                        record.attempts.push(attempt_record(
                            &provider.id,
                            provider_attempt,
                            "pass_through",
                            None,
                            Some(error_kind),
                            latency_ms,
                        ));
                        record.provider_id = Some(provider.id.clone());
                        return finish_buffered(
                            state,
                            record,
                            buffered.into_response(),
                            config.history_limit,
                        )
                        .await;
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
                    let action = first_action(&config, &facts);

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
                            tokio::time::sleep(retry_interval_duration(interval_seconds)).await;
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
                            record.provider_id = Some(provider.id.clone());
                            return finish_buffered(
                                state,
                                record,
                                buffered.into_response(),
                                config.history_limit,
                            )
                            .await;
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
                return stream_response(
                    upstream,
                    state.clone(),
                    provider,
                    provider_attempt,
                    total_attempts,
                    started,
                    session_keys,
                    config,
                    content_codings,
                    preserve_content_encoding,
                    endpoint == ProxyEndpoint::Responses,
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
                    if endpoint == ProxyEndpoint::Responses {
                        state
                            .runtime
                            .mark_long_failure(&provider.id, DEFAULT_LONG_FAILURE_SECONDS, message)
                            .await;
                    }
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
                record.attempts.push(attempt_record(
                    &provider.id,
                    provider_attempt,
                    "pass_through",
                    Some(status.as_u16()),
                    Some("http"),
                    latency_ms,
                ));
                record.provider_id = Some(provider.id.clone());
                return finish_buffered(
                    state,
                    record,
                    buffered.into_response(),
                    config.history_limit,
                )
                .await;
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
                        Some(status.as_u16()),
                        Some("http"),
                        latency_ms,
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

#[allow(clippy::too_many_arguments)]
fn stream_response(
    upstream: reqwest::Response,
    state: AppState,
    provider: ProviderConfig,
    provider_attempt: u32,
    attempts: usize,
    started: Instant,
    session_keys: Vec<String>,
    config: AppConfig,
    content_codings: Vec<ContentCoding>,
    preserve_content_encoding: bool,
    manage_response_routing: bool,
    mut record: RequestRecord,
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
    let mut stream = upstream.bytes_stream();
    let (sender, receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);
    let response_provider_id = provider.id.clone();

    tokio::spawn(async move {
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
        let captured = if content_codings.is_empty() {
            let mut capture = UsageCapture::new(is_sse);
            while let Some(item) = stream.next().await {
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
                        capture.push(&chunk);
                        if let (Some(debug), Some(index)) =
                            (record.debug_capture.as_mut(), debug_response_index)
                        {
                            debug.append_bytes(index, &chunk);
                        }
                        let chunk_bytes = chunk.len();
                        if let Some(trace) = stream_trace.as_mut() {
                            let closed = sender.send(Ok(chunk.clone())).await.is_err();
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
                        } else if sender.send(Ok(chunk)).await.is_err() {
                            client_closed = true;
                            break;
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
                        if !capture.completed {
                            let _ = sender.send(Err(IoError::other(message))).await;
                        }
                        break;
                    }
                }
            }
            capture.finish()
        } else {
            let (encoded_sender, encoded_receiver) = mpsc::channel::<Result<Bytes, IoError>>(8);
            let decoded_output = (!preserve_content_encoding).then(|| sender.clone());
            let decoded_trace = stream_trace
                .as_ref()
                .map(|_| StreamChunkCollector::new(is_sse));
            let decode_task = tokio::spawn(decode_response_stream(
                encoded_receiver,
                content_codings,
                decoded_output,
                is_sse,
                record.debug_capture.take(),
                debug_response_index,
                started,
                decoded_trace,
            ));
            let mut decoder_stopped = false;

            while let Some(item) = stream.next().await {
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
                        if encoded_sender.send(Ok(chunk.clone())).await.is_err() {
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
                        if preserve_content_encoding && sender.send(Ok(chunk)).await.is_err() {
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
                            .send(Err(IoError::other(message.clone())))
                            .await;
                        break;
                    }
                }
            }
            drop(encoded_sender);

            match decode_task.await {
                Ok(outcome) => {
                    let DecodedStreamOutcome {
                        captured,
                        debug_capture,
                        client_closed: decoder_client_closed,
                        error,
                        stream_trace: decoded_trace,
                    } = outcome;
                    record.debug_capture = debug_capture;
                    if let (Some(trace), Some(decoded_trace)) =
                        (stream_trace.as_mut(), decoded_trace)
                    {
                        trace.merge(decoded_trace);
                    }
                    if let Some(message) = error {
                        tracing::warn!(provider = %provider_id, %message, "failed to decode upstream response body");
                        if failure.is_none() {
                            failure = Some(("body", message.clone()));
                        }
                        if preserve_content_encoding && !client_closed && !captured.completed {
                            let _ = sender
                                .send(Err(IoError::new(ErrorKind::InvalidData, message)))
                                .await;
                        }
                    } else if decoder_client_closed && failure.is_none() {
                        client_closed = true;
                    } else if decoder_stopped && failure.is_none() && !client_closed {
                        let message = "上游响应解码任务提前结束".to_owned();
                        failure = Some(("body", message.clone()));
                        let _ = sender
                            .send(Err(IoError::new(ErrorKind::InvalidData, message)))
                            .await;
                    }
                    captured
                }
                Err(error) => {
                    let message = compact_error(&error.to_string());
                    failure = Some(("body", message.clone()));
                    tracing::error!(%error, provider = %provider_id, "response decoder task failed");
                    let _ = sender.send(Err(IoError::other(message))).await;
                    CapturedResponse::default()
                }
            }
        };

        record.finished_at = now_unix();
        if record.usage_expected {
            record.usage_reported = captured.usage.reported;
            record.input_tokens = captured.usage.input_tokens;
            record.output_tokens = captured.usage.output_tokens;
            record.reasoning_tokens = captured.usage.reasoning_tokens;
            record.cached_tokens = captured.usage.cached_tokens;
            record.cache_read_tokens = captured.usage.cache_read_tokens;
            record.cache_creation_tokens = captured.usage.cache_creation_tokens;
            record.total_tokens = captured.usage.total_tokens;
        }
        record.provider_id = Some(provider_id.clone());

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
                tracing::warn!(provider = %provider_id, %kind, %message, "stream issue after response.completed; keeping successful result");
            } else if client_closed {
                tracing::info!(provider = %provider_id, "downstream closed after response.completed; keeping successful result");
            }
            failure = None;
            client_closed = false;
        }

        if let Some((kind, message)) = failure {
            let latency_ms = elapsed_ms(started);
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
                    stream: true,
                    attempt: provider_attempt,
                    status: Some(status.as_u16()),
                    error_kind: kind,
                    error_code: None,
                    error_type: None,
                    error_message: Some(&message),
                    http_body: None,
                    headers: Some(&rule_headers),
                };
                let action = first_action(&config, &facts);
                state
                    .runtime
                    .mark_long_failure(
                        &provider_id,
                        long_failure_duration(&action),
                        message.clone(),
                    )
                    .await;
            }
            record.attempts.push(attempt_record(
                &provider_id,
                provider_attempt,
                "pass_through",
                Some(status.as_u16()),
                Some(kind),
                latency_ms,
            ));
            record.status = status.as_u16();
            record.success = false;
            tracing::warn!(provider = %provider_id, %message, "upstream responses stream failed");
        } else if client_closed {
            record.attempts.push(attempt_record(
                &provider_id,
                provider_attempt,
                "client_closed",
                None,
                Some("downstream"),
                elapsed_ms(started),
            ));
            record.status = 499;
            record.success = false;
        } else {
            let latency_ms = elapsed_ms(started);
            if manage_response_routing {
                state
                    .runtime
                    .provider_succeeded(&provider_id, status.as_u16(), latency_ms)
                    .await;
                state
                    .runtime
                    .bind_sessions(
                        &session_keys,
                        &provider_id,
                        config.session_affinity.ttl_seconds,
                    )
                    .await;
                if let Some(response_id) = captured.response_id.as_deref() {
                    state
                        .runtime
                        .bind_response(
                            response_id,
                            &provider_id,
                            config.session_affinity.ttl_seconds,
                        )
                        .await;
                }
            } else {
                state
                    .runtime
                    .provider_succeeded_without_recovery(&provider_id, status.as_u16(), latency_ms)
                    .await;
            }
            record.attempts.push(attempt_record(
                &provider_id,
                provider_attempt,
                "success",
                Some(status.as_u16()),
                None,
                latency_ms,
            ));
            record.status = status.as_u16();
            record.success = true;
            tracing::info!(provider = %provider_id, status = status.as_u16(), latency_ms, "proxied responses stream completed");
        }
        state
            .runtime
            .finish_request(record, config.history_limit)
            .await;
    });

    let mut response = Response::builder().status(status);
    copy_headers(response.headers_mut().expect("response headers"), &headers);
    add_proxy_headers(
        response.headers_mut().expect("response headers"),
        &response_provider_id,
        attempts,
    );
    response
        .body(Body::from_stream(ReceiverStream::new(receiver)))
        .expect("valid upstream response")
}

struct DecodedStreamOutcome {
    captured: CapturedResponse,
    debug_capture: Option<DebugCaptureBuilder>,
    client_closed: bool,
    error: Option<String>,
    stream_trace: Option<StreamChunkCollector>,
}

#[allow(clippy::too_many_arguments)]
async fn decode_response_stream(
    receiver: mpsc::Receiver<Result<Bytes, IoError>>,
    content_codings: Vec<ContentCoding>,
    mut output: Option<mpsc::Sender<Result<Bytes, IoError>>>,
    is_sse: bool,
    mut debug_capture: Option<DebugCaptureBuilder>,
    debug_response_index: Option<usize>,
    started: Instant,
    mut stream_trace: Option<StreamChunkCollector>,
) -> DecodedStreamOutcome {
    let stream = ReceiverStream::new(receiver);
    let reader = StreamReader::new(stream);
    let mut reader = decoded_reader(reader, &content_codings);
    let mut capture = UsageCapture::new(is_sse);
    let mut buffer = BytesMut::with_capacity(16 * 1024);
    let mut client_closed = false;
    let mut failure = None;

    loop {
        if buffer.capacity() == 0 {
            buffer.reserve(16 * 1024);
        }
        match reader.read_buf(&mut buffer).await {
            Ok(0) => break,
            Ok(_) => {
                let chunk_at_ms = elapsed_ms(started);
                let chunk = buffer.split().freeze();
                capture.push(&chunk);
                if let (Some(debug), Some(index)) = (debug_capture.as_mut(), debug_response_index) {
                    debug.append_bytes(index, &chunk);
                }
                if let Some(sender) = output.as_mut() {
                    let chunk_bytes = chunk.len();
                    if let Some(trace) = stream_trace.as_mut() {
                        let closed = sender.send(Ok(chunk.clone())).await.is_err();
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
                    } else if sender.send(Ok(chunk)).await.is_err() {
                        client_closed = true;
                        break;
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
                if !capture.completed {
                    if let Some(sender) = output.as_mut() {
                        let _ = sender
                            .send(Err(IoError::new(ErrorKind::InvalidData, message.clone())))
                            .await;
                    }
                }
                failure = Some(message);
                break;
            }
        }
    }

    DecodedStreamOutcome {
        captured: capture.finish(),
        debug_capture,
        client_closed,
        error: failure,
        stream_trace,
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
    effective_priority: f64,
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
                        result.completed |= matches!(event, "response.completed" | "response.done");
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
}

struct UsageCapture {
    bytes: Vec<u8>,
    is_sse: bool,
    completed: bool,
    completion_scanner: Option<SseEventScanner>,
}

impl UsageCapture {
    fn new(is_sse: bool) -> Self {
        Self {
            bytes: Vec::new(),
            is_sse,
            completed: false,
            completion_scanner: is_sse.then(|| SseEventScanner::new(false)),
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        const JSON_LIMIT: usize = 8 * 1024 * 1024;
        const SSE_TAIL_LIMIT: usize = 2 * 1024 * 1024;
        if self.is_sse {
            self.completed |= self
                .completion_scanner
                .as_mut()
                .map(|scanner| scanner.push(chunk).completed)
                .unwrap_or(false);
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
                let mut scanner = SseEventScanner::new(false);
                self.completed |= scanner.push(&self.bytes).completed;
                self.completion_scanner = Some(scanner);
                if self.bytes.len() > SSE_TAIL_LIMIT {
                    let overflow = self.bytes.len() - SSE_TAIL_LIMIT;
                    self.bytes.drain(..overflow);
                }
            }
        }
    }

    fn finish(self) -> CapturedResponse {
        let mut captured = CapturedResponse {
            completed: self.completed,
            ..CapturedResponse::default()
        };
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
    captured.completed |= matches!(
        value.get("type").and_then(Value::as_str),
        Some("response.completed" | "response.done")
    );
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
