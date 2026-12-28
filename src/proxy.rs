use crate::model::resolve_upstream_model;
use crate::response_event::{ResponseErrorInfo as ErrorInfo, ResponseEventKind};
use crate::routing::{
    Candidate, SessionKeyHints, extract_session_keys, extract_session_keys_from_hints,
    ranked_candidates_with_sticky,
};
use crate::rules::{
    DEFAULT_LONG_FAILURE_SECONDS, FailureDisposition, FailureFacts, RuleAction,
    failure_disposition, first_action, long_failure_duration,
};
use crate::state::{AppState, AttemptRecord, ConfigSnapshot, DownstreamDropMarker, TrackedRequest};
use crate::usage::TokenUsage;
use async_compression::tokio::bufread::{BrotliDecoder, GzipDecoder, ZlibDecoder, ZstdDecoder};
use axum::Json;
use axum::body::{Body, to_bytes};
use axum::extract::{OriginalUri, State};
use axum::http::header::{
    ACCEPT_ENCODING, ACCEPT_RANGES, AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, HOST,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::{Buf, Bytes, BytesMut};
use futures_util::future::{AbortHandle, Abortable};
use futures_util::{Stream, StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::error::Error as StdError;
use std::future::Future;
use std::io::{Cursor, Error as IoError, ErrorKind};
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt, BufReader, ReadBuf};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::task::AbortOnDropHandle;

pub(crate) const MAX_DECODED_ERROR_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_CLIENT_BODY_TIMEOUT: Duration = Duration::from_secs(30);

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
        .begin_request_with_context(transport, "", false, debug_capture_max_bytes, abort_handle)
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
    record: TrackedRequest,
) -> Response {
    proxy_http_task_with_body_timeout(
        endpoint,
        state,
        uri,
        headers,
        body,
        snapshot,
        record,
        DEFAULT_CLIENT_BODY_TIMEOUT,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn proxy_http_task_with_body_timeout(
    endpoint: ProxyEndpoint,
    state: AppState,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: Body,
    snapshot: Arc<ConfigSnapshot>,
    mut record: TrackedRequest,
    body_timeout: Duration,
) -> Response {
    let config = &snapshot.config;
    let request_id = record.request_id();
    record.set_phase("reading_body");
    let body_started = Instant::now();
    let body =
        match read_client_request_body(body, config.server.max_request_body_bytes, body_timeout)
            .await
        {
            Ok(body) => body,
            Err((status, error_kind, message)) => {
                let latency_ms = elapsed_ms(body_started);
                tracing::warn!(
                    request_id,
                    path = %uri.path(),
                    status = status.as_u16(),
                    max_request_body_bytes = config.server.max_request_body_bytes,
                    error_kind,
                    %message,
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
    let (forward_body, model, stream, session_keys) = match endpoint {
        ProxyEndpoint::Responses => match parse_responses_request_meta(&headers, &body) {
            Ok((model, stream, session_keys)) => (body, model, stream, session_keys),
            Err(()) => {
                let response = gateway_error(StatusCode::BAD_REQUEST, "请求体必须是 JSON", None, 0);
                return finish_buffered(record, response);
            }
        },
        ProxyEndpoint::AlphaSearch => {
            let parsed = match serde_json::from_slice::<Value>(&body) {
                Ok(value) => value,
                Err(_) => {
                    let response =
                        gateway_error(StatusCode::BAD_REQUEST, "请求体必须是 JSON", None, 0);
                    return finish_buffered(record, response);
                }
            };
            let model = parsed
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let mut session_keys = extract_session_keys(&headers, &parsed);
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
            let forward_body = sanitize_alpha_search_body(parsed);
            (forward_body, model, false, session_keys)
        }
    };
    record.set_metadata(&model, stream);
    record.usage_expected = endpoint == ProxyEndpoint::Responses;

    proxy_inner(
        &state,
        snapshot,
        endpoint,
        (endpoint == ProxyEndpoint::Responses)
            .then(|| uri.query())
            .flatten(),
        headers,
        forward_body,
        model,
        stream,
        session_keys,
        record,
    )
    .await
}

#[derive(Deserialize)]
struct RequestMetadata<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default)]
    stream: Option<bool>,
    #[serde(default, borrow)]
    metadata: Option<RequestUserMeta<'a>>,
    #[serde(default, borrow)]
    conversation_id: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    conversation: Option<RequestConversation<'a>>,
    #[serde(default, borrow)]
    prompt_cache_key: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    previous_response_id: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct RequestUserMeta<'a> {
    #[serde(default, borrow)]
    user_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RequestConversation<'a> {
    Str(#[serde(borrow)] Cow<'a, str>),
    Obj {
        #[serde(default, borrow)]
        id: Option<Cow<'a, str>>,
    },
    #[allow(dead_code)]
    Other(serde::de::IgnoredAny),
}

fn parse_responses_request_meta(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(String, bool, Vec<String>), ()> {
    // Fast path: deserialize only routing/session fields via Cow borrowing without materializing
    // huge `input` / `tools` arrays into a serde_json::Value DOM tree.
    if let Ok(meta) = serde_json::from_slice::<RequestMetadata<'_>>(body) {
        let model = meta.model.map(Cow::into_owned).unwrap_or_default();
        let stream = meta.stream.unwrap_or(false);
        let conversation_obj_id = meta.conversation.as_ref().and_then(|conv| match conv {
            RequestConversation::Str(s) => Some(s.as_ref()),
            RequestConversation::Obj { id } => id.as_deref(),
            RequestConversation::Other(_) => None,
        });
        let hints = SessionKeyHints {
            user_id: meta.metadata.as_ref().and_then(|m| m.user_id.as_deref()),
            conversation_id: meta.conversation_id.as_deref(),
            conversation_obj_id,
            prompt_cache_key: meta.prompt_cache_key.as_deref(),
            previous_response_id: meta.previous_response_id.as_deref(),
            id: meta.id.as_deref(),
        };
        let session_keys = extract_session_keys_from_hints(headers, &hints, || {
            find_top_level_value_range(body, b"input").map(|r| &body[r])
        });
        return Ok((model, stream, session_keys));
    }

    // Slow-path fallback for valid JSON with unusual field types (e.g. non-string `model` or
    // non-object `metadata`) so behavior remains 100% identical to full Value parsing.
    let parsed = serde_json::from_slice::<Value>(body).map_err(|_| ())?;
    let model = parsed
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let stream = parsed
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let session_keys = extract_session_keys(headers, &parsed);
    Ok((model, stream, session_keys))
}

fn skip_json_ws(body: &[u8], i: &mut usize) {
    while let Some(&b) = body.get(*i) {
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            *i += 1;
        } else {
            break;
        }
    }
}

/// Scans a JSON string starting at `body[*i] == b'"'`, advancing `*i` past the closing quote.
/// Returns `(start_inclusive, end_exclusive, saw_escape)`.
fn scan_json_string(body: &[u8], i: &mut usize) -> Option<(usize, usize, bool)> {
    if body.get(*i) != Some(&b'"') {
        return None;
    }
    let start = *i;
    *i += 1;
    let mut saw_escape = false;
    while let Some(&b) = body.get(*i) {
        if b == b'\\' {
            saw_escape = true;
            *i += 2;
            continue;
        }
        if b == b'"' {
            *i += 1;
            return Some((start, *i, saw_escape));
        }
        *i += 1;
    }
    None
}

/// Skips one JSON value starting at `body[*i]` and returns its exact byte range.
fn skip_json_value(body: &[u8], i: &mut usize) -> Option<Range<usize>> {
    skip_json_ws(body, i);
    let start = *i;
    match *body.get(*i)? {
        b'"' => {
            let (s, e, _) = scan_json_string(body, i)?;
            Some(s..e)
        }
        b'{' | b'[' => {
            let mut depth = 0usize;
            while let Some(&b) = body.get(*i) {
                match b {
                    b'"' => {
                        scan_json_string(body, i)?;
                    }
                    b'{' | b'[' => {
                        depth += 1;
                        *i += 1;
                    }
                    b'}' | b']' => {
                        depth = depth.checked_sub(1)?;
                        *i += 1;
                        if depth == 0 {
                            return Some(start..*i);
                        }
                    }
                    _ => *i += 1,
                }
            }
            None
        }
        _ => {
            while let Some(&b) = body.get(*i) {
                if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b',' | b'}' | b']') {
                    break;
                }
                *i += 1;
            }
            (*i > start).then_some(start..*i)
        }
    }
}

/// Locates the exact byte range of a unique, unescaped top-level JSON object field's value.
/// Returns `None` if any top-level key contains escapes, if `target_key` appears more than once,
/// or if the root is not a JSON object — allowing callers to fall back to full `serde_json::Value`.
fn find_top_level_value_range(body: &[u8], target_key: &[u8]) -> Option<Range<usize>> {
    let mut i = 0;
    skip_json_ws(body, &mut i);
    if body.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;
    let mut found: Option<Range<usize>> = None;

    loop {
        skip_json_ws(body, &mut i);
        match *body.get(i)? {
            b'}' => return found,
            b'"' => {
                let (ks, ke, key_escaped) = scan_json_string(body, &mut i)?;
                if key_escaped {
                    return None;
                }
                skip_json_ws(body, &mut i);
                if body.get(i) != Some(&b':') {
                    return None;
                }
                i += 1;
                let value_range = skip_json_value(body, &mut i)?;
                if &body[ks + 1..ke - 1] == target_key {
                    if found.is_some() {
                        // Duplicate top-level key: fall back to full Value rewrite.
                        return None;
                    }
                    found = Some(value_range);
                }
                skip_json_ws(body, &mut i);
                match *body.get(i)? {
                    b',' => i += 1,
                    b'}' => return found,
                    _ => return None,
                }
            }
            _ => return None,
        }
    }
}

fn rewrite_request_model(original_body: &Bytes, new_model: &str) -> Bytes {
    if let Some(range) = find_top_level_value_range(original_body, b"model")
        && original_body.get(range.start) == Some(&b'"')
    {
        let encoded = serde_json::to_string(new_model).expect("model name is JSON serializable");
        let mut out = BytesMut::with_capacity(original_body.len() - range.len() + encoded.len());
        out.extend_from_slice(&original_body[..range.start]);
        out.extend_from_slice(encoded.as_bytes());
        out.extend_from_slice(&original_body[range.end..]);
        return out.freeze();
    }
    if let Ok(mut rewritten) = serde_json::from_slice::<Value>(original_body) {
        rewritten["model"] = Value::String(new_model.to_owned());
        return Bytes::from(serde_json::to_vec(&rewritten).expect("request JSON is serializable"));
    }
    original_body.clone()
}

fn sanitize_alpha_search_body(mut parsed: Value) -> Bytes {
    if let Some(object) = parsed.as_object_mut() {
        object.remove("prompt_cache_key");
        object.remove("prompt_cache_retention");
    }
    Bytes::from(serde_json::to_vec(&parsed).expect("search JSON is serializable"))
}

#[allow(clippy::too_many_arguments)]
async fn proxy_inner(
    state: &AppState,
    snapshot: Arc<ConfigSnapshot>,
    endpoint: ProxyEndpoint,
    query: Option<&str>,
    headers: HeaderMap,
    original_body: Bytes,
    model: String,
    stream_requested: bool,
    session_keys: Vec<String>,
    mut record: TrackedRequest,
) -> Response {
    let config = &snapshot.config;
    record.set_phase("routing");
    let mut candidates = Vec::new();

    if endpoint == ProxyEndpoint::AlphaSearch {
        let sticky = state
            .runtime
            .sticky_provider(&session_keys, config.session_affinity.ttl_seconds)
            .await;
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
        candidates = ranked_candidates_with_sticky(
            state,
            config,
            &model,
            &session_keys,
            config.session_affinity.ttl_seconds,
            false,
        )
        .await;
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
            if endpoint == ProxyEndpoint::Responses {
                state
                    .runtime
                    .begin_provider_attempt(
                        &provider.id,
                        &session_keys,
                        config.session_affinity.ttl_seconds,
                    )
                    .await;
            } else {
                state.runtime.provider_attempt(&provider.id).await;
            }
            let started = Instant::now();

            let target_result = match endpoint {
                ProxyEndpoint::Responses => provider.responses_url(),
                ProxyEndpoint::AlphaSearch => provider.alpha_search_url(),
            };
            let mut target = match target_result {
                Ok(url) => url,
                Err(error) => {
                    return fail_provider_config_attempt(
                        record,
                        &provider.id,
                        provider_attempt,
                        total_attempts,
                        started,
                        &format!("提供商地址无效: {error}"),
                    );
                }
            };
            if let Some(query) = query {
                target.set_query(Some(query));
            }

            let client = match snapshot.clients.get(&provider.id).cloned() {
                Some(client) => client,
                None => {
                    return fail_provider_config_attempt(
                        record,
                        &provider.id,
                        provider_attempt,
                        total_attempts,
                        started,
                        "提供商 HTTP Client 不存在",
                    );
                }
            };

            let mut upstream_headers = filtered_request_headers(&headers);
            let authorization = match HeaderValue::from_str(&format!("Bearer {}", provider.api_key))
            {
                Ok(value) => value,
                Err(_) => {
                    return fail_provider_config_attempt(
                        record,
                        &provider.id,
                        provider_attempt,
                        total_attempts,
                        started,
                        "提供商 API Key 无法写入请求头",
                    );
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
                rewrite_request_model(&original_body, &candidate.upstream_model)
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
                    match apply_attempt_failure(
                        state,
                        &mut record,
                        &provider.id,
                        provider_attempt,
                        None,
                        error_kind,
                        message,
                        latency_ms,
                        &action,
                        buffered,
                    )
                    .await
                    {
                        FailureControl::Retry => continue,
                        FailureControl::NextProvider(buffered) => {
                            last_failure = Some(buffered);
                            break;
                        }
                        FailureControl::Return(buffered) => {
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
                let (initial_chunks, first_output_timeout, preflight_decoder) = if endpoint
                    == ProxyEndpoint::Responses
                    && stream_requested
                    && config.responses.retry_before_output
                {
                    match preflight_response(&mut upstream, &content_codings, output_timeout).await
                    {
                        StreamPreflight::Ready {
                            chunks,
                            output_started,
                            decoder,
                        } => (
                            chunks,
                            (!output_started).then(|| {
                                Duration::from_secs(provider.timeout_seconds)
                                    .saturating_sub(started.elapsed())
                            }),
                            decoder,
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
                            if kind == "response"
                                && matches!(&action, RuleAction::PassThrough { .. })
                            {
                                return stream_response(
                                    upstream,
                                    chunks,
                                    None,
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
                                message.clone(),
                                provider.id.clone(),
                                total_attempts,
                            );
                            match apply_attempt_failure(
                                state,
                                &mut record,
                                &provider.id,
                                provider_attempt,
                                Some(status.as_u16()),
                                kind,
                                message,
                                latency_ms,
                                &action,
                                buffered,
                            )
                            .await
                            {
                                FailureControl::Retry => continue,
                                FailureControl::NextProvider(buffered) => {
                                    last_failure = Some(buffered);
                                    break;
                                }
                                FailureControl::Return(buffered) => {
                                    return finish_failed_buffered(
                                        record,
                                        buffered.into_response(),
                                    );
                                }
                            }
                        }
                    }
                } else if endpoint == ProxyEndpoint::Responses {
                    (Vec::new(), Some(output_timeout), None)
                } else {
                    (Vec::new(), None, None)
                };
                return stream_response(
                    upstream,
                    initial_chunks,
                    preflight_decoder,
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
                    if endpoint == ProxyEndpoint::AlphaSearch {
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
                    let facts = FailureFacts {
                        provider_id: &provider.id,
                        provider_name: provider.display_name(),
                        provider_base_url: &provider.base_url,
                        provider_priority: provider.priority,
                        model: &model,
                        stream: stream_requested,
                        attempt: provider_attempt,
                        status: Some(status.as_u16()),
                        error_kind,
                        error_code: None,
                        error_type: None,
                        error_message: Some(&message),
                        http_body: None,
                        headers: Some(&response_headers),
                    };
                    let action = first_action(&config.rules, &facts);
                    match apply_attempt_failure(
                        state,
                        &mut record,
                        &provider.id,
                        provider_attempt,
                        Some(status.as_u16()),
                        error_kind,
                        message,
                        latency_ms,
                        &action,
                        buffered,
                    )
                    .await
                    {
                        FailureControl::Retry => continue,
                        FailureControl::NextProvider(buffered) => {
                            last_failure = Some(buffered);
                            break;
                        }
                        FailureControl::Return(buffered) => {
                            return finish_buffered(record, buffered.into_response());
                        }
                    }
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
            match apply_attempt_failure(
                state,
                &mut record,
                &provider.id,
                provider_attempt,
                Some(status.as_u16()),
                "http",
                message,
                latency_ms,
                &action,
                buffered,
            )
            .await
            {
                FailureControl::Retry => {}
                FailureControl::NextProvider(buffered) => {
                    last_failure = Some(buffered);
                    break;
                }
                FailureControl::Return(buffered) => {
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

enum FailureControl {
    Retry,
    NextProvider(BufferedResponse),
    Return(BufferedResponse),
}

async fn read_client_request_body(
    body: Body,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, (StatusCode, &'static str, String)> {
    match tokio::time::timeout(timeout, to_bytes(body, max_bytes)).await {
        Ok(Ok(body)) => Ok(body),
        Ok(Err(error)) => {
            let limit_exceeded = StdError::source(&error)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
            if limit_exceeded {
                Err((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "body_limit",
                    format!("请求体超过配置上限（{max_bytes} 字节）"),
                ))
            } else {
                Err((
                    StatusCode::BAD_REQUEST,
                    "body",
                    format!("读取请求体失败: {}", compact_error(&error.to_string())),
                ))
            }
        }
        Err(_) => Err((
            StatusCode::REQUEST_TIMEOUT,
            "body_timeout",
            "读取客户端请求体超时".to_owned(),
        )),
    }
}

fn fail_provider_config_attempt(
    mut record: TrackedRequest,
    provider_id: &str,
    provider_attempt: u32,
    total_attempts: usize,
    started: Instant,
    message: &str,
) -> Response {
    record.push_attempt(AttemptRecord::new(
        provider_id,
        provider_attempt,
        "pass_through",
        Some(StatusCode::BAD_GATEWAY.as_u16()),
        Some("config"),
        elapsed_ms(started),
    ));
    record.set_provider(Some(provider_id));
    let response = gateway_error(
        StatusCode::BAD_GATEWAY,
        message,
        Some(provider_id),
        total_attempts,
    );
    finish_buffered(record, response)
}

#[allow(clippy::too_many_arguments)]
async fn apply_attempt_failure(
    state: &AppState,
    record: &mut TrackedRequest,
    provider_id: &str,
    provider_attempt: u32,
    status: Option<u16>,
    error_kind: &'static str,
    message: String,
    latency_ms: u64,
    action: &RuleAction,
    buffered: BufferedResponse,
) -> FailureControl {
    match failure_disposition(action, provider_attempt) {
        FailureDisposition::Retry { interval } => {
            state.runtime.provider_short_retry(provider_id).await;
            record.push_attempt(AttemptRecord::new(
                provider_id,
                provider_attempt,
                "short_retry",
                status,
                Some(error_kind),
                latency_ms,
            ));
            record.set_phase("retry_wait");
            tokio::time::sleep(interval).await;
            FailureControl::Retry
        }
        FailureDisposition::LongFailure { duration_seconds } => {
            record.push_attempt(AttemptRecord::new(
                provider_id,
                provider_attempt,
                if duration_seconds > 0 {
                    "long_failure"
                } else {
                    "skip_provider"
                },
                status,
                Some(error_kind),
                latency_ms,
            ));
            if duration_seconds > 0 {
                state
                    .runtime
                    .mark_long_failure(provider_id, duration_seconds, message)
                    .await;
            }
            FailureControl::NextProvider(buffered)
        }
        FailureDisposition::PassThrough {
            long_failure_seconds,
        } => {
            record.push_attempt(AttemptRecord::new(
                provider_id,
                provider_attempt,
                "pass_through",
                status,
                Some(error_kind),
                latency_ms,
            ));
            if let Some(duration_seconds) = long_failure_seconds {
                state
                    .runtime
                    .mark_long_failure(provider_id, duration_seconds, message)
                    .await;
            }
            record.set_provider(Some(provider_id));
            FailureControl::Return(buffered)
        }
    }
}

struct PreflightDecoderState {
    encoded_writer: ChunkQueueWriter,
    reader: BoxAsyncRead,
    buffer: BytesMut,
    decoded_chunks: Vec<Bytes>,
    upstream_ended: bool,
}

enum StreamPreflight {
    Ready {
        chunks: Vec<Bytes>,
        output_started: bool,
        decoder: Option<PreflightDecoderState>,
    },
    Failed {
        chunks: Vec<Bytes>,
        observed: Bytes,
        kind: &'static str,
        error: ErrorInfo,
    },
}

fn preflight_failed(
    chunks: Vec<Bytes>,
    observed: BytesMut,
    kind: &'static str,
    message: String,
) -> StreamPreflight {
    StreamPreflight::Failed {
        chunks,
        observed: observed.freeze(),
        kind,
        error: ErrorInfo {
            message: Some(message),
            ..ErrorInfo::default()
        },
    }
}

fn inspect_preflight_chunk(
    scanner: &mut BootstrapSseScanner,
    observed: &mut BytesMut,
    chunk: &[u8],
    limit: usize,
) -> Option<Result<bool, ErrorInfo>> {
    observed.extend_from_slice(chunk);
    match scanner.push(chunk) {
        Some(Ok(())) => Some(Ok(true)),
        Some(Err(error)) => Some(Err(error)),
        None if observed.len() < limit => None,
        None => Some(Ok(false)),
    }
}

fn finalize_preflight_eof(
    scanner: &mut BootstrapSseScanner,
    chunks: Vec<Bytes>,
    observed: BytesMut,
    decoder: Option<PreflightDecoderState>,
) -> StreamPreflight {
    match scanner
        .finish()
        .or_else(|| inspect_bootstrap_event(&observed))
    {
        Some(Ok(())) => StreamPreflight::Ready {
            chunks,
            output_started: true,
            decoder,
        },
        Some(Err(error)) => StreamPreflight::Failed {
            chunks,
            observed: observed.freeze(),
            kind: "response",
            error,
        },
        None => preflight_failed(
            chunks,
            observed,
            "premature_eof",
            "上游 SSE 在首次实际输出前结束".to_owned(),
        ),
    }
}

fn poll_one_decoded(
    reader: &mut BoxAsyncRead,
    buffer: &mut BytesMut,
) -> Result<Option<Bytes>, String> {
    if buffer.capacity() == 0 {
        buffer.reserve(16 * 1024);
    }
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let fut = std::pin::pin!(reader.read_buf(buffer));
    match fut.poll(&mut cx) {
        Poll::Ready(Ok(0)) | Poll::Pending => Ok(None),
        Poll::Ready(Ok(_)) => Ok(Some(buffer.split().freeze())),
        Poll::Ready(Err(error)) => Err(compact_error(&error.to_string())),
    }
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
                    return preflight_failed(
                        chunks,
                        observed,
                        "timeout",
                        "等待上游首次实际输出超时".to_owned(),
                    );
                }
            };
            match item {
                Ok(Some(chunk)) => {
                    let decision =
                        inspect_preflight_chunk(&mut scanner, &mut observed, &chunk, LIMIT);
                    chunks.push(chunk);
                    match decision {
                        Some(Ok(output_started)) => {
                            return StreamPreflight::Ready {
                                chunks,
                                output_started,
                                decoder: None,
                            };
                        }
                        Some(Err(error)) => {
                            return StreamPreflight::Failed {
                                chunks,
                                observed: observed.freeze(),
                                kind: "response",
                                error,
                            };
                        }
                        None => {}
                    }
                }
                Ok(None) => return finalize_preflight_eof(&mut scanner, chunks, observed, None),
                Err(error) => {
                    let kind = if error.is_timeout() {
                        "timeout"
                    } else {
                        "network"
                    };
                    return preflight_failed(
                        chunks,
                        observed,
                        kind,
                        compact_error(&error.to_string()),
                    );
                }
            }
        }
    }

    // Drive incremental decoding inline without spawning a throwaway task; hand off the
    // initialized decoder and already-decoded prefix straight to `stream_response` on Ready.
    let (encoded_writer, encoded_reader) = chunk_queue(usize::MAX);
    let mut reader = decoded_buf_reader(encoded_reader, content_codings);
    let mut buffer = BytesMut::with_capacity(16 * 1024);
    let mut decoded_chunks = Vec::new();
    let mut encoded_bytes = 0usize;

    loop {
        let item = match tokio::time::timeout_at(deadline, upstream.chunk()).await {
            Ok(item) => item,
            Err(_) => {
                return preflight_failed(
                    chunks,
                    observed,
                    "timeout",
                    "等待上游首次实际输出超时".to_owned(),
                );
            }
        };
        match item {
            Ok(Some(chunk)) => {
                encoded_bytes = encoded_bytes.saturating_add(chunk.len());
                chunks.push(chunk.clone());
                if !chunk.is_empty() {
                    let _ = encoded_writer.try_push(Ok(chunk));
                }
                loop {
                    match poll_one_decoded(&mut reader, &mut buffer) {
                        Ok(Some(decoded)) => {
                            let decision = inspect_preflight_chunk(
                                &mut scanner,
                                &mut observed,
                                &decoded,
                                LIMIT,
                            );
                            decoded_chunks.push(decoded);
                            match decision {
                                Some(Ok(output_started)) => {
                                    encoded_writer.set_capacity(8);
                                    return StreamPreflight::Ready {
                                        chunks,
                                        output_started,
                                        decoder: Some(PreflightDecoderState {
                                            encoded_writer,
                                            reader,
                                            buffer,
                                            decoded_chunks,
                                            upstream_ended: false,
                                        }),
                                    };
                                }
                                Some(Err(error)) => {
                                    return StreamPreflight::Failed {
                                        chunks,
                                        observed: observed.freeze(),
                                        kind: "response",
                                        error,
                                    };
                                }
                                None => {}
                            }
                        }
                        Ok(None) => break,
                        Err(message) => return preflight_failed(chunks, observed, "body", message),
                    }
                }
                if encoded_bytes > LIMIT {
                    encoded_writer.set_capacity(8);
                    return StreamPreflight::Ready {
                        chunks,
                        output_started: false,
                        decoder: Some(PreflightDecoderState {
                            encoded_writer,
                            reader,
                            buffer,
                            decoded_chunks,
                            upstream_ended: false,
                        }),
                    };
                }
            }
            Ok(None) => {
                encoded_writer.close();
                loop {
                    match poll_one_decoded(&mut reader, &mut buffer) {
                        Ok(Some(decoded)) => {
                            let decision = inspect_preflight_chunk(
                                &mut scanner,
                                &mut observed,
                                &decoded,
                                LIMIT,
                            );
                            decoded_chunks.push(decoded);
                            match decision {
                                Some(Ok(output_started)) => {
                                    encoded_writer.set_capacity(8);
                                    return StreamPreflight::Ready {
                                        chunks,
                                        output_started,
                                        decoder: Some(PreflightDecoderState {
                                            encoded_writer,
                                            reader,
                                            buffer,
                                            decoded_chunks,
                                            upstream_ended: true,
                                        }),
                                    };
                                }
                                Some(Err(error)) => {
                                    return StreamPreflight::Failed {
                                        chunks,
                                        observed: observed.freeze(),
                                        kind: "response",
                                        error,
                                    };
                                }
                                None => {}
                            }
                        }
                        Ok(None) => break,
                        Err(message) => return preflight_failed(chunks, observed, "body", message),
                    }
                }
                encoded_writer.set_capacity(8);
                return finalize_preflight_eof(
                    &mut scanner,
                    chunks,
                    observed,
                    Some(PreflightDecoderState {
                        encoded_writer,
                        reader,
                        buffer,
                        decoded_chunks,
                        upstream_ended: true,
                    }),
                );
            }
            Err(error) => {
                let kind = if error.is_timeout() {
                    "timeout"
                } else {
                    "network"
                };
                return preflight_failed(chunks, observed, kind, compact_error(&error.to_string()));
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
        if !self.line.is_empty()
            && let Some(result) = self.finish_line()
        {
            return Some(result);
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
    saw_sse_data: bool,
    previous_was_cr: bool,
    completed: bool,
    completed_at_ms: Option<u64>,
    output_started: bool,
    failure: Option<ErrorInfo>,
    usage: TokenUsage,
    response_id: Option<String>,
}

#[inline]
fn trim_leading_sse_ws(mut line: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = line.split_first() {
        if matches!(first, b' ' | b'\t') {
            line = rest;
        } else {
            break;
        }
    }
    line
}

impl ResponseSseScanner {
    fn push(&mut self, bytes: &[u8], at_ms: u64) {
        const DATA_PREFIX: &[u8] = b"data:";
        let mut i = 0;
        while i < bytes.len() {
            if self.previous_was_cr {
                self.previous_was_cr = false;
                if bytes[i] == b'\n' {
                    i += 1;
                    continue;
                }
            }

            // Fast path: clean start of an SSE line with no buffered event data yet.
            // Scans line boundaries with SIMD `memchr2`, skips non-`data:` lines in O(1),
            // and processes single-line complete events (`data: ...\n\n` / `\r\n\r\n`)
            // completely zero-copy without allocating or touching `self.data`.
            if !self.line_has_content
                && !self.event_has_data
                && self.line_state == SseLineState::Prefix
                && self.line_prefix_index == 0
                && let Some(nl_rel) = memchr::memchr2(b'\n', b'\r', &bytes[i..])
            {
                let line = &bytes[i..i + nl_rel];
                let delim = bytes[i + nl_rel];
                let mut next = i + nl_rel + 1;
                if delim == b'\r' {
                    if next < bytes.len() {
                        if bytes[next] == b'\n' {
                            next += 1;
                        }
                    } else {
                        self.previous_was_cr = true;
                    }
                }

                if line.is_empty() {
                    i = next;
                    continue;
                }

                let trimmed = trim_leading_sse_ws(line);
                if let Some(after_prefix) = trimmed.strip_prefix(DATA_PREFIX) {
                    self.saw_sse_data = true;
                    let payload = after_prefix.strip_prefix(b" ").unwrap_or(after_prefix);
                    if !self.previous_was_cr && next < bytes.len() {
                        let next_byte = bytes[next];
                        if next_byte == b'\n' || next_byte == b'\r' {
                            let mut after_blank = next + 1;
                            if next_byte == b'\r' {
                                if after_blank < bytes.len() {
                                    if bytes[after_blank] == b'\n' {
                                        after_blank += 1;
                                    }
                                } else {
                                    self.previous_was_cr = true;
                                }
                            }
                            self.process_single_line_event(payload, at_ms);
                            i = after_blank;
                            continue;
                        }
                    }
                    self.event_has_data = true;
                    self.push_data_slice(payload);
                }
                i = next;
                continue;
            }

            // General slice-based path for partial lines across chunk boundaries,
            // multi-line `data:` events, or continuing mid-line state.
            let seg_end = match memchr::memchr2(b'\n', b'\r', &bytes[i..]) {
                Some(rel) => i + rel,
                None => bytes.len(),
            };
            let seg = &bytes[i..seg_end];
            if !seg.is_empty() {
                self.line_has_content = true;
                match self.line_state {
                    SseLineState::Ignore => {}
                    SseLineState::Payload => {
                        let mut payload = seg;
                        if self.skip_payload_space {
                            self.skip_payload_space = false;
                            if let Some(rest) = payload.strip_prefix(b" ") {
                                payload = rest;
                            }
                        }
                        if !payload.is_empty() {
                            self.push_data_slice(payload);
                        }
                    }
                    SseLineState::Prefix => {
                        let mut pos = 0;
                        if self.line_prefix_index == 0 {
                            while pos < seg.len() && matches!(seg[pos], b' ' | b'\t') {
                                pos += 1;
                            }
                        }
                        while pos < seg.len() && self.line_state == SseLineState::Prefix {
                            if DATA_PREFIX[self.line_prefix_index] == seg[pos] {
                                self.line_prefix_index += 1;
                                pos += 1;
                                if self.line_prefix_index == DATA_PREFIX.len() {
                                    self.line_state = SseLineState::Payload;
                                    self.skip_payload_space = true;
                                    if self.event_has_data {
                                        self.push_data_slice(b"\n");
                                    }
                                    self.event_has_data = true;
                                    self.saw_sse_data = true;
                                }
                            } else {
                                self.line_state = SseLineState::Ignore;
                                break;
                            }
                        }
                        if self.line_state == SseLineState::Payload && pos < seg.len() {
                            let mut payload = &seg[pos..];
                            if self.skip_payload_space {
                                self.skip_payload_space = false;
                                if let Some(rest) = payload.strip_prefix(b" ") {
                                    payload = rest;
                                }
                            }
                            if !payload.is_empty() {
                                self.push_data_slice(payload);
                            }
                        }
                    }
                }
            }

            if seg_end < bytes.len() {
                let delim = bytes[seg_end];
                self.finish_line(at_ms);
                i = seg_end + 1;
                if delim == b'\r' {
                    if i < bytes.len() {
                        if bytes[i] == b'\n' {
                            i += 1;
                        }
                    } else {
                        self.previous_was_cr = true;
                    }
                }
            } else {
                break;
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

    fn push_data_slice(&mut self, slice: &[u8]) {
        if slice.is_empty() {
            return;
        }
        if self.event_type.is_none() {
            self.event_type = self.json.push_slice(slice);
        } else {
            let _ = self.json.push_slice(slice);
        }
        if !self.event_overflow {
            let remaining = MAX_DECODED_ERROR_BYTES.saturating_sub(self.data.len());
            if slice.len() <= remaining {
                self.data.extend_from_slice(slice);
            } else {
                self.data.extend_from_slice(&slice[..remaining]);
                self.event_overflow = true;
            }
        }
    }

    #[inline]
    fn process_single_line_event(&mut self, payload: &[u8], at_ms: u64) {
        if payload == b"[DONE]" {
            self.output_started = true;
            return;
        }
        let overflow = payload.len() > MAX_DECODED_ERROR_BYTES;
        let event_type = self.json.push_slice(payload);
        self.finish_event_slice(payload, overflow, event_type, at_ms);
        self.json.reset();
    }

    fn finish_event(&mut self, at_ms: u64) {
        if !self.event_has_data {
            return;
        }
        let mut data = std::mem::take(&mut self.data);
        let overflow = self.event_overflow;
        let event_type = self.event_type;
        self.finish_event_slice(&data, overflow, event_type, at_ms);
        data.clear();
        self.data = data;
        self.json.reset();
        self.event_type = None;
        self.event_overflow = false;
        self.event_has_data = false;
    }

    fn finish_event_slice(
        &mut self,
        payload: &[u8],
        overflow: bool,
        event_type: Option<&'static str>,
        at_ms: u64,
    ) {
        if !overflow && payload == b"[DONE]" {
            self.output_started = true;
            return;
        }
        // Fast path: 95%+ of SSE frames are incremental output deltas with no usage, no terminal
        // status, no error, and no escaped keys. Skip full serde_json::Value DOM allocation.
        if !overflow && self.json.can_skip_full_parse(self.response_id.is_some()) {
            self.output_started = true;
            return;
        }
        let value = (!overflow)
            .then(|| serde_json::from_slice::<Value>(payload).ok())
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
            .unwrap_or_else(|| ResponseEventKind::from_type(event_type));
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
    match sender.try_send(item) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Closed(_)) => false,
        Err(mpsc::error::TrySendError::Full(item)) => matches!(
            tokio::time::timeout(timeout, sender.send(item)).await,
            Ok(Ok(()))
        ),
    }
}

async fn forward_chunk_to_downstream(
    sender: &mpsc::Sender<Result<Bytes, IoError>>,
    chunk: Bytes,
    timeout: Duration,
    trace: Option<&mut StreamChunkCollector>,
    stage: &'static str,
    chunk_at_ms: u64,
    downstream_output_started: &mut bool,
) -> bool {
    let chunk_bytes = chunk.len();
    if let Some(trace) = trace {
        let sent = send_body_with_timeout(sender, Ok(chunk.clone()), timeout).await;
        if sent {
            *downstream_output_started = true;
        }
        trace.record(
            stage,
            chunk_at_ms,
            chunk_bytes,
            &chunk,
            if sent { "sent" } else { "closed" },
        );
        sent
    } else {
        let sent = send_body_with_timeout(sender, Ok(chunk), timeout).await;
        if sent {
            *downstream_output_started = true;
        }
        sent
    }
}

async fn next_plain_stream_item<S>(
    stream: &mut S,
    mut sleep: Pin<&mut tokio::time::Sleep>,
    last_activity: &mut tokio::time::Instant,
    output_started: bool,
    first_output_deadline: Option<tokio::time::Instant>,
    idle_timeout: Duration,
) -> Result<Option<Result<Bytes, reqwest::Error>>, &'static str>
where
    S: Stream<Item = Result<Bytes, reqwest::Error>> + Unpin,
{
    loop {
        tokio::select! {
            biased;
            item = stream.next() => {
                if let Some(Ok(chunk)) = item.as_ref()
                    && !chunk.is_empty() {
                        *last_activity = tokio::time::Instant::now();
                    }
                return Ok(item);
            }
            () = &mut sleep => {
                let now = tokio::time::Instant::now();
                if !output_started
                    && let Some(deadline) = first_output_deadline {
                        if now >= deadline {
                            return Err("等待上游首次实际输出超时");
                        }
                        sleep.as_mut().reset(deadline);
                        continue;
                    }
                let target = *last_activity + idle_timeout;
                if now >= target {
                    return Err("上游响应流静默超时");
                }
                sleep.as_mut().reset(target);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn stream_response(
    upstream: reqwest::Response,
    initial_chunks: Vec<Bytes>,
    preflight_decoder: Option<PreflightDecoderState>,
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
    let (stream_initial_chunks, passthrough_initial_chunks) = if preflight_decoder.is_some() {
        (Vec::new(), initial_chunks)
    } else {
        (initial_chunks, Vec::new())
    };
    let mut stream = stream::iter(
        stream_initial_chunks
            .into_iter()
            .map(Ok::<Bytes, reqwest::Error>),
    )
    .chain(upstream.bytes_stream());
    // Intentional 3-task streaming boundary:
    //   upstream hyper H1 client (`body::chan`) -> `stream_response` -> downstream hyper H1 server (`mpsc(8)`).
    // Keeping `stream_response` as a spawned async task preserves clear timeout, error attribution,
    // and RAII cancellation semantics without hand-rolling a `Pin + Poll` `http_body::Body` state
    // machine, and avoids artificial batching delay on live SSE tokens.
    // Measured trade-off (see `docs/BENCHMARK.md`): under synthetic zero-gap tiny-chunk loopback
    // bursts (e.g. 222 x ~42B flushed zstd chunks once concurrency exceeds core count), task handoffs
    // make downstream `poll_frame` return `Poll::Pending` after single chunks, preventing hyper's
    // opportunistic `WriteBuf` coalescing (`MAX_BUF_LIST_BUFFERS = 16`) and driving `writev` toward
    // ~1 syscall/chunk. In production LLM streams, tokens arrive tens of ms apart and flush 1-by-1 anyway.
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
                bound_response_id: None,
            };
            let started_tokio = tokio::time::Instant::from_std(started);
            let captured = if content_codings.is_empty() {
                let mut capture = UsageCapture::new(is_sse);
                let mut last_activity = tokio::time::Instant::now();
                let initial_deadline =
                    first_output_deadline.unwrap_or_else(|| last_activity + idle_timeout);
                let idle_sleep = tokio::time::sleep_until(initial_deadline);
                tokio::pin!(idle_sleep);
                loop {
                    let item = match next_plain_stream_item(
                        &mut stream,
                        idle_sleep.as_mut(),
                        &mut last_activity,
                        capture.output_started,
                        first_output_deadline,
                        idle_timeout,
                    )
                    .await
                    {
                        Ok(item) => item,
                        Err(timeout_message) => {
                            let message = timeout_message.to_owned();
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
                    };
                    let Some(item) = item else { break };
                    match item {
                        Ok(chunk) => {
                            if chunk.is_empty() {
                                if let Some(trace) = stream_trace.as_mut() {
                                    trace.chunks.record(
                                        "upstream_to_downstream",
                                        elapsed_ms(started),
                                        0,
                                        &[],
                                        "ignored_empty",
                                    );
                                }
                                continue;
                            }
                            let chunk_at_ms = last_activity
                                .saturating_duration_since(started_tokio)
                                .as_millis()
                                .min(u128::from(u64::MAX))
                                as u64;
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
                            let sent = forward_chunk_to_downstream(
                                &sender,
                                chunk,
                                idle_timeout,
                                stream_trace.as_mut().map(|trace| &mut trace.chunks),
                                "upstream_to_downstream",
                                chunk_at_ms,
                                &mut downstream_output_started,
                            )
                            .await;
                            if !sent {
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
                let (encoded_writer, decode_reader, decode_buffer, preflight_decoded, preflight_eof) =
                    if let Some(preflight) = preflight_decoder {
                        (
                            preflight.encoded_writer,
                            preflight.reader,
                            preflight.buffer,
                            preflight.decoded_chunks,
                            preflight.upstream_ended,
                        )
                    } else {
                        let (writer, reader) = chunk_queue(8);
                        (
                            writer,
                            decoded_buf_reader(reader, &content_codings),
                            BytesMut::with_capacity(16 * 1024),
                            Vec::new(),
                            false,
                        )
                    };
                let decoded_output = (!preserve_content_encoding).then(|| sender.clone());
                let decoded_trace = stream_trace
                    .as_ref()
                    .map(|_| StreamChunkCollector::new(is_sse));
                let mut decode_future = Box::pin(decode_response_stream(
                    decode_reader,
                    decode_buffer,
                    preflight_decoded,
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
                let mut last_activity = tokio::time::Instant::now();
                let idle_sleep = tokio::time::sleep_until(last_activity + idle_timeout);
                tokio::pin!(idle_sleep);

                if preserve_content_encoding && !passthrough_initial_chunks.is_empty() {
                    let preflight_at_ms = elapsed_ms(started);
                    for chunk in passthrough_initial_chunks {
                        if chunk.is_empty() {
                            continue;
                        }
                        let chunk_bytes = chunk.len();
                        let sent = send_body_with_timeout(&sender, Ok(chunk), idle_timeout).await;
                        if sent {
                            downstream_output_started = true;
                            if let Some(trace) = stream_trace.as_mut() {
                                trace.chunks.record(
                                    "upstream_encoded",
                                    preflight_at_ms,
                                    chunk_bytes,
                                    &[],
                                    "sent",
                                );
                            }
                        } else {
                            if let Some(trace) = stream_trace.as_mut() {
                                trace.chunks.record(
                                    "upstream_encoded",
                                    preflight_at_ms,
                                    chunk_bytes,
                                    &[],
                                    "closed",
                                );
                            }
                            client_closed = true;
                            break;
                        }
                    }
                }

                if !client_closed && !preflight_eof {
                loop {
                    let item = loop {
                        tokio::select! {
                            biased;
                            outcome = &mut decode_future => {
                                early_decode_outcome = Some(outcome);
                                break Ok(None);
                            }
                            item = stream.next() => {
                                if let Some(Ok(chunk)) = item.as_ref()
                                    && !chunk.is_empty() {
                                        last_activity = tokio::time::Instant::now();
                                    }
                                break Ok(item);
                            }
                            () = &mut idle_sleep => {
                                let now = tokio::time::Instant::now();
                                let target = last_activity + idle_timeout;
                                if now >= target {
                                    break Err(());
                                }
                                idle_sleep.as_mut().reset(target);
                            }
                        }
                    };
                    let item = match item {
                        Ok(item) => item,
                        Err(()) => {
                            let message = "上游响应流静默超时".to_owned();
                            failure = Some(("timeout", message.clone()));
                            let _ = encoded_writer.try_push(Err(IoError::other(message)));
                            break;
                        }
                    };
                    if early_decode_outcome.is_some() {
                        break;
                    }
                    let Some(item) = item else { break };
                    match item {
                        Ok(chunk) => {
                            let chunk_bytes = chunk.len();
                            if chunk.is_empty() {
                                if let Some(trace) = stream_trace.as_mut() {
                                    trace.chunks.record(
                                        "upstream_encoded",
                                        elapsed_ms(started),
                                        0,
                                        &[],
                                        "ignored_empty",
                                    );
                                }
                                continue;
                            }
                            let chunk_at_ms = last_activity
                                .saturating_duration_since(started_tokio)
                                .as_millis()
                                .min(u128::from(u64::MAX))
                                as u64;
                            match encoded_writer.try_push(Ok(chunk.clone())) {
                                Ok(()) => {}
                                Err(ChunkPushError::Closed) => {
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
                                Err(ChunkPushError::Full(item)) => {
                                    let mut pending_item = Some(item);
                                    let sent = tokio::time::timeout(
                                        idle_timeout,
                                        std::future::poll_fn(|cx| {
                                            if let Poll::Ready(outcome) =
                                                decode_future.as_mut().poll(cx)
                                            {
                                                return Poll::Ready(Ok(Some(outcome)));
                                            }
                                            if let Some(item) = pending_item.take() {
                                                match encoded_writer.try_push(item) {
                                                    Ok(()) => return Poll::Ready(Ok(None)),
                                                    Err(ChunkPushError::Closed) => {
                                                        return Poll::Ready(Err(()));
                                                    }
                                                    Err(ChunkPushError::Full(returned)) => {
                                                        pending_item = Some(returned);
                                                    }
                                                }
                                            }
                                            Poll::Pending
                                        }),
                                    )
                                    .await;
                                    match sent {
                                        Ok(Ok(None)) => {}
                                        Ok(Err(())) => {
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
                                        Ok(Ok(Some(outcome))) => {
                                            early_decode_outcome = Some(outcome);
                                            break;
                                        }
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
                            let _ = encoded_writer.try_push(Err(IoError::other(message.clone())));
                            break;
                        }
                    }
                }
                }
                drop(encoded_writer);

                let decode_outcome = match early_decode_outcome {
                    Some(outcome) => outcome,
                    None => (&mut decode_future).await,
                };
                drop(decode_future);
                let DecodedStreamOutcome {
                    captured,
                    client_closed: decoder_client_closed,
                    downstream_output_started: decoder_output_started,
                    downstream_error_sent,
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
                        failure = Some((kind, message));
                    }
                } else if decoder_client_closed && failure.is_none() {
                    client_closed = true;
                } else if decoder_stopped && failure.is_none() && !client_closed {
                    failure = Some(("body", "上游响应解码任务提前结束".to_owned()));
                }
                // Ensure upstream timeout/network/decode failures always signal an error frame to
                // the downstream body even when passthrough bypasses the decoder or try_send dropped
                // into a full channel.
                if let Some((_, message)) = failure.as_ref()
                    && !client_closed && !captured.completed && !downstream_error_sent {
                        let _ = send_body_with_timeout(
                            &sender,
                            Err(IoError::new(ErrorKind::InvalidData, message.clone())),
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
                    if (!is_sse
                        || !downstream_output_started
                        || config.responses.stream_error_marks_long_failure)
                        && let Some(duration_seconds) = long_failure_duration(&action) {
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
    downstream_error_sent: bool,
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
    bound_response_id: Option<String>,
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
        if self.committed {
            if self.manage_response_routing
                && let Some(response_id) = captured.response_id.as_deref()
                && self.bound_response_id.as_deref() != Some(response_id)
            {
                self.state
                    .runtime
                    .bind_response(response_id, self.provider_id, self.session_ttl_seconds)
                    .await;
                self.bound_response_id = Some(response_id.to_owned());
            }
            return;
        }
        self.committed = true;
        if self.manage_response_routing {
            self.bound_response_id = captured.response_id.clone();
        }
        let latency_ms = captured
            .completed_at_ms
            .unwrap_or_else(|| elapsed_ms(started));
        record.mark_success(self.status);
        self.state
            .runtime
            .commit_provider_success(
                self.provider_id,
                self.status,
                latency_ms,
                self.manage_response_routing,
                self.session_keys,
                captured.response_id.as_deref(),
                self.session_ttl_seconds,
            )
            .await;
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
    mut reader: BoxAsyncRead,
    mut buffer: BytesMut,
    initial_decoded: Vec<Bytes>,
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
    let mut capture = UsageCapture::new(is_sse);
    let mut client_closed = false;
    let mut downstream_output_started = false;
    let mut downstream_error_sent = false;
    let mut failure = None;

    for chunk in initial_decoded {
        if chunk.is_empty() {
            continue;
        }
        let chunk_at_ms = elapsed_ms(started);
        capture.push(&chunk, chunk_at_ms);
        if let Some(terminal) = capture.terminal_snapshot() {
            success_committer
                .commit_if_needed(record, &terminal, started)
                .await;
        }
        if let (Some(debug), Some(index)) = (record.debug_capture.as_mut(), debug_response_index) {
            debug.append_bytes(index, &chunk);
        }
        if let Some(sender) = output.as_mut() {
            let sent = forward_chunk_to_downstream(
                sender,
                chunk,
                downstream_timeout,
                stream_trace.as_mut(),
                "decoded_to_downstream",
                chunk_at_ms,
                &mut downstream_output_started,
            )
            .await;
            if !sent {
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

    while !client_closed {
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
                            downstream_error_sent = true;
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
                    let sent = forward_chunk_to_downstream(
                        sender,
                        chunk,
                        downstream_timeout,
                        stream_trace.as_mut(),
                        "decoded_to_downstream",
                        chunk_at_ms,
                        &mut downstream_output_started,
                    )
                    .await;
                    if !sent {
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
                if !capture.completed()
                    && let Some(sender) = output.as_mut()
                {
                    let _ = send_body_with_timeout(
                        sender,
                        Err(IoError::new(ErrorKind::InvalidData, message.clone())),
                        downstream_timeout,
                    )
                    .await;
                    downstream_error_sent = true;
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
        downstream_error_sent,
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
    bearer.or(api_key).is_some_and(|candidate| {
        keys.iter().fold(false, |matched, key| {
            matched | crate::management_auth::constant_time_eq(key.as_bytes(), candidate.as_bytes())
        })
    })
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

struct ChunkQueueState {
    queue: VecDeque<Result<Bytes, IoError>>,
    capacity: usize,
    writer_closed: bool,
    reader_closed: bool,
}

enum ChunkPushError {
    Full(Result<Bytes, IoError>),
    Closed,
}

struct ChunkQueueWriter {
    shared: Arc<StdMutex<ChunkQueueState>>,
}

struct ChunkQueueReader {
    shared: Arc<StdMutex<ChunkQueueState>>,
    current: Bytes,
}

fn chunk_queue(capacity: usize) -> (ChunkQueueWriter, ChunkQueueReader) {
    let shared = Arc::new(StdMutex::new(ChunkQueueState {
        queue: VecDeque::with_capacity(capacity.min(16)),
        capacity,
        writer_closed: false,
        reader_closed: false,
    }));
    (
        ChunkQueueWriter {
            shared: Arc::clone(&shared),
        },
        ChunkQueueReader {
            shared,
            current: Bytes::new(),
        },
    )
}

impl ChunkQueueWriter {
    fn try_push(&self, item: Result<Bytes, IoError>) -> Result<(), ChunkPushError> {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        if state.reader_closed {
            return Err(ChunkPushError::Closed);
        }
        if state.queue.len() >= state.capacity {
            return Err(ChunkPushError::Full(item));
        }
        state.queue.push_back(item);
        Ok(())
    }

    fn set_capacity(&self, capacity: usize) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        state.capacity = capacity;
    }

    fn close(&self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        state.writer_closed = true;
    }
}

impl Drop for ChunkQueueWriter {
    fn drop(&mut self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        state.writer_closed = true;
    }
}

impl Drop for ChunkQueueReader {
    fn drop(&mut self) {
        let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        state.reader_closed = true;
        state.queue.clear();
    }
}

impl AsyncBufRead for ChunkQueueReader {
    fn poll_fill_buf(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<&[u8], IoError>> {
        let this = self.get_mut();
        if !this.current.is_empty() {
            return Poll::Ready(Ok(&this.current));
        }
        let mut state = this.shared.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(item) = state.queue.pop_front() {
            match item {
                Ok(chunk) if chunk.is_empty() => continue,
                Ok(chunk) => {
                    this.current = chunk;
                    return Poll::Ready(Ok(&this.current));
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        if state.writer_closed {
            Poll::Ready(Ok(&[]))
        } else {
            Poll::Pending
        }
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        self.get_mut().current.advance(amt);
    }
}

impl AsyncRead for ChunkQueueReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), IoError>> {
        let available = match self.as_mut().poll_fill_buf(cx) {
            Poll::Ready(Ok(slice)) => slice,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Pending => return Poll::Pending,
        };
        let to_copy = available.len().min(buf.remaining());
        buf.put_slice(&available[..to_copy]);
        self.consume(to_copy);
        Poll::Ready(Ok(()))
    }
}

fn wrap_single_decoder<R>(reader: R, coding: ContentCoding) -> BoxAsyncRead
where
    R: AsyncBufRead + Send + Unpin + 'static,
{
    match coding {
        ContentCoding::Gzip => {
            let mut decoder = GzipDecoder::new(reader);
            decoder.multiple_members(true);
            Box::new(decoder)
        }
        ContentCoding::Deflate => {
            let mut decoder = ZlibDecoder::new(reader);
            decoder.multiple_members(true);
            Box::new(decoder)
        }
        ContentCoding::Brotli => Box::new(BrotliDecoder::new(reader)),
        ContentCoding::Zstd => {
            let mut decoder = ZstdDecoder::new(reader);
            decoder.multiple_members(true);
            Box::new(decoder)
        }
    }
}

fn decoded_buf_reader<R>(reader: R, codings: &[ContentCoding]) -> BoxAsyncRead
where
    R: AsyncBufRead + Send + Unpin + 'static,
{
    let mut iter = codings.iter().rev();
    let Some(first) = iter.next() else {
        return Box::new(reader);
    };
    let mut out = wrap_single_decoder(reader, *first);
    for coding in iter {
        let buffered = BufReader::with_capacity(32 * 1024, out);
        out = wrap_single_decoder(buffered, *coding);
    }
    out
}

pub(crate) fn decoded_reader<R>(reader: R, codings: &[ContentCoding]) -> BoxAsyncRead
where
    R: AsyncRead + Send + Unpin + 'static,
{
    let mut reader: BoxAsyncRead = Box::new(reader);
    for coding in codings.iter().rev() {
        let buffered = BufReader::with_capacity(32 * 1024, reader);
        reader = wrap_single_decoder(buffered, *coding);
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
    object_mask: u64,
    expect_key: bool,
    type_key: bool,
    expect_type_value: bool,
    saw_output_type: bool,
    saw_lifecycle_type: bool,
    saw_special_type: bool,
    saw_usage_key: bool,
    saw_id_key: bool,
    saw_escaped_key: bool,
    string: Option<JsonStringKind>,
    escaped: bool,
    token: JsonToken,
}

#[derive(Clone, Copy)]
enum JsonStringKind {
    Key { top_level: bool },
    TypeValue,
    Other,
}

#[derive(Default)]
struct JsonToken {
    bytes: [u8; 32],
    len: usize,
    overflow: bool,
    escaped: bool,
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
        let capture_events = self.capture_events;
        let mut record_event = |event: &'static str| {
            result.completed |= ResponseEventKind::from_type(Some(event)).is_terminal();
            if capture_events {
                if result.events.len() < STREAM_TRACE_EVENT_LIMIT {
                    result.events.push(event);
                } else {
                    result.omitted_events = result.omitted_events.saturating_add(1);
                }
            }
        };

        let mut i = 0;
        while i < bytes.len() {
            if self.previous_was_cr {
                self.previous_was_cr = false;
                if bytes[i] == b'\n' {
                    i += 1;
                    continue;
                }
            }
            let seg_end = match memchr::memchr2(b'\n', b'\r', &bytes[i..]) {
                Some(rel) => i + rel,
                None => bytes.len(),
            };
            let seg = &bytes[i..seg_end];
            if !seg.is_empty() {
                self.line_has_content = true;
                match self.line_state {
                    SseLineState::Ignore => {}
                    SseLineState::Payload => {
                        self.json.push_slice_with(seg, &mut record_event);
                    }
                    SseLineState::Prefix => {
                        let mut pos = 0;
                        if self.prefix_index == 0 {
                            while pos < seg.len() && matches!(seg[pos], b' ' | b'\t') {
                                pos += 1;
                            }
                        }
                        while pos < seg.len() && self.line_state == SseLineState::Prefix {
                            if DATA_PREFIX[self.prefix_index] == seg[pos] {
                                self.prefix_index += 1;
                                pos += 1;
                                if self.prefix_index == DATA_PREFIX.len() {
                                    self.line_state = SseLineState::Payload;
                                    if self.event_has_data {
                                        self.json.push_slice_with(b"\n", &mut record_event);
                                    }
                                    self.event_has_data = true;
                                }
                            } else {
                                self.line_state = SseLineState::Ignore;
                                break;
                            }
                        }
                        if self.line_state == SseLineState::Payload && pos < seg.len() {
                            self.json.push_slice_with(&seg[pos..], &mut record_event);
                        }
                    }
                }
            }
            if seg_end < bytes.len() {
                let delim = bytes[seg_end];
                self.finish_line();
                i = seg_end + 1;
                if delim == b'\r' {
                    if i < bytes.len() {
                        if bytes[i] == b'\n' {
                            i += 1;
                        }
                    } else {
                        self.previous_was_cr = true;
                    }
                }
            } else {
                break;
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
    #[inline]
    fn reset(&mut self) {
        self.depth = 0;
        self.object_mask = 0;
        self.expect_key = false;
        self.type_key = false;
        self.expect_type_value = false;
        self.saw_output_type = false;
        self.saw_lifecycle_type = false;
        self.saw_special_type = false;
        self.saw_usage_key = false;
        self.saw_id_key = false;
        self.saw_escaped_key = false;
        self.string = None;
        self.escaped = false;
        self.token.clear();
    }

    #[inline]
    fn can_skip_full_parse(&self, has_response_id: bool) -> bool {
        self.saw_output_type
            && !self.saw_special_type
            && !self.saw_lifecycle_type
            && !self.saw_usage_key
            && !self.saw_escaped_key
            && (has_response_id || !self.saw_id_key)
            && self.depth == 0
            && self.string.is_none()
    }

    #[inline]
    fn in_object(&self) -> bool {
        self.depth >= 1 && self.depth <= 64 && (self.object_mask & (1u64 << (self.depth - 1))) != 0
    }

    #[cfg(test)]
    fn push(&mut self, byte: u8) -> Option<&'static str> {
        self.push_slice(&[byte])
    }

    #[inline]
    fn push_slice(&mut self, bytes: &[u8]) -> Option<&'static str> {
        let mut first = None;
        self.push_slice_with(bytes, |event| {
            if first.is_none() {
                first = Some(event);
            }
        });
        first
    }

    fn push_slice_with<F: FnMut(&'static str)>(&mut self, bytes: &[u8], mut on_event: F) {
        let mut idx = 0;
        while idx < bytes.len() {
            if let Some(kind) = self.string {
                if self.escaped {
                    self.escaped = false;
                    self.token.mark_escaped();
                    idx += 1;
                    continue;
                }
                match memchr::memchr2(b'"', b'\\', &bytes[idx..]) {
                    None => {
                        if matches!(kind, JsonStringKind::Key { .. } | JsonStringKind::TypeValue) {
                            self.token.push_slice(&bytes[idx..]);
                        }
                        break;
                    }
                    Some(rel) => {
                        if rel > 0
                            && matches!(
                                kind,
                                JsonStringKind::Key { .. } | JsonStringKind::TypeValue
                            )
                        {
                            self.token.push_slice(&bytes[idx..idx + rel]);
                        }
                        if bytes[idx + rel] == b'\\' {
                            self.token.mark_escaped();
                            if idx + rel + 1 < bytes.len() {
                                idx += rel + 2;
                            } else {
                                self.escaped = true;
                                break;
                            }
                        } else {
                            idx += rel + 1;
                            self.string = None;
                            if let Some(event) = self.finish_buffered_string(kind) {
                                on_event(event);
                            }
                        }
                    }
                }
                continue;
            }

            match bytes[idx] {
                b'"' => {
                    let kind = if self.expect_key && self.depth <= 2 {
                        self.expect_key = false;
                        JsonStringKind::Key {
                            top_level: self.depth == 1,
                        }
                    } else if self.depth == 1 && self.expect_type_value {
                        self.expect_type_value = false;
                        JsonStringKind::TypeValue
                    } else {
                        self.expect_key = false;
                        JsonStringKind::Other
                    };
                    let start = idx + 1;
                    match kind {
                        JsonStringKind::Other => {
                            let mut pos = start;
                            loop {
                                match memchr::memchr2(b'"', b'\\', &bytes[pos..]) {
                                    None => {
                                        self.string = Some(JsonStringKind::Other);
                                        idx = bytes.len();
                                        break;
                                    }
                                    Some(rel) if bytes[pos + rel] == b'\\' => {
                                        if pos + rel + 1 < bytes.len() {
                                            pos += rel + 2;
                                        } else {
                                            self.string = Some(JsonStringKind::Other);
                                            self.escaped = true;
                                            idx = bytes.len();
                                            break;
                                        }
                                    }
                                    Some(rel) => {
                                        idx = pos + rel + 1;
                                        break;
                                    }
                                }
                            }
                        }
                        JsonStringKind::Key { top_level } => {
                            match memchr::memchr2(b'"', b'\\', &bytes[start..]) {
                                Some(rel) if bytes[start + rel] == b'"' => {
                                    self.classify_unescaped_key(
                                        top_level,
                                        &bytes[start..start + rel],
                                    );
                                    idx = start + rel + 1;
                                }
                                Some(rel) => {
                                    self.token.clear();
                                    self.token.mark_escaped();
                                    self.string = Some(kind);
                                    if start + rel + 1 < bytes.len() {
                                        idx = start + rel + 2;
                                    } else {
                                        self.escaped = true;
                                        break;
                                    }
                                }
                                None => {
                                    self.token.clear();
                                    self.token.push_slice(&bytes[start..]);
                                    self.string = Some(kind);
                                    break;
                                }
                            }
                        }
                        JsonStringKind::TypeValue => {
                            match memchr::memchr2(b'"', b'\\', &bytes[start..]) {
                                Some(rel) if bytes[start + rel] == b'"' => {
                                    if let Some(event) = self
                                        .classify_unescaped_type_value(&bytes[start..start + rel])
                                    {
                                        on_event(event);
                                    }
                                    idx = start + rel + 1;
                                }
                                Some(rel) => {
                                    self.token.clear();
                                    self.token.mark_escaped();
                                    self.string = Some(kind);
                                    if start + rel + 1 < bytes.len() {
                                        idx = start + rel + 2;
                                    } else {
                                        self.escaped = true;
                                        break;
                                    }
                                }
                                None => {
                                    self.token.clear();
                                    self.token.push_slice(&bytes[start..]);
                                    self.string = Some(kind);
                                    break;
                                }
                            }
                        }
                    }
                }
                b' ' | b'\t' | b'\n' | b'\r' => {
                    idx += 1;
                }
                b'{' => {
                    if self.expect_type_value {
                        self.expect_type_value = false;
                        self.saw_special_type = true;
                    }
                    self.depth = self.depth.saturating_add(1);
                    if self.depth <= 64 {
                        self.object_mask |= 1u64 << (self.depth - 1);
                    }
                    self.expect_key = true;
                    idx += 1;
                }
                b'[' => {
                    if self.expect_type_value {
                        self.expect_type_value = false;
                        self.saw_special_type = true;
                    }
                    self.depth = self.depth.saturating_add(1);
                    if self.depth <= 64 {
                        self.object_mask &= !(1u64 << (self.depth - 1));
                    }
                    self.expect_key = false;
                    idx += 1;
                }
                b'}' | b']' => {
                    self.depth = self.depth.saturating_sub(1);
                    self.expect_key = false;
                    self.expect_type_value = false;
                    idx += 1;
                }
                b':' => {
                    self.expect_key = false;
                    if self.depth == 1 {
                        self.expect_type_value = self.type_key;
                        self.type_key = false;
                    }
                    idx += 1;
                }
                b',' => {
                    self.expect_key = self.in_object();
                    if self.depth == 1 {
                        self.type_key = false;
                        self.expect_type_value = false;
                    }
                    idx += 1;
                }
                other => {
                    if !other.is_ascii_whitespace() && self.expect_type_value {
                        self.expect_type_value = false;
                        self.saw_special_type = true;
                    }
                    idx += 1;
                }
            }
        }
    }

    #[inline]
    fn classify_unescaped_key(&mut self, top_level: bool, raw: &[u8]) {
        match raw.len() {
            2 if raw == b"id" => self.saw_id_key = true,
            4 if top_level && raw == b"type" => self.type_key = true,
            5 if raw == b"usage" => self.saw_usage_key = true,
            8 if top_level && raw == b"response" => self.saw_id_key = true,
            13 if raw == b"usageMetadata" => self.saw_usage_key = true,
            14 if raw == b"usage_metadata" => self.saw_usage_key = true,
            _ => {}
        }
    }

    #[inline]
    fn classify_unescaped_type_value(&mut self, raw: &[u8]) -> Option<&'static str> {
        match raw {
            b"response.completed" => {
                self.saw_special_type = true;
                Some("response.completed")
            }
            b"response.done" => {
                self.saw_special_type = true;
                Some("response.done")
            }
            b"response.incomplete" => {
                self.saw_special_type = true;
                Some("response.incomplete")
            }
            b"response.failed" => {
                self.saw_special_type = true;
                Some("response.failed")
            }
            b"error" => {
                self.saw_special_type = true;
                Some("error")
            }
            b"response.created" | b"response.in_progress" | b"keepalive" => {
                self.saw_lifecycle_type = true;
                None
            }
            b"" => {
                self.saw_special_type = true;
                None
            }
            _ => {
                // Any other non-empty unescaped top-level `type` (including >32-byte names
                // like `response.function_call_arguments.delta`) maps to Output.
                self.saw_output_type = true;
                None
            }
        }
    }

    fn finish_buffered_string(&mut self, kind: JsonStringKind) -> Option<&'static str> {
        match kind {
            JsonStringKind::Key { top_level } => {
                if self.token.escaped {
                    self.saw_escaped_key = true;
                } else if !self.token.overflow {
                    let len = self.token.len;
                    let buf = self.token.bytes;
                    self.classify_unescaped_key(top_level, &buf[..len]);
                }
                None
            }
            JsonStringKind::TypeValue => {
                self.expect_type_value = false;
                if self.token.escaped {
                    self.saw_special_type = true;
                    return None;
                }
                if self.token.overflow {
                    self.saw_output_type = true;
                    return None;
                }
                let len = self.token.len;
                let buf = self.token.bytes;
                self.classify_unescaped_type_value(&buf[..len])
            }
            JsonStringKind::Other => None,
        }
    }
}

impl JsonToken {
    #[inline]
    fn clear(&mut self) {
        self.len = 0;
        self.overflow = false;
        self.escaped = false;
    }

    #[inline]
    fn mark_escaped(&mut self) {
        self.overflow = true;
        self.escaped = true;
    }

    #[inline]
    fn push_slice(&mut self, slice: &[u8]) {
        if self.overflow || self.escaped || slice.is_empty() {
            return;
        }
        let remaining = self.bytes.len() - self.len;
        if slice.len() <= remaining {
            self.bytes[self.len..self.len + slice.len()].copy_from_slice(slice);
            self.len += slice.len();
        } else {
            self.bytes[self.len..].copy_from_slice(&slice[..remaining]);
            self.len = self.bytes.len();
            self.overflow = true;
        }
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
                if scanner.saw_sse_data || scanner.completed || scanner.output_started {
                    self.sse_json_fallback_eligible = false;
                    self.bytes.clear();
                } else {
                    if self.bytes.is_empty()
                        && let Some(&first_non_ws) =
                            chunk.iter().find(|byte| !byte.is_ascii_whitespace())
                        && first_non_ws != b'{'
                    {
                        self.sse_json_fallback_eligible = false;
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
        if !self.bytes.is_empty()
            && let Ok(value) = serde_json::from_slice::<Value>(&self.bytes)
        {
            merge_capture(&mut captured, &value);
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
    use crate::state::{RefreshQueue, RuntimeStore, build_provider_clients};
    use axum::Router;
    use axum::routing::post;
    use http_body_util::BodyExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, Notify};

    fn test_provider(
        id: &str,
        base_url: String,
        priority: i32,
        timeout_seconds: u64,
    ) -> ProviderConfig {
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
        #[allow(deprecated)]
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
        headers.insert(
            ACCEPT_ENCODING,
            HeaderValue::from_static("zstd, gzip;q=0.5, br;q=0"),
        );
        assert!(client_accepts_content_codings(
            &headers,
            &[ContentCoding::Zstd]
        ));
        assert!(client_accepts_content_codings(
            &headers,
            &[ContentCoding::Gzip]
        ));
        assert!(!client_accepts_content_codings(
            &headers,
            &[ContentCoding::Brotli]
        ));
        assert!(!client_accepts_content_codings(
            &headers,
            &[ContentCoding::Gzip, ContentCoding::Brotli]
        ));

        let mut wildcard = HeaderMap::new();
        wildcard.insert(
            ACCEPT_ENCODING,
            HeaderValue::from_static("*;q=0.8, gzip;q=0"),
        );
        assert!(client_accepts_content_codings(
            &wildcard,
            &[ContentCoding::Zstd]
        ));
        assert!(!client_accepts_content_codings(
            &wildcard,
            &[ContentCoding::Gzip]
        ));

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
                    .write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\npart",
                    )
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
        assert_eq!(
            history[0].attempts[0].error_kind.as_deref(),
            Some("timeout")
        );
    }

    #[tokio::test]
    async fn zstd_encoded_sse_preserves_encoding_on_match_and_decodes_on_mismatch() {
        let raw_sse = concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_zstd\",\"usage\":{\"input_tokens\":5,\"output_tokens\":6,\"total_tokens\":11}}}\n\n",
        );
        let compressed =
            Bytes::from(zstd::stream::encode_all(Cursor::new(raw_sse.as_bytes()), 1).unwrap());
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
        assert!(
            sse.bytes.is_empty(),
            "normal SSE should not copy into fallback buffer"
        );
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

    #[tokio::test]
    async fn non_2xx_stalled_error_body_fails_over_according_to_rules() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_addr = listener.local_addr().unwrap();
        let _primary = AbortOnDropHandle::new(tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 100\r\n\r\npart")
                    .await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        }));

        let backup_router = Router::new().route(
            "/v1/responses",
            post(|| async {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        "{\"id\":\"resp_backup\",\"status\":\"completed\",\"usage\":{\"input_tokens\":2,\"output_tokens\":3,\"total_tokens\":5}}",
                    ))
                    .unwrap()
            }),
        );
        let (backup_url, _backup) = spawn_mock_router(backup_router).await;

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![
                test_provider("primary", format!("http://{primary_addr}/v1"), 100, 1),
                test_provider("backup", backup_url, 50, 10),
            ],
            rules: vec![Rule {
                name: "timeout-long-fail".to_owned(),
                when: Condition::Predicate(Predicate {
                    field: "error.kind".to_owned(),
                    op: Operator::Eq,
                    value: serde_yaml::Value::String("timeout".to_owned()),
                }),
                action: RuleAction::LongFailure {
                    duration_seconds: 120,
                },
            }],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        let response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":false,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("x-myproxy-provider").unwrap(),
            "backup"
        );
        wait_for_in_flight_zero(&state.runtime).await;
        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.providers["primary"].health, "long_failed");
        assert_eq!(snap.providers["backup"].successes, 1);
    }

    #[tokio::test]
    async fn slow_client_request_body_times_out_with_408_and_releases_in_flight() {
        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider(
                "p1",
                "http://127.0.0.1:1/v1".to_owned(),
                100,
                10,
            )],
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;
        let snapshot = state.snapshot();

        let (tx, rx) = mpsc::channel::<Result<Bytes, IoError>>(2);
        let _keep_open = tx;
        let body = Body::from_stream(ReceiverStream::new(rx));

        let (abort_handle, _reg) = AbortHandle::new_pair();
        let record = state
            .runtime
            .begin_request_with_context("http", "", false, None, abort_handle)
            .await;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));

        let started = Instant::now();
        let response = proxy_http_task_with_body_timeout(
            ProxyEndpoint::Responses,
            state.clone(),
            "/v1/responses".parse().unwrap(),
            headers,
            body,
            snapshot,
            record,
            Duration::from_millis(80),
        )
        .await;
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(started.elapsed() < Duration::from_secs(2));
        wait_for_in_flight_zero(&state.runtime).await;
        let history = state.runtime.history().await;
        assert_eq!(history.len(), 1);
        assert_eq!(
            history[0].attempts[0].error_kind.as_deref(),
            Some("body_timeout")
        );
    }

    #[tokio::test]
    async fn zstd_passthrough_upstream_truncation_propagates_stream_error() {
        let partial_sse = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n";
        let compressed = zstd::stream::encode_all(Cursor::new(partial_sse.as_bytes()), 1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = AbortOnDropHandle::new(tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\n\r\n",
                    compressed.len() + 64
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&compressed).await;
                // Drop TCP connection before promised Content-Length without sending completed.
            }
        }));

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", format!("http://{addr}/v1"), 100, 2)],
            responses: crate::config::ResponsesConfig {
                retry_before_output: false,
                ..Default::default()
            },
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd"));
        let response = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            headers,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"hi\"}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(CONTENT_ENCODING).unwrap(), "zstd");

        // Downstream must observe a stream error instead of silent truncated EOF.
        let mut body = response.into_body();
        let mut saw_error = false;
        while let Some(frame) = body.frame().await {
            if frame.is_err() {
                saw_error = true;
                break;
            }
        }
        assert!(
            saw_error,
            "truncated zstd passthrough stream must signal error to downstream"
        );
        wait_for_in_flight_zero(&state.runtime).await;
        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.providers["p1"].failures, 1);
    }

    #[test]
    fn rewrite_request_model_handles_fast_path_nesting_escapes_and_fallbacks() {
        // 1. Fast path with large nested payload containing a nested `"model"` key.
        let large_blob = "A".repeat(256 * 1024);
        let body = Bytes::from(format!(
            "{{\"model\":\"gpt-5\",\"input\":[{{\"model\":\"nested-keep\",\"data\":\"{large_blob}\"}}],\"stream\":true}}"
        ));
        let rewritten = rewrite_request_model(&body, "openai/gpt-5-turbo");
        let parsed: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["model"], "openai/gpt-5-turbo");
        assert_eq!(parsed["input"][0]["model"], "nested-keep");
        assert_eq!(
            parsed["input"][0]["data"].as_str().unwrap().len(),
            256 * 1024
        );

        // 2. Escaped quotes/unicode inside the original model value & special chars in new model.
        let escaped_val = Bytes::from("{\"model\":\"gpt-\\u0035\\\"x\",\"input\":\"hi\"}");
        let rewritten = rewrite_request_model(&escaped_val, "org/\"m\"\\1");
        let parsed: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["model"], "org/\"m\"\\1");

        // 3. Escaped top-level key falls back to serde_json::Value cleanly.
        let escaped_key = Bytes::from("{\"mod\\u0065l\":\"gpt-5\",\"input\":\"hi\"}");
        let rewritten = rewrite_request_model(&escaped_key, "mapped-model");
        let parsed: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["model"], "mapped-model");

        // 4. Duplicate top-level "model" key falls back to serde_json::Value cleanly.
        let dup_key = Bytes::from("{\"model\":\"a\",\"input\":\"hi\",\"model\":\"b\"}");
        let rewritten = rewrite_request_model(&dup_key, "mapped-model");
        let parsed: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(parsed["model"], "mapped-model");
    }

    #[test]
    fn sse_scanner_fast_path_skips_plain_deltas_but_captures_usage_escapes_and_terminal() {
        let mut scanner = JsonTypeScanner::default();
        for &b in
            br#"{"type":"response.output_text.delta","item_id":"msg_1","delta":"hello \"world\""}"#
        {
            let _ = scanner.push(b);
        }
        assert!(scanner.can_skip_full_parse(true));
        assert!(scanner.can_skip_full_parse(false));

        // Delta carrying an inline usage object must NOT skip full JSON parsing.
        let mut with_usage = JsonTypeScanner::default();
        for &b in
            br#"{"type":"response.output_text.delta","delta":"hi","usage":{"total_tokens":42}}"#
        {
            let _ = with_usage.push(b);
        }
        assert!(!with_usage.can_skip_full_parse(true));

        // Escaped key or escaped type value must fall back to full JSON parsing.
        let mut escaped = JsonTypeScanner::default();
        for &b in br#"{"type":"response.complet\u0065d","response":{"id":"r1"}}"# {
            let _ = escaped.push(b);
        }
        assert!(!escaped.can_skip_full_parse(true));

        // End-to-end UsageCapture: escaped completed event still commits terminal + usage.
        let mut capture = UsageCapture::new(true);
        capture.push(
            concat!(
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_fast\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"abc\"}\n\n",
                "data: {\"type\":\"response.complet\\u0065d\",\"response\":{\"id\":\"resp_fast\",\"usage\":{\"input_tokens\":3,\"output_tokens\":4,\"total_tokens\":7}}}\n\n",
            )
            .as_bytes(),
            10,
        );
        let out = capture.finish(15);
        assert!(out.output_started);
        assert!(out.completed);
        assert_eq!(out.response_id.as_deref(), Some("resp_fast"));
        assert_eq!(out.usage.total_tokens, 7);
    }

    #[test]
    fn sse_scanners_match_across_arbitrary_chunk_splits_and_zero_copy_fast_path() {
        let stream = concat!(
            ": keepalive comment\r\n",
            "event: response.created\r\n",
            "  data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_split\"}}\r\n",
            "\r\n",
            "event: response.output_text.delta\n",
            "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"hello \\\"quoted\\\\world\\\"\"}\n",
            "\n",
            "data:  {\"type\":\"response.function_call_arguments.delta\",\n",
            "data:\t\"delta\":\"multi-line\"}\r\n",
            "\r\n",
            "data: {\"type\":\"response.output_text.delta\",\"us\\u0061ge\":{\"input_tokens\":5,\"output_tokens\":2,\"total_tokens\":7}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_split\",\"usage\":{\"input_tokens\":10,\"output_tokens\":20,\"total_tokens\":30}}}\r\n",
            "\r\n",
            "data: [DONE]\n\n",
        )
        .as_bytes();

        for chunk_size in [1usize, 2, 3, 5, 7, 13, 31, stream.len()] {
            let mut capture = UsageCapture::new(true);
            let mut event_scanner = SseEventScanner::new(true);
            let mut completed_trace = false;
            let mut traced_events = Vec::new();
            for chunk in stream.chunks(chunk_size) {
                capture.push(chunk, 42);
                let scan = event_scanner.push(chunk);
                completed_trace |= scan.completed;
                traced_events.extend(scan.events);
            }
            let out = capture.finish(99);
            assert!(out.output_started, "chunk_size={chunk_size}");
            assert!(out.completed, "chunk_size={chunk_size}");
            assert_eq!(out.completed_at_ms, Some(42), "chunk_size={chunk_size}");
            assert_eq!(
                out.response_id.as_deref(),
                Some("resp_split"),
                "chunk_size={chunk_size}"
            );
            assert_eq!(out.usage.input_tokens, 10, "chunk_size={chunk_size}");
            assert_eq!(out.usage.output_tokens, 20, "chunk_size={chunk_size}");
            assert_eq!(out.usage.total_tokens, 30, "chunk_size={chunk_size}");
            assert!(out.failure.is_none(), "chunk_size={chunk_size}");
            assert!(completed_trace, "chunk_size={chunk_size}");
            assert_eq!(
                traced_events,
                vec!["response.completed"],
                "chunk_size={chunk_size}"
            );
        }

        // Single-line complete events (including `event:` lines and `response.created`/`completed`)
        // must never allocate `scanner.data`.
        let mut scanner = ResponseSseScanner::default();
        scanner.push(
            concat!(
                "event: response.created\n",
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_zc\"}}\n\n",
                "event: response.output_text.delta\r\n",
                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"fast\"}\r\n\r\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_zc\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2,\"total_tokens\":3}}}\n\n",
            )
            .as_bytes(),
            12,
        );
        assert_eq!(
            scanner.data.capacity(),
            0,
            "single-line SSE fast path must not allocate scanner.data"
        );
        assert!(scanner.output_started);
        assert!(scanner.completed);
        assert_eq!(scanner.response_id.as_deref(), Some("resp_zc"));
        assert_eq!(scanner.usage.total_tokens, 3);
    }

    #[test]
    fn parse_responses_request_meta_handles_fast_path_and_unusual_types() {
        let headers = HeaderMap::new();
        let body = br#"{"model":"gpt-5","stream":true,"conversation":{"id":"conv_1"},"input":[{"role":"user","content":"big"}]}"#;
        let (model, stream, keys) = parse_responses_request_meta(&headers, body).unwrap();
        assert_eq!(model, "gpt-5");
        assert!(stream);
        assert_eq!(keys, vec!["conversation:conv_1".to_owned()]);

        // Unusual non-object metadata falls back cleanly without 400.
        let weird = br#"{"model":"gpt-5","metadata":"not-an-object","input":"hello"}"#;
        let (model, stream, keys) = parse_responses_request_meta(&headers, weird).unwrap();
        assert_eq!(model, "gpt-5");
        assert!(!stream);
        assert_eq!(keys.len(), 1);
        assert!(keys[0].starts_with("input:"));

        // Invalid JSON still returns Err.
        assert!(parse_responses_request_meta(&headers, b"{not json").is_err());
    }

    #[tokio::test]
    async fn lazy_idle_sleep_enforces_first_output_and_post_output_idle_timeouts() {
        // 1. Stalled before first output hits first_output_deadline with the right message.
        let (tx1, rx1) = mpsc::channel::<Result<Bytes, reqwest::Error>>(2);
        let _keep1 = tx1;
        let mut s1 = ReceiverStream::new(rx1);
        let mut last1 = tokio::time::Instant::now();
        let first_deadline = last1 + Duration::from_millis(60);
        let sleep1 = tokio::time::sleep_until(first_deadline);
        tokio::pin!(sleep1);
        let err1 = next_plain_stream_item(
            &mut s1,
            sleep1.as_mut(),
            &mut last1,
            false,
            Some(first_deadline),
            Duration::from_millis(200),
        )
        .await
        .unwrap_err();
        assert_eq!(err1, "等待上游首次实际输出超时");

        // 2. Output arrives before first_deadline, then stream goes idle -> triggers idle_timeout
        // lazily measured from the last real chunk.
        let (tx2, rx2) = mpsc::channel::<Result<Bytes, reqwest::Error>>(4);
        let mut s2 = ReceiverStream::new(rx2);
        let mut last2 = tokio::time::Instant::now();
        let first_dl2 = last2 + Duration::from_millis(80);
        let idle = Duration::from_millis(90);
        let sleep2 = tokio::time::sleep_until(first_dl2);
        tokio::pin!(sleep2);

        let producer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = tx2.send(Ok(Bytes::from_static(b"chunk1"))).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            let _ = tx2.send(Ok(Bytes::from_static(b"chunk2"))).await;
            // Stay open and silent past idle_timeout.
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let c1 = next_plain_stream_item(
            &mut s2,
            sleep2.as_mut(),
            &mut last2,
            false,
            Some(first_dl2),
            idle,
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(c1, Bytes::from_static(b"chunk1"));
        let c2 = next_plain_stream_item(
            &mut s2,
            sleep2.as_mut(),
            &mut last2,
            true,
            Some(first_dl2),
            idle,
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(c2, Bytes::from_static(b"chunk2"));
        let stalled_at = Instant::now();
        let err2 = next_plain_stream_item(
            &mut s2,
            sleep2.as_mut(),
            &mut last2,
            true,
            Some(first_dl2),
            idle,
        )
        .await
        .unwrap_err();
        assert_eq!(err2, "上游响应流静默超时");
        let waited = stalled_at.elapsed();
        assert!(
            waited >= Duration::from_millis(75) && waited < Duration::from_millis(350),
            "idle timeout fired at unexpected delay: {waited:?}"
        );
        producer.abort();
    }

    #[tokio::test]
    async fn flushed_zstd_sse_preflight_handoff_preserves_usage_and_propagates_truncation() {
        use std::io::Write;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let events: [&[u8]; 5] = [
            b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_handoff\"}}\n\n",
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"chunk-1\"}\n\n",
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"chunk-2\"}\n\n",
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"chunk-3\"}\n\n",
            b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_handoff\",\"usage\":{\"input_tokens\":11,\"output_tokens\":22,\"total_tokens\":33}}}\n\n",
        ];
        let mut expected_plain = Vec::new();
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        let mut zstd_chunks = Vec::new();
        for (idx, ev) in events.iter().enumerate() {
            expected_plain.extend_from_slice(ev);
            encoder.write_all(ev).unwrap();
            if idx + 1 == events.len() {
                let tail = encoder.finish().unwrap();
                zstd_chunks.push(tail);
                break;
            }
            encoder.flush().unwrap();
            zstd_chunks.push(std::mem::take(encoder.get_mut()));
        }

        // Spawn a chunked HTTP/1.1 mock serving 3 sequential requests:
        // req 1: complete 5-chunk flushed zstd SSE (passthrough)
        // req 2: complete 5-chunk flushed zstd SSE (decoded)
        // req 3: truncated after chunk 2 (no `0\r\n\r\n` terminator -> mid-stream EOF)
        let chunks_for_server = zstd_chunks.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = AbortOnDropHandle::new(tokio::spawn(async move {
            for req_idx in 0..3usize {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: zstd\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(header.as_bytes()).await;
                let send_count = if req_idx == 2 {
                    2
                } else {
                    chunks_for_server.len()
                };
                for chunk in &chunks_for_server[..send_count] {
                    let frame = format!("{:x}\r\n", chunk.len());
                    let _ = stream.write_all(frame.as_bytes()).await;
                    let _ = stream.write_all(chunk).await;
                    let _ = stream.write_all(b"\r\n").await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                if req_idx != 2 {
                    let _ = stream.write_all(b"0\r\n\r\n").await;
                    let _ = stream.flush().await;
                }
            }
        }));

        let config = AppConfig {
            api_keys: vec!["sk-client".to_owned()],
            providers: vec![test_provider("p1", format!("http://{addr}/v1"), 100, 2)],
            responses: crate::config::ResponsesConfig {
                retry_before_output: true,
                ..Default::default()
            },
            ..AppConfig::default()
        };
        let state = build_test_state(config).await;

        // 1. Passthrough mode (`Accept-Encoding: zstd`) with preflight decoder handoff.
        let mut h1 = HeaderMap::new();
        h1.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        h1.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd"));
        let resp1 = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            h1,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"handoff-1\"}"),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        assert_eq!(resp1.headers().get(CONTENT_ENCODING).unwrap(), "zstd");
        let raw_zstd = to_bytes(resp1.into_body(), 1024 * 1024).await.unwrap();
        let decoded1 = zstd::stream::decode_all(Cursor::new(&raw_zstd)).unwrap();
        assert_eq!(decoded1, expected_plain);
        wait_for_in_flight_zero(&state.runtime).await;

        // 2. Decoded mode (`Accept-Encoding: identity`) with preflight decoder handoff.
        let mut h2 = HeaderMap::new();
        h2.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        h2.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        let resp2 = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            h2,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"handoff-2\"}"),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::OK);
        assert!(resp2.headers().get(CONTENT_ENCODING).is_none());
        let plain2 = to_bytes(resp2.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(plain2.as_ref(), expected_plain.as_slice());
        wait_for_in_flight_zero(&state.runtime).await;

        let snap = state.runtime.snapshot().await;
        assert_eq!(snap.providers["p1"].successes, 2);
        assert_eq!(snap.gateway.total_tokens, 66);

        // 3. Truncated mid-stream after preflight succeeded -> downstream must observe error frame.
        let mut h3 = HeaderMap::new();
        h3.insert(AUTHORIZATION, HeaderValue::from_static("Bearer sk-client"));
        h3.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd"));
        let resp3 = responses(
            State(state.clone()),
            OriginalUri("/v1/responses".parse().unwrap()),
            h3,
            Body::from("{\"model\":\"gpt-5\",\"stream\":true,\"input\":\"handoff-3\"}"),
        )
        .await;
        assert_eq!(resp3.status(), StatusCode::OK);
        let mut body3 = resp3.into_body();
        let mut saw_error = false;
        while let Some(frame) = body3.frame().await {
            if frame.is_err() {
                saw_error = true;
                break;
            }
        }
        assert!(
            saw_error,
            "mid-stream truncation after preflight handoff must signal downstream error"
        );
        wait_for_in_flight_zero(&state.runtime).await;
        let snap_after = state.runtime.snapshot().await;
        assert_eq!(snap_after.providers["p1"].failures, 1);
    }
}
