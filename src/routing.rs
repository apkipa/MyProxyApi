use crate::config::AppConfig;
use crate::model::resolve_upstream_model;
use crate::state::AppState;
use axum::http::HeaderMap;
use serde_json::Value;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

pub struct Candidate {
    pub effective_priority: f64,
    pub provider_index: usize,
    pub upstream_model: String,
}

pub async fn ranked_candidates(
    state: &AppState,
    config: &AppConfig,
    model: &str,
    sticky: Option<&str>,
    require_websocket: bool,
) -> Vec<Candidate> {
    let mut candidates = collect_model_candidates(config, model, require_websocket);
    let priorities = state
        .runtime
        .provider_routing_priorities(candidates.iter().map(|candidate| {
            (
                config.providers[candidate.provider_index].id.as_str(),
                candidate.effective_priority,
            )
        }))
        .await;
    sort_ranked_candidates(config, &mut candidates, priorities, sticky);
    candidates
}

pub async fn ranked_candidates_with_sticky(
    state: &AppState,
    config: &AppConfig,
    model: &str,
    session_keys: &[String],
    ttl_seconds: u64,
    require_websocket: bool,
) -> Vec<Candidate> {
    let mut candidates = collect_model_candidates(config, model, require_websocket);
    let (sticky, priorities) = state
        .runtime
        .resolve_routing(
            session_keys,
            ttl_seconds,
            candidates.iter().map(|candidate| {
                (
                    config.providers[candidate.provider_index].id.as_str(),
                    candidate.effective_priority,
                )
            }),
        )
        .await;
    sort_ranked_candidates(config, &mut candidates, priorities, sticky.as_deref());
    candidates
}

fn collect_model_candidates(
    config: &AppConfig,
    model: &str,
    require_websocket: bool,
) -> Vec<Candidate> {
    let mut candidates = Vec::new();
    for (index, provider) in config.providers.iter().enumerate() {
        if !provider.enabled || (require_websocket && !provider.websockets) {
            continue;
        }
        if let Some(upstream_model) = resolve_upstream_model(provider, model) {
            candidates.push(Candidate {
                effective_priority: f64::from(provider.priority),
                provider_index: index,
                upstream_model,
            });
        }
    }
    candidates
}

fn sort_ranked_candidates(
    config: &AppConfig,
    candidates: &mut Vec<Candidate>,
    priorities: Vec<Option<f64>>,
    sticky: Option<&str>,
) {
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
                let left_sticky = sticky == Some(config.providers[left.provider_index].id.as_str());
                let right_sticky =
                    sticky == Some(config.providers[right.provider_index].id.as_str());
                right_sticky.cmp(&left_sticky)
            })
            .then_with(|| left.provider_index.cmp(&right.provider_index))
    });
}

#[derive(Default)]
pub struct SessionKeyHints<'a> {
    pub user_id: Option<&'a str>,
    pub conversation_id: Option<&'a str>,
    pub conversation_obj_id: Option<&'a str>,
    pub prompt_cache_key: Option<&'a str>,
    pub previous_response_id: Option<&'a str>,
    pub id: Option<&'a str>,
}

pub fn extract_session_keys(headers: &HeaderMap, body: &Value) -> Vec<String> {
    let hints = SessionKeyHints {
        user_id: body
            .get("metadata")
            .and_then(|metadata| metadata.get("user_id"))
            .and_then(Value::as_str),
        conversation_id: body.get("conversation_id").and_then(Value::as_str),
        conversation_obj_id: body.get("conversation").and_then(|conversation| {
            conversation
                .as_str()
                .or_else(|| conversation.get("id").and_then(Value::as_str))
        }),
        prompt_cache_key: body.get("prompt_cache_key").and_then(Value::as_str),
        previous_response_id: body.get("previous_response_id").and_then(Value::as_str),
        id: body.get("id").and_then(Value::as_str),
    };
    let mut keys = collect_explicit_session_keys(headers, &hints);
    if keys.is_empty() {
        if let Some(input) = body.get("input") {
            let serialized = serde_json::to_string(input).unwrap_or_default();
            if !serialized.is_empty() {
                push_input_hash(&mut keys, &serialized);
            }
        }
    }
    dedup_keys(&mut keys);
    keys
}

pub fn extract_session_keys_from_hints<'a>(
    headers: &HeaderMap,
    hints: &SessionKeyHints<'_>,
    fallback_raw_input: impl FnOnce() -> Option<&'a [u8]>,
) -> Vec<String> {
    let mut keys = collect_explicit_session_keys(headers, hints);
    if keys.is_empty() {
        if let Some(raw_input) = fallback_raw_input() {
            if !raw_input.is_empty() {
                let sample = &raw_input[..raw_input.len().min(8192)];
                let text = String::from_utf8_lossy(sample);
                push_input_hash(&mut keys, &text);
            }
        }
    }
    dedup_keys(&mut keys);
    keys
}

fn collect_explicit_session_keys(
    headers: &HeaderMap,
    hints: &SessionKeyHints<'_>,
) -> Vec<String> {
    let mut keys = Vec::new();

    push_header(&mut keys, headers, "x-session-id", "header");
    push_header(&mut keys, headers, "session-id", "codex");
    push_header(&mut keys, headers, "session_id", "codex");
    push_header(&mut keys, headers, "x-client-request-id", "client_request");

    if let Some(value) = hints.user_id {
        push(&mut keys, "user", value);
    }
    if let Some(value) = hints.conversation_id {
        push(&mut keys, "conversation", value);
    }
    if let Some(value) = hints.conversation_obj_id {
        push(&mut keys, "conversation", value);
    }
    if let Some(value) = hints.prompt_cache_key {
        push(&mut keys, "prompt_cache", value);
    }
    if let Some(value) = hints.previous_response_id {
        push(&mut keys, "response", value);
    }
    if let Some(value) = hints.id {
        push(&mut keys, "request", value);
    }

    keys
}

fn push_input_hash(keys: &mut Vec<String>, text: &str) {
    let prefix: String = text.chars().take(2048).collect();
    let mut hasher = DefaultHasher::new();
    prefix.hash(&mut hasher);
    keys.push(format!("input:{:016x}", hasher.finish()));
}

fn dedup_keys(keys: &mut Vec<String>) {
    let mut seen = HashSet::new();
    keys.retain(|key| seen.insert(key.clone()));
}

fn push_header(keys: &mut Vec<String>, headers: &HeaderMap, name: &str, namespace: &str) {
    if let Some(value) = headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        push(keys, namespace, value);
    }
}

fn push(keys: &mut Vec<String>, namespace: &str, value: &str) {
    let value = value.trim();
    if !value.is_empty() {
        keys.push(format!("{namespace}:{value}"));
    }
}
