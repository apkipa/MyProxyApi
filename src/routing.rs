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
    let priorities = state
        .runtime
        .provider_routing_priorities(candidates.iter().map(|candidate| {
            (
                config.providers[candidate.provider_index].id.as_str(),
                candidate.effective_priority,
            )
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
                let left_sticky = sticky == Some(config.providers[left.provider_index].id.as_str());
                let right_sticky =
                    sticky == Some(config.providers[right.provider_index].id.as_str());
                right_sticky.cmp(&left_sticky)
            })
            .then_with(|| left.provider_index.cmp(&right.provider_index))
    });
    candidates
}

pub fn extract_session_keys(headers: &HeaderMap, body: &Value) -> Vec<String> {
    let mut keys = Vec::new();

    push_header(&mut keys, headers, "x-session-id", "header");
    push_header(&mut keys, headers, "session-id", "codex");
    push_header(&mut keys, headers, "session_id", "codex");
    push_header(&mut keys, headers, "x-client-request-id", "client_request");

    if let Some(value) = body
        .get("metadata")
        .and_then(|metadata| metadata.get("user_id"))
        .and_then(Value::as_str)
    {
        push(&mut keys, "user", value);
    }
    if let Some(value) = body.get("conversation_id").and_then(Value::as_str) {
        push(&mut keys, "conversation", value);
    }
    if let Some(conversation) = body.get("conversation") {
        if let Some(value) = conversation.as_str() {
            push(&mut keys, "conversation", value);
        } else if let Some(value) = conversation.get("id").and_then(Value::as_str) {
            push(&mut keys, "conversation", value);
        }
    }
    if let Some(value) = body.get("prompt_cache_key").and_then(Value::as_str) {
        push(&mut keys, "prompt_cache", value);
    }
    if let Some(value) = body.get("previous_response_id").and_then(Value::as_str) {
        push(&mut keys, "response", value);
    }
    if let Some(value) = body.get("id").and_then(Value::as_str) {
        push(&mut keys, "request", value);
    }

    if keys.is_empty() {
        if let Some(input) = body.get("input") {
            let serialized = serde_json::to_string(input).unwrap_or_default();
            if !serialized.is_empty() {
                let prefix: String = serialized.chars().take(2048).collect();
                let mut hasher = DefaultHasher::new();
                prefix.hash(&mut hasher);
                keys.push(format!("input:{:016x}", hasher.finish()));
            }
        }
    }

    let mut seen = HashSet::new();
    keys.retain(|key| seen.insert(key.clone()));
    keys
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
