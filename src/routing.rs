use axum::http::HeaderMap;
use serde_json::Value;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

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
