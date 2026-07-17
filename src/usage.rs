use serde_json::Value;

#[derive(Clone, Copy, Debug, Default)]
pub struct TokenUsage {
    pub reported: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cached_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
}

impl TokenUsage {
    pub fn observe_event(&mut self, value: &Value) {
        let response = value.get("response").unwrap_or(value);
        let usage = response
            .get("usage")
            .or_else(|| value.get("usage"))
            .or_else(|| response.get("usage_metadata"))
            .or_else(|| response.get("usageMetadata"));
        let Some(usage) = usage.filter(|usage| usage.is_object()) else {
            return;
        };
        self.reported = true;

        let input_tokens = first_u64(
            usage,
            &[
                &["input_tokens"],
                &["prompt_tokens"],
                &["total_input_tokens"],
                &["promptTokenCount"],
            ],
        )
        .unwrap_or(0);
        let output_tokens = first_u64(
            usage,
            &[
                &["output_tokens"],
                &["completion_tokens"],
                &["total_output_tokens"],
                &["candidatesTokenCount"],
            ],
        )
        .unwrap_or(0);
        let reasoning_tokens = first_u64(
            usage,
            &[
                &["output_tokens_details", "reasoning_tokens"],
                &["completion_tokens_details", "reasoning_tokens"],
                &["reasoning_tokens"],
                &["total_thought_tokens"],
                &["thoughtsTokenCount"],
            ],
        )
        .unwrap_or(0);
        let nested_cached_tokens = first_u64(
            usage,
            &[
                &["input_tokens_details", "cached_tokens"],
                &["prompt_tokens_details", "cached_tokens"],
                &["cached_tokens"],
                &["total_cached_tokens"],
                &["cachedContentTokenCount"],
            ],
        )
        .unwrap_or(0);
        let explicit_cache_read_tokens = first_u64(
            usage,
            &[
                &["cache_read_tokens"],
                &["cache_read_input_tokens"],
                &["cacheReadTokens"],
            ],
        );
        let cache_read_tokens = explicit_cache_read_tokens.unwrap_or(nested_cached_tokens);
        let cache_creation_tokens = first_u64(
            usage,
            &[
                &["input_tokens_details", "cache_creation_tokens"],
                &["input_tokens_details", "cache_write_tokens"],
                &["prompt_tokens_details", "cache_creation_tokens"],
                &["prompt_tokens_details", "cache_write_tokens"],
                &["cache_creation_tokens"],
                &["cache_creation_input_tokens"],
                &["cache_write_tokens"],
                &["cacheCreationTokens"],
                &["cacheWriteTokens"],
            ],
        )
        .unwrap_or(0);
        let cached_tokens = nested_cached_tokens
            .max(cache_read_tokens)
            .max(cache_creation_tokens);
        let total_tokens = first_u64(usage, &[&["total_tokens"], &["totalTokenCount"]])
            .unwrap_or_else(|| {
                let mut total = input_tokens.saturating_add(output_tokens);
                if explicit_cache_read_tokens.is_some()
                    || path_exists(usage, &["cache_creation_input_tokens"])
                {
                    total = total
                        .saturating_add(cache_read_tokens)
                        .saturating_add(cache_creation_tokens);
                }
                if total == 0 {
                    reasoning_tokens
                        .saturating_add(cache_read_tokens)
                        .saturating_add(cache_creation_tokens)
                } else {
                    total
                }
            });

        self.input_tokens = self.input_tokens.max(input_tokens);
        self.output_tokens = self.output_tokens.max(output_tokens);
        self.reasoning_tokens = self.reasoning_tokens.max(reasoning_tokens);
        self.cached_tokens = self.cached_tokens.max(cached_tokens);
        self.cache_read_tokens = self.cache_read_tokens.max(cache_read_tokens);
        self.cache_creation_tokens = self.cache_creation_tokens.max(cache_creation_tokens);
        self.total_tokens = self.total_tokens.max(total_tokens);
    }
}

fn first_u64(value: &Value, paths: &[&[&str]]) -> Option<u64> {
    paths
        .iter()
        .find_map(|path| value_at(value, path).and_then(value_as_u64))
}

fn path_exists(value: &Value, path: &[&str]) -> bool {
    value_at(value, path).is_some()
}

fn value_at<'a>(mut value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    for segment in path {
        value = value.get(*segment)?;
    }
    Some(value)
}

fn value_as_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_i64().and_then(|value| u64::try_from(value).ok()))
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
}
