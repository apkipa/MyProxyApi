use crate::config::ProviderConfig;

pub fn resolve_upstream_model(provider: &ProviderConfig, requested: &str) -> Option<String> {
    let requested = requested.trim();
    if matches_any(&provider.models.excluded, requested) {
        return None;
    }

    let upstream = if provider.models.mappings.is_empty() {
        requested.to_owned()
    } else {
        provider
            .models
            .mappings
            .iter()
            .find(|mapping| mapping.from.eq_ignore_ascii_case(requested))?
            .to
            .trim()
            .to_owned()
    };

    if matches_any(&provider.models.excluded, &upstream) {
        return None;
    }
    Some(upstream)
}

fn matches_any(patterns: &[String], value: &str) -> bool {
    patterns
        .iter()
        .any(|pattern| wildcard_match(pattern.trim(), value))
}

pub fn wildcard_match(pattern: &str, value: &str) -> bool {
    let pattern = pattern.to_ascii_lowercase().into_bytes();
    let value = value.to_ascii_lowercase().into_bytes();
    let (mut pattern_index, mut value_index) = (0usize, 0usize);
    let mut star_index = None;
    let mut star_value_index = 0usize;

    while value_index < value.len() {
        if pattern_index < pattern.len() && pattern[pattern_index] == value[value_index] {
            pattern_index += 1;
            value_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            star_index = Some(pattern_index);
            pattern_index += 1;
            star_value_index = value_index;
        } else if let Some(star) = star_index {
            pattern_index = star + 1;
            star_value_index += 1;
            value_index = star_value_index;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}
