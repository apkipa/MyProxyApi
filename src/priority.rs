use crate::config::{AdvancedPriorityConfig, AppConfig, ProviderConfig};
use crate::extractor::ExtractorSnapshot;
use crate::javascript::{CachedFunctionRuntime, DEEP_FREEZE_JS};
use crate::state::AppState;
use serde_json::json;
use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;

const MEMORY_LIMIT: usize = 64 * 1024 * 1024;
const STACK_LIMIT: usize = 256 * 1024;
const TIME_LIMIT: Duration = Duration::from_millis(5);
const FORMULA_MAX_BYTES: usize = 256 * 1024;
const FORMULA_CACHE_LIMIT: usize = 64;

thread_local! {
    static FORMULA_RUNTIME: RefCell<Option<Result<CachedFunctionRuntime, String>>> = const { RefCell::new(None) };
}

pub fn validate_formula(formula: &str) -> Result<(), String> {
    crate::javascript::validate_expression(
        formula,
        "",
        FORMULA_MAX_BYTES,
        MEMORY_LIMIT,
        STACK_LIMIT,
        TIME_LIMIT,
        "高级优先级公式",
    )
}

pub fn evaluate_formula(
    formula: &str,
    provider: &ProviderConfig,
    extractor: &ExtractorSnapshot,
) -> Result<f64, String> {
    let context_value = json!({
        "provider": {
            "id": provider.id,
            "name": provider.name,
            "displayName": provider.display_name(),
            "baseUrl": provider.base_url,
            "priority": provider.priority,
            "enabled": provider.enabled,
            "websockets": provider.websockets,
        },
        "extractor": {
            "enabled": provider.extractor.enabled,
            "params": provider.extractor.params,
            "status": extractor.status,
            "result": extractor.data.first(),
            "data": extractor.data,
            "error": extractor.error,
            "updatedAt": extractor.updated_at,
            "errorAt": extractor.error_at,
        },
    });
    let encoded = serde_json::to_string(&context_value)
        .map_err(|error| format!("编码高级优先级上下文失败: {error}"))?;
    with_formula_runtime(|engine| {
        engine.call_cached(formula, &encoded, "高级优先级公式", |formula| {
            format!(
                "contextJson => {{\n\
                 'use strict';\n\
                 {DEEP_FREEZE_JS}\n\
                 const context = deepFreeze(JSON.parse(contextJson));\n\
                 const provider = context.provider;\n\
                 const extractor = context.extractor;\n\
                 const result = (\n{formula}\n);\n\
                 if (typeof result !== 'number' || !Number.isFinite(result)) {{\n\
                   throw new Error('公式必须返回有限数字');\n\
                 }}\n\
                 return result;\n\
                 }}"
            )
        })
    })
}

fn with_formula_runtime<T>(
    callback: impl FnOnce(&mut CachedFunctionRuntime) -> Result<T, String>,
) -> Result<T, String> {
    FORMULA_RUNTIME.with(|slot| {
        let mut slot = slot.borrow_mut();
        let engine = slot.get_or_insert_with(|| {
            CachedFunctionRuntime::new(
                MEMORY_LIMIT,
                STACK_LIMIT,
                TIME_LIMIT,
                FORMULA_CACHE_LIMIT,
                "高级优先级",
            )
        });
        match engine {
            Ok(engine) => callback(engine),
            Err(error) => Err(error.clone()),
        }
    })
}

pub async fn recompute_all(state: &AppState) {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    for provider in &config.providers {
        recompute_with_config(state, &config.advanced_priority, provider).await;
    }
}

pub async fn recompute_after_config_change_for(
    state: &AppState,
    previous: &AppConfig,
    next: &AppConfig,
) {
    let settings_changed = previous.advanced_priority != next.advanced_priority;
    let previous_by_id: HashMap<_, _> = previous
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider))
        .collect();

    for provider in &next.providers {
        if !settings_changed {
            if previous_by_id.get(provider.id.as_str()).copied() == Some(provider) {
                continue;
            }
            if !provider.enabled {
                let mut enabled = provider.clone();
                enabled.enabled = true;
                if previous_by_id.get(provider.id.as_str()).copied() == Some(&enabled) {
                    continue;
                }
            }
        }
        recompute_with_config(state, &next.advanced_priority, provider).await;
    }
}

pub async fn recompute_provider(state: &AppState, provider_id: &str) {
    let (settings, provider) = {
        let snapshot = state.snapshot();
        let config = &snapshot.config;
        let Some(provider) = config
            .providers
            .iter()
            .find(|provider| provider.id == provider_id)
            .cloned()
        else {
            return;
        };
        (config.advanced_priority.clone(), provider)
    };
    if !provider.enabled {
        return;
    }
    recompute_with_config(state, &settings, &provider).await;
}

async fn recompute_with_config(
    state: &AppState,
    settings: &AdvancedPriorityConfig,
    provider: &ProviderConfig,
) {
    let extractor = state.runtime.extractor_snapshot(&provider.id).await;
    if settings.enabled && extractor.status == "loading" {
        if state.runtime.has_effective_priority(&provider.id).await {
            return;
        }
        state
            .runtime
            .set_effective_priority(&provider.id, f64::from(provider.priority), None)
            .await;
        return;
    }
    let (effective, error) = if settings.enabled {
        match evaluate_formula(&settings.formula, provider, &extractor) {
            Ok(value) => (value, None),
            Err(error) => {
                tracing::warn!(provider = %provider.id, %error, "advanced priority evaluation failed; using configured priority");
                (f64::from(provider.priority), Some(error))
            }
        }
    } else {
        (f64::from(provider.priority), None)
    };
    state
        .runtime
        .set_effective_priority(&provider.id, effective, error)
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AppConfig, ProviderConfig, ProviderExtractorConfig, ProviderModels};
    use crate::state::{ConfigSnapshot, RefreshQueue, RuntimeStore};
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Instant;
    use tokio::sync::Mutex;

    fn sample_provider(id: &str, priority: i32) -> ProviderConfig {
        ProviderConfig {
            id: id.to_owned(),
            name: id.to_owned(),
            base_url: "https://example.com/v1".to_owned(),
            api_key: "sk-test".to_owned(),
            priority,
            enabled: true,
            websockets: true,
            compaction_replay: false,
            proxy_url: String::new(),
            timeout_seconds: 10,
            test_model: String::new(),
            extractor: ProviderExtractorConfig::default(),
            models: ProviderModels::default(),
        }
    }

    fn test_state(config: AppConfig) -> AppState {
        let runtime = Arc::new(RuntimeStore::new(
            config.history_limit,
            config.log_limit,
            false,
            0,
        ));
        AppState {
            config_path: Arc::new(PathBuf::from("test-config.yml")),
            snapshot: Arc::new(arc_swap::ArcSwap::from_pointee(ConfigSnapshot::new(
                config,
                HashMap::new(),
            ))),
            model_catalog: Arc::new(crate::model_catalog::ModelCatalogStore::default()),
            model_refresh_queue: Arc::new(RefreshQueue::default()),
            extractor_refresh_queue: Arc::new(RefreshQueue::default()),
            config_update_lock: Arc::new(Mutex::new(())),
            management_auth: Arc::new(crate::management_auth::ManagementAuthLimiter::new()),
            runtime,
        }
    }

    #[test]
    fn formula_sandbox_evaluates_and_blocks_infinite_loop_and_global_mutation() {
        let provider = sample_provider("p1", 10);
        let mut extractor = ExtractorSnapshot::default();
        extractor.data.push(crate::extractor::ExtractedInfo {
            key_multiplier: Some(2.0),
            ..Default::default()
        });

        let score = evaluate_formula(
            "provider.priority + 1 / (extractor.result?.keyMultiplier || Infinity)",
            &provider,
            &extractor,
        )
        .unwrap();
        assert!((score - 10.5).abs() < 1e-9);

        assert!(
            evaluate_formula(
                "(() => { globalThis.x = 1; return 1; })()",
                &provider,
                &extractor
            )
            .is_err()
        );
        let started = Instant::now();
        assert!(evaluate_formula("(() => { while (true) {} })()", &provider, &extractor).is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn loading_extractor_keeps_existing_effective_priority() {
        let config = AppConfig {
            advanced_priority: AdvancedPriorityConfig {
                enabled: true,
                formula: "extractor.status === 'loading' ? 999 : provider.priority + 5".to_owned(),
            },
            providers: vec![sample_provider("p1", 10)],
            ..AppConfig::default()
        };
        let state = test_state(config.clone());
        state.runtime.reconcile([("p1", 10.0)]).await;
        recompute_all(&state).await;

        let before = state
            .runtime
            .provider_routing_priorities([("p1", 10.0)])
            .await;
        assert_eq!(before, vec![Some(15.0)]);

        let _loading_guard = state.runtime.extractor_started("p1", None).await;
        recompute_all(&state).await;
        let during_loading = state
            .runtime
            .provider_routing_priorities([("p1", 10.0)])
            .await;
        assert_eq!(during_loading, vec![Some(15.0)]);
    }
}
