use crate::config::{AdvancedPriorityConfig, ProviderConfig};
use crate::extractor::ExtractorSnapshot;
use crate::state::AppState;
use rquickjs::{CatchResultExt, Context, Function, Runtime};
use serde_json::json;
use std::time::{Duration, Instant};

const MEMORY_LIMIT: usize = 64 * 1024 * 1024;
const STACK_LIMIT: usize = 256 * 1024;
const TIME_LIMIT: Duration = Duration::from_millis(5);
const FORMULA_MAX_BYTES: usize = 256 * 1024;

pub fn validate_formula(formula: &str) -> Result<(), String> {
    if formula.trim().is_empty() {
        return Err("高级优先级公式不能为空".to_owned());
    }
    if formula.len() > FORMULA_MAX_BYTES {
        return Err(format!("高级优先级公式不能超过 {FORMULA_MAX_BYTES} 字节"));
    }
    let runtime = Runtime::new().map_err(|error| format!("创建优先级 Runtime 失败: {error}"))?;
    runtime.set_memory_limit(MEMORY_LIMIT);
    runtime.set_max_stack_size(STACK_LIMIT);
    let started = Instant::now();
    runtime.set_interrupt_handler(Some(Box::new(move || started.elapsed() >= TIME_LIMIT)));
    let context =
        Context::full(&runtime).map_err(|error| format!("创建优先级 Context 失败: {error}"))?;
    context.with(|context| {
        context
            .eval::<Function<'_>, _>(format!(
                "() => {{\n'use strict';\nreturn (\n{formula}\n);\n}}"
            ))
            .catch(&context)
            .map(|_| ())
            .map_err(|error| format!("高级优先级公式语法错误: {error}"))
    })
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
        .and_then(|value| serde_json::to_string(&value))
        .map_err(|error| format!("编码高级优先级上下文失败: {error}"))?;
    let source = format!(
        "(() => {{\n\
         'use strict';\n\
         const deepFreeze = value => {{\n\
           if (value && typeof value === 'object' && !Object.isFrozen(value)) {{\n\
             Object.freeze(value);\n\
             for (const key of Reflect.ownKeys(value)) deepFreeze(value[key]);\n\
           }}\n\
           return value;\n\
         }};\n\
         const context = deepFreeze(JSON.parse({encoded}));\n\
         const provider = context.provider;\n\
         const extractor = context.extractor;\n\
         const result = (\n{formula}\n);\n\
         if (typeof result !== 'number' || !Number.isFinite(result)) {{\n\
           throw new Error('公式必须返回有限数字');\n\
         }}\n\
         return result;\n\
         }})()"
    );

    let runtime = Runtime::new().map_err(|error| format!("创建优先级 Runtime 失败: {error}"))?;
    runtime.set_memory_limit(MEMORY_LIMIT);
    runtime.set_max_stack_size(STACK_LIMIT);
    let started = Instant::now();
    runtime.set_interrupt_handler(Some(Box::new(move || started.elapsed() >= TIME_LIMIT)));
    let context =
        Context::full(&runtime).map_err(|error| format!("创建优先级 Context 失败: {error}"))?;
    context.with(|context| {
        context
            .eval::<f64, _>(source)
            .catch(&context)
            .map_err(|error| format!("计算有效优先级失败: {error}"))
    })
}

pub async fn recompute_all(state: &AppState) {
    let config = state.config.read().await.clone();
    for provider in &config.providers {
        recompute_with_config(state, &config.advanced_priority, provider).await;
    }
}

pub async fn recompute_provider(state: &AppState, provider_id: &str) {
    let (settings, provider) = {
        let config = state.config.read().await;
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
    recompute_with_config(state, &settings, &provider).await;
}

async fn recompute_with_config(
    state: &AppState,
    settings: &AdvancedPriorityConfig,
    provider: &ProviderConfig,
) {
    let extractor = state.runtime.extractor_snapshot(&provider.id).await;
    // TODO: extractor.status == "loading" 时保持现有有效优先级，不执行公式。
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
