use crate::config::{AdvancedPriorityConfig, AppConfig, ProviderConfig};
use crate::extractor::ExtractorSnapshot;
use crate::state::AppState;
use rquickjs::{CatchResultExt, Context, Function, Persistent, Runtime};
use serde_json::json;
use std::cell::RefCell;
use std::collections::HashMap;
use std::time::{Duration, Instant};

const MEMORY_LIMIT: usize = 64 * 1024 * 1024;
const STACK_LIMIT: usize = 256 * 1024;
const TIME_LIMIT: Duration = Duration::from_millis(5);
const FORMULA_MAX_BYTES: usize = 256 * 1024;
const FORMULA_CACHE_LIMIT: usize = 64;

struct FormulaRuntime {
    functions: HashMap<String, Persistent<Function<'static>>>,
    context: Context,
    runtime: Runtime,
}

thread_local! {
    static FORMULA_RUNTIME: RefCell<Option<Result<FormulaRuntime, String>>> = const { RefCell::new(None) };
}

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
    let _interrupt_guard = crate::javascript::install_interrupt_handler(&runtime, move || {
        started.elapsed() >= TIME_LIMIT
    });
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
        .map_err(|error| format!("编码高级优先级上下文失败: {error}"))?;
    with_formula_runtime(|engine| {
        let started = Instant::now();
        let _interrupt_guard =
            crate::javascript::install_interrupt_handler(&engine.runtime, move || {
                started.elapsed() >= TIME_LIMIT
            });
        let result = (|| {
            let FormulaRuntime {
                functions, context, ..
            } = engine;
            context.with(|context| {
                if !functions.contains_key(formula) {
                    if functions.len() >= FORMULA_CACHE_LIMIT {
                        functions.clear();
                    }
                    let source = format!(
                        "contextJson => {{\n\
                         'use strict';\n\
                         const deepFreeze = value => {{\n\
                           if (value && typeof value === 'object' && !Object.isFrozen(value)) {{\n\
                             Object.freeze(value);\n\
                             for (const key of Reflect.ownKeys(value)) deepFreeze(value[key]);\n\
                           }}\n\
                           return value;\n\
                         }};\n\
                         const context = deepFreeze(JSON.parse(contextJson));\n\
                         const provider = context.provider;\n\
                         const extractor = context.extractor;\n\
                         const result = (\n{formula}\n);\n\
                         if (typeof result !== 'number' || !Number.isFinite(result)) {{\n\
                           throw new Error('公式必须返回有限数字');\n\
                         }}\n\
                         return result;\n\
                         }}"
                    );
                    let function = context
                        .eval::<Function<'_>, _>(source)
                        .catch(&context)
                        .map_err(|error| format!("编译高级优先级公式失败: {error}"))?;
                    functions.insert(formula.to_owned(), Persistent::save(&context, function));
                }
                let function = functions
                    .get(formula)
                    .expect("cached priority formula exists")
                    .clone()
                    .restore(&context)
                    .map_err(|error| format!("恢复高级优先级公式失败: {error}"))?;
                function
                    .call::<_, f64>((encoded.as_str(),))
                    .catch(&context)
                    .map_err(|error| format!("计算有效优先级失败: {error}"))
            })
        })();
        result
    })
}

fn with_formula_runtime<T>(
    callback: impl FnOnce(&mut FormulaRuntime) -> Result<T, String>,
) -> Result<T, String> {
    FORMULA_RUNTIME.with(|slot| {
        let mut slot = slot.borrow_mut();
        let engine = slot.get_or_insert_with(|| {
            let runtime =
                Runtime::new().map_err(|error| format!("创建优先级 Runtime 失败: {error}"))?;
            runtime.set_memory_limit(MEMORY_LIMIT);
            runtime.set_max_stack_size(STACK_LIMIT);
            let context = Context::full(&runtime)
                .map_err(|error| format!("创建优先级 Context 失败: {error}"))?;
            crate::javascript::harden_context(&context)?;
            Ok(FormulaRuntime {
                functions: HashMap::new(),
                context,
                runtime,
            })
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

pub async fn recompute_after_config_change(state: &AppState, previous: &AppConfig) {
    let snapshot = state.snapshot();
    let config = &snapshot.config;
    let settings_changed = previous.advanced_priority != config.advanced_priority;
    let previous_by_id: HashMap<_, _> = previous
        .providers
        .iter()
        .map(|provider| (provider.id.as_str(), provider))
        .collect();

    for provider in &config.providers {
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
        recompute_with_config(state, &config.advanced_priority, provider).await;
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
