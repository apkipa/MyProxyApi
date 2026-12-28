use rquickjs::{CatchResultExt, Context, FromJs, Function, Persistent, Runtime};
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub const DEEP_FREEZE_JS: &str = "const deepFreeze = value => {\n\
  if (value && typeof value === 'object' && !Object.isFrozen(value)) {\n\
    Object.freeze(value);\n\
    for (const key of Reflect.ownKeys(value)) deepFreeze(value[key]);\n\
  }\n\
  return value;\n\
};";

#[must_use]
pub struct InterruptHandlerGuard {
    runtime: Runtime,
}

impl Drop for InterruptHandlerGuard {
    fn drop(&mut self) {
        self.runtime.set_interrupt_handler(None);
    }
}

pub fn install_interrupt_handler<F>(runtime: &Runtime, handler: F) -> InterruptHandlerGuard
where
    F: FnMut() -> bool + Send + 'static,
{
    runtime.set_interrupt_handler(Some(Box::new(handler)));
    InterruptHandlerGuard {
        runtime: runtime.clone(),
    }
}

pub fn new_sandbox_runtime(
    memory_limit: usize,
    stack_limit: usize,
    label: &str,
) -> Result<Runtime, String> {
    let runtime = Runtime::new().map_err(|error| format!("创建{label} Runtime 失败: {error}"))?;
    runtime.set_memory_limit(memory_limit);
    runtime.set_max_stack_size(stack_limit);
    Ok(runtime)
}

#[allow(clippy::too_many_arguments)]
pub fn validate_expression(
    source: &str,
    arg_name: &str,
    max_bytes: usize,
    memory_limit: usize,
    stack_limit: usize,
    time_limit: Duration,
    label: &str,
) -> Result<(), String> {
    if source.trim().is_empty() {
        return Err(format!("{label}不能为空"));
    }
    if source.len() > max_bytes {
        return Err(format!("{label}不能超过 {max_bytes} 字节"));
    }
    let runtime = new_sandbox_runtime(memory_limit, stack_limit, label)?;
    let context =
        Context::full(&runtime).map_err(|error| format!("创建{label}上下文失败: {error}"))?;
    // Start the execution budget after QuickJS builtins initialize so host scheduling jitter
    // during Context::full cannot falsely reject valid expressions on validation.
    let started = Instant::now();
    let _interrupt_guard =
        install_interrupt_handler(&runtime, move || started.elapsed() >= time_limit);
    context.with(|context| {
        context
            .eval::<Function<'_>, _>(format!(
                "({arg_name}) => {{\n'use strict';\nreturn (\n{source}\n);\n}}"
            ))
            .catch(&context)
            .map(|_| ())
            .map_err(|error| format!("{label}语法错误: {error}"))
    })
}

pub struct CachedFunctionRuntime {
    functions: HashMap<String, Persistent<Function<'static>>>,
    context: Context,
    runtime: Runtime,
    cache_limit: usize,
    time_limit: Duration,
}

impl CachedFunctionRuntime {
    pub fn new(
        memory_limit: usize,
        stack_limit: usize,
        time_limit: Duration,
        cache_limit: usize,
        label: &str,
    ) -> Result<Self, String> {
        let runtime = new_sandbox_runtime(memory_limit, stack_limit, label)?;
        let context =
            Context::full(&runtime).map_err(|error| format!("创建{label}上下文失败: {error}"))?;
        harden_context(&context)?;
        Ok(Self {
            functions: HashMap::new(),
            context,
            runtime,
            cache_limit,
            time_limit,
        })
    }

    pub fn call_cached<R>(
        &mut self,
        source: &str,
        arg_json: &str,
        label: &str,
        build_wrapper: impl FnOnce(&str) -> String,
    ) -> Result<R, String>
    where
        R: for<'js> FromJs<'js>,
    {
        let time_limit = self.time_limit;
        let started = Instant::now();
        let _interrupt_guard =
            install_interrupt_handler(&self.runtime, move || started.elapsed() >= time_limit);
        let Self {
            functions,
            context,
            cache_limit,
            ..
        } = self;
        context.with(|context| {
            if !functions.contains_key(source) {
                if functions.len() >= *cache_limit {
                    functions.clear();
                }
                let script = build_wrapper(source);
                let function = context
                    .eval::<Function<'_>, _>(script)
                    .catch(&context)
                    .map_err(|error| format!("编译{label}失败: {error}"))?;
                functions.insert(source.to_owned(), Persistent::save(&context, function));
            }
            let function = functions
                .get(source)
                .expect("cached JavaScript function exists")
                .clone()
                .restore(&context)
                .map_err(|error| format!("恢复{label}失败: {error}"))?;
            function
                .call::<_, R>((arg_json,))
                .catch(&context)
                .map_err(|error| format!("执行{label}失败: {error}"))
        })
    }
}

pub fn harden_context(context: &Context) -> Result<(), String> {
    context.with(|context| {
        context
            .eval::<(), _>(
                "(() => {
                  'use strict';
                  const seen = new Set();
                  const freeze = value => {
                    if ((typeof value !== 'object' && typeof value !== 'function') || value === null || seen.has(value)) return;
                    seen.add(value);
                    freeze(Object.getPrototypeOf(value));
                    for (const key of Reflect.ownKeys(value)) {
                      const descriptor = Object.getOwnPropertyDescriptor(value, key);
                      if ('value' in descriptor) freeze(descriptor.value);
                      if (descriptor.get) freeze(descriptor.get);
                      if (descriptor.set) freeze(descriptor.set);
                    }
                    Object.freeze(value);
                  };
                  freeze(globalThis);
                })()",
            )
            .catch(&context)
            .map_err(|error| format!("固化 JavaScript 执行环境失败: {error}"))
    })
}
