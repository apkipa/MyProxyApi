use rquickjs::{CatchResultExt, Context, Runtime};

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
