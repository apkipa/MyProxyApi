use rquickjs::{CatchResultExt, Context};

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
