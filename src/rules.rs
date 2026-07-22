use axum::http::HeaderMap;
use rquickjs::{CatchResultExt, Context, Function, Persistent, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map as JsonMap, Value as JsonValue};
use serde_yaml::Value;
use std::cell::RefCell;
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub const DEFAULT_LONG_FAILURE_SECONDS: u64 = 300;
const JAVASCRIPT_MEMORY_LIMIT: usize = 64 * 1024 * 1024;
const JAVASCRIPT_STACK_LIMIT: usize = 256 * 1024;
const JAVASCRIPT_TIME_LIMIT: Duration = Duration::from_millis(5);
const JAVASCRIPT_CACHE_LIMIT: usize = 256;

struct JavaScriptRuntime {
    functions: HashMap<String, Persistent<Function<'static>>>,
    context: Context,
    runtime: Runtime,
}

thread_local! {
    static JAVASCRIPT_RUNTIME: RefCell<Option<Result<JavaScriptRuntime, String>>> = const { RefCell::new(None) };
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Rule {
    pub name: String,
    pub when: Condition,
    pub action: RuleAction,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Condition {
    Constant(bool),
    All { all: Vec<Condition> },
    Any { any: Vec<Condition> },
    JavaScript { javascript: String },
    Predicate(Predicate),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Predicate {
    pub field: String,
    #[serde(default)]
    pub op: Operator,
    #[serde(default)]
    pub value: Value,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operator {
    #[default]
    Eq,
    Ne,
    In,
    NotIn,
    Contains,
    StartsWith,
    EndsWith,
    Gt,
    Gte,
    Lt,
    Lte,
    Exists,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuleAction {
    ShortFailure {
        #[serde(default = "default_retry_interval")]
        interval_seconds: f64,
        #[serde(default = "default_max_attempts")]
        max_attempts: u32,
        #[serde(default = "default_long_failure")]
        long_failure_seconds: u64,
    },
    LongFailure {
        #[serde(default = "default_long_failure")]
        duration_seconds: u64,
    },
    PassThrough {
        #[serde(
            default,
            alias = "duration_seconds",
            skip_serializing_if = "Option::is_none"
        )]
        long_failure_seconds: Option<u64>,
    },
}

fn default_retry_interval() -> f64 {
    1.0
}

fn default_max_attempts() -> u32 {
    3
}

fn default_long_failure() -> u64 {
    DEFAULT_LONG_FAILURE_SECONDS
}

pub struct FailureFacts<'a> {
    pub provider_id: &'a str,
    pub provider_name: &'a str,
    pub provider_base_url: &'a str,
    pub provider_priority: i32,
    pub model: &'a str,
    pub stream: bool,
    pub attempt: u32,
    pub status: Option<u16>,
    pub error_kind: &'a str,
    pub error_code: Option<&'a str>,
    pub error_type: Option<&'a str>,
    pub error_message: Option<&'a str>,
    pub http_body: Option<&'a str>,
    pub headers: Option<&'a HeaderMap>,
}

enum FactValue<'a> {
    Text(&'a str),
    Number(i64),
    Bool(bool),
}

impl Rule {
    pub fn repair_value_shapes(&mut self) -> bool {
        self.when.repair_value_shapes()
    }

    pub fn matches(&self, facts: &FailureFacts<'_>) -> bool {
        self.when.matches(facts, &self.name)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("规则 name 不能为空".to_owned());
        }
        self.when.validate()?;
        match self.action {
            RuleAction::ShortFailure {
                interval_seconds,
                max_attempts,
                ..
            } => {
                if !interval_seconds.is_finite() || interval_seconds < 0.001 {
                    return Err(format!(
                        "规则 {} 的 interval_seconds 必须至少为 0.001 秒",
                        self.name
                    ));
                }
                if max_attempts == 0 {
                    return Err(format!("规则 {} 的 max_attempts 必须大于 0", self.name));
                }
            }
            RuleAction::LongFailure { duration_seconds } if duration_seconds == 0 => {
                return Err(format!("规则 {} 的 duration_seconds 必须大于 0", self.name));
            }
            RuleAction::PassThrough {
                long_failure_seconds: Some(duration_seconds),
            } if duration_seconds == 0 => {
                return Err(format!(
                    "规则 {} 的 long_failure_seconds 必须大于 0",
                    self.name
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

pub fn first_action(rules: &[Rule], facts: &FailureFacts<'_>) -> RuleAction {
    rules
        .iter()
        .find(|rule| rule.matches(facts))
        .map(|rule| rule.action.clone())
        .unwrap_or_else(RuleAction::implicit_pass_through)
}

pub fn long_failure_duration(action: &RuleAction) -> Option<u64> {
    match action {
        RuleAction::ShortFailure {
            long_failure_seconds,
            ..
        } => (*long_failure_seconds > 0).then_some(*long_failure_seconds),
        RuleAction::LongFailure { duration_seconds } => Some(*duration_seconds),
        RuleAction::PassThrough {
            long_failure_seconds,
        } => *long_failure_seconds,
    }
}

pub enum FailureDisposition {
    Retry { interval: Duration },
    LongFailure { duration_seconds: u64 },
    PassThrough { long_failure_seconds: Option<u64> },
}

pub fn failure_disposition(action: &RuleAction, attempt: u32) -> FailureDisposition {
    match action {
        RuleAction::ShortFailure {
            interval_seconds,
            max_attempts,
            ..
        } if attempt < *max_attempts => FailureDisposition::Retry {
            interval: retry_interval_duration(*interval_seconds),
        },
        RuleAction::ShortFailure {
            long_failure_seconds,
            ..
        } => FailureDisposition::LongFailure {
            duration_seconds: *long_failure_seconds,
        },
        RuleAction::LongFailure { duration_seconds } => FailureDisposition::LongFailure {
            duration_seconds: *duration_seconds,
        },
        RuleAction::PassThrough {
            long_failure_seconds,
        } => FailureDisposition::PassThrough {
            long_failure_seconds: *long_failure_seconds,
        },
    }
}

pub fn retry_interval_duration(seconds: f64) -> Duration {
    Duration::from_millis((seconds * 1000.0).round() as u64)
}

impl RuleAction {
    pub fn implicit_pass_through() -> Self {
        Self::PassThrough {
            long_failure_seconds: None,
        }
    }
}

impl Condition {
    fn repair_value_shapes(&mut self) -> bool {
        match self {
            Self::All { all } => {
                let mut repaired = false;
                for condition in all {
                    repaired |= condition.repair_value_shapes();
                }
                repaired
            }
            Self::Any { any } => {
                let mut repaired = false;
                for condition in any {
                    repaired |= condition.repair_value_shapes();
                }
                repaired
            }
            Self::Predicate(predicate) => predicate.repair_value_shape(),
            Self::Constant(_) | Self::JavaScript { .. } => false,
        }
    }

    fn matches(&self, facts: &FailureFacts<'_>, rule_name: &str) -> bool {
        match self {
            Self::Constant(value) => *value,
            Self::All { all } => {
                !all.is_empty() && all.iter().all(|item| item.matches(facts, rule_name))
            }
            Self::Any { any } => {
                !any.is_empty() && any.iter().any(|item| item.matches(facts, rule_name))
            }
            Self::JavaScript { javascript } => match evaluate_javascript(javascript, facts) {
                Ok(matched) => matched,
                Err(error) => {
                    tracing::warn!(rule = %rule_name, %error, "javascript failure condition evaluation failed");
                    false
                }
            },
            Self::Predicate(predicate) => predicate.matches(facts),
        }
    }

    fn validate(&self) -> Result<(), String> {
        match self {
            Self::Constant(_) => {}
            Self::All { all } => {
                if all.is_empty() {
                    return Err("规则 all 条件不能为空".to_owned());
                }
                for condition in all {
                    condition.validate()?;
                }
            }
            Self::Any { any } => {
                if any.is_empty() {
                    return Err("规则 any 条件不能为空".to_owned());
                }
                for condition in any {
                    condition.validate()?;
                }
            }
            Self::JavaScript { javascript } => validate_javascript(javascript)?,
            Self::Predicate(predicate) => predicate.validate()?,
        }
        Ok(())
    }
}

impl Predicate {
    fn repair_value_shape(&mut self) -> bool {
        match self.op {
            Operator::In | Operator::NotIn
                if !self.value.is_sequence() && !self.value.is_null() =>
            {
                self.value = Value::Sequence(vec![self.value.clone()]);
                true
            }
            Operator::Eq
            | Operator::Ne
            | Operator::Contains
            | Operator::StartsWith
            | Operator::EndsWith
            | Operator::Gt
            | Operator::Gte
            | Operator::Lt
            | Operator::Lte => {
                let Value::Sequence(items) = &self.value else {
                    return false;
                };
                let Some(first) = items.first() else {
                    return false;
                };
                self.value = first.clone();
                true
            }
            Operator::Exists | Operator::In | Operator::NotIn => false,
        }
    }

    fn matches(&self, facts: &FailureFacts<'_>) -> bool {
        let actual = fact_value(&self.field, facts);
        if matches!(self.op, Operator::Exists) {
            return actual.is_some();
        }
        let Some(actual) = actual else {
            return false;
        };

        match self.op {
            Operator::Eq => scalar_equals(&actual, &self.value),
            Operator::Ne => !scalar_equals(&actual, &self.value),
            Operator::In | Operator::NotIn => {
                let matched = self
                    .value
                    .as_sequence()
                    .is_some_and(|items| items.iter().any(|item| scalar_equals(&actual, item)));
                if matches!(self.op, Operator::NotIn) {
                    !matched
                } else {
                    matched
                }
            }
            Operator::Contains | Operator::StartsWith | Operator::EndsWith => {
                let (Some(actual), Some(expected)) = (fact_text(&actual), yaml_text(&self.value))
                else {
                    return false;
                };
                match self.op {
                    Operator::Contains => actual.contains(expected),
                    Operator::StartsWith => actual.starts_with(expected),
                    Operator::EndsWith => actual.ends_with(expected),
                    _ => false,
                }
            }
            Operator::Gt | Operator::Gte | Operator::Lt | Operator::Lte => {
                let (Some(actual), Some(expected)) =
                    (fact_number(&actual), yaml_number(&self.value))
                else {
                    return false;
                };
                match self.op {
                    Operator::Gt => actual > expected,
                    Operator::Gte => actual >= expected,
                    Operator::Lt => actual < expected,
                    Operator::Lte => actual <= expected,
                    _ => false,
                }
            }
            Operator::Exists => true,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if !valid_field(&self.field) {
            return Err(format!("不支持的规则字段: {}", self.field));
        }
        if matches!(self.op, Operator::In | Operator::NotIn) && !self.value.is_sequence() {
            return Err(format!(
                "字段 {} 使用 in/not_in 时 value 必须是数组",
                self.field
            ));
        }
        if matches!(
            self.op,
            Operator::Eq
                | Operator::Ne
                | Operator::Contains
                | Operator::StartsWith
                | Operator::EndsWith
                | Operator::Gt
                | Operator::Gte
                | Operator::Lt
                | Operator::Lte
        ) && self.value.is_sequence()
        {
            return Err(format!(
                "字段 {} 使用 {:?} 时 value 必须是单个值",
                self.field, self.op
            ));
        }
        if !matches!(self.op, Operator::Exists) && self.value.is_null() {
            return Err(format!("字段 {} 的规则缺少 value", self.field));
        }
        Ok(())
    }
}

fn valid_field(field: &str) -> bool {
    matches!(
        field,
        "http.status"
            | "http.body"
            | "provider.id"
            | "provider.name"
            | "provider.base_url"
            | "provider.priority"
            | "request.model"
            | "request.stream"
            | "attempt"
            | "timeout"
            | "error.kind"
            | "error.code"
            | "error.type"
            | "error.message"
    ) || field.starts_with("http.header.")
}

fn fact_value<'a>(field: &str, facts: &'a FailureFacts<'a>) -> Option<FactValue<'a>> {
    match field {
        "http.status" => facts
            .status
            .map(|value| FactValue::Number(i64::from(value))),
        "http.body" => facts.http_body.map(FactValue::Text),
        "provider.id" => Some(FactValue::Text(facts.provider_id)),
        "provider.name" => Some(FactValue::Text(facts.provider_name)),
        "provider.base_url" => Some(FactValue::Text(facts.provider_base_url)),
        "provider.priority" => Some(FactValue::Number(i64::from(facts.provider_priority))),
        "request.model" => Some(FactValue::Text(facts.model)),
        "request.stream" => Some(FactValue::Bool(facts.stream)),
        "attempt" => Some(FactValue::Number(i64::from(facts.attempt))),
        "timeout" => Some(FactValue::Bool(facts.error_kind == "timeout")),
        "error.kind" => Some(FactValue::Text(facts.error_kind)),
        "error.code" => facts.error_code.map(FactValue::Text),
        "error.type" => facts.error_type.map(FactValue::Text),
        "error.message" => facts.error_message.map(FactValue::Text),
        _ if field.starts_with("http.header.") => {
            let name = field.trim_start_matches("http.header.");
            facts
                .headers
                .and_then(|headers| headers.get(name))
                .and_then(|value| value.to_str().ok())
                .map(FactValue::Text)
        }
        _ => None,
    }
}

fn scalar_equals(actual: &FactValue<'_>, expected: &Value) -> bool {
    match actual {
        FactValue::Text(actual) => yaml_text(expected).is_some_and(|value| *actual == value),
        FactValue::Number(actual) => {
            yaml_number(expected).is_some_and(|value| (*actual as f64) == value)
        }
        FactValue::Bool(actual) => expected.as_bool().is_some_and(|value| *actual == value),
    }
}

fn fact_text<'a>(value: &'a FactValue<'a>) -> Option<&'a str> {
    match value {
        FactValue::Text(value) => Some(value),
        _ => None,
    }
}

fn fact_number(value: &FactValue<'_>) -> Option<f64> {
    match value {
        FactValue::Number(value) => Some(*value as f64),
        _ => None,
    }
}

fn yaml_text(value: &Value) -> Option<&str> {
    value.as_str()
}

fn yaml_number(value: &Value) -> Option<f64> {
    value
        .as_i64()
        .map(|value| value as f64)
        .or_else(|| value.as_u64().map(|value| value as f64))
        .or_else(|| value.as_f64())
}

fn validate_javascript(source: &str) -> Result<(), String> {
    if source.trim().is_empty() {
        return Err("JavaScript 条件不能为空".to_owned());
    }
    with_javascript_runtime(|engine| {
        engine.context.with(|context| {
            context
                .eval::<Function<'_>, _>(format!("ctx => (\n{source}\n)"))
                .catch(&context)
                .map(|_| ())
                .map_err(|error| format!("JavaScript 条件语法错误: {error}"))
        })
    })
}

fn evaluate_javascript(source: &str, facts: &FailureFacts<'_>) -> Result<bool, String> {
    let facts = serde_json::to_string(&javascript_facts(facts))
        .map_err(|error| format!("序列化 JavaScript 条件上下文失败: {error}"))?;
    with_javascript_runtime(|engine| {
        let started = Instant::now();
        let _interrupt_guard =
            crate::javascript::install_interrupt_handler(&engine.runtime, move || {
                started.elapsed() >= JAVASCRIPT_TIME_LIMIT
            });
        let result = (|| {
            let JavaScriptRuntime {
                functions, context, ..
            } = engine;
            context.with(|context| {
                if !functions.contains_key(source) {
                    if functions.len() >= JAVASCRIPT_CACHE_LIMIT {
                        functions.clear();
                    }
                    let script = format!(
                        "ctxJson => {{\n\
                     'use strict';\n\
                     const deepFreeze = value => {{\n\
                       if (value && typeof value === 'object' && !Object.isFrozen(value)) {{\n\
                         Object.freeze(value);\n\
                         for (const key of Reflect.ownKeys(value)) deepFreeze(value[key]);\n\
                       }}\n\
                       return value;\n\
                     }};\n\
                     const ctx = deepFreeze(JSON.parse(ctxJson));\n\
                     return (\n{source}\n);\n\
                     }}"
                    );
                    let function = context
                        .eval::<Function<'_>, _>(script)
                        .catch(&context)
                        .map_err(|error| format!("JavaScript 条件编译失败: {error}"))?;
                    functions.insert(source.to_owned(), Persistent::save(&context, function));
                }
                let function = functions
                    .get(source)
                    .expect("cached JavaScript condition exists")
                    .clone()
                    .restore(&context)
                    .map_err(|error| format!("恢复 JavaScript 条件失败: {error}"))?;
                function
                    .call::<_, bool>((facts.as_str(),))
                    .catch(&context)
                    .map_err(|error| format!("JavaScript 条件执行失败: {error}"))
            })
        })();
        result
    })
}

fn with_javascript_runtime<T>(
    callback: impl FnOnce(&mut JavaScriptRuntime) -> Result<T, String>,
) -> Result<T, String> {
    JAVASCRIPT_RUNTIME.with(|slot| {
        let mut slot = slot.borrow_mut();
        let runtime = slot.get_or_insert_with(|| {
            let runtime =
                Runtime::new().map_err(|error| format!("创建 JavaScript Runtime 失败: {error}"))?;
            runtime.set_memory_limit(JAVASCRIPT_MEMORY_LIMIT);
            runtime.set_max_stack_size(JAVASCRIPT_STACK_LIMIT);
            let context = Context::full(&runtime)
                .map_err(|error| format!("创建 JavaScript 上下文失败: {error}"))?;
            crate::javascript::harden_context(&context)?;
            Ok(JavaScriptRuntime {
                functions: HashMap::new(),
                context,
                runtime,
            })
        });
        match runtime {
            Ok(runtime) => callback(runtime),
            Err(error) => Err(error.clone()),
        }
    })
}

fn javascript_facts(facts: &FailureFacts<'_>) -> JsonValue {
    let mut headers = JsonMap::new();
    if let Some(source) = facts.headers {
        for (name, value) in source {
            if let Ok(value) = value.to_str() {
                headers.insert(
                    name.as_str().to_owned(),
                    JsonValue::String(value.to_owned()),
                );
            }
        }
    }
    json!({
        "http": {
            "status": facts.status,
            "body": facts.http_body,
            "headers": headers,
        },
        "provider": {
            "id": facts.provider_id,
            "name": facts.provider_name,
            "base_url": facts.provider_base_url,
            "priority": facts.provider_priority,
        },
        "request": {
            "model": facts.model,
            "stream": facts.stream,
        },
        "attempt": facts.attempt,
        "timeout": facts.error_kind == "timeout",
        "error": {
            "kind": facts.error_kind,
            "code": facts.error_code,
            "type": facts.error_type,
            "message": facts.error_message,
        },
    })
}
