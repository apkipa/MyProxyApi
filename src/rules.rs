use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_yaml::Value;
use std::time::Duration;

pub const DEFAULT_LONG_FAILURE_SECONDS: u64 = 300;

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
        #[serde(default = "default_long_failure")]
        duration_seconds: u64,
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
    pub fn matches(&self, facts: &FailureFacts<'_>) -> bool {
        self.when.matches(facts)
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
                long_failure_seconds,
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
                if long_failure_seconds == 0 {
                    return Err(format!(
                        "规则 {} 的 long_failure_seconds 必须大于 0",
                        self.name
                    ));
                }
            }
            RuleAction::LongFailure { duration_seconds }
            | RuleAction::PassThrough { duration_seconds }
                if duration_seconds == 0 =>
            {
                return Err(format!("规则 {} 的 duration_seconds 必须大于 0", self.name));
            }
            _ => {}
        }
        Ok(())
    }
}

pub fn retry_interval_duration(seconds: f64) -> Duration {
    Duration::from_millis((seconds * 1000.0).round() as u64)
}

impl RuleAction {
    pub fn implicit_pass_through() -> Self {
        Self::PassThrough {
            duration_seconds: default_long_failure(),
        }
    }
}

impl Condition {
    fn matches(&self, facts: &FailureFacts<'_>) -> bool {
        match self {
            Self::Constant(value) => *value,
            Self::All { all } => !all.is_empty() && all.iter().all(|item| item.matches(facts)),
            Self::Any { any } => !any.is_empty() && any.iter().any(|item| item.matches(facts)),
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
            Self::Predicate(predicate) => predicate.validate()?,
        }
        Ok(())
    }
}

impl Predicate {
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
