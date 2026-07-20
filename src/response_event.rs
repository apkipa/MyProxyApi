use serde_json::Value;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseEventKind {
    Lifecycle,
    Completed,
    Incomplete,
    Failed,
    Output,
    Unknown,
}

#[derive(Clone, Debug, Default)]
pub struct ResponseErrorInfo {
    pub code: Option<String>,
    pub error_type: Option<String>,
    pub message: Option<String>,
}

impl ResponseErrorInfo {
    pub fn from_json_bytes(body: &[u8]) -> Self {
        serde_json::from_slice(body)
            .ok()
            .map_or_else(Self::default, |value| Self::from_value(&value))
    }

    pub fn from_json_str(body: &str) -> Self {
        Self::from_json_bytes(body.as_bytes())
    }

    pub fn from_value(value: &Value) -> Self {
        let error = value
            .get("error")
            .filter(|error| !error.is_null())
            .or_else(|| {
                value
                    .get("response")
                    .and_then(|response| response.get("error"))
                    .filter(|error| !error.is_null())
            })
            .unwrap_or(value);
        Self::from_error_value(error)
    }

    pub fn from_error_value(error: &Value) -> Self {
        Self {
            code: error.get("code").and_then(value_as_string),
            error_type: error.get("type").and_then(value_as_string),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| error.as_str().map(str::to_owned)),
        }
    }
}

fn value_as_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_i64().map(|value| value.to_string()))
        .or_else(|| value.as_u64().map(|value| value.to_string()))
}

impl ResponseEventKind {
    pub fn from_type(event_type: Option<&str>) -> Self {
        match event_type {
            Some("response.created" | "response.in_progress" | "keepalive") => Self::Lifecycle,
            Some("response.completed" | "response.done") => Self::Completed,
            Some("response.incomplete") => Self::Incomplete,
            Some("error" | "response.failed") => Self::Failed,
            Some(_) => Self::Output,
            None => Self::Unknown,
        }
    }

    pub fn from_value(value: &Value) -> Self {
        Self::from_type(value.get("type").and_then(Value::as_str))
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Incomplete)
    }

    pub fn is_failure(self) -> bool {
        self == Self::Failed
    }

    pub fn is_lifecycle(self) -> bool {
        self == Self::Lifecycle
    }
}
