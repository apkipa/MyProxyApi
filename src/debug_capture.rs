use serde::Serialize;
use std::fmt::Write;

#[derive(Clone, Debug)]
pub struct DebugCaptureBuilder {
    request_id: u64,
    transport: String,
    max_bytes: usize,
    captured_bytes: usize,
    truncated: bool,
    messages: Vec<DebugMessageBuilder>,
}

#[derive(Clone, Debug)]
struct DebugMessageBuilder {
    direction: String,
    kind: String,
    provider: Option<String>,
    status: Option<u16>,
    content_type: Option<String>,
    body: Vec<u8>,
    original_bytes: usize,
    truncated: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct DebugCapture {
    pub request_id: u64,
    pub transport: String,
    pub captured_bytes: usize,
    pub max_bytes: usize,
    pub truncated: bool,
    pub messages: Vec<DebugMessage>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DebugMessage {
    pub sequence: usize,
    pub direction: String,
    pub kind: String,
    pub provider: Option<String>,
    pub status: Option<u16>,
    pub content_type: Option<String>,
    pub encoding: &'static str,
    pub body: String,
    pub original_bytes: usize,
    pub captured_bytes: usize,
    pub truncated: bool,
}

impl DebugCaptureBuilder {
    pub fn new(request_id: u64, transport: &str, max_bytes: usize) -> Self {
        Self {
            request_id,
            transport: transport.to_owned(),
            max_bytes,
            captured_bytes: 0,
            truncated: false,
            messages: Vec::new(),
        }
    }

    pub fn push_bytes(
        &mut self,
        direction: &str,
        kind: &str,
        provider: Option<&str>,
        status: Option<u16>,
        content_type: Option<&str>,
        body: &[u8],
    ) {
        let Some(index) = self.start_message(direction, kind, provider, status, content_type)
        else {
            self.truncated = true;
            return;
        };
        self.append_bytes(index, body);
    }

    pub fn start_message(
        &mut self,
        direction: &str,
        kind: &str,
        provider: Option<&str>,
        status: Option<u16>,
        content_type: Option<&str>,
    ) -> Option<usize> {
        if self.captured_bytes >= self.max_bytes {
            self.truncated = true;
            return None;
        }
        self.messages.push(DebugMessageBuilder {
            direction: direction.to_owned(),
            kind: kind.to_owned(),
            provider: provider.map(str::to_owned),
            status,
            content_type: content_type.map(str::to_owned),
            body: Vec::new(),
            original_bytes: 0,
            truncated: false,
        });
        Some(self.messages.len() - 1)
    }

    pub fn append_bytes(&mut self, index: usize, body: &[u8]) {
        let Some(message) = self.messages.get_mut(index) else {
            return;
        };
        message.original_bytes = message.original_bytes.saturating_add(body.len());
        let remaining = self.max_bytes.saturating_sub(self.captured_bytes);
        let take = remaining.min(body.len());
        message.body.extend_from_slice(&body[..take]);
        self.captured_bytes = self.captured_bytes.saturating_add(take);
        if take < body.len() {
            message.truncated = true;
            self.truncated = true;
        }
    }

    pub fn finish(self) -> DebugCapture {
        DebugCapture {
            request_id: self.request_id,
            transport: self.transport,
            captured_bytes: self.captured_bytes,
            max_bytes: self.max_bytes,
            truncated: self.truncated,
            messages: self
                .messages
                .into_iter()
                .enumerate()
                .map(|(index, message)| {
                    let captured_bytes = message.body.len();
                    let (encoding, body) = encode_body(&message.body);
                    DebugMessage {
                        sequence: index + 1,
                        direction: message.direction,
                        kind: message.kind,
                        provider: message.provider,
                        status: message.status,
                        content_type: message.content_type,
                        encoding,
                        body,
                        original_bytes: message.original_bytes,
                        captured_bytes,
                        truncated: message.truncated,
                    }
                })
                .collect(),
        }
    }
}

fn encode_body(body: &[u8]) -> (&'static str, String) {
    if let Ok(text) = std::str::from_utf8(body) {
        return ("utf8", text.to_owned());
    }
    let mut encoded = String::with_capacity(body.len().saturating_mul(2));
    for byte in body {
        let _ = write!(encoded, "{byte:02x}");
    }
    ("hex", encoded)
}
