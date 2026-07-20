use bytes::Bytes;
use futures_util::Stream;
use serde::Serialize;
use std::fmt;
use std::io::{self, Read, Write as IoWrite};
use std::pin::Pin;
use std::sync::Arc;
use zstd::stream::write::Encoder;

const DEBUG_ZSTD_LEVEL: i32 = 1;
const DEBUG_STREAM_CHUNK_BYTES: usize = 16 * 1024;
type DebugJsonStream = Pin<Box<dyn Stream<Item = Result<Bytes, io::Error>> + Send>>;

#[derive(Debug)]
pub struct DebugCaptureBuilder {
    request_id: u64,
    transport: String,
    max_bytes: usize,
    captured_bytes: usize,
    truncated: bool,
    messages: Vec<DebugMessageBuilder>,
}

struct DebugMessageBuilder {
    direction: String,
    kind: String,
    provider: Option<String>,
    status: Option<u16>,
    content_type: Option<String>,
    encoder: Option<Encoder<'static, Vec<u8>>>,
    compressed_body: Option<Vec<u8>>,
    original_bytes: usize,
    captured_bytes: usize,
    truncated: bool,
    utf8_valid: bool,
    utf8_pending: [u8; 4],
    utf8_pending_len: usize,
}

#[derive(Debug)]
pub struct DebugCapture {
    pub(crate) request_id: u64,
    transport: String,
    captured_bytes: usize,
    max_bytes: usize,
    truncated: bool,
    messages: Vec<DebugMessage>,
}

#[derive(Debug)]
struct DebugMessage {
    sequence: usize,
    direction: String,
    kind: String,
    provider: Option<String>,
    status: Option<u16>,
    content_type: Option<String>,
    encoding: &'static str,
    compressed_body: Vec<u8>,
    original_bytes: usize,
    captured_bytes: usize,
    truncated: bool,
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
        self.finish_message(index);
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
        let encoder = match Encoder::new(Vec::new(), DEBUG_ZSTD_LEVEL) {
            Ok(encoder) => encoder,
            Err(_) => {
                self.truncated = true;
                return None;
            }
        };
        self.messages.push(DebugMessageBuilder {
            direction: direction.to_owned(),
            kind: kind.to_owned(),
            provider: provider.map(str::to_owned),
            status,
            content_type: content_type.map(str::to_owned),
            encoder: Some(encoder),
            compressed_body: None,
            original_bytes: 0,
            captured_bytes: 0,
            truncated: false,
            utf8_valid: true,
            utf8_pending: [0; 4],
            utf8_pending_len: 0,
        });
        Some(self.messages.len() - 1)
    }

    pub fn append_bytes(&mut self, index: usize, body: &[u8]) {
        let Some(message) = self.messages.get_mut(index) else {
            return;
        };
        message.original_bytes = message.original_bytes.saturating_add(body.len());
        if message.encoder.is_none() {
            message.truncated = true;
            self.truncated = true;
            return;
        }
        let remaining = self.max_bytes.saturating_sub(self.captured_bytes);
        let take = remaining.min(body.len());
        if message
            .encoder
            .as_mut()
            .is_some_and(|encoder| encoder.write_all(&body[..take]).is_ok())
        {
            message.observe_utf8(&body[..take]);
            message.captured_bytes = message.captured_bytes.saturating_add(take);
            self.captured_bytes = self.captured_bytes.saturating_add(take);
        } else {
            self.captured_bytes = self
                .captured_bytes
                .saturating_sub(message.captured_bytes);
            message.encoder = None;
            message.captured_bytes = 0;
            message.truncated = true;
            self.truncated = true;
        }
        if take < body.len() {
            message.truncated = true;
            self.truncated = true;
        }
    }

    fn finish_message(&mut self, index: usize) {
        let Some(message) = self.messages.get_mut(index) else {
            return;
        };
        let captured_bytes = message.captured_bytes;
        if !message.finish_compression() {
            self.captured_bytes = self.captured_bytes.saturating_sub(captured_bytes);
            self.truncated = true;
        }
    }

    pub fn finish(mut self) -> DebugCapture {
        for index in 0..self.messages.len() {
            self.finish_message(index);
        }
        let captured_bytes = self
            .messages
            .iter()
            .map(|message| message.captured_bytes)
            .sum();
        DebugCapture {
            request_id: self.request_id,
            transport: self.transport,
            captured_bytes,
            max_bytes: self.max_bytes,
            truncated: self.truncated,
            messages: self
                .messages
                .into_iter()
                .enumerate()
                .map(|(index, message)| {
                    let encoding = message.encoding();
                    DebugMessage {
                        sequence: index + 1,
                        direction: message.direction,
                        kind: message.kind,
                        provider: message.provider,
                        status: message.status,
                        content_type: message.content_type,
                        encoding,
                        compressed_body: message.compressed_body.unwrap_or_default(),
                        original_bytes: message.original_bytes,
                        captured_bytes: message.captured_bytes,
                        truncated: message.truncated,
                    }
                })
                .collect(),
        }
    }
}

impl DebugMessageBuilder {
    fn observe_utf8(&mut self, mut bytes: &[u8]) {
        if !self.utf8_valid {
            return;
        }
        if self.utf8_pending_len > 0 {
            let width = utf8_char_width(self.utf8_pending[0]);
            if width == 0 {
                self.utf8_valid = false;
                return;
            }
            let needed = width.saturating_sub(self.utf8_pending_len);
            let take = needed.min(bytes.len());
            self.utf8_pending[self.utf8_pending_len..self.utf8_pending_len + take]
                .copy_from_slice(&bytes[..take]);
            self.utf8_pending_len += take;
            bytes = &bytes[take..];
            if self.utf8_pending_len < width {
                return;
            }
            if std::str::from_utf8(&self.utf8_pending[..width]).is_err() {
                self.utf8_valid = false;
                return;
            }
            self.utf8_pending_len = 0;
        }
        // TODO: 根据实际 Debug chunk 分布做 benchmark 后，再评估使用 SIMD UTF-8 校验。
        if let Err(error) = std::str::from_utf8(bytes) {
            if error.error_len().is_some() {
                self.utf8_valid = false;
                return;
            }
            let pending = &bytes[error.valid_up_to()..];
            self.utf8_pending[..pending.len()].copy_from_slice(pending);
            self.utf8_pending_len = pending.len();
        }
    }

    fn encoding(&self) -> &'static str {
        if self.utf8_valid && self.utf8_pending_len == 0 {
            "utf8"
        } else {
            "hex"
        }
    }

    fn finish_compression(&mut self) -> bool {
        let Some(encoder) = self.encoder.take() else {
            return self.compressed_body.is_some();
        };
        match encoder.finish() {
            Ok(body) => {
                self.compressed_body = Some(body);
                true
            }
            Err(_) => {
                self.captured_bytes = 0;
                self.truncated = true;
                false
            }
        }
    }
}

impl fmt::Debug for DebugMessageBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DebugMessageBuilder")
            .field("direction", &self.direction)
            .field("kind", &self.kind)
            .field("provider", &self.provider)
            .field("status", &self.status)
            .field("content_type", &self.content_type)
            .field("original_bytes", &self.original_bytes)
            .field("captured_bytes", &self.captured_bytes)
            .field("truncated", &self.truncated)
            .field("encoding", &self.encoding())
            .finish_non_exhaustive()
    }
}

impl DebugCapture {
    pub fn into_json_stream(self: Arc<Self>) -> DebugJsonStream {
        self.into_json_stream_with(Vec::new(), Vec::new())
    }

    pub fn into_json_stream_with(
        self: Arc<Self>,
        prefix: Vec<u8>,
        suffix: Vec<u8>,
    ) -> DebugJsonStream {
        Box::pin(async_stream::try_stream! {
            if !prefix.is_empty() {
                yield Bytes::from(prefix);
            }
            let mut header = Vec::with_capacity(256);
            header.write_all(b"{\"request_id\":")?;
            write_json_value(&mut header, &self.request_id)?;
            header.write_all(b",\"transport\":")?;
            write_json_value(&mut header, &self.transport)?;
            header.write_all(b",\"captured_bytes\":")?;
            write_json_value(&mut header, &self.captured_bytes)?;
            header.write_all(b",\"max_bytes\":")?;
            write_json_value(&mut header, &self.max_bytes)?;
            header.write_all(b",\"truncated\":")?;
            write_json_value(&mut header, &self.truncated)?;
            header.write_all(b",\"messages\":[")?;
            yield Bytes::from(header);

            for (index, message) in self.messages.iter().enumerate() {
                let mut message_header = Vec::with_capacity(256);
                if index > 0 {
                    message_header.push(b',');
                }
                message.write_header(&mut message_header)?;
                yield Bytes::from(message_header);

                if message.captured_bytes > 0 {
                    let mut decoder = zstd::stream::read::Decoder::new(message.compressed_body.as_slice())?;
                    let mut buffer = [0u8; DEBUG_STREAM_CHUNK_BYTES];
                    let mut decoded_bytes = 0usize;
                    loop {
                        let read = decoder.read(&mut buffer)?;
                        if read == 0 {
                            break;
                        }
                        decoded_bytes = decoded_bytes.saturating_add(read);
                        if decoded_bytes > message.captured_bytes {
                            Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "解压调试消息后的大小超过记录值",
                            ))?;
                        }
                        let body = if message.encoding == "utf8" {
                            encode_json_string_bytes(&buffer[..read])
                        } else {
                            encode_hex(&buffer[..read])
                        };
                        yield Bytes::from(body);
                    }
                    if decoded_bytes != message.captured_bytes {
                        Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "解压调试消息后的大小不匹配",
                        ))?;
                    }
                }

                let mut message_footer = Vec::with_capacity(128);
                message.write_footer(&mut message_footer)?;
                yield Bytes::from(message_footer);
            }
            yield Bytes::from_static(b"]}");
            if !suffix.is_empty() {
                yield Bytes::from(suffix);
            }
        })
    }
}

impl DebugMessage {
    fn write_header(&self, writer: &mut Vec<u8>) -> io::Result<()> {
        writer.write_all(b"{\"sequence\":")?;
        write_json_value(writer, &self.sequence)?;
        writer.write_all(b",\"direction\":")?;
        write_json_value(writer, &self.direction)?;
        writer.write_all(b",\"kind\":")?;
        write_json_value(writer, &self.kind)?;
        writer.write_all(b",\"provider\":")?;
        write_json_value(writer, &self.provider)?;
        writer.write_all(b",\"status\":")?;
        write_json_value(writer, &self.status)?;
        writer.write_all(b",\"content_type\":")?;
        write_json_value(writer, &self.content_type)?;
        writer.write_all(b",\"encoding\":")?;
        write_json_value(writer, &self.encoding)?;
        writer.write_all(b",\"body\":\"")
    }

    fn write_footer(&self, writer: &mut Vec<u8>) -> io::Result<()> {
        writer.write_all(b"\",\"original_bytes\":")?;
        write_json_value(writer, &self.original_bytes)?;
        writer.write_all(b",\"captured_bytes\":")?;
        write_json_value(writer, &self.captured_bytes)?;
        writer.write_all(b",\"truncated\":")?;
        write_json_value(writer, &self.truncated)?;
        writer.write_all(b"}")
    }
}

fn write_json_value(writer: &mut Vec<u8>, value: &impl Serialize) -> io::Result<()> {
    serde_json::to_writer(writer, value).map_err(io::Error::other)
}

fn utf8_char_width(first: u8) -> usize {
    match first {
        0x00..=0x7f => 1,
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => 0,
    }
}

fn encode_json_string_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(bytes.len());
    let mut start = 0usize;
    for (index, &byte) in bytes.iter().enumerate() {
        if !matches!(byte, b'"' | b'\\' | 0x00..=0x1f) {
            continue;
        }
        encoded.extend_from_slice(&bytes[start..index]);
        match byte {
            b'"' => encoded.extend_from_slice(b"\\\""),
            b'\\' => encoded.extend_from_slice(b"\\\\"),
            b'\x08' => encoded.extend_from_slice(b"\\b"),
            b'\x0c' => encoded.extend_from_slice(b"\\f"),
            b'\n' => encoded.extend_from_slice(b"\\n"),
            b'\r' => encoded.extend_from_slice(b"\\r"),
            b'\t' => encoded.extend_from_slice(b"\\t"),
            0x00..=0x1f => write!(encoded, "\\u{byte:04x}").expect("writing to Vec cannot fail"),
            _ => unreachable!(),
        }
        start = index + 1;
    }
    encoded.extend_from_slice(&bytes[start..]);
    encoded
}

fn encode_hex(bytes: &[u8]) -> Vec<u8> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = vec![0u8; bytes.len() * 2];
    for (index, &byte) in bytes.iter().enumerate() {
        encoded[index * 2] = HEX[(byte >> 4) as usize];
        encoded[index * 2 + 1] = HEX[(byte & 0x0f) as usize];
    }
    encoded
}
