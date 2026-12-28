use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::header::{ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::serve::{Listener, ListenerExt};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::io::{Cursor, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

const CLIENT_KEY: &str = "bench-client-key";
const MGMT_KEY: &str = "bench-mgmt-key";
const TOKENS_PER_REQ: u64 = 100;

struct MockState {
    plain_sse_chunks: Vec<Bytes>,
    zstd_sse_chunks_22: Vec<Bytes>,
    zstd_sse_chunks_222: Vec<Bytes>,
    large_json_zstd: Bytes,
    slow_stream_chunks_sent: AtomicU64,
    slow_stream_completed: AtomicU64,
    slow_stream_aborted: AtomicU64,
}

struct ChildGuard {
    child: Child,
    config_path: PathBuf,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config_path);
    }
}

#[derive(Clone, Copy, Default)]
struct ProcMetrics {
    cpu_ticks: u64,
    rss_kib: u64,
}

fn read_proc_metrics(pid: u32) -> ProcMetrics {
    let mut out = ProcMetrics::default();
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some((_, rest)) = stat.rsplit_once(')')
    {
        let fields: Vec<&str> = rest.split_whitespace().collect();
        // After ") ", field index 11 = utime, 12 = stime (1-indexed 14, 15).
        if fields.len() > 13 {
            let utime: u64 = fields[11].parse().unwrap_or(0);
            let stime: u64 = fields[12].parse().unwrap_or(0);
            out.cpu_ticks = utime.saturating_add(stime);
        }
    }
    if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(num) = rest.split_whitespace().next() {
                    out.rss_kib = num.parse().unwrap_or(0);
                }
                break;
            }
        }
    }
    out
}

fn cpu_ticks_to_ms(ticks: u64) -> f64 {
    // Linux USER_HZ is standard 100 ticks/sec.
    (ticks as f64) * 10.0
}

fn build_sse_payload(num_deltas: usize, delta_text: &str) -> Vec<Bytes> {
    let mut chunks = Vec::with_capacity(num_deltas + 2);
    chunks.push(Bytes::from(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bench\"}}\n\n",
    ));
    for i in 0..num_deltas {
        chunks.push(Bytes::from(format!(
            "data: {{\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"{delta_text}_{i}\"}}\n\n"
        )));
    }
    chunks.push(Bytes::from(format!(
        "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_bench\",\"usage\":{{\"input_tokens\":40,\"output_tokens\":60,\"total_tokens\":{TOKENS_PER_REQ}}}}}}}\n\n"
    )));
    chunks
}

fn realistic_text_segment(seed: u64, words: usize) -> String {
    const VOCAB: &[&str] = &[
        "async", "runtime", "socket", "buffer", "stream", "token", "latency", "gateway", "router",
        "circuit", "window", "timeout", "payload", "header", "decode", "encode", "zstd", "brotli",
        "frame", "channel", "cancel", "guard", "snapshot", "atomic", "sandbox", "worker",
        "upstream", "client", "metrics", "trace", "backoff", "retry", "session", "sticky", "cache",
        "prompt", "delta", "output", "server", "memory", "kernel", "epoll", "tokio", "hyper",
        "axum", "proxy", "config", "reload",
    ];
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(words * 8);
    for i in 0..words {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        if i > 0 {
            out.push(' ');
        }
        out.push_str(VOCAB[(x as usize) % VOCAB.len()]);
        if (x & 7) == 0 {
            out.push_str(&format!("#{}", (x >> 8) % 997));
        }
    }
    out
}

fn build_realistic_sse_payload(num_deltas: usize) -> Vec<Bytes> {
    let mut chunks = Vec::with_capacity(num_deltas + 2);
    chunks.push(Bytes::from(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bench\"}}\n\n",
    ));
    for i in 0..num_deltas {
        let seg = realistic_text_segment(i as u64 + 1, 10);
        chunks.push(Bytes::from(format!(
            "data: {{\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"{seg}\"}}\n\n"
        )));
    }
    chunks.push(Bytes::from(format!(
        "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_bench\",\"usage\":{{\"input_tokens\":40,\"output_tokens\":60,\"total_tokens\":{TOKENS_PER_REQ}}}}}}}\n\n"
    )));
    chunks
}

fn build_flushed_zstd_chunks(events: &[Bytes], batch_size: usize) -> Vec<Bytes> {
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
    let mut out = Vec::new();
    let mut i = 0;
    while i < events.len() {
        let end = if i == 0 || i + 1 == events.len() {
            // Keep first (`response.created`) and last (`response.completed`) as distinct flushed chunks.
            i + 1
        } else {
            (i + batch_size).min(events.len() - 1)
        };
        for ev in &events[i..end] {
            encoder.write_all(ev).unwrap();
        }
        if end == events.len() {
            let tail = encoder.finish().unwrap();
            if !tail.is_empty() {
                out.push(Bytes::from(tail));
            }
            break;
        }
        encoder.flush().unwrap();
        let buf = encoder.get_mut();
        if !buf.is_empty() {
            out.push(Bytes::from(std::mem::take(buf)));
        }
        i = end;
    }
    out
}

fn build_large_json(segments: usize) -> Bytes {
    let mut text = String::with_capacity(segments * 96);
    for i in 0..segments {
        if i > 0 {
            text.push(' ');
        }
        text.push_str(&realistic_text_segment(i as u64 + 10_000, 12));
    }
    Bytes::from(format!(
        "{{\"id\":\"resp_json\",\"status\":\"completed\",\"output\":[{{\"type\":\"message\",\"content\":[{{\"type\":\"output_text\",\"text\":\"{text}\"}}]}}],\"usage\":{{\"input_tokens\":40,\"output_tokens\":60,\"total_tokens\":{TOKENS_PER_REQ}}}}}"
    ))
}

async fn mock_responses(State(state): State<Arc<MockState>>, body: Bytes) -> Response {
    // Peek only the prefix so the mock upstream itself does not burn CPU parsing 256 KiB bodies.
    let head = &body[..body.len().min(128)];
    let head_str = std::str::from_utf8(head).unwrap_or_default();
    let model = if head_str.contains("\"zstd-sse-222\"") {
        "zstd-sse-222"
    } else if head_str.contains("\"zstd-sse\"") {
        "zstd-sse"
    } else if head_str.contains("\"zstd-json\"") {
        "zstd-json"
    } else if head_str.contains("\"slow-sse\"") {
        "slow-sse"
    } else {
        assert!(
            !head_str.contains("\"mapped-alias\""),
            "proxy failed to rewrite mapped-alias model!"
        );
        "plain-sse"
    };

    match model {
        "zstd-sse" => {
            let chunks = state.zstd_sse_chunks_22.clone();
            let stream = stream::iter(chunks.into_iter().map(Ok::<Bytes, std::io::Error>));
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .header(CONTENT_ENCODING, "zstd")
                .body(Body::from_stream(stream))
                .unwrap()
        }
        "zstd-sse-222" => {
            let chunks = state.zstd_sse_chunks_222.clone();
            let stream = stream::iter(chunks.into_iter().map(Ok::<Bytes, std::io::Error>));
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .header(CONTENT_ENCODING, "zstd")
                .body(Body::from_stream(stream))
                .unwrap()
        }
        "zstd-json" => Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_ENCODING, "zstd")
            .body(Body::from(state.large_json_zstd.clone()))
            .unwrap(),
        "slow-sse" => {
            let state_clone = Arc::clone(&state);
            struct StreamDropTracker {
                state: Arc<MockState>,
                finished: bool,
            }
            impl Drop for StreamDropTracker {
                fn drop(&mut self) {
                    if self.finished {
                        self.state
                            .slow_stream_completed
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.state
                            .slow_stream_aborted
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            let stream = async_stream::stream! {
                let mut tracker = StreamDropTracker {
                    state: state_clone,
                    finished: false,
                };
                for i in 0..80usize {
                    let chunk = Bytes::from(format!(
                        "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"chunk_{i:03}_padding_for_streaming_test\"}}\n\n"
                    ));
                    tracker.state.slow_stream_chunks_sent.fetch_add(1, Ordering::Relaxed);
                    yield Ok::<Bytes, std::io::Error>(chunk);
                    tokio::time::sleep(Duration::from_millis(8)).await;
                }
                tracker.state.slow_stream_chunks_sent.fetch_add(1, Ordering::Relaxed);
                tracker.finished = true;
                yield Ok(Bytes::from(format!(
                    "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_slow\",\"usage\":{{\"input_tokens\":40,\"output_tokens\":60,\"total_tokens\":{TOKENS_PER_REQ}}}}}}}\n\n"
                )));
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }
        _ => {
            let chunks = state.plain_sse_chunks.clone();
            let stream = stream::iter(chunks.into_iter().map(Ok::<Bytes, std::io::Error>));
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }
    }
}

async fn reserve_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

async fn start_mock_upstream(state: Arc<MockState>) -> SocketAddr {
    let app = Router::new()
        .route("/v1/responses", post(mock_responses))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .tap_io(|stream| {
            let _ = stream.set_nodelay(true);
        });
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

fn find_release_binary() -> PathBuf {
    if let Ok(custom) = std::env::var("MYPROXY_BIN") {
        let p = PathBuf::from(custom);
        if p.exists() {
            return p;
        }
    }
    let candidate = PathBuf::from("target/release/myproxyapi");
    if candidate.exists() {
        return candidate;
    }
    panic!(
        "Release binary not found at target/release/myproxyapi. Run `cargo build --release` first."
    );
}

async fn start_proxy(upstream_addr: SocketAddr, proxy_port: u16) -> ChildGuard {
    let config_path = std::env::temp_dir().join(format!(
        "myproxyapi-bench-{}-{}.yml",
        std::process::id(),
        proxy_port
    ));
    let yaml = format!(
        r#"server:
  listen: 127.0.0.1:{proxy_port}
  web_dir: web/dist
  max_request_body_bytes: 16777216
management:
  key: {MGMT_KEY}
api_keys:
  - {CLIENT_KEY}
websocket:
  managed: true
responses:
  retry_before_output: true
  stream_error_marks_long_failure: true
session_affinity:
  ttl_seconds: 86400
history_limit: 500
log_limit: 500
debug:
  capture_messages: false
  message_limit: 0
  max_bytes_per_request: 1048576
advanced_priority:
  enabled: false
extractors:
  refresh_interval_seconds: 0
rules: []
providers:
  - id: mock
    name: MockUpstream
    base_url: http://{upstream_addr}/v1
    api_key: sk-upstream-mock
    priority: 100
    enabled: true
    websockets: false
    timeout_seconds: 30
    models:
      mappings:
        - from: plain-sse
          to: plain-sse
        - from: mapped-alias
          to: plain-sse
        - from: zstd-sse
          to: zstd-sse
        - from: zstd-sse-222
          to: zstd-sse-222
        - from: zstd-json
          to: zstd-json
        - from: slow-sse
          to: slow-sse
"#
    );
    std::fs::write(&config_path, yaml).expect("write bench config");

    let bin = find_release_binary();
    let child = Command::new(&bin)
        .args(["--config", config_path.to_str().unwrap()])
        .env("RUST_LOG", "myproxyapi=error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn myproxyapi");

    let guard = ChildGuard { child, config_path };
    let health_url = format!("http://127.0.0.1:{proxy_port}/api/health");
    let client = reqwest::Client::new();
    for _ in 0..100 {
        if let Ok(resp) = client.get(&health_url).send().await
            && resp.status().is_success()
        {
            return guard;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("myproxyapi failed to become healthy on {health_url}");
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn run_one_request(
    client: &reqwest::Client,
    url: &str,
    body: &Bytes,
    accept_encoding: Option<&str>,
    auth_header: Option<&str>,
) -> (Duration, Duration, usize, Option<String>) {
    let started = Instant::now();
    let mut req = client
        .post(url)
        .header(CONTENT_TYPE, "application/json")
        .body(body.clone());
    if let Some(ae) = accept_encoding {
        req = req.header(ACCEPT_ENCODING, ae);
    }
    if let Some(auth) = auth_header {
        req = req.header(AUTHORIZATION, auth);
    }
    let resp = req.send().await.expect("send request");
    assert!(
        resp.status().is_success(),
        "unexpected HTTP status: {}",
        resp.status()
    );
    let ce = resp
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let mut stream = resp.bytes_stream();
    let mut ttft: Option<Duration> = None;
    let mut bytes = 0usize;
    let mut chunks = 0usize;
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(c) => c,
            Err(err) => {
                if let Some(port_part) = url
                    .strip_prefix("http://127.0.0.1:")
                    .and_then(|s| s.split('/').next())
                    && let Ok(resp_if) = reqwest::Client::new()
                        .get(format!("http://127.0.0.1:{port_part}/api/in-flight"))
                        .header("x-management-key", MGMT_KEY)
                        .send()
                        .await
                    && let Ok(b) = resp_if.bytes().await
                {
                    eprintln!(
                        "PROXY /api/in-flight AT TIMEOUT: {}",
                        String::from_utf8_lossy(&b)
                    );
                }
                panic!("read chunk failed on {url} after {chunks} chunks / {bytes} bytes: {err:?}");
            }
        };
        if ttft.is_none() && !chunk.is_empty() {
            ttft = Some(started.elapsed());
        }
        bytes += chunk.len();
        chunks += 1;
    }
    let total = started.elapsed();
    (ttft.unwrap_or(total), total, bytes, ce)
}

async fn bench_sequential_latency(
    client: &reqwest::Client,
    url: &str,
    body: &Bytes,
    auth: Option<&str>,
    warmup: usize,
    iters: usize,
) -> (Vec<f64>, Vec<f64>) {
    for _ in 0..warmup {
        let _ = run_one_request(client, url, body, None, auth).await;
    }
    let mut ttfts_us = Vec::with_capacity(iters);
    let mut totals_us = Vec::with_capacity(iters);
    for _ in 0..iters {
        let (ttft, total, _, _) = run_one_request(client, url, body, None, auth).await;
        ttfts_us.push(ttft.as_secs_f64() * 1_000_000.0);
        totals_us.push(total.as_secs_f64() * 1_000_000.0);
    }
    ttfts_us.sort_by(|a, b| a.total_cmp(b));
    totals_us.sort_by(|a, b| a.total_cmp(b));
    (ttfts_us, totals_us)
}

struct ConcurrentBenchResult {
    wall: Duration,
    rps: f64,
    ttfts_ms: Vec<f64>,
    totals_ms: Vec<f64>,
    total_wire_bytes: usize,
    proxy_cpu_ms: f64,
    rss_kib: u64,
    sample_encoding: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn bench_concurrent(
    client: &reqwest::Client,
    url: &str,
    body: &Bytes,
    accept_encoding: Option<&str>,
    auth: Option<&str>,
    concurrency: usize,
    total_reqs: usize,
    proxy_pid: u32,
) -> ConcurrentBenchResult {
    // Concurrent warmup to fill both client->proxy and proxy->upstream keep-alive pools.
    let url = Arc::new(url.to_owned());
    let ae = accept_encoding.map(|s| Arc::new(s.to_owned()));
    let auth = auth.map(|s| Arc::new(s.to_owned()));

    let warm_next = Arc::new(AtomicUsize::new(0));
    let warm_total = concurrency * 2;
    let mut warm_handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let next = Arc::clone(&warm_next);
        let client = client.clone();
        let url = Arc::clone(&url);
        let body = body.clone();
        let ae = ae.clone();
        let auth = auth.clone();
        warm_handles.push(tokio::spawn(async move {
            while next.fetch_add(1, Ordering::Relaxed) < warm_total {
                let _ = run_one_request(
                    &client,
                    &url,
                    &body,
                    ae.as_deref().map(String::as_str),
                    auth.as_deref().map(String::as_str),
                )
                .await;
            }
        }));
    }
    for handle in warm_handles {
        handle.await.unwrap();
    }

    let before = read_proc_metrics(proxy_pid);
    let started = Instant::now();
    let next = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(concurrency);
    let per_worker_est = total_reqs / concurrency.max(1) + 16;
    for _ in 0..concurrency {
        let next = Arc::clone(&next);
        let client = client.clone();
        let url = Arc::clone(&url);
        let body = body.clone();
        let ae = ae.clone();
        let auth = auth.clone();
        handles.push(tokio::spawn(async move {
            let mut ttfts = Vec::with_capacity(per_worker_est);
            let mut totals = Vec::with_capacity(per_worker_est);
            let mut wire = 0usize;
            let mut sample_ce = None;
            while next.fetch_add(1, Ordering::Relaxed) < total_reqs {
                let (ttft, total, bytes, ce) = run_one_request(
                    &client,
                    &url,
                    &body,
                    ae.as_deref().map(String::as_str),
                    auth.as_deref().map(String::as_str),
                )
                .await;
                ttfts.push(ttft.as_secs_f64() * 1000.0);
                totals.push(total.as_secs_f64() * 1000.0);
                wire += bytes;
                if sample_ce.is_none() {
                    sample_ce = ce;
                }
            }
            (ttfts, totals, wire, sample_ce)
        }));
    }
    let mut ttfts_ms = Vec::with_capacity(total_reqs);
    let mut totals_ms = Vec::with_capacity(total_reqs);
    let mut total_wire_bytes = 0usize;
    let mut sample_encoding = None;
    for handle in handles {
        let (ttfts, totals, wire, ce) = handle.await.unwrap();
        ttfts_ms.extend(ttfts);
        totals_ms.extend(totals);
        total_wire_bytes += wire;
        if sample_encoding.is_none() {
            sample_encoding = ce;
        }
    }
    let wall = started.elapsed();
    let after = read_proc_metrics(proxy_pid);
    ttfts_ms.sort_by(|a, b| a.total_cmp(b));
    totals_ms.sort_by(|a, b| a.total_cmp(b));
    ConcurrentBenchResult {
        wall,
        rps: total_reqs as f64 / wall.as_secs_f64(),
        ttfts_ms,
        totals_ms,
        total_wire_bytes,
        proxy_cpu_ms: cpu_ticks_to_ms(after.cpu_ticks.saturating_sub(before.cpu_ticks)),
        rss_kib: after.rss_kib,
        sample_encoding,
    }
}

async fn get_mgmt_json(client: &reqwest::Client, url: &str) -> Value {
    let mut headers = HeaderMap::new();
    headers.insert("x-management-key", MGMT_KEY.parse().unwrap());
    let bytes = client
        .get(url)
        .headers(headers)
        .send()
        .await
        .expect("mgmt request")
        .bytes()
        .await
        .expect("mgmt bytes");
    serde_json::from_slice::<Value>(&bytes).expect("mgmt json")
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    if !Path::new("target/release/myproxyapi").exists() {
        eprintln!("Missing target/release/myproxyapi; run `cargo build --release` first.");
        std::process::exit(1);
    }

    let plain_sse_chunks = build_sse_payload(20, "hello_world_token");
    let plain_sse_bytes: usize = plain_sse_chunks.iter().map(Bytes::len).sum();

    let large_sse_chunks = build_realistic_sse_payload(220);
    let mut large_sse_plain = Vec::new();
    for c in &large_sse_chunks {
        large_sse_plain.extend_from_slice(c);
    }
    let large_sse_plain_len = large_sse_plain.len();
    // 22 flushed zstd chunks (created + 20 batches of 11 deltas + completed)
    let zstd_sse_chunks_22 = build_flushed_zstd_chunks(&large_sse_chunks, 11);
    // 222 flushed zstd chunks (1 zstd flush per SSE event — true per-delta streaming)
    let zstd_sse_chunks_222 = build_flushed_zstd_chunks(&large_sse_chunks, 1);

    // Sanity-verify both flushed streams decompress byte-for-byte back to `large_sse_plain`.
    for (label, chunks) in [
        ("zstd-sse-22", &zstd_sse_chunks_22),
        ("zstd-sse-222", &zstd_sse_chunks_222),
    ] {
        let mut concat = Vec::new();
        for c in chunks {
            concat.extend_from_slice(c);
        }
        let decoded = zstd::stream::decode_all(Cursor::new(&concat)).expect(label);
        assert_eq!(decoded, large_sse_plain, "{label} roundtrip mismatch");
    }
    let large_sse_zstd_len: usize = zstd_sse_chunks_22.iter().map(Bytes::len).sum();
    let large_sse_zstd_222_len: usize = zstd_sse_chunks_222.iter().map(Bytes::len).sum();

    let large_json_plain = build_large_json(350);
    let large_json_plain_len = large_json_plain.len();
    let large_json_zstd =
        Bytes::from(zstd::stream::encode_all(Cursor::new(&large_json_plain), 3).unwrap());

    let mock_state = Arc::new(MockState {
        plain_sse_chunks,
        zstd_sse_chunks_22,
        zstd_sse_chunks_222,
        large_json_zstd: large_json_zstd.clone(),
        slow_stream_chunks_sent: AtomicU64::new(0),
        slow_stream_completed: AtomicU64::new(0),
        slow_stream_aborted: AtomicU64::new(0),
    });

    let upstream_addr = start_mock_upstream(Arc::clone(&mock_state)).await;
    let proxy_port = reserve_port().await;
    let proxy = start_proxy(upstream_addr, proxy_port).await;
    let proxy_pid = proxy.child.id();

    let direct_url = format!("http://{upstream_addr}/v1/responses");
    let proxy_url = format!("http://127.0.0.1:{proxy_port}/v1/responses");
    let auth_value = format!("Bearer {CLIENT_KEY}");

    // Disable automatic decompression in reqwest so we inspect raw wire bytes & encodings accurately.
    let client = reqwest::Client::builder()
        .no_proxy()
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(5))
        .pool_max_idle_per_host(256)
        .build()
        .unwrap();

    if let Ok(mode) = std::env::var("BENCH_REPRO") {
        let conc: usize = std::env::var("BENCH_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(64);
        let reqs: usize = std::env::var("BENCH_REQS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(20_000);
        let rounds: usize = std::env::var("BENCH_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5);
        let (body, ae, target, auth) = match mode.as_str() {
            "direct" => (
                Bytes::from("{\"model\":\"plain-sse\",\"stream\":true,\"input\":\"bench\"}"),
                None,
                &direct_url,
                None,
            ),
            "zstd-json" => (
                Bytes::from("{\"model\":\"zstd-json\",\"stream\":false,\"input\":\"bench\"}"),
                Some("zstd"),
                &proxy_url,
                Some(auth_value.as_str()),
            ),
            "zstd-sse" => (
                Bytes::from("{\"model\":\"zstd-sse\",\"stream\":true,\"input\":\"bench\"}"),
                Some("zstd"),
                &proxy_url,
                Some(auth_value.as_str()),
            ),
            "zstd-sse-222" => (
                Bytes::from("{\"model\":\"zstd-sse-222\",\"stream\":true,\"input\":\"bench\"}"),
                Some("zstd"),
                &proxy_url,
                Some(auth_value.as_str()),
            ),
            "zstd-sse-222-direct" => (
                Bytes::from("{\"model\":\"zstd-sse-222\",\"stream\":true,\"input\":\"bench\"}"),
                Some("zstd"),
                &direct_url,
                None,
            ),
            _ => (
                Bytes::from("{\"model\":\"plain-sse\",\"stream\":true,\"input\":\"bench\"}"),
                None,
                &proxy_url,
                Some(auth_value.as_str()),
            ),
        };
        for round in 1..=rounds {
            let res =
                bench_concurrent(&client, target, &body, ae, auth, conc, reqs, proxy_pid).await;
            println!(
                "repro mode={mode} conc={conc} round={round} RPS={:.0} ttft_p50={:.3}ms ttft_p99={:.3}ms total_p50={:.3}ms total_p99={:.3}ms proxy_cpu={:.0}ms",
                res.rps,
                percentile(&res.ttfts_ms, 0.50),
                percentile(&res.ttfts_ms, 0.99),
                percentile(&res.totals_ms, 0.50),
                percentile(&res.totals_ms, 0.99),
                res.proxy_cpu_ms
            );
        }
        return;
    }

    println!("================================================================");
    println!("MyProxyApi Release Benchmark (pid={proxy_pid})");
    println!(
        "Payloads: plain-sse={} B (22 chunks), zstd-sse={} B raw -> {} B (22 flushed chunks) / {} B (222 per-event flushed chunks), zstd-json={} B raw -> {} B zstd",
        plain_sse_bytes,
        large_sse_plain_len,
        large_sse_zstd_len,
        large_sse_zstd_222_len,
        large_json_plain_len,
        large_json_zstd.len()
    );
    println!("================================================================\n");

    // ------------------------------------------------------------------
    // 1. Sequential TTFT & Total Latency Overhead (Direct vs Proxy)
    // ------------------------------------------------------------------
    let plain_body = Bytes::from("{\"model\":\"plain-sse\",\"stream\":true,\"input\":\"bench\"}");
    let (direct_ttft, direct_tot) =
        bench_sequential_latency(&client, &direct_url, &plain_body, None, 100, 1000).await;
    let (proxy_ttft, proxy_tot) = bench_sequential_latency(
        &client,
        &proxy_url,
        &plain_body,
        Some(&auth_value),
        100,
        1000,
    )
    .await;

    println!("[1] Proxy TTFT & Latency Overhead (1,000 sequential SSE requests, 22 chunks/req)");
    println!(
        "    Direct mock : TTFT p50={:6.1} us  p95={:6.1} us  p99={:6.1} us | Total p50={:6.1} us  p99={:6.1} us",
        percentile(&direct_ttft, 0.50),
        percentile(&direct_ttft, 0.95),
        percentile(&direct_ttft, 0.99),
        percentile(&direct_tot, 0.50),
        percentile(&direct_tot, 0.99),
    );
    println!(
        "    Via proxy   : TTFT p50={:6.1} us  p95={:6.1} us  p99={:6.1} us | Total p50={:6.1} us  p99={:6.1} us",
        percentile(&proxy_ttft, 0.50),
        percentile(&proxy_ttft, 0.95),
        percentile(&proxy_ttft, 0.99),
        percentile(&proxy_tot, 0.50),
        percentile(&proxy_tot, 0.99),
    );
    println!(
        "    Net overhead: TTFT Δp50={:+6.1} us  Δp95={:+6.1} us  Δp99={:+6.1} us | Total Δp50={:+6.1} us\n",
        percentile(&proxy_ttft, 0.50) - percentile(&direct_ttft, 0.50),
        percentile(&proxy_ttft, 0.95) - percentile(&direct_ttft, 0.95),
        percentile(&proxy_ttft, 0.99) - percentile(&direct_ttft, 0.99),
        percentile(&proxy_tot, 0.50) - percentile(&direct_tot, 0.50),
    );

    // ------------------------------------------------------------------
    // 2. High-Concurrency Plain SSE Throughput & RSS (20,000 reqs, warm pool)
    // ------------------------------------------------------------------
    let conc_plain = bench_concurrent(
        &client,
        &proxy_url,
        &plain_body,
        None,
        Some(&auth_value),
        64,
        20_000,
        proxy_pid,
    )
    .await;
    println!("[2] Concurrent Plain SSE Throughput (64 concurrency, 20,000 requests, warm pool)");
    println!(
        "    RPS={:.0} req/s ({:.0} chunks/s) | wall={:.2}s | TTFT p50={:.2} ms p99={:.2} ms | Total p99={:.2} ms",
        conc_plain.rps,
        conc_plain.rps * 22.0,
        conc_plain.wall.as_secs_f64(),
        percentile(&conc_plain.ttfts_ms, 0.50),
        percentile(&conc_plain.ttfts_ms, 0.99),
        percentile(&conc_plain.totals_ms, 0.99),
    );
    println!(
        "    Proxy CPU={:.0} ms ({:.1} us/req) | VmRSS={:.2} MiB\n",
        conc_plain.proxy_cpu_ms,
        (conc_plain.proxy_cpu_ms * 1000.0) / 20_000.0,
        conc_plain.rss_kib as f64 / 1024.0
    );

    // ------------------------------------------------------------------
    // 3A. Zstd SSE: Passthrough (Accept-Encoding: zstd) vs Decode (identity)
    // ------------------------------------------------------------------
    let zstd_sse_body = Bytes::from("{\"model\":\"zstd-sse\",\"stream\":true,\"input\":\"bench\"}");
    let sse_pass = bench_concurrent(
        &client,
        &proxy_url,
        &zstd_sse_body,
        Some("zstd"),
        Some(&auth_value),
        32,
        2000,
        proxy_pid,
    )
    .await;
    let sse_decode = bench_concurrent(
        &client,
        &proxy_url,
        &zstd_sse_body,
        Some("identity"),
        Some(&auth_value),
        32,
        2000,
        proxy_pid,
    )
    .await;
    println!(
        "[3A] Zstd SSE (~{:.1} KiB raw / {} B in 22 flushed chunks, 32 concurrency, 2,000 reqs)",
        large_sse_plain_len as f64 / 1024.0,
        large_sse_zstd_len
    );
    println!(
        "    Passthrough (CE={:?}): RPS={:6.0} | wire={:5.2} MiB | TTFT p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms",
        sse_pass.sample_encoding.as_deref().unwrap_or("none"),
        sse_pass.rps,
        sse_pass.total_wire_bytes as f64 / (1024.0 * 1024.0),
        percentile(&sse_pass.ttfts_ms, 0.50),
        percentile(&sse_pass.ttfts_ms, 0.99),
        sse_pass.proxy_cpu_ms,
    );
    println!(
        "    Decoded     (CE={:?}): RPS={:6.0} | wire={:5.2} MiB | TTFT p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms\n",
        sse_decode.sample_encoding.as_deref().unwrap_or("none"),
        sse_decode.rps,
        sse_decode.total_wire_bytes as f64 / (1024.0 * 1024.0),
        percentile(&sse_decode.ttfts_ms, 0.50),
        percentile(&sse_decode.ttfts_ms, 0.99),
        sse_decode.proxy_cpu_ms,
    );

    // ------------------------------------------------------------------
    // 3B. Zstd JSON: Passthrough (zstd) vs Re-compress (gzip)
    // ------------------------------------------------------------------
    let zstd_json_body =
        Bytes::from("{\"model\":\"zstd-json\",\"stream\":false,\"input\":\"bench\"}");
    let json_pass = bench_concurrent(
        &client,
        &proxy_url,
        &zstd_json_body,
        Some("zstd"),
        Some(&auth_value),
        32,
        2000,
        proxy_pid,
    )
    .await;
    let json_recompress = bench_concurrent(
        &client,
        &proxy_url,
        &zstd_json_body,
        Some("gzip"),
        Some(&auth_value),
        32,
        2000,
        proxy_pid,
    )
    .await;
    println!(
        "[3B] Zstd JSON (~{:.1} KiB raw / {} B zstd, 32 concurrency, 2,000 reqs)",
        large_json_plain_len as f64 / 1024.0,
        large_json_zstd.len()
    );
    println!(
        "    Passthrough  (CE={:?}): RPS={:6.0} | wire={:5.2} MiB | Total p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms",
        json_pass.sample_encoding.as_deref().unwrap_or("none"),
        json_pass.rps,
        json_pass.total_wire_bytes as f64 / (1024.0 * 1024.0),
        percentile(&json_pass.totals_ms, 0.50),
        percentile(&json_pass.totals_ms, 0.99),
        json_pass.proxy_cpu_ms,
    );
    println!(
        "    Re-encode gz (CE={:?}): RPS={:6.0} | wire={:5.2} MiB | Total p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms",
        json_recompress.sample_encoding.as_deref().unwrap_or("none"),
        json_recompress.rps,
        json_recompress.total_wire_bytes as f64 / (1024.0 * 1024.0),
        percentile(&json_recompress.totals_ms, 0.50),
        percentile(&json_recompress.totals_ms, 0.99),
        json_recompress.proxy_cpu_ms,
    );
    if json_recompress.proxy_cpu_ms > 0.0 && json_pass.proxy_cpu_ms > 0.0 {
        println!(
            "    Passthrough speedup: {:.2}x RPS | {:.1}% less proxy CPU\n",
            json_pass.rps / json_recompress.rps,
            (1.0 - json_pass.proxy_cpu_ms / json_recompress.proxy_cpu_ms) * 100.0
        );
    } else {
        println!();
    }

    // ------------------------------------------------------------------
    // 4. Large-Context Request (256 KiB payload): Passthrough vs Model Rewrite
    // ------------------------------------------------------------------
    let big_blob = "X".repeat(256 * 1024);
    let large_req_same = Bytes::from(format!(
        "{{\"model\":\"plain-sse\",\"stream\":true,\"prompt_cache_key\":\"sess_large\",\"input\":[{{\"role\":\"user\",\"content\":\"{big_blob}\"}}]}}"
    ));
    let large_req_rewrite = Bytes::from(format!(
        "{{\"model\":\"mapped-alias\",\"stream\":true,\"prompt_cache_key\":\"sess_large_rw\",\"input\":[{{\"role\":\"user\",\"content\":\"{big_blob}\"}}]}}"
    ));
    let large_same = bench_concurrent(
        &client,
        &proxy_url,
        &large_req_same,
        None,
        Some(&auth_value),
        32,
        1000,
        proxy_pid,
    )
    .await;
    let large_rewrite = bench_concurrent(
        &client,
        &proxy_url,
        &large_req_rewrite,
        None,
        Some(&auth_value),
        32,
        1000,
        proxy_pid,
    )
    .await;
    println!(
        "[4] Large-Context Request ({:.0} KiB body, 32 concurrency, 1,000 reqs)",
        large_req_same.len() as f64 / 1024.0
    );
    println!(
        "    Passthrough  (same model)   : RPS={:6.0} | TTFT p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms ({:.0} us/req)",
        large_same.rps,
        percentile(&large_same.ttfts_ms, 0.50),
        percentile(&large_same.ttfts_ms, 0.99),
        large_same.proxy_cpu_ms,
        (large_same.proxy_cpu_ms * 1000.0) / 1000.0,
    );
    println!(
        "    Model rewrite (zero-DOM)    : RPS={:6.0} | TTFT p50={:.2} ms p99={:.2} ms | Proxy CPU={:5.0} ms ({:.0} us/req)\n",
        large_rewrite.rps,
        percentile(&large_rewrite.ttfts_ms, 0.50),
        percentile(&large_rewrite.ttfts_ms, 0.99),
        large_rewrite.proxy_cpu_ms,
        (large_rewrite.proxy_cpu_ms * 1000.0) / 1000.0,
    );

    // ------------------------------------------------------------------
    // 5. Cancellation Safety Stress Test (300 concurrent SSE, 240 mid-stream hard disconnects)
    // ------------------------------------------------------------------
    let slow_body = Bytes::from("{\"model\":\"slow-sse\",\"stream\":true,\"input\":\"cancel\"}");
    let total_cancel_reqs = 300usize;
    let disconnect_target = 240usize;
    let client_aborted = Arc::new(AtomicUsize::new(0));
    let client_completed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(total_cancel_reqs);

    let cancel_started = Instant::now();
    for i in 0..total_cancel_reqs {
        let should_disconnect = i < disconnect_target;
        let stop_after_chunks = (i % 5) + 1;
        let url = proxy_url.clone();
        let body = slow_body.clone();
        let auth = auth_value.clone();
        let client_aborted = Arc::clone(&client_aborted);
        let client_completed = Arc::clone(&client_completed);
        handles.push(tokio::spawn(async move {
            // Fresh client per disconnecting stream so dropping closes TCP immediately.
            let c = reqwest::Client::builder()
                .no_proxy()
                .pool_max_idle_per_host(0)
                .build()
                .unwrap();
            let resp = c
                .post(&url)
                .header(CONTENT_TYPE, "application/json")
                .header(AUTHORIZATION, auth)
                .body(body)
                .send()
                .await
                .expect("slow sse send");
            assert!(resp.status().is_success());
            let mut stream = resp.bytes_stream();
            let mut count = 0usize;
            while let Some(chunk) = stream.next().await {
                let _ = chunk.expect("slow sse chunk");
                count += 1;
                if should_disconnect && count >= stop_after_chunks {
                    drop(stream);
                    drop(c);
                    client_aborted.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }
            client_completed.fetch_add(1, Ordering::Relaxed);
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }
    let cancel_wall = cancel_started.elapsed();

    // Poll /api/in-flight until 0 (max 3s).
    let in_flight_url = format!("http://127.0.0.1:{proxy_port}/api/in-flight");
    let stats_url = format!("http://127.0.0.1:{proxy_port}/api/stats");
    let mut remaining_in_flight = usize::MAX;
    let drain_started = Instant::now();
    while drain_started.elapsed() < Duration::from_secs(3) {
        let inflight = get_mgmt_json(&client, &in_flight_url).await;
        remaining_in_flight = inflight.as_array().map(Vec::len).unwrap_or(usize::MAX);
        if remaining_in_flight == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let drain_ms = drain_started.elapsed().as_secs_f64() * 1000.0;
    let stats = get_mgmt_json(&client, &stats_url).await;
    let final_proc = read_proc_metrics(proxy_pid);

    let upstream_sent = mock_state.slow_stream_chunks_sent.load(Ordering::Relaxed);
    let upstream_aborted = mock_state.slow_stream_aborted.load(Ordering::Relaxed);
    let upstream_completed = mock_state.slow_stream_completed.load(Ordering::Relaxed);
    let max_possible_chunks = (total_cancel_reqs as u64) * 81;

    println!(
        "[5] Cancellation Safety Stress Test (300 concurrent SSE: 240 mid-stream drops + 60 full)"
    );
    println!(
        "    Wall={:.2}s | Drain to 0 in_flight={:.1} ms | Remaining in_flight={}",
        cancel_wall.as_secs_f64(),
        drain_ms,
        remaining_in_flight
    );
    println!(
        "    Client: aborted={}, completed={} | Upstream: aborted={}, completed={}",
        client_aborted.load(Ordering::Relaxed),
        client_completed.load(Ordering::Relaxed),
        upstream_aborted,
        upstream_completed
    );
    println!(
        "    Upstream chunks emitted: {} / {} ({:.1}% saved by cascade abort)",
        upstream_sent,
        max_possible_chunks,
        (1.0 - upstream_sent as f64 / max_possible_chunks as f64) * 100.0
    );
    println!(
        "    Gateway stats: requests={}, successes={}, failures={}, aborted={}, total_tokens={}",
        stats["gateway"]["requests"],
        stats["gateway"]["successes"],
        stats["gateway"]["failures"],
        stats["gateway"]["aborted"],
        stats["gateway"]["total_tokens"],
    );
    println!(
        "    Final Proxy VmRSS={:.2} MiB",
        final_proc.rss_kib as f64 / 1024.0
    );

    assert_eq!(
        remaining_in_flight, 0,
        "in_flight leaked after mid-stream disconnects!"
    );
    assert_eq!(
        upstream_aborted, disconnect_target as u64,
        "upstream streams should cascade-abort when clients disconnect"
    );
    assert_eq!(
        upstream_completed,
        (total_cancel_reqs - disconnect_target) as u64
    );
}
