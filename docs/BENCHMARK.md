# MyProxyApi 基准测试与性能调优记录

本文档记录 `MyProxyApi` 的黑盒压测方法、四类负载并发扩展实测曲线（含真实逐块 `ZSTD_e_flush` 压缩 SSE）、222-chunk 极细粒度微块并发拐点的实测归因、五轮 `perf` 驱动优化演进，以及压测期间定位并解决的上游 `hyper 1.10.1` HTTP/1.1 chunked flush 缺陷。

---

## 一、测试环境与复现方式

- **硬件 / OS**：Intel Core Ultra 9 275HX（24 核），Linux WSL2，本地 `127.0.0.1` loopback。
- **架构**：黑盒压测套件 [examples/bench.rs](../examples/bench.rs) 启动真实编译的 `target/release/myproxyapi`，对接同机 Mock Axum/Hyper 上游；开启客户端鉴权、优先级路由、会话粘性、SSE/JSON 旁路解析、Token 统计与取消安全守卫，压测前并发预热连接池（`RUST_LOG=myproxyapi=error`）。
- **压缩流保真性**：压测启动时即对 `zstd-sse`（22 块，每块 `ZSTD_e_flush`，32,611 B → 5,995 B，5.4×）与 `zstd-sse-222`（222 块逐事件 `ZSTD_e_flush`，32,611 B → 9,378 B，3.5×）执行逐块流式解压字节级一致性校验，避免“单整包压缩冒充流式 SSE”导致 `TTFT == Total` 的失真。
- **复现命令**：

```bash
cargo build --release --bin myproxyapi --example bench

# 全套 5 场景基准（含顺序延迟、高并发吞吐、Zstd 透传 vs 重编码、256 KiB 改写与 300 并发断连取消安全）
./target/release/examples/bench

# 单独按并发数扫点（c = 1, 8, 16, 32, 64, 128）
BENCH_REPRO=proxy        BENCH_CONCURRENCY=64  BENCH_REQS=15000 BENCH_ROUNDS=3 ./target/release/examples/bench
BENCH_REPRO=zstd-sse     BENCH_CONCURRENCY=128 BENCH_REQS=15000 BENCH_ROUNDS=3 ./target/release/examples/bench
BENCH_REPRO=zstd-sse-222 BENCH_CONCURRENCY=16  BENCH_REQS=15000 BENCH_ROUNDS=3 ./target/release/examples/bench
BENCH_REPRO=zstd-json    BENCH_CONCURRENCY=128 BENCH_REQS=15000 BENCH_ROUNDS=3 ./target/release/examples/bench
```

---

## 二、并发扩展实测（Throughput & TTFT Scaling）

![MyProxyApi Concurrency Scaling](bench-scaling.svg)

三轮实测中位数（`--release`，热连接池）：

| 并发 | Zstd JSON 透传（30.7 KiB, 1c）<br>RPS / p50 / p99 | Plain SSE（2 KiB, 22c）<br>RPS / TTFT p50 / p99 | Zstd SSE 透传（31.8 KiB, 22c flush）<br>RPS / TTFT p50 / p99 | Zstd SSE 逐事件（31.8 KiB, 222c flush）<br>RPS / TTFT p50 / Total p50 |
|---:|---|---|---|---|
| **1** | 5.3k / 0.17 ms / 0.34 ms | 4.6k / 0.16 ms / 0.29 ms | 3.7k / 0.16 ms / 0.27 ms（Total 0.26 ms） | 1.1k / 0.18 ms / 0.92 ms |
| **8** | 38.8k / 0.20 ms / 0.36 ms | 36.9k / 0.18 ms / 0.32 ms | 30.3k / 0.18 ms / 0.31 ms | 16.4k / 0.20 ms / 0.46 ms |
| **16** | 70.6k / 0.22 ms / 0.40 ms | 73.3k / 0.18 ms / 0.33 ms | 52.9k / 0.21 ms / 0.41 ms | **20.8k**（峰值 21.2k）/ 0.24 ms / 0.72 ms |
| **32** | 105.5k / 0.28 ms / 0.63 ms | 89.2k / 0.26 ms / 0.59 ms | 61.5k / 0.35 ms / 0.84 ms | 15.5k / 0.43 ms / 1.98 ms |
| **64** | 114.7k / 0.50 ms / 1.45 ms | 97.6k / 0.43 ms / 1.06 ms | 64.2k / 0.60 ms / 1.47 ms | 17.2k / 0.57 ms / 3.61 ms |
| **128** | **128.2k**（峰值 129.9k）/ 0.92 ms / 2.27 ms | **105.6k**（峰值 111.1k）/ 0.73 ms / 1.98 ms | **65.3k**（旁路扫描 `2.03 GiB/s`）/ 1.07 ms / 2.89 ms | 16.3k / 0.82 ms / 7.44 ms |

> 曲线解读：
> - **真实流式行为验证**：`c = 1` 下 `Zstd SSE 22c` 的 `TTFT 0.16 ms < Total 0.26 ms`、`Zstd SSE 222c` 的 `TTFT 0.18 ms < Total 0.92 ms`，证明压缩流首块到达即完成旁路解码与首包透传，不等待整包收齐。
> - **负载排序符合直觉**：非流式单块 `Zstd JSON`（128.2k）> 22 块明文 `Plain SSE`（105.6k）> 22 块真实 flush `Zstd SSE`（65.3k，含实时 `libzstd` 解压与 220 条 delta 的 SIMD 扫描）> 222 块极细粒度 `Zstd SSE`（峰值 20.8k，4.62M chunks/s）。

### 2.1 `222-chunk` 微块并发拐点归因（Hyper 机会式合批与三任务边界）

压测中观察到一个很有意思的现象：`zstd-sse-222`（每请求 222 个 ~42B 压缩 chunk，0 ms 到达间隔回环发送）在 `c = 1 → 8` 呈超线性加速，在 `c = 12 ~ 16` 达峰后，到 `c = 24 ~ 64` 反而回落。通过 `/proc/<pid>/{io,stat}`、全线程上下文切换统计、`perf` 差分与直连 Mock 对照，定位结果非常明确：

| 并发 `c` | RPS | Proxy CPU/req | Proxy `syscw/req` | 单次写入均长 | 内核态占比 | Proxy 有效核数 |
|---:|---:|---:|---:|---:|---:|---:|
| `1` | 1,128 | 1,230 µs | **169.1** | 67 B | 40.5% | 1.40 |
| `8` | 17,445 | **609 µs**（谷底） | **72.5**（谷底） | **154 B**（~3.0 chunk） | 44.6% | 10.61 |
| `12` | **19,891**（峰值） | 617 µs | 85.0 | 129 B | 41.1% | 12.19 |
| `16` | 18,576 | 660 µs | 106.8 | 105 B（~2.1 chunk） | 44.8% | 11.93 |
| `24` | 16,644 | 820 µs | 151.3 | 82 B | 49.9% | 14.14 |
| `32` | 17,595 | 821 µs | 160.8 | 72 B | 50.4% | 14.64 |
| `64` | 15,980 | **966 µs**（+59%） | **200.0 / 222** | **57 B**（~1.11 chunk） | **56.9%** | 15.84 |

- **证伪项**：不是 timer 锁（`send_body_with_timeout` 仅 `0.82% → 0.48%`）、不是 `Mutex` 争用（`0.08% → 0.20%`）、不是主动切换风暴（全线程 `vol_cs` 反而从 `27.3k/s` 降至 `7.8k/s`），也不是 Mock 上游退化（`zstd-sse-222-direct` 从 `117.6k` 正常涨至 `129.9k`，Mock 侧恒定 `~15 syscw/req`）。
- **物理机制**：`hyper 1.13.1` 的 HTTP/1.1 `Dispatcher::poll_write` 会在 `poll_frame()` 连续返回 `Poll::Ready` 时把最多 `MAX_BUF_LIST_BUFFERS = 16` 个 chunk 机会式攒入 `WriteBuf` 再一次性 `writev()`（Mock 直连的 `222 / 16 ≈ 14 + 1 = 15 syscw/req` 正源于此），但**一旦 `poll_frame()` 返回 `Poll::Pending`，紧接着的 `poll_flush()` 会立刻配合 `TCP_NODELAY` 调用 `writev()` 刷出**。
  - 代理侧一条流式请求横跨 3 个 Tokio Task：`reqwest`/Hyper 上游客户端（单槽 `body::chan`）→ `stream_response` → `axum`/Hyper 下游服务端（`mpsc(8)`）。
  - `c = 1` 时下游空核立即抢走单块触发 `Pending → writev`（`169/req`）；`c = 8` 时 `3 × 8 = 24` task 铺满 24 核，`mpsc` 自然攒出 ~3 块再刷出（`72.5/req`，CPU/req 最低）；`c ≥ 24` 后运行队列排队加剧，上游单槽 `body::chan` 每次吐 1 块就让出调度，下游几乎每次取 1 块即 `Pending → writev`（`200 / 222`，320 万次 `writev/s`），单请求内核时间翻倍（`271 → 564 µs`），增速（+57%）超过有效核数增幅（+30%），吞吐自然拐头。
  - 同样现象在 `plain-sse`（22c：`11.9 → 17.0 syscw/req`）与 `zstd-sse`（22c：`17.5 → 20.8 syscw/req`）上也一致出现，只是 22 块仅多出 3–5 次 `writev`（< 8% 开销），被多核收益完全覆盖。
- **架构取舍**：我们在 [src/proxy.rs](../src/proxy.rs) 中**有意保留**该 3-task 边界，且绝不为了微基准加入人为攒批延迟——真实 LLM 推理的相邻 token 间隔在 10–50 ms 量级，本就必须来一个发一个（`1 event = 1 writev`），保留异步任务边界换取的是清晰的超时、错误归因与 RAII 取消安全。

---

## 三、五轮 `perf` 驱动性能调优历程

![MyProxyApi Optimization Evolution & Scenarios](bench-evolution.svg)

### 3.1 逐轮演进

前四轮聚焦热路径基础设施与 Plain SSE（22 chunks/req, 2,070 B, 64 并发），第五轮针对真实逐块 flush 的压缩流与 `preflight` 路径：

| 阶段 | 问题诊断（实测 / `perf` 证据） | 核心改动 | 关键实测变化 | Proxy CPU / req |
|---|---|---|---|---:|
| **0. 基线** | 首包额外延迟高达 `+42.60 ms`，吞吐卡死在 `1,413 req/s` | 定位为 Linux Nagle 算法 + Delayed ACK 40 ms 经典交互 | Plain SSE `1,413 req/s`（`ΔTTFT +42.6 ms`） | — |
| **1. 网络层** | 入站 `TcpListener` 与出站 `reqwest::Client` 默认未开 `TCP_NODELAY` | 入站 `axum::serve::ListenerExt::tap_io` + 出站 `.tcp_nodelay(true)` 双端开启 | Plain SSE `26,672 req/s`（`ΔTTFT +148 µs`） | — |
| **2. 锁与解析** | 单请求获取全局 `RuntimeStore` 锁 10 次；大请求全量 `serde_json::Value` 反序列化；普通 SSE delta 逐帧构建 DOM | 合并状态锁至 5 次 + `AtomicU64` ID + 锁外淘汰；`Cow<'a, str>` 元数据解析 + 按字节区间原地改写 `model`；跳过普通 delta DOM；升级 `hyper 1.13.1` | Plain SSE `59k – 62k req/s` | 236 µs |
| **3. 定时器与通道** | `perf` 显示 Tokio timer + `vdso_clock_gettime` 占用户态 **10.46%**、`Mutex::lock_contended` 占 **3.93%**（每 chunk 反复建/删 `timeout`） | 整条流复用单个 `pin!(Sleep)` + 惰性截止检查；`mpsc::try_send` 无锁快路径 | Plain SSE `79.5k – 91.5k req/s` | 127.5 µs（**-46%**） |
| **4. SIMD 零拷贝 SSE** | `perf` 显示逐字节 SSE 扫描成头号用户态热点（`UsageCapture::push` 4.84% + `JsonTypeScanner::push` 2.64%，合计 **7.91%**） | 引入 `memchr::memchr2`（AVX2）行/串扫描 + 单行完整事件零拷贝直通（`scanner.data.capacity() == 0`） | Plain SSE **`97.6k – 101.7k req/s`**（2.24M chunks/s，`ΔTTFT +120 µs`） | **117.5 µs** |
| **5. 压缩流零拷贝与预检移交** | 真实逐块 flush Zstd 路径中，任务内 `mpsc(8) + ReceiverStream + StreamReader + 32 KiB BufReader` 带来冗余拷贝与 waker 分配；`preflight_response` 额外 `tokio::spawn` 且转入 `stream_response` 时重建 `128 KiB ZSTD_DCtx` 重复解压前两块 | 自研零拷贝 `ChunkQueueReader`（直接实现 `AsyncBufRead`，单编码跳过 `BufReader`）；`preflight_response` 改用 `Waker::noop()` 同步内联驱动，并将已预热 `PreflightDecoderState` 直接移交给 `stream_response` | **Zstd SSE 22c (32c)** `47.8k → 56.6k`（**+18.4%**，128c `65.3k`）；**Zstd JSON (128c)** `96.5k → 128.2k`（**+33%**）；**Zstd SSE 222c (16c)** `16.6k → 20.8k`（**+25%**） | Zstd SSE 22c CPU **-17.2%**（`580 → 480 ms`） |

### 3.2 `perf` 热点前后对比（`perf record -e cpu-clock:u -F 999`，200,000 Plain SSE）

| 指标 / 热点 | 定时器优化前 | 惰性 Sleep + `try_send` 后 | SIMD 零拷贝 SSE 后 |
|---|---:|---:|---:|
| `Tokio timers & clock_gettime` | 10.46% | 3.26% | **2.42%** |
| `Mutex::lock_contended` | 3.93% | 0.62% | **0.56%** |
| `UsageCapture::push` | — | 4.84%（#1 热点） | **0.37%**（-92%，13.1× 下降） |
| SSE 扫描总计（含 `JsonTypeScanner` + `memchr`） | — | 7.91% | **2.67%**（-66%） |

### 3.3 当前瓶颈分布（已达架构合理上限）
最终 20 万次 Plain SSE 下，Linux 内核（loopback TCP / `epoll` / `writev`）占总 CPU **~42%**，用户态占 **~58%**，其中：
- `hyper` / `reqwest` HTTP/1.1 引擎：`26.9%`
- Tokio 调度 + channel/waker + timer/reactor：`27.1%`
- `mimalloc` + `libc memmove/memcmp/writev`：`20.1%`
- **`myproxyapi` 全部业务代码（proxy/routing `5.1%` + SSE 扫描 `2.8%` + state `2.5%` + `serde_json` `2.4%` + 锁争用 `0.56%`）：仅 `~13.4%`**（折算含内核总 CPU 约 **~8%**）。

---

## 四、高并发压测排查实录：`hyper 1.10.1` HTTP/1.1 chunked flush 死锁

- **现象**：64 并发跑 20,000 次 Plain SSE 时，偶发 1 次客户端超时，但已完整收到 22/22 个业务 chunk（2,070 字节全到齐）；同时 `/api/in-flight` 为空、`ss -tnp` 显示双端 `Recv-Q = 0, Send-Q = 0`。
- **定位**：代理业务协程已结束并关闭 `ResponseBodyStream`，但最后 5 字节 chunked 终止符 `0\r\n\r\n` 滞留在服务端用户态写缓冲里未 flush 进内核，导致客户端死等 EOF、服务端死等下一请求。排查 `Cargo.lock` 对应的 `hyper-1.10.1/src/proto/h1/dispatch.rs:206-214`，确认为上游 `#4085` 改动引入的回归：`poll_write` 读到 `Body` EOF 后经 `conn.end_body()` 写入 `0\r\n\r\n` 到缓冲并转入 `Pending` 等待下一请求时，分支直接返回 `Poll::Ready(Ok(()))` 而漏调了 `self.poll_flush(cx)`。
- **验证**：升级至 `hyper 1.13.1`（上游 `dispatch.rs:226-237` 已补上 `if self.conn.has_buffered_write() { let _ = self.poll_flush(cx)?; }`），连续 10 轮共 200,000 次高并发 SSE 压测 **0 挂死**。

---

## 五、全套专项基准汇总（`./target/release/examples/bench`）

- **顺序首包额外延迟（1,000 req, 22 chunks/req, Proxy − Direct）**：`TTFT Δp50 = +119.8 µs`（`Δp99 = +155.4 µs`），`Total Δp50 = +127.6 µs`。
- **22 块 Zstd SSE 透传 vs 解码明文下发（31.8 KiB raw, 32 并发, 2,000 req）**：`Passthrough` `54.3k – 56.6k req/s`（`11.43 MiB` 线上传输）vs `Decoded` `53.5k req/s`（`62.20 MiB`，节省 **5.4×** 出口带宽）。
- **压缩透传 vs 二次重编码（30.7 KiB Zstd JSON, 32 并发, 2,000 req）**：Zstd 原流透传 `99.4k req/s`（`210 ms` CPU）vs 解压再 gzip 重编码 `57.2k req/s`（`430 ms` CPU，**1.74× RPS，节省 51.2% Proxy CPU**）；128 并发透传可达 `128.2k req/s`。
- **大上下文请求（256 KiB body, 32 并发, 1,000 req）**：同模型直通 `35.4k req/s`（`290 µs/req`），按字节区间原地改写 `model`（零全量 DOM 展开）`32.9k req/s`（`360 µs/req`）。
- **取消安全压测（300 并发：240 路中途强断 + 60 路完整）**：`in_flight` 在 **0.2 ms** 内归零，残留 `in_flight = 0`，上游 240/240 级联中止并节省 **76.7%** 的上游无效 chunk 发送，0 failure。
