# MyProxyApi

一个尽量克制的 OpenAI Responses 透明代理。后端为 Rust（2024 edition），管理界面为 Svelte；不使用数据库，持久配置全部位于 YAML，运行统计、故障状态、会话粘性、请求历史和日志仅保存在内存。

## 核心特性

- **低开销流式转发与压缩透传**：支持 `POST /v1/responses`（JSON / SSE）、`GET /v1/responses`（WebSocket 托管/透明转发）、`GET /v1/models` 及 `POST /v1/alpha/search`；支持 HTTP/1.1、HTTP/2、h2c 与 gzip / deflate / Brotli / Zstandard 编码协商，编码兼容时原流直透并旁路增量解码。
- **热路径性能优化**：双端 `TCP_NODELAY`、合并状态锁、按字节区间改写 `model`、`memchr2` SIMD 行级零拷贝 SSE 扫描、单 `Sleep` 惰性超时与零拷贝 `ChunkQueue` + 预检解码器无缝移交，避免大请求和流式转发的全量 DOM 反序列化、重复解压与定时器抖动。
- **高可用调度与容错**：有符号整数优先级、同优先级 24h 会话粘性、首输出前预检切换（`retry_before_output`）、短失败固定间隔重试转长失败熔断，以及支持嵌套 `all`/`any` 和 QuickJS 表达式的有序错误规则引擎。
- **取消安全与无锁热重载**：基于 `TrackedRequest` + `ResponseBodyStream` 的 RAII `Drop` 守卫与 `AbortOnDropHandle` 级联中止防断连泄漏；通过 `ArcSwap` 原子快照 + OS 文件事件监听 + 原子写盘实现配置无锁热更新，不中断在途连接。
- **轻量运维与安全边界**：内置 Svelte 管理台（提供商状态、Token 统计、内存日志与按需 Zstd 压缩调试捕获）、QuickJS 沙箱优先级公式/提取器、常时密钥校验与按 IP 有界认证限流（仅回环来源信任转发头）。

> 详细协议行为、规则字段、WebSocket 托管模式、提取器脚本规范与运行约束见 **[docs/REFERENCE.md](docs/REFERENCE.md)**；完整配置项见 **[config.example.yml](config.example.yml)**。

## 快速开始

要求 Rust 1.85+（2024 edition）、Node.js 和 pnpm：

```bash
cp config.example.yml config.yml
pnpm --dir web install && pnpm --dir web build
cargo run --release -- --config config.yml
```

打开 `http://127.0.0.1:19258`，输入 `management.key` 访问管理台。前端开发可并行启动 `cargo run -- --config config.yml` 与 `pnpm --dir web dev`（Vite 自动将 `/api` 转发至 `127.0.0.1:19258`）。

调用示例：

```bash
curl http://127.0.0.1:19258/v1/responses \
  -H 'Authorization: Bearer change-this-client-key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-5","input":"hello"}'
```

HTTP/2 明文直连可用 `curl --http2-prior-knowledge http://127.0.0.1:19258/api/health`；公网 HTTPS 建议前置 Caddy / Nginx / HAProxy 终结 TLS，后端使用 h2c。

## 测试与基准

![MyProxyApi Concurrency Scaling](docs/bench-scaling.svg)

运行自动化测试与静态检查（30 个单元/集成测试）：

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

运行黑盒 Release 压测套件（启动真实 `myproxyapi` 二进制对接本地 Mock Axum/Hyper 上游，开启鉴权、路由、粘性、SSE 扫描与取消守卫）：

```bash
cargo build --release --bin myproxyapi --example bench
./target/release/examples/bench
```

| 场景（24 核 WSL2 本机 loopback，`--release`，热池） | 参考实测 |
| --- | --- |
| 顺序首包转发额外延迟（1,000 req, 22 chunks/req, Proxy − Direct） | `Δp50 ~0.12 ms`（`Δp99 ~0.16 ms`） |
| Plain SSE 吞吐（64 / 128 并发, 22 chunks/req, 2 KiB） | `98k–102k` / `106k req/s`（`TTFT p50 0.43ms`，`VmRSS ~73 MiB`） |
| 31.8 KiB Zstd SSE 透传（真实逐块 flush：22 块 / 222 块逐事件） | 22 块 `64k–65k req/s`（旁路扫描 `2.0 GiB/s`）；222 块峰值 `21k req/s`（`4.6M ch/s`） |
| 30.7 KiB Zstd JSON（32 并发透传 vs gzip 重编码 / 128 并发透传） | `99k` vs `57k req/s`（省 `51%` CPU）；128 并发 `128k req/s` |
| 256 KiB 大上下文（32 并发, 同模型直通 vs 按字节改写 `model`） | `35k` / `33k req/s` |
| 取消安全压测（300 并发：240 路中途断连 + 60 路完整） | `in_flight` `0.2 ms` 归零，0 泄漏，省 `77%` 上游无效 chunk |

> 完整四负载并发扫描表、`222-chunk` 微块合批归因、五轮 `perf` 调优演进图与 `hyper 1.10.1` chunked flush 死锁排查见 **[docs/BENCHMARK.md](docs/BENCHMARK.md)**。

## Zig / GLIBC 2.17 构建

```bash
cargo install cargo-zigbuild --locked
./scripts/build-release.sh
```

默认目标 `x86_64-unknown-linux-gnu.2.17`（可通过 `TARGET` 覆盖），产物输出至 `dist/myproxyapi/`。
