# MyProxyApi

一个尽量克制的 OpenAI Responses 透明代理。后端为 Rust，管理界面为 Svelte，不使用数据库，持久配置全部位于 YAML，运行统计、故障状态、会话粘性、请求历史和日志仅保存在内存。

## 当前能力

- `POST /v1/responses` 支持普通 JSON 和 SSE 流式响应。
- `GET /v1/responses` 支持 Responses WebSocket 托管调度或透明双向转发。
- `GET /v1/models` 返回当前至少有一个可用提供商支持的客户端模型目录。
- HTTP API 同时支持 HTTP/1.1、HTTP/2 和明文 h2c；WebSocket 使用标准 HTTP/1.1 Upgrade。
- 上游 HTTPS 请求自动通过 ALPN 使用 HTTP/2，上游 WebSocket 使用标准 HTTP/1.1 Upgrade。
- 支持 gzip、deflate、Brotli 和 Zstandard 请求解压及响应压缩协商；上游编码可直接供客户端使用时保持原流，否则只进行必要的解码或转码。
- 有符号整数优先级，数值越大越优先。
- 同优先级提供商支持 24 小时会话粘性。
- 短失败按固定间隔重试当前提供商；达到次数上限后转为长失败并切换下一提供商。
- 有序规则、首条命中，支持嵌套 `all` / `any`；未命中时透传原始错误且不标记长失败。
- 提供商启用开关、独立 HTTP/HTTPS/SOCKS5 代理、模型白名单映射和通配符黑名单。
- 管理密钥为空时不注册 Web UI 和管理 API。
- 管理 API 按客户端 IP 统计失败认证；连续失败 5 次后封禁 30 分钟，成功认证会清零。仅当 TCP 来源为本机回环地址时才信任 `CF-Connecting-IP`、`X-Forwarded-For` 或 `X-Real-IP`，适配本机 Cloudflare Tunnel，同时避免公网直连伪造代理头。
- 多个客户端 API Key，权限完全一致。
- Web UI 可查看提供商状态、token 统计、最近请求和内存日志。
- 可选调试开关在内存中保留最近请求的完整 HTTP/SSE/WebSocket 消息，并从请求页按需查看或下载。
- Web UI 支持复制提供商、导入或导出单个提供商 JSON，以及完整刷新模型目录。
- 使用操作系统文件事件监听 YAML；外部编辑或 Web UI 原子写入后自动热重载，不进行定时轮询。

## 本地运行

要求 Rust、Node.js 和 pnpm。

```bash
cp config.example.yml config.yml
cd web
pnpm install
pnpm build
cd ..
cargo run --release -- --config config.yml
```

打开 `http://127.0.0.1:19258`，输入 `management.key`。

开发前端时可分别运行：

```bash
cargo run -- --config config.yml
pnpm --dir web dev
```

Vite 会把 `/api` 转发至 `127.0.0.1:19258`。

## 调用代理

```bash
curl http://127.0.0.1:19258/v1/responses \
  -H 'Authorization: Bearer change-this-client-key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-5","input":"hello"}'
```

HTTP/2 明文直连可使用：

```bash
curl --http2-prior-knowledge http://127.0.0.1:19258/api/health
```

如需公网 HTTPS HTTP/2，建议在前面放置只负责 TLS 的 Caddy、Nginx 或 HAProxy，后端连接仍可使用 h2c。

## 内容编码

客户端请求体使用 `Content-Encoding: gzip`、`deflate`、`br` 或 `zstd` 时，服务端会先流式解压，再应用请求体上限、JSON 解析、模型映射和路由；不支持的编码返回 `415`。超出当前请求体上限时返回明确的 `413`，并写入内存请求历史和日志。

响应根据客户端 `Accept-Encoding` 协商。上游已经使用客户端可接受的编码时，压缩字节直接转发，内部统计和调试捕获从同一数据流增量解码，不重新压缩也不再次请求上游。上游编码不被客户端接受时才解码，并按客户端能力选择新的编码；上游未压缩的 JSON 和静态资源会按需使用最快压缩档，未压缩 SSE 不做代理侧二次缓冲压缩以保证实时流式输出。

WebSocket 消息压缩使用独立的 `permessage-deflate` 扩展，不使用 HTTP `Content-Encoding`。下游客户端与代理、代理与上游会分别协商压缩；业务层始终读取解压后的 Text/Binary 消息，并由另一侧连接按自身协商结果重新编码。压缩使用 fast 级别、流式 partial flush 和有界背压，不支持扩展的一侧会自动退回未压缩消息。

## WebSocket

客户端通过 GET Upgrade 连接：

```text
ws://127.0.0.1:19258/v1/responses
Authorization: Bearer change-this-client-key
```

`websocket.managed` 默认为 `true`。托管模式接受 `response.create` 和 `response.append`，逐条解析下游消息；每一轮都会重新应用模型映射、优先级、会话粘性、失败规则和故障切换，并单独计入请求统计。提供商的 `websockets` 为 `true` 时使用上游 WebSocket，为 `false` 时通过 HTTP/SSE `/responses` 执行该轮，再把事件写回下游 WebSocket。

同一托管会话继续使用同一 WebSocket 提供商且上游连接仍存活时，下游 `response.append` 以及携带 `previous_response_id` 的 `response.create` 会保留原始业务内容，只补齐 `model` 和 `stream` 后直接发到该连接；工具调用及其 output 由上游协议自行校验，代理不推演工具状态。连接丢失、提供商切换或使用 HTTP/SSE 上游时，代理才使用本地保存的完整 transcript 发起 `response.create`。增量请求失败与其他上游失败完全一致地进入规则系统，不存在额外的隐藏重试或能力探测。

提供商的 `compaction_replay` 默认为 `false`。开启后，显式的 `compaction` / `compaction_summary` input item 会作为完整压缩 transcript 发送给该提供商；关闭时代理会移除这些提供商专属 item，并使用普通完整 transcript。Codex 本地生成的 user-message compaction summary 不受此开关影响。

托管模式的 `timeout_seconds` 覆盖一整轮处理，从连接上游直到收到终止事件；超时会作为 `timeout` 进入失败规则。等待上游期间仍会检测客户端断开，提前到达的后续业务消息会按顺序放入有界内存队列。

`websocket.managed: false` 时业务帧保持透明转发，不做内容改写；代理会观察 `response.create` / `response.append` 及终止、错误事件，为每轮请求单独执行超时、usage 和统计结算。首次请求在尚未向客户端输出任何上游业务事件时仍可按规则重试或切换提供商；连接一旦产生输出，后续轮次不会跨提供商重放。

上游已经向客户端发出业务事件后若中途失败，该轮不会跨提供商重放，以免客户端收到重复事件；仅在命中规则要求时标记提供商长失败。

WebSocket 协议栈使用 yawc，并启用 RFC 7692 `permessage-deflate`。Ping/Pong 在两侧连接本地处理；Close、Text 和 Binary 保持现有代理语义。当前 WebSocket 入口仅使用 HTTP/1.1 Upgrade，不提供 RFC 8441 HTTP/2 extended CONNECT。

客户端既可通过 `Authorization: Bearer ...` / `X-API-Key` 鉴权，也可使用浏览器 WebSocket 常见的 `openai-insecure-api-key.<key>` 子协议项；转发上游前会将其中的客户端密钥替换为当前提供商密钥。由于当前 yawc 客户端接口不暴露上游最终选择的子协议，代理不会在下游握手中声称某个业务子协议已被上游确认。

## Alpha Search

`POST /v1/alpha/search` 是 Codex Responses 业务的一部分；同时提供 CPA 兼容别名 `POST /backend-api/codex/alpha/search`。Responses 一旦选定某次尝试的提供商就立即记录该路由，不需要等待整条响应成功结束；Alpha Search 使用请求体中的 `id` 或会话头找到这条路由，并只向同一提供商发送一次。Alpha Search 自身不执行失败规则、短重试、长失败标记或提供商切换，上游 HTTP 错误直接透传。未找到对应的 Responses 路由，或提供商已删除、禁用、不支持请求模型时会明确报错。Alpha Search 不会自行创建或扩展路由绑定。请求中的 `model` 仍应用该提供商的模型映射，代理地址照常生效。转发前会移除仅属于 Responses 的 `prompt_cache_key` 与 `prompt_cache_retention` 字段，上游目标为提供商 `base_url` 下的 `alpha/search`。

## 路由与会话粘性

候选提供商依次经过以下处理：

1. 排除手动禁用、处于长失败、模型不匹配或命中黑名单的提供商。
2. 高级优先级关闭时按有符号整数 `priority` 降序排列；开启时按公式计算并缓存的浮点有效优先级降序排列。
3. 仅在有效优先级完全相同时，把会话上次由 Responses 选中的提供商放在前面。
4. 长失败期间普通 Responses 路由忽略该提供商并继续下一候选；绑定由 Responses 的下一次实际选路覆盖，Alpha Search 只跟随该结果，不自行切换。

会话键依次从这些位置提取：

- `X-Session-ID`
- `Session-Id` / `Session_id`
- `X-Client-Request-Id`
- `metadata.user_id`
- `conversation_id` 或 `conversation.id`
- `prompt_cache_key`
- `previous_response_id`
- 最后使用首段 `input` 的内存哈希作为兜底

成功响应中的 response ID 也会与提供商绑定，供后续 `previous_response_id` 使用。粘性 TTL 在命中时刷新。

`advanced_priority.enabled` 默认为 `false`。开启后，`advanced_priority.formula` 是用户自定义的同步 JavaScript 表达式，必须返回有限数字；数值越大越优先。公式可以读取：

- `provider.id`、`provider.name`、`provider.displayName`、`provider.baseUrl`、`provider.priority`、`provider.enabled`、`provider.websockets`
- `extractor.enabled`、`extractor.params`、`extractor.status`、`extractor.result`、`extractor.data`、`extractor.error`、`extractor.updatedAt`、`extractor.errorAt`

`extractor.result` 是第一条提取结果，适合通常的供应商级用量数据；模板返回多条结果时可通过 `extractor.data` 数组访问全部结果。

提取刷新处于 `loading` 时不会触发有效优先级重算；公式看到的是上一次已完成刷新后的状态，避免刷新过程造成路由抖动。

例如：

```js
provider.priority + 1 / (extractor.result?.keyMultiplier || Infinity)
```

公式在配置或提取缓存变化时重新计算，请求热路径只读取内存缓存。公式运行限制为 5ms、64MiB 内存和 256KiB 栈，不能访问网络、文件或环境变量；运行失败时回退到原始 `provider.priority` 并记录错误。Web UI 可按有效优先级、用户优先级、提供商名称或配置顺序查看提供商。

## 调试消息捕获

`debug.capture_messages` 默认关闭。开启后，程序按 `message_limit` 保留最近请求的客户端请求与上游响应，单请求最多保存 `max_bytes_per_request` 字节；超过上限时接口会明确返回截断标记。

完整消息以独立的 zstd 流实时压缩后保存在内存，不进入普通 history 响应，也不会写入磁盘；读取时按原始捕获长度限长解压，并保持原 JSON 结构流式发送。内容可能包含提示词和模型输出，只能通过管理密钥保护的 Web UI 或 `/api/debug/messages/{request_id}` 读取。关闭开关会立即清空已捕获内容。

HTTP 流式请求还会附加一条 `stream_trace` 调试消息，记录上游响应头、压缩处理方式、chunk 序号/大小/相对时间、下游发送结果以及终止事件所在 chunk；最多记录 4096 个 chunk，超出部分只累计数量与字节数。

Responses 流观察到 `response.completed`、`response.done` 或 `response.incomplete` 后锁定本次调用为已返回的终止结果，但不会主动结束上游流；`response.incomplete` 保留原始状态和原因，不触发供应商失败降级。终止后的下游关闭或传输错误只写入日志与 Debug，不会覆盖结果、触发失败规则或标记长失败。0 字节 chunk 直接忽略。

`responses.retry_before_output` 默认开启。普通 HTTP Responses 与托管 WebSocket turn 都会先暂存 `response.created`、`response.in_progress` 和 `keepalive`；在实际输出前收到 `error` 或 `response.failed` 时，丢弃暂存事件并按失败规则处理。关闭后这些事件立即透传，流内失败仍会被正确统计。暂存固定上限为 1 MiB，keepalive 同样计入上限；超限后立即透传并不再重试。`responses.stream_error_marks_long_failure` 默认开启：已开始向客户端输出的 HTTP SSE、托管 WS 或透明 WS 在终态前出错时，仍按命中规则标记长失败；关闭后错误照常透传和计入失败，但不会封禁提供商。它不影响首个实际输出前的正常重试/降级规则，也不影响终态之后的传输错误。无论是否允许重试，普通 HTTP 的提供商 `timeout_seconds` 都覆盖从发起请求到首次实际输出；开始实际输出后，它作为相邻上游数据包之间的最大静默间隔，防止半截流永久挂起。首次输出前结束使用 `error.kind = premature_eof`。

## 规则

支持字段：

- `http.status`、`http.body`、`http.header.<name>`
- `provider.id`、`provider.name`、`provider.base_url`、`provider.priority`
- `request.model`、`request.stream`
- `attempt`、`timeout`
- `error.kind`、`error.code`、`error.type`、`error.message`

支持操作：`eq`、`ne`、`in`、`not_in`、`contains`、`starts_with`、`ends_with`、`gt`、`gte`、`lt`、`lte`、`exists`。省略 `op` 时使用 `eq`。

任意条件节点也可以使用同步 JavaScript 布尔表达式，并继续嵌套在 `all` / `any` 中：

```yaml
when:
  javascript: ctx.http.status === 429 || (ctx.timeout && ctx.attempt < 3)
```

脚本通过只读 `ctx` 访问与普通条件相同的 HTTP、提供商、请求、尝试次数、超时和错误信息。它不能访问文件、网络或环境变量，也不支持异步操作；单次执行限制为 5ms、64MiB 内存和 256KiB 栈。语法错误会阻止配置保存或加载，运行异常、超限和非布尔返回值按不匹配处理并写入日志。Web UI 的 JavaScript 条件编辑框提供问号帮助 Dialog，可查看完整字段表和示例。

动作：

- `short_failure`：固定等待 `interval_seconds` 后重试同一提供商，支持精确到毫秒的小数秒（例如 `0.25`）；总尝试达到 `max_attempts` 后，`long_failure_seconds > 0` 时标记长失败，等于 `0` 时不标记并直接切换下一候选。设置 `max_attempts: 1` 与 `long_failure_seconds: 0` 可在首次失败后直接跳过当前提供商。
- `long_failure`：立即标记提供商长失败 `duration_seconds` 并切换下一候选。
- `pass_through`：立即透传错误，可用于提前终止后续规则；默认不标记长失败，设置 `long_failure_seconds` 后才标记。

Web UI 新建规则时提供常见瞬时错误、服务过载、请求限流和 HTTP 服务端错误模板；模板只生成普通可编辑规则，不引入额外的隐藏匹配逻辑。

## 模型映射

`models.mappings` 为空时，该提供商接受所有未命中黑名单的模型，并原样转发模型名。映射非空时，其 `from` 集合同时作为白名单，并将请求模型改写为 `to`。

模型目录仅保存在内存中：

- 映射非空时，`/v1/models` 直接使用 `mappings[].from`，不请求该提供商的 `/v1/models`。
- 映射为空时，程序在启动以及该提供商启用或增删改后拉取上游 `/v1/models`，只更新变化的提供商。
- 禁用提供商会立即从目录中移除且不访问上游；重新启用后再增量拉取。
- 设置页的“完整刷新”会重新处理所有已启用提供商；单个提供商的刷新按钮只更新该条目。
- 拉取失败时保留该提供商上一次成功的内存目录；程序重启后重新拉取。

`/v1/models` 使用与 Responses 请求相同的客户端 API Key 鉴权，响应为 OpenAI 兼容的 `object: "list"` 结构。被禁用、处于长失败或命中模型黑名单的提供商不会为目录贡献模型。

管理 drawer 可以调用提供商的 `/v1/models` 拉取模型列表，也可以手动编辑映射。`models.excluded` 支持不区分大小写的 `*` 通配符。

## 提供商信息提取器

每个提供商可以选择设置页维护的提取器模板，或使用独立的自定义 JavaScript。默认提供“通用余额”“New API”和“Sub2API”模板。脚本格式参考 CC Switch 的用量查询，由脚本返回请求配置和响应提取函数：

```javascript
({
  request: {
    url: `${params.baseUrl}/user/balance`,
    method: "GET",
    headers: { Authorization: `Bearer ${params.apiKey}` }
  },
  extractor(response, meta) {
    return {
      balance: Number(response.balance),
      keyMultiplier: Number(response.key_multiplier),
      unit: "USD"
    };
  }
})
```

`params.baseUrl`、`params.apiKey`、`params.providerId`、`params.providerName` 和 `params.proxyUrl` 自动取自提供商配置。Web UI 会静态识别其他 `params.xxx` 或 `params["xxx"]` 引用，并生成模板额外参数输入框；名称包含 key、token、secret、password 或 credential 的参数使用带 Eye 切换的密文样式。

单请求使用 `request`。需要组合多个接口时使用 `requests: { name: request }`，所有具名请求并行发送，脚本通过 `responses.name` 和 `meta.name` 读取结果。请求项设置 `optional: true` 后，传输失败会写入对应的 `meta.name.error`，但不会中止其他请求。具名请求最多 8 项，所有解压响应体总计最多 8MiB。

提取结果兼容 `isValid`、`invalidMessage`、`remaining`、`balance`、`unit`、`planName`、`total`、`used`、`extra`、`keyMultiplier`，也可以返回对象数组或其他自定义字段。结果、更新时间和最近错误只缓存在内存中。

`extractors.refresh_interval_seconds` 控制统一后台刷新周期，默认为 300 秒；设为 `0` 关闭自动刷新，非零值范围为 15–86400 秒。配置热重载会通过通知重置调度周期，不轮询配置文件。提供商列表的单个和全局刷新按钮会立即执行相应提取器；编辑 drawer 中也可在提供商尚未保存时测试脚本。

脚本只包含标准 ECMAScript 内建，不提供网络、文件、进程或环境变量 API。Rust 根据 `request` 或 `requests` 发出 HTTP 请求，并把解析后的响应与包含状态码、Header 和原始文本的元数据传给 `extractor`。单次脚本执行限制为 20ms、64MiB 内存和 256KiB 栈，缓存结果最多 100 项/256KiB。

开启 `debug.capture_messages` 后，提取器会在内存中保留最近一次实际请求、响应 Header、解压后的完整响应体、脚本结果或执行错误。管理界面可从提供商卡片或测试区域查看并下载该记录；其中可能包含 API Key，关闭调试开关或重启程序后会清空。

## Zig / GLIBC 2.17 构建

安装 Zig 和 cargo-zigbuild：

```bash
cargo install cargo-zigbuild --locked
```

执行：

```bash
./scripts/build-release.sh
```

默认目标为：

```text
x86_64-unknown-linux-gnu.2.17
```

产物位于 `dist/myproxyapi/`，包含二进制、前端静态资源和示例配置。可通过 `TARGET` 修改 Zig 目标。

## 说明

- UI 保存配置时会先将同目录临时文件完整同步到磁盘，再原子替换 YAML，因此磁盘空间不足会使保存失败并保留旧配置；原文件注释仍不会保留，建议将说明保留在 `config.example.yml`。
- 热重载会更新 API Key、规则、提供商、代理 Client、模型映射、粘性 TTL、请求体上限和内存保留上限。`server.listen`、`server.web_dir` 以及管理界面的启用/禁用状态需要重启才能改变。
- 内存统计、请求历史、日志、长失败状态和会话粘性在进程重启后清空。
- 管理 API Key 和提供商 API Key 不会通过管理接口返回浏览器；编辑时留空表示保持原值。
