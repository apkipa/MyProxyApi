# MyProxyApi

一个尽量克制的 OpenAI Responses 透明代理。后端为 Rust，管理界面为 Svelte，不使用数据库，持久配置全部位于 YAML，运行统计、故障状态、会话粘性、请求历史和日志仅保存在内存。

## 当前能力

- `POST /v1/responses` 支持普通 JSON 和 SSE 流式响应。
- `GET /v1/responses` 支持 Responses WebSocket 托管调度或透明双向转发。
- `GET /v1/models` 返回当前至少有一个可用提供商支持的客户端模型目录。
- 服务端同时启用 HTTP/1.1 和 HTTP/2，明文连接支持 h2c；Axum 同时开启 HTTP/2 CONNECT。
- 上游 HTTPS 请求自动通过 ALPN 使用 HTTP/2，上游 WebSocket 使用标准 HTTP/1.1 Upgrade。
- 支持 gzip、deflate、Brotli 和 Zstandard 请求解压及响应压缩协商；上游编码可直接供客户端使用时保持原流，否则只进行必要的解码或转码。
- 有符号整数优先级，数值越大越优先。
- 同优先级提供商支持 24 小时会话粘性。
- 短失败按固定间隔重试当前提供商；达到次数上限后转为长失败并切换下一提供商。
- 有序规则、首条命中，支持嵌套 `all` / `any`；未命中时透传原始错误。
- 提供商启用开关、独立 HTTP/HTTPS/SOCKS5 代理、模型白名单映射和通配符黑名单。
- 管理密钥为空时不注册 Web UI 和管理 API。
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

客户端请求体使用 `Content-Encoding: gzip`、`deflate`、`br` 或 `zstd` 时，服务端会先流式解压，再应用请求体上限、JSON 解析、模型映射和路由；不支持的编码返回 `415`。

响应根据客户端 `Accept-Encoding` 协商。上游已经使用客户端可接受的编码时，压缩字节直接转发，内部统计和调试捕获从同一数据流增量解码，不重新压缩也不再次请求上游。上游编码不被客户端接受时才解码，并按客户端能力选择新的编码；上游未压缩的 JSON、SSE 和静态资源会按需使用最快压缩档。

WebSocket 消息压缩使用独立的 `permessage-deflate` 扩展，不使用 HTTP `Content-Encoding`。当前 Axum 和 reqwest-websocket 所用的 Tungstenite 栈未实现该扩展，因此代理不会协商 `Sec-WebSocket-Extensions`，也不会宣称 WS 消息压缩已启用。

## WebSocket

客户端通过 GET Upgrade 连接：

```text
ws://127.0.0.1:19258/v1/responses
Authorization: Bearer change-this-client-key
```

`websocket.managed` 默认为 `true`。托管模式接受 `response.create` 和 `response.append`，逐条解析下游消息；每一轮都会重新应用模型映射、优先级、会话粘性、失败规则和故障切换，并单独计入请求统计。提供商的 `websockets` 为 `true` 时使用上游 WebSocket，为 `false` 时通过 HTTP/SSE `/responses` 执行该轮，再把事件写回下游 WebSocket。

`websocket.managed: false` 时不解析后续业务消息。代理只从首个 JSON 帧选择 `websockets: true` 的提供商并应用模型映射，随后透明双向转发整个 WebSocket 连接。

上游已经向客户端发出业务事件后若中途失败，该轮不会跨提供商重放，以免客户端收到重复事件；提供商仍会按规则进入长失败状态。

## 路由与会话粘性

候选提供商依次经过以下处理：

1. 排除手动禁用、处于长失败、模型不匹配或命中黑名单的提供商。
2. 按 `priority` 降序排列。
3. 仅在优先级相同时，把会话上次成功使用的提供商放在前面。
4. 长失败时清除指向该提供商的粘性记录，并继续下一候选。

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

## 调试消息捕获

`debug.capture_messages` 默认关闭。开启后，程序按 `message_limit` 保留最近请求的客户端请求与上游响应，单请求最多保存 `max_bytes_per_request` 字节；超过上限时接口会明确返回截断标记。

完整消息只保存在内存，不进入普通 history 响应，也不会写入磁盘。内容可能包含提示词和模型输出，只能通过管理密钥保护的 Web UI 或 `/api/debug/messages/{request_id}` 读取。关闭开关会立即清空已捕获内容。

## 规则

支持字段：

- `http.status`、`http.body`、`http.header.<name>`
- `provider.id`、`provider.name`、`provider.priority`
- `request.model`、`request.stream`
- `attempt`、`timeout`
- `error.kind`、`error.code`、`error.type`、`error.message`

支持操作：`eq`、`ne`、`in`、`not_in`、`contains`、`starts_with`、`ends_with`、`gt`、`gte`、`lt`、`lte`、`exists`。省略 `op` 时使用 `eq`。

动作：

- `short_failure`：固定等待 `interval_seconds` 后重试同一提供商；总尝试达到 `max_attempts` 后标记长失败 `long_failure_seconds`。
- `long_failure`：立即标记提供商长失败 `duration_seconds` 并切换下一候选。
- `pass_through`：立即透传错误，可用于提前终止后续规则。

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

- UI 保存配置时会原子重写 YAML，因此不会保留原文件注释；建议将说明保留在 `config.example.yml`。
- 热重载会更新 API Key、规则、提供商、代理 Client、模型映射、粘性 TTL 和内存保留上限。`server.listen`、`server.web_dir`、请求体上限以及管理界面的启用/禁用状态需要重启才能改变。
- 内存统计、请求历史、日志、长失败状态和会话粘性在进程重启后清空。
- 管理 API Key 和提供商 API Key 不会通过管理接口返回浏览器；编辑时留空表示保持原值。
