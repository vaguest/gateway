# antigravity-gateway（单机版）

Antigravity 通道的三协议网关：把上游 Gemini/CloudCode 通道包装成 **OpenAI / Claude / Gemini** 兼容 API。
单机运行、账号池调度、前缀缓存亲和、异常换号重试、上游报文落盘。

配套文档：
- [需求分析与技术方案](../antigravity-proxy-design.md)
- [实施文档](../antigravity-proxy-implementation.md)

---

## 1. 现状（已实现 / 已验证）

| 能力 | 状态 | 说明 |
|---|---|---|
| Gemini 入站 `/v1beta/models/{m}:generateContent` `:streamGenerateContent` | ✅ | 含 L2 字节直通 |
| OpenAI 入站 `/v1/chat/completions` `/v1/models` | ✅ | 流式 + 非流式 + 工具调用 |
| Claude 入站 `/v1/messages` | ✅ | 流式 + 非流式 + `tool_use`/`tool_result` |
| 三协议 ↔ Gemini 转换（IR 中间表示） | ✅ | 工具参数、JSON Schema、图片 base64 保原始字节 |
| 模型映射（别名 + 正则兜底 + 热加载位） | ✅ | 未命中返回 404 且不打上游 |
| 账号池 + 并发选号 | ✅ | 亲和直选 → 加权随机；RPM/并发/日配额三道闸 |
| 异常换号重试 | ✅ | 仅首字节前；排除集防撞号；内容政策不换号 |
| 前缀缓存亲和 | ✅ | 两阶段选号，`X-Cache-Hit: prefix` + `X-Cached-Tokens` |
| 上游报文落盘 | ✅ | `-dump DIR`，Authorization 脱敏 |
| 空闲看门狗 | ✅ | 上游挂住时按 `idle_timeout` 掐断并回 error 事件 |
| uTLS 指纹拟真 | ⏳ 未做 | 见 §6 路线 |
| 显式缓存 `cachedContents` | ⏳ 未做 | 依赖真实上游验证 |

测试：`go test ./...` 覆盖流解析（SSE / JSON 数组 / 工具 / thoughtSignature / 错误帧）、
调度（排除集、并发、RPM、配额、冷却、熔断、亲和）、网关（429 换号、内容政策不重试、
流中断不重试、池耗尽、模型未命中、信封结构、缓存 trailer）。

---

## 2. 快速开始

```bash
# 1) 编译（本机已装到 ~/.local/toolchain/go）
export PATH=$HOME/.local/toolchain/go/bin:$PATH
go build -o bin/gateway ./cmd/gateway

# 2) 取授权码（本机无浏览器时，把链接贴到有浏览器的机器打开）
./bin/gateway -auth-url
# 回调地址是 http://localhost:36742/oauth-callback，从 URL 里取 code

# 3) 用 code 换 refresh_token（写入 config/accounts.json 的 refresh_token 字段）
#    首次接入建议手工完成：见 §3

# 4) 起服务
./bin/gateway -config config/gateway.yaml -accounts config/accounts.json
```

默认监听 `127.0.0.1:8788`。

```bash
# OpenAI
curl http://127.0.0.1:8788/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}'

# Claude
curl http://127.0.0.1:8788/v1/messages -H 'Content-Type: application/json' \
  -d '{"model":"claude-sonnet-4-5","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}'

# Gemini
curl http://127.0.0.1:8788/v1beta/models/gemini-3-pro:generateContent \
  -H 'Content-Type: application/json' \
  -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}'
```

---

## 3. 账号接入

`config/accounts.json`（权限保持 0600，勿提交）：

```json
[
  {
    "id": "acct-1",
    "email": "you@example.com",
    "project": "",
    "refresh_token": "1//0....",
    "tier": "free",
    "limits": { "rpm": 20, "concurrent": 3, "daily_tokens": 1000000 }
  }
]
```

- `project` 留空时，启动后会自动调 `v1internal:loadCodeAssist` 补齐（也可 `POST /v1/internal/discover` 手动触发）。
- `limits.rpm` 建议只给真实上限的 40%；`daily_tokens` 到 95% 自动移出候选。
- 本地联调可用 `access_token` 字段替代 `refresh_token`（跳过 OAuth 刷新，仅测试用）。

---

## 4. 关键行为约定

### 4.1 首字节分界（换号重试的唯一边界）

- **首字节之前**：连接失败 / 超时 / 429 / 5xx / 401（刷新一次）→ 换号重试，最多 `max_attempts`（默认 3），排除集防撞号。
- **首字节之后**：任何错误只发流内 error 事件 + `X-Stream-Interrupted: 1` trailer，**不再换号**。
- **绝不重试**：400 参数错误、内容政策（`SAFETY`/`PROHIBITED_CONTENT`）、下游鉴权失败。内容政策换号会让每个号各吃一次违规，是全池最快的死法。

### 4.2 响应头 / Trailer

| 头 | 时机 | 含义 |
|---|---|---|
| `X-Request-Id` / `X-Request-Hash` | 响应头 | 请求追踪与透传对账 |
| `X-Upstream-Model` | 响应头 | 实际打到的上游模型 |
| `X-Upstream-Account` | 响应头 | 账号脱敏 ID |
| `X-Upstream-Attempts` | 响应头 | 第几次尝试成功（>1 表示换过号） |
| `X-Passthrough-Level` | 响应头 | `L2` 字节直通 / `L1` 语义透传 |
| `X-Cache-Hit` / `X-Cached-Tokens` | trailer | 前缀缓存命中与命中 token 数 |
| `X-Usage-Total` | trailer | 本次总 token |
| `X-Stream-Interrupted` | trailer | 流被中断（客户端应视为不完整） |
| `Retry-After` | 响应头 | 池耗尽 / 全 429 |

### 4.3 透传分级

- `L2`：同协议（Gemini）原字节转发，只改 `model`/`project`。
- `L1`（默认）：跨协议转换，但内容不裁剪、不改写、不注入 system、不合并历史、未知字段挂 `unknown` 旁路。
- 默认**不做**提示词增强/记忆注入/内容过滤。

---

## 5. 抓包核对（拿到真实 wire 事实）

### 为什么不叫"装 CLI 抓包"

Antigravity 官方是桌面 IDE（Electron），没有公开 CLI；npm 上的 `antigravity` 是 2013 年的占位包
（`description: placeholder for the haters`，`version: 0.0.0`）。所以"装 CLI 抓包"这条路不存在。

本项目当前的 wire 事实来自社区实现 `pi-antigravity`（第三方 provider，已实现完整请求构造）
与 `opencode-google-antigravity-auth`（OAuth 与元数据头）的源码。这些可以交叉验证，
但**不能替代一次真实上游交互**。

### 路线 A（推荐）：网关自带落盘

```bash
./bin/gateway -config config/gateway.yaml -accounts config/accounts.json -dump /tmp/agdump
# 发一次真实请求后：
ls /tmp/agdump/          # 20260101-120000-001-req.http / -resp.http / -stream.http
```

这是唯一能同时验证「我们构造的信封能否被上游接受」和「上游真实响应结构」的办法。
Authorization 已脱敏，但 body 含完整提示词，落盘目录勿外传。

### 路线 B：官方 IDE + 本地代理

1. 装官方 Antigravity IDE。
2. 生成自签 CA，把 IDE 的 `HTTPS_PROXY` 指向本地代理（只影响该进程，不改系统代理）。
3. 启动 IDE 发一次对话，代理落原始 HTTP/2 报文。
4. 重点核对：`User-Agent` 精确版本、`X-Goog-Api-Client`、`Client-Metadata`、
   信封 `requestType`/`userAgent`/`requestId`/`labels` 的确切取值、h2 头顺序。

### 路线 C：对照实现

```bash
npm pack pi-antigravity opencode-google-antigravity-auth
tar xzf pi-antigravity-*.tgz && grep -rn "v1internal" package/src
```

用它的请求构造与本项目 `internal/upstream/client.go` 逐字段 diff。

### 拿到样本后要改的地方

| 位置 | 待核对 |
|---|---|
| `internal/config/config.go` 的 `DefaultUserAgent/APIClient/ClientMetadata` | 客户端版本、metadata 字面量 |
| `internal/upstream/client.go:applyHeaders` | 缺失/多余的头部 |
| `internal/upstream/client.go:BuildEnvelope` | `requestType`/`userAgent` 取值、`labels` 键名 |
| `config/gateway.yaml` 的 `endpoints` | daily / prod 的优先顺序 |

---

## 6. 待办（按优先级）

1. **用真实凭据跑通一次 `-dump`**，回填上行四个位置（这是当前唯一阻塞项）。
2. **uTLS 指纹层**：`utls.HelloChrome_Auto` + h2 帧序对齐，验证 JA3/JA4 与真客户端一致。
3. **显式缓存**：`cachedContents.create` + TTL + LRU，实测命中率曲线。
4. **节律控制**：`pacing` 配置已定义未接入发送路径（`min_interval` + jitter）。
5. **多实例**：账号状态与亲和迁到 Redis（当前为内存）。

---

## 7. 目录

```
cmd/gateway/            入口（-config / -accounts / -auth-url / -dump）
internal/
  config/               YAML 配置与默认值
  ir/                   中间表示（含 opaque 透传槽、错误分类）
  inbound/{openai,claude,gemini}/   三协议解码 + 非流式渲染
  outbound/             三协议 SSE 编码器
  upstream/             信封构造、SSE/JSON-array 流解析、错误分类、报文落盘
  upstream/oauth/       OAuth 刷新（单飞锁）
  pool/                 账号池、选号、亲和、健康度、持久化
  retry/                换号重试状态机
  contract/             跨包窄接口（避免循环依赖）
  server/               路由、调度编排、首字节分界
config/                 配置样例
```

---

## 8. 注意

- `config/accounts.json` 含明文 refresh_token，权限 0600，不要提交到任何仓库。
- `-dump` 落盘的报文含完整提示词与脱敏后的凭据头，同样不要外传。
- 单机版状态在内存，进程重启后账号健康度与亲和清零（账号本身从文件重载）。
