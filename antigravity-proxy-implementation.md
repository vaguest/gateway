# antigravity 反代 —— 实施文档（Implementation Guide）

> 配套文档：[antigravity-proxy-design.md](antigravity-proxy-design.md)（需求分析与方案）
> 本文档是**施工图**：接口定义、数据结构、算法、配置 schema、错误映射、测试用例、验收脚本、排期。
> 读者：实现者。目标：照着能写，写完能验。

---

## 0. 总览

### 0.1 交付物

```
antigravity-gateway/
├── cmd/gateway/main.go
├── internal/
│   ├── inbound/{openai,claude,gemini}/   # 解码 + 编码 + SSE 状态机
│   ├── ir/                               # 中间表示 + opaque 透传槽
│   ├── modelmap/                         # 别名 → 上游模型 + 参数模板
│   ├── upstream/antigravity/             # 请求构造 + JSON-array 流解析
│   ├── upstream/oauth/                   # token 刷新（单飞锁）
│   ├── sched/                            # 账号池、评分选号、亲和、并发闸门
│   ├── retry/                            # 错误分类 + 换号重试状态机
│   ├── cache/                            # 前缀规范化 + 显式缓存 + 响应缓存
│   ├── guard/                            # 默认 nop，可插内容预检
│   └── obs/                              # 指标、结构化日志、脱敏
├── config/{models.yaml,accounts.yaml,gateway.yaml}
├── test/contract/                        # 三协议 golden 用例
├── test/load/                            # 压测脚本 + 故障注入
└── deploy/{Dockerfile,docker-compose.yaml,grafana/}
```

### 0.2 技术选型（定版）

| 项 | 选择 | 理由 |
|---|---|---|
| 语言 | Go 1.23+ | 流式/并发原生，`utls` 可控指纹，单二进制交付 |
| TLS 指纹 | `github.com/refraction-networking/utls` | 唯一能在进程内精确控制 JA3/JA4 + h2 帧序的方案 |
| JSON | `github.com/goccy/go-json`（编码）+ `encoding/json` RawMessage（透传槽） | 快，且 RawMessage 保字节 |
| 存储 | 单机内存 + bolt 快照；多实例 Redis | 账号状态、配额窗口、亲和、熔断计数 |
| 指标 | Prometheus + Grafana | 现成看板 |
| 配置 | YAML + fsnotify 热加载 | 模型下线当天改配置不发版 |
| 凭据 | AES-256-GCM，主密钥来自 env/KMS | 配置里只存密文 |

---

## 1. 接口清单（对外 HTTP）

### 1.1 路由表

| 方法 | 路径 | 协议 | 说明 |
|---|---|---|---|
| POST | `/v1/chat/completions` | OpenAI | 支持 `stream` |
| POST | `/v1/completions` | OpenAI 旧版 | 转 chat（`prompt` → user message） |
| POST | `/v1/responses` | OpenAI | 可延后，M2 之后 |
| POST | `/v1/embeddings` | OpenAI | 上游若无则 501 + 明确 reason |
| GET | `/v2/models` `/v1/models` | OpenAI | 渲染别名表（含 capability） |
| POST | `/v1/messages` | Claude | 支持 `stream`，必须 `anthropic-version` |
| POST | `/v1/messages/count_tokens` | Claude | 本地估算，标注 `local_estimate` |
| POST | `/v1beta/models/{model}:generateContent` | Gemini | |
| POST | `/v1beta/models/{model}:streamGenerateContent` | Gemini | 默认 SSE，`?alt=sse` 一致 |
| GET | `/v1beta/models` | Gemini | 别名表 |
| GET | `/healthz` `/readyz` `/metrics` | — | 运维 |

### 1.2 通用响应头（每个请求都要回）

```
X-Request-Id            # 本次请求 id
X-Request-Hash          # sha256(规范化下游 body) 前 16，对账用
X-Passthrough-Level     # L1 / L2 / L0
X-Upstream-Model        # 实际打到的上游模型
X-Upstream-Attempts     # 换号次数（1 = 一次成功）
X-Upstream-Account      # 账号脱敏标识（hash 前 8）
X-Cache-Hit             # none | prefix | response
X-Mapping-Warnings      # 有损映射清单（分号分隔，如 tool_choice=required→ANY;schema.oneOf dropped）
X-Stream-Interrupted    # 流中断时置 1
Retry-After             # 池耗尽 / 全 429 时必带
```

### 1.3 错误响应格式

按入站协议各自渲染：OpenAI `{"error":{"type","code","message","param"}}`；
Claude `{"type":"error","error":{"type","message"}}`；Gemini `{"error":{"code","message","status"}}`。

内部统一错误枚举（见 §8 映射表），HTTP 状态码：

| 内部错误 | HTTP | 可换号重试 | 动作 |
|---|---|---|---|
| `bad_request` | 400 | ✗ | 直接回 |
| `unsupported_feature` | 400 | ✗ | 直接回 + warnings |
| `model_not_found` | 404 | ✗ | 直接回（配置错，告警） |
| `downstream_auth_failed` | 401 | ✗ | 直接回 |
| `content_policy` | 400 | ✗ | **禁止换号** |
| `pool_exhausted` | 429 | — | 带 `Retry-After` |
| `upstream_quota` | 429 | ✓ | 冷却该号后换 |
| `upstream_risk` | 403 | ✓ | 下线该号后换 |
| `upstream_transport` | 502 | ✓ | 换号 |
| `upstream_timeout` | 504 | ✓ | 换号（首字节前） |
| `stream_interrupted` | 200 + error 事件 | ✗ | 断流 |

---

## 2. IR（中间表示）定义

`internal/ir/types.go` 是最重要的一个文件，先写它，其余都依赖它。

```go
package ir

type Role string
const (RoleSystem Role = "system"; RoleUser Role = "user"; RoleAssistant Role = "assistant"; RoleTool Role = "tool")

type Request struct {
    Model        string            // 下游原始模型名（映射前）
    System       []ContentPart     // 统一放这里，出站按协议落位
    Messages     []Message
    Tools        []ToolDef
    ToolChoice   *ToolChoice
    GenConfig    GenConfig         // temperature/topP/topK/maxTokens/stop/seed/format
    Stream       bool
    RawBody      []byte            // 原始 body，L2 直通用 + 对账
    Unknown      map[string]json.RawMessage // 顶层未知字段
}

type Message struct {
    Role    Role
    Parts   []ContentPart
    Unknown map[string]json.RawMessage
}

// ContentPart 用接口，每类一个实现
type ContentPart interface{ partKind() string }

type TextPart   struct{ Text string; Thought *Thought }
type ImagePart  struct{ MimeType string; Data []byte; URL string } // URL 走 fetch 或直传
type FilePart   struct{ URI, MimeType string }
type ToolCallPart struct{ ID, Name string; Args json.RawMessage } // Args 保留原始 JSON 字节
type ToolResultPart struct{ CallID, Name string; Result json.RawMessage; IsError bool }
type ThinkingPart struct{ Text string; Signature []byte }          // Gemini thoughtSignature / Claude thinking

type Thought struct {
    Signature []byte            // 必须原样回传上游
    Redacted  []byte            // Claude redacted_thinking
    Unknown   map[string]json.RawMessage
}

type ToolDef struct {
    Name, Description string
    Parameters json.RawMessage  // 保原字节，避免 schema 语义漂移
    Strict *bool
}

type GenConfig struct {
    Temperature, TopP *float64
    TopK *int
    MaxTokens *int
    Stop []string
    Seed *int64
    PresencePenalty, FrequencyPenalty *float64
    JSONMode *JSONMode  // none|object|schema(raw)
}
```

**流式事件（IR 层）**：

```go
type StreamEvent interface{ evKind() string }

type EvStart      struct{ ID, Model string; Usage *Usage }        // 首事件
type EvDelta      struct{ Index int; Part ContentPart }           // 文本/图片块增量
type EvToolDelta  struct{ Index int; ID, Name string; ArgsFragment string }
type EvThinking   struct{ Index int; Text string; Signature []byte }
type EvUsage      struct{ U Usage }
type EvStop       struct{ Reason StopReason }                     // normal|max_tokens|stop_seq|tool_use|safety|other
type EvError      struct{ Err GatewayError }
type EvEnd        struct{}
```

**硬规则**：IR 里凡是能保原始字节的地方（`Args`、`Parameters`、`Unknown`），一律 `json.RawMessage`，不做 map 往返。这是"透传"承诺的技术底座。

---

## 3. 三个 Adapter 的实现规格

### 3.1 Inbound Decode（下游 → IR）

#### OpenAI

```
decode(body) :
  system ← messages[] where role=="system"|"developer"  （多段用 \n\n 连接，记 warning）
  messages[] ← 其余，按原顺序
  content 为 str → [TextPart]
  content 为 [] → 逐块：
      {"type":"text"}      → TextPart
      {"type":"image_url"} → ImagePart{URL}（data: 前缀则解 base64 成 Data）
      {"type":"input_audio"} → unsupported_feature
  assistant.tool_calls  → ToolCallPart(Args=RawMessage)
  role=="tool"          → ToolResultPart{CallID: tool_call_id}
  tools[].function        → ToolDef
  tool_choice            → 对象型→"required"+指定函数；"auto"/"none"/"required"
  response_format        → JSONMode
  max_tokens/max_completion_tokens 二选一，都给了取后者 + warning
```

#### Claude

```
decode(body):
  system ← body.system（str 或 blocks 数组）
  messages[] 逐条：
      content str → [TextPart]
      content blocks：
          text           → TextPart
          image          → ImagePart{base64}
          document       → FilePart / unsupported
          tool_use       → ToolCallPart{ID: id}
          tool_result    → ToolResultPart{CallID: tool_use_id, IsError: is_error}
          thinking       → ThinkingPart{Text, Signature}
          redacted_thinking → ThinkingPart{Redacted}
  tools[].input_schema    → ToolDef.Parameters
  tool_choice{type:auto|any|tool|none} → auto|required|指定|none
  必填校验：max_tokens 缺失 → 400（Claude 语义强制）
```

#### Gemini

```
decode(body):
  systemInstruction.parts → System
  contents[] 按 role：user → RoleUser；model → RoleAssistant
    parts[]: text → TextPart；inlineData → ImagePart；fileData → FilePart
             functionCall → ToolCallPart；functionResponse → ToolResultPart
             thought / thoughtSignature → ThinkingPart（必须挂上）
  tools[].functionDeclarations → ToolDef
  generationConfig → GenConfig
  L2 直通时：raw_body 直接透传，只替换 model（此时跳过 IR）
```

### 3.2 Outbound Encode（IR → 上游 Antigravity body）

```go
// internal/upstream/antigravity/encode.go
func (c *Client) BuildBody(r *ir.Request, acct Account, upModel string) ([]byte, error) {
    return json.Marshal(map[string]any{
        "model":   upModel,
        "project": acct.Project,
        "request": map[string]any{
            "contents":          toContents(r.Messages, r.System),
            "systemInstruction": toSystem(r.System),   // 固定位置，稳定序列化
            "generationConfig":  toGen(r.GenConfig, upModel),
            "tools":             toTools(r.Tools),     // 字段顺序固定
            "toolConfig":        toToolConfig(r.ToolChoice),
            "sessionId":         acct.SessionID,       // 稳定不变，禁止每次随机
        },
    })
}
```

**序列化稳定性要求（缓存命中率的前置条件）**：
- 禁止 `map[string]any` 直接 Marshal（key 会按字典序但嵌套层级仍易漂移）→ 用有序结构体或固定模板。
- 不带任何时间戳、request-id、用户名进 `systemInstruction`。
- `contents` 前缀与上轮完全一致（历史不重排、不合并、不摘要）。

### 3.3 Outbound Encode（IR events → 三套 SSE）

#### OpenAI
```
: keep-alive（可选）
data: {"id":"chatcmpl-x","object":"chat.completion.chunk","created":..,"model":"gpt-4o",
       "choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}
data: {"choices":[{"delta":{"content":"..."}}]}
data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"f","arguments":"{\"a\""}}]}}]}
data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":N,"completion_tokens":M,"total_tokens":N+M,
       "prompt_tokens_details":{"cached_tokens":C}}}
data: [DONE]
```
- 首个 chunk 必带 `role:"assistant"`；`arguments` 必须**分片字符串拼接**语义，不能一次性发完整对象。
- 非流式：`{"choices":[{"message":{...},"finish_reason":"stop"}],"usage":{...}}`。

#### Claude
```
event: message_start
data: {"type":"message_start","message":{"id":"msg_x","type":"message","role":"assistant","model":"claude-...",
       "content":[],"stop_reason":null,"usage":{"input_tokens":N,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"..."}}

event: content_block_delta            // 工具参数
data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"a\""}}

event: content_block_stop / message_delta / message_stop
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":M}}
```
- `thinking` → `content_block_start{type:"thinking"}` + `thinking_delta` + `signature_delta`。
- 心跳：Claude SDK 容许 `event: ping`，长间隔时发（建议 >15s 无上游数据）。

#### Gemini
```
data: {"candidates":[{"content":{"role":"model","parts":[{"text":"..."}]},"index":0}],"usageMetadata":{...}}
```
- 上游本来就是 JSON-array 分片，出站**逐分片重包成 `data:` 行**，字段尽量保真（这也是最容易做到"零损"的路径）。
- `alt=json` 时改为输出 JSON 数组（缓冲整段，注意内存上限）。

---

## 4. 模型映射（配置驱动）

### 4.1 `config/models.yaml`

```yaml
version: 3
defaults:
  generationConfig:
    maxOutputTokens: 65536
  thinking:
    budget: 8192
models:
  - alias: ["gpt-4o", "gpt-4.1", "openai/gpt-4o", "oai/gpt-4o"]
    upstream: "gemini-3-pro-high"
    caps: {tools: true, vision: true, thinking: true, json_mode: true}
    params:
      generationConfig: {temperature: 1.0}
      thinkingConfig: {includeThoughts: false}
  - alias: ["gpt-4o-mini", "gpt-4.1-mini"]
    upstream: "gemini-3-flash"
    caps: {tools: true, vision: true, thinking: true, json_mode: true}
  - alias: ["claude-sonnet-4-5", "claude-3-7-sonnet-latest"]
    upstream: "gemini-3-pro-high"
    caps: {tools: true, vision: true, thinking: true}
  - alias: ["claude-haiku-4-5"]
    upstream: "gemini-3-flash"
    caps: {tools: true, vision: false, thinking: false}
  # 兜底：下游模型名未命中时按前缀规则
pattern_rules:
  - regex: "^gemini-.*"
    upstream: "$0"            # 名字直通上游
    caps: {tools: true, vision: true, thinking: true}
  - regex: "^gpt-.*"
    upstream: "gemini-3-flash"
fallback_chain: ["gemini-3-flash", "gemini-2.5-pro"]   # 上游 404 时降级（同协议内）
```

### 4.2 合并优先级

```
下游显式值  >  模型 params  >  defaults
```
只在**下游没给**的字段补默认，绝不覆盖客户端意图（这就是"透传"在参数维度的体现）。
每条被改写的参数都要追加到 `X-Mapping-Warnings`。

### 4.3 capability 校验（在选号前执行）

| 下游请求特征 | 目标不支持时 |
|---|---|
| `tools` 非空 | 400 `unsupported_feature`（或按配置降级为纯文本 + warning） |
| 图片/文件块 | 400 |
| `thinking` / `reasoning_effort` | 丢弃 + warning（可配置为 400） |
| `response_format=schema` | 尝试降级为 `responseMimeType`，失败则 400 |
| `n > 1` | 忽略 n，只返回 1 个 + warning |

### 4.4 热加载

`fsnotify` 监听 → 解析校验 → 原子换指针（`atomic.Pointer`）→ 打审计日志（谁改了什么）。
校验失败保留旧配置 + `/readyz` 报 `config_degraded`。

---

## 5. 账号池与选号（核心模块）

### 5.1 数据结构

```go
type Account struct {
    ID        string
    Email     string
    RefreshToken []byte        // AES-GCM 密文
    AccessToken  string
    ExpiresAt  time.Time
    Project    string
    Tier       Tier            // free | pro | ultra
    EgressIP   string
    DeviceID   string          // 恒定
    SessionID  string          // 恒定
    State      State           // active|cooling|quota_exhausted|suspected_banned|dead
    CooldownUntil time.Time
    Limits     Limits          // rpm, concurrent, dailyTokens
    Usage      UsageWindow     // 滑动窗口计数
    Health     Health          // successEWMA, e429EWMA, latencyP95, consecFail
    LastUsedAt time.Time
}

type Limits struct{ RPM, Concurrent int; DailyTokens int64 }
type Scoring struct{  // 权重可配
    WAffinity, WSuccess, WQuota, WInflight, WRecency float64
}
```

### 5.2 选号算法（伪代码，可直接落 Go）

```
func (p *Pool) Pick(ctx, convKey string, exclude map[string]struct{}) *Account {
    now := time.Now()
    cands := p.snapshot().Filter(func(a *Account) bool {
        if a.State != Active { return false }
        if _, ok := exclude[a.ID]; ok { return false }
        if a.CooldownUntil.After(now) { return false }
        if a.Inflight.Load() >= int32(a.Limits.Concurrent) { return false }
        if a.Usage.RPMNow(now) >= a.Limits.RPM { return false }
        if a.Usage.DailyTokens(now) > a.Limits.DailyTokens*8/10 { return false } // 80% 降权线
        return true
    })
    if len(cands) == 0 {
        // 第二梯队：冷却刚过期 / 配额 80%~95%
        cands = p.promoteSecondary(exclude, now)
        if len(cands) == 0 { return nil }   // → pool_exhausted
    }
    weights := make([]float64, len(cands))
    for i, a := range cands {
        aff := p.affinity.Score(convKey, a.ID)             // 0..1，指数衰减
        quotaLeft := 1 - float64(a.Usage.DailyTokens(now))/float64(a.Limits.DailyTokens)
        inflight := float64(a.Inflight.Load())/float64(a.Limits.Concurrent)
        recency := clamp(now.Sub(a.LastUsedAt).Seconds()/60, 0, 1)
        weights[i] = w.Affinity*aff + w.Success*a.Health.SuccessEWMA +
                     w.Quota*quotaLeft - w.Inflight*inflight + w.Recency*recency
        if weights[i] < 0 { weights[i] = 0.001 }
    }
    return weightedRandom(cands, weights)   // 不要 argmax
}
```

### 5.3 亲和（缓存命中率的关键）

```
convKey := sha256(systemHash + firstUserMsgHash)   // 下游 body 里没有 conversation_id 时
affinity.Bump(convKey, accountID)                  // 每次成功 +1，失败 -2
Score(convKey, id) = exp(-idleSeconds/1800) * (hits/(hits+2))
```
- **软粘性**：亲和是加分项，不是硬绑定；账号不可用/超额时自然漂移。
- 指标 `affinity_drift_rate = 漂移会话数 / 总会话数`，目标 < 15%。

### 5.4 并发闸门

```go
globalSem = semaphore.NewWeighted(cfg.MaxGlobalConcurrent)   // 默认 200
// 进请求前：if !globalSem.TryAcquire(1) { return 429 pool_exhausted + Retry-After: 1 }
```
- 不做长排队：预估等待 > 2s 直接 429，让客户端自己退避（比挂着 socket 更好）。
- 每账号 `Inflight` 用 `atomic.Int32`，`defer release()` 必须放在**出站流关闭之后**（含异常路径）。

### 5.5 Token 刷新单飞

```go
// 同一账号并发刷新会把 refresh token 打脏
tok, err := group.Do(acct.ID, func() (any, error) { return refresh(acct) })
// 提前 5min 刷新；刷新失败 → consecFail++ ，3 次 → suspected_banned
```

---

## 6. 重试状态机

### 6.1 状态图

```
        ┌─────────┐  pick ok   ┌──────────┐  首字节到达   ┌────────────┐
START ──│ PICKING │──────────► │ SENDING  │─────────────► │ STREAMING  │─► DONE
        └────┬────┘            └────┬─────┘               └─────┬──────┘
             │ nil                  │ 错误可重试                  │ 流中断
             ▼                      ▼                            ▼
        pool_exhausted      ┌───────────────┐              ┌──────────────┐
        (429)               │ CLASSIFY + mark│              │ emit EvError │
                            │  → 换号(≤3)    │              │ 断流, 不重试  │
                            └───────┬───────┘              └──────────────┘
                                    │ 不可重试(400/内容政策/401)
                                    ▼
                              原样返回错误（禁止换号）
```

### 6.2 分类器

```go
func Classify(status int, body []byte, err error) ErrClass {
    switch {
    case err != nil && errors.Is(err, context.Canceled): return ClassClientGone   // 不计账号失败
    case err != nil:                                     return ClassTransport
    case status == 429:                                  return ClassQuota        // 冷却到 reset
    case status == 403 || hasAny(body, "PERMISSION_DENIED","USER_LOCATION_UNSUPPORTED","SERVICE_DISABLED"):
                                                         return ClassRisk         // 下线
    case status == 401:                                  return ClassAuthExpired  // 刷新一次再试
    case status >= 500:                                  return ClassTransport
    case status == 400 && hasAny(body,"SAFETY","PROHIBITED_CONTENT","RECITATION"):
                                                         return ClassContentPolicy // 禁止换号
    case status == 400:                                  return ClassBadRequest
    }
    return ClassUnknown
}
```

### 6.3 上限与预算

| 参数 | 默认 | 说明 |
|---|---|---|
| `max_attempts` | 3 | 含首次 |
| `retry_deadline_ratio` | 0.5 | 重试总时长 ≤ 客户端超时 × 0.5，且 ≤ 15s |
| `account_cooldown_on_transport` | 60s | 传输类失败 |
| `account_cooldown_on_quota` | 到配额 reset | 429 |
| `consec_fail_meltdown` | 3 | → cooling 5min |
| `risk_signals_to_offline` | 1 | 403 风控信号直接下线 |

### 6.4 硬规则（写进代码注释，评审必看）

1. `inflight > 0 && bytes_written > 0` → **禁止重试**，只发错误事件。
2. 内容政策错误**禁止换号**（否则每个号都吃一次违规，是全池封号最快的路径）。
3. `exclude` 集合必须跨 attempt 累积，防止同一号被连打。
4. 客户端断开 → `cancel()` 上游（`ctx` 传递），否则白烧配额。
5. 每次换号都要打点：`upstream_retry_total{reason}`。

---

## 7. 缓存

### 7.1 前缀规范化（提升隐式缓存命中率）

```go
// internal/cache/prefix.go
func CanonicalPrefix(r *ir.Request) []byte {
    // 固定顺序：system → tools → toolConfig
    // 禁止：时间戳、request-id、随机 session、用户名等动态注入
    // 禁止：历史消息重排、合并、摘要、裁剪
    buf := orderedMarshal(struct{
        S json.RawMessage
        T json.RawMessage
        C json.RawMessage
    }{r.System, r.Tools, r.ToolChoice})
    return buf
}
```
命中率目标：同会话第 2 轮起 `cachedContentTokenCount > 0` 的比例 > 60%（长 system 场景）。

### 7.2 显式缓存（`cachedContents`）

```
key    = sha256(CanonicalPrefix)  +  upModel  +  acct.Project
create = 首次请求时建，TTL = 10min（可配）
hit    = 后续请求把 cacheRef 塞进 body 的 cachedContent 字段
evict  = LRU + TTL，容量上限按存储成本配
```
注意：**缓存是 per-project 的**，换号即失效 —— 与亲和策略强耦合，不做跨号复用。

### 7.3 响应缓存（默认关）

```yaml
response_cache:
  enabled: false
  require_header: "X-Cache-Policy: enable"
  eligible: {temperature_zero: true, stream: true}
  ttl: 60s
  max_bytes: 64MB
```
命中时流式按原时间轴回放（可 `speedup: 2.0`），响应头 `X-Cache-Hit: response`。

### 7.4 指标

```
gateway_cache_prompt_tokens_total{cached="true|false"}
gateway_cache_hit_ratio         = cached / (cached + uncached)
gateway_affinity_drift_rate
gateway_prefix_stability_violations_total   // 检测到动态前缀注入时 +1
```

---

## 8. 错误映射表（完整）

| 上游表现 | 内部类 | OpenAI 输出 | Claude 输出 | Gemini 输出 |
|---|---|---|---|---|
| 429 RESOURCE_EXHAUSTED | quota | 429 `rate_limit_exceeded` | 429 `rate_limit_error` | 429 `RESOURCE_EXHAUSTED` |
| 403 PERMISSION_DENIED | risk | 403 `permission_denied` | 403 `permission_error` | 403 `PERMISSION_DENIED` |
| 400 SAFETY/RECITATION | content_policy | 400 `invalid_request_error` + code `content_policy` | 400 `invalid_request_error` | 400 `INVALID_ARGUMENT` |
| 400 其它 | bad_request | 400 | 400 | 400 |
| 401 | auth（刷新重试一次后） | 401 `authentication_error` | 401 | 401 `UNAUTHENTICATED` |
| 404 model | model_not_found | 404 `model_not_found` | 404 `not_found_error` | 404 `NOT_FOUND` |
| 5xx | transport | 502 `upstream_error` | 529 `overloaded_error` | 502 `UNAVAILABLE` |
| 池耗尽 | pool_exhausted | 429 + Retry-After | 529 + Retry-After | 429 |
| 流中断 | stream_interrupted | 200 后发 `data: {"error":...}` | `event: error` | 断流（不发 `[DONE]` 等价） |

**注意**：Claude SDK 对 `529 overloaded_error` 有内建退避，把上游 5xx 映射成 529 比 500 更"原生"。

---

## 9. 拟真层（降封号）实施清单

### 9.1 TLS / HTTP2

```go
// internal/upstream/antigravity/fingerprint.go
cfg := &utls.Config{ServerName: "cloudcode-pa.googleapis.com", NextProtos: []string{"h2"}}
uconn := utls.UClient(conn, cfg, utls.HelloChrome_Auto)   // 或按真客户端 ClientHello 导出定制
// 必须对齐项：
//  - JA3/JA4（含 extension 顺序）
//  - ALPN = h2
//  - h2 SETTINGS：HEADER_TABLE_SIZE / ENABLE_PUSH / INITIAL_WINDOW_SIZE / MAX_FRAME_SIZE 值
//  - 伪头顺序 :method :authority :scheme :path
//  - 普通头小写、顺序固定（不要 map 遍历）
```

验证手段：拿真客户端抓包导出的 ClientHello 做对照，用 `ja3er`/`tlsfingerprint.io` 比对；不一致就是没做完。

### 9.2 必需头（按抓包补齐，示例）

```
User-Agent: <客户端真值，版本号随上游更新>
Accept-Encoding: gzip, deflate, br
Content-Type: application/json
Authorization: Bearer <access_token>
x-goog-api-client: <真值>
<其它 x-* 私有头：以抓包为准，缺一个都可能露馅>
```

### 9.3 节律控制（每账号维度）

```yaml
pacing:
  min_interval_ms: 250
  jitter_ms: [200, 800]
  rpm_cap_ratio: 0.4        # 不超过真实 RPM 上限的 40%
  daily_reserve_ratio: 0.2  # 留 20% 配额缓冲
  active_hours: "08:00-24:00"  # 账号所在时区的"人味"时段；超出降权
```

### 9.4 隔离原则

- 一号一出口 IP；同 IP 最多挂 2 个号且指纹必须与 IP 地理一致。
- `DeviceID`/`SessionID` 一账号一值、**永不轮换**（随机轮换的异常度高于固定）。
- 不在同一秒对同号并发（`min_interval` 全局生效）。

### 9.5 风控信号 → 自动处置

实现一个 `risk_watchdog` goroutine，每 10s 扫一遍：
- `consec_fail >= 3` → cooling 5min
- 收到 `ClassRisk` → `suspected_banned`，通知人工，退出选号池
- 刷新 token 失败 ≥ 3 → `dead`
- 单号 5 分钟成功率 < 30% → 降权 50%，持续 10min

---

## 10. 配置 Schema（`config/gateway.yaml`）

```yaml
server:
  addr: ":8080"
  read_header_timeout: 10s
  downstream_keys:              # 下游鉴权
    - key_hash: "<sha256>"
      name: "team-a"
      rpm: 600
limits:
  max_global_concurrent: 200
  max_attempts: 3
  retry_deadline_ratio: 0.5
  queue_max_wait: 2s
upstream:
  base_url: "https://cloudcode-pa.googleapis.com"
  connect_timeout: 5s
  first_byte_timeout: 60s
  idle_timeout: 120s
  total_timeout: 600s
  user_agent: "<真值>"
scheduler:
  weights: {affinity: 0.35, success: 0.30, quota: 0.20, inflight: 0.15, recency: 0.10}
  affinity_halflife: 30m
  secondary_promote: true
cache:
  prefix_canonicalization: true
  explicit: {enabled: true, ttl: 10m, max_entries: 5000}
  response: {enabled: false, ttl: 60s}
passthrough:
  default_level: L1          # L2 / L1 / L0
  allow_l2: true             # 仅同协议
guard:
  enabled: false             # 内容预检，默认关
observability:
  log_prompt_content: false  # 只记 hash + 长度 + token 数
  metrics_path: "/metrics"
```

---

## 11. 测试计划

### 11.1 契约测试（`test/contract/`）

对每个协议 × 每个场景，用**官方 SDK** 跑 golden 用例：

| 场景 | OpenAI | Claude | Gemini |
|---|---|---|---|
| 纯文本非流式 | ✓ | ✓ | ✓ |
| 纯文本流式 | ✓ | ✓ | ✓ |
| 多轮 + system | ✓ | ✓ | ✓ |
| 单工具调用（含空参） | ✓ | ✓ | ✓ |
| 并行多工具调用 | ✓ | ✓ | ✓ |
| 工具结果回传 | ✓ | ✓ | ✓ |
| 图片输入（base64） | ✓ | ✓ | ✓ |
| thinking + signature 回传 | — | ✓ | ✓ |
| stop 序列 | ✓ | ✓ | ✓ |
| json_schema 输出 | ✓ | — | ✓ |
| 超长历史（>32k） | ✓ | ✓ | ✓ |
| **透传对账**：同一输入 → `X-Request-Hash` 稳定 | ✓ | ✓ | ✓ |

对账测试脚本：发送请求 → 拦截上游 body → 与下游 body 做字段级 diff → 差异必须全部落在 `X-Mapping-Warnings` 声明的集合内。

### 11.2 故障注入（`test/load/fault.sh`）

| 注入 | 期望 |
|---|---|
| 上游 429 前 2 次，第 3 次成功 | 客户端拿到 200，`X-Upstream-Attempts: 3` |
| 上游 400 SAFETY | 客户端 400，**不换号**（验证只打了 1 次） |
| 首字节后断流 | 客户端收到 error 事件，`X-Stream-Interrupted: 1` |
| 全部账号 429 | 429 + `Retry-After`，且耗时 < 3s（无长排队） |
| 客户端 500ms 后断开 | 上游 `ctx` 被 cancel（上游日志可见 canceled） |
| 单号连续失败 3 次 | 该号进入 cooling，后续请求不再选它 |

### 11.3 压测（`test/load/k6.js`）

目标：单进程 500 并发流式会话，P99 TTFT（去掉上游）< 50ms，无 goroutine 泄漏（`runtime.NumGoroutine` 稳态）。

### 11.4 拟真验证

- 指纹站对比 JA3/JA4（真客户端 vs 网关）。
- 双盲：同一 prompt 分别用真客户端与网关发，抓包比对 header 集合与顺序差异。

---

## 12. 验收标准（Definition of Done）

| 编号 | 项 | 判据 |
|---|---|---|
| A1 | 三协议 SDK 冒烟 | 三家官方 SDK 全部用例通过 |
| A2 | 流式 | 首字节到客户端延迟 < 上游 + 50ms；无内容丢失/重排 |
| A3 | 工具调用 | 并行多工具、空参、嵌套 schema 全通过 |
| A4 | 透传 | 对账测试差异 ⊂ warnings；L2 同协议字节一致 |
| A5 | 模型映射 | 配置热更新 5s 内生效；未命中 404 且告警 |
| A6 | 选号 | 选号 P99 < 5ms；池水位与配额真实反映 |
| A7 | 换号 | 故障注入恢复率 > 95%；内容政策零换号 |
| A8 | 缓存 | 同会话第 2 轮前缀命中率 > 60% |
| A9 | 拟真 | 指纹与真客户端一致；单号 RPM ≤ 上限 40% |
| A10 | 稳定 | 500 并发 30min 无泄漏、无 OOM、无 goroutine 堆积 |
| A11 | 可观测 | 20 个核心指标在 Grafana 可查，账号看板可用 |
| A12 | 凭据安全 | 仓库无明文 token；日志无 prompt 明文 |

---

## 13. 排期（1 人 × 12 工作日，或 2 人 × 7 天）

| 天 | 交付 | 依赖 |
|---|---|---|
| D1 | `ir/types.go` + `upstream/antigravity` 直通（单账号、非流式） | 抓包样本 |
| D2 | JSON-array 流解析 + 流式直通 | D1 |
| D3 | OpenAI decoder/encoder（含流式+工具） | D1 |
| D4 | Claude decoder/encoder（含 thinking） | D3 |
| D5 | Gemini decoder/encoder + L2 直通 | D2 |
| D6 | modelmap + capability 校验 + 热加载 | D3–D5 |
| D7 | 账号池 + 选号 + 并发闸门 | D6 |
| D8 | 重试状态机 + 错误映射 | D7 |
| D9 | 前缀规范化 + 亲和 + 缓存指标 | D8 |
| D10 | utls 指纹 + 节律 + 风控看门狗 | D7 |
| D11 | 契约测试 + 故障注入 + 修 bug | 全部 |
| D12 | 压测 + 看板 + 文档 + 灰度 | D11 |

**关键路径**：D1–D2（上游打通）与 D7–D8（调度与重试）不可压缩；三协议 adapter 可并行。

---

## 14. 上线与灰度

1. **影子模式**：只读转发，不切流量，验证透传对账与选号正确性。
2. **单协议灰度**：Gemini 协议先行（L2 可直通，风险最低）→ OpenAI → Claude。
3. **限流爬坡**：10 → 50 → 200 → 500 并发，每档观察 30min 的 429 率与账号存活。
4. **回滚开关**：配置级 `kill_switch`（一键停 upstream 调度、返回维护响应），不发版。
5. **止损阈值**：账号 24h 内非配额类失败 > 20% → 自动降载并告警。

---

## 15. 代码骨架（`cmd/gateway/main.go` 主流程）

```go
func (h *Handler) ServeStream(w http.ResponseWriter, r *http.Request) {
    req, err := h.inbound.Decode(r)                  // ① 按路径选 adapter
    if err != nil { h.err(w, err); return }

    mapped, warns := h.models.Resolve(req.Model)     // ② 映射 + capability
    if err := h.models.CheckCaps(req, mapped); err != nil { h.err(w, err); return }

    ctx, cancel := context.WithTimeout(r.Context(), h.cfg.Upstream.TotalTimeout)
    defer cancel()
    if !h.sem.TryAcquire(1) { h.poolExhausted(w); return }   // ③ 全局闸门
    defer h.sem.Release(1)

    exclude := map[string]struct{}{}
    for attempt := 1; ; attempt++ {                  // ④ 换号循环
        acct := h.pool.Pick(ctx, convKeyOf(req), exclude)
        if acct == nil { h.poolExhausted(w); return }
        exclude[acct.ID] = struct{}{}

        up, err := h.upstream.Open(ctx, acct, req, mapped)       // ⑤ 首字节前
        if err != nil {
            if cls := retry.Classify(0, nil, err); cls.Retryable() && attempt < h.cfg.MaxAttempts {
                h.pool.Mark(acct, cls); continue
            }
            h.err(w, retry.ToGatewayErr(err)); return
        }

        h.outbound.WriteHeaders(w, req, mapped, attempt)          // ⑥ 提交响应头
        werr := h.outbound.Stream(w, up)                          // ⑦ 流式输出（首字节后不再重试）
        if werr != nil {
            w.Header().Set("X-Stream-Interrupted", "1")
            h.outbound.WriteErrorEvent(w, werr)                   // 发 error 事件后关闭
        }
        h.pool.Release(acct, werr)
        return
    }
}
```

---

## 16. 已知取舍（写进 README，避免后续争论）

1. **L2 字节直通只对 Gemini 成立**，OpenAI/Claude 走 L1 语义透传，字段级等价、字节级不等价。
2. **换号必然损失前缀缓存**，命中率与可用性之间按 `secondary_promote` 与亲和半衰期调参。
3. **响应缓存默认关闭**，它与"真实响应"承诺冲突。
4. **内容层默认零干预**，`guard` 开关是有损的，开启即降为 L0 并在响应头标注。
5. **不做跨号缓存复用**（缓存 per-project），也不做跨协议会话续写。

---

## 17. 实现回填（单机版第一次交付）

> 代码位置：`antigravity-gateway/`。以下把"设计假设"替换为"已核实事实 / 已实现行为"。

### 17.1 已核实的上游 wire 事实

来源：社区实现 `pi-antigravity@0.16.0`（请求构造与流解析）与
`opencode-google-antigravity-auth@0.2.15`（OAuth 与元数据头）的源码；已抓包前的事实基线，
最终以 §17.5 的真实抓包为准。

| 项 | 事实 |
|---|---|
| 端点 | `POST {base}/v1internal:generateContent`、`POST {base}/v1internal:streamGenerateContent?alt=sse` |
| 端点回退 | `daily-cloudcode-pa.googleapis.com` → `cloudcode-pa.googleapis.com` |
| 元数据端点 | `POST /v1internal:loadCodeAssist`（取 `cloudaicompanionProject` 与 tier） |
| 请求头 | `Authorization: Bearer`、`Content-Type: application/json`、`User-Agent: antigravity/<ver> <os>/<arch>`、`X-Goog-Api-Client`、`Client-Metadata` |
| 信封 | `{project, model, request, requestType:"agent", userAgent, requestId, labels}` |
| 内层 | 标准 Gemini `{contents, systemInstruction, generationConfig, tools, toolConfig, safetySettings, sessionId}` |
| `requestId` 形态 | `agent/<conversationId>/<unixMilli>/<trajectoryId>/<step>` |
| `labels` | `last_step_index`、`request_id`（`<trajectoryId>-<requestIndex>`）、`trajectory_id`、`used_claude`、`used_claude_conservative`、`used_non_gemini_model`，step>1 时补 `last_execution_id` |
| 流式 | **SSE**（`?alt=sse`），每行 `data: {...}`，元素外层是 `{"response": <GenerateContentResponse>, "traceId": ...}`；无 `alt=sse` 时是 chunked JSON 数组 |
| 工具 | `functionCall{name,args}` / `functionResponse{name,response}`；**上游 functionCall 不带 id** |
| 推理 | `part.thought=true` + `part.thoughtSignature`，多轮必须原样回传 |

### 17.2 与设计稿的偏差（实现时发现必须改）

| 设计稿 | 实现 | 原因 |
|---|---|---|
| `functionCall.id` 由上游给 | 本地生成 `call_<sha256(name+args)[:12]>` | 上游不返回 id；OpenAI/Claude 客户端要求 id，且重试/多轮必须稳定 |
| `stop_reason` 从 `finishReason` 推导 | 出现工具调用即判 `tool_use` | 上游带 `functionCall` 时 `finishReason` 仍是 `STOP` |
| 选号：单一加权随机 | **两阶段**：亲和直选（限 70% 余量）→ 加权随机 | 纯加权随机亲和命中仅 ~57%，达不到前缀缓存要求；实测两阶段后稳定 100% |
| 节律：发送前 sleep | 每账号令牌桶，`Pick` 只读判断、`Acquire` 才消耗 | 检查若有副作用会导致同一请求多次 Pick 时把令牌吃掉 |
| 池耗尽直接 429 | `PickWait`：只在"还有可用账号"时最多等 `queue_max_wait` | 单账号场景连发会被节律挡住，直接 429 体验差 |
| — | 每请求 **panic recover** | 曾因切片写错 panic，导致连接悬挂 |

### 17.3 已实现模块 ↔ 设计章节

| 设计章节 | 实现文件 | 状态 |
|---|---|---|
| §2 IR | `internal/ir/types.go` | ✅ 含 `unknown`/opaque 槽、错误分类 |
| §3.1 三协议解码 | `internal/inbound/{openai,claude,gemini}/*.go` | ✅ |
| §3.2 上游编码 | `internal/inbound/gemini/gemini.go` + `internal/upstream/client.go:BuildEnvelope` | ✅ |
| §3.3 三协议 SSE | `internal/outbound/writers.go` | ✅ 含 thinking/tool/signature 增量 |
| §4 模型映射 | `internal/config/config.go` + `server.resolveModel` | ✅（热加载未接） |
| §5 账号池/选号 | `internal/pool/pool.go` | ✅ 含亲和、健康度、令牌桶、PickWait |
| §6 重试状态机 | `internal/retry/retry.go` + `server.serveStream/serveOnce` | ✅ |
| §7 缓存 | 前缀规范化（请求序列化稳定）+ 亲和 | 🟡 隐式缓存靠亲和；显式缓存未做 |
| §8 错误映射 | `internal/upstream/client.go:ClassifyHTTP` + 三协议 `RenderError` | ✅ |
| §9 拟真 | `config` 里的 UA/APIClient/Metadata + pacing | 🟡 uTLS 未做 |
| §10 配置 | `internal/config/config.go` | ✅ |
| §11 测试 | `internal/**/*_test.go` | ✅ 5 个包、30+ 用例 |
| §15 主流程 | `internal/server/server.go:dispatch` | ✅ |

### 17.4 测试结果（`go test ./...`）

| 包 | 覆盖 |
|---|---|
| `upstream` | SSE/JSON 数组解析、工具调用、thoughtSignature 回传、错误帧、`ClassifyHTTP` 全分类、内容政策不可重试红线 |
| `pool` | 排除集、并发上限、RPM、日配额、429 冷却、风控下线、连续失败熔断、内容政策不计故障、亲和命中率、窗口清理不越界 |
| `server` | 429 换号、内容政策不重试、流中断不重试 + trailer 标记、池耗尽 + Retry-After、模型未命中不打上游、信封字段完整、缓存 trailer |
| `inbound/openai` | system 提取、tool_calls/tool 结果、data URL 图片、`n>1` 拒绝、tool_choice、渲染 |
| `inbound/claude` | max_tokens 强制、system blocks、tool_use/tool_result、thinking、stop_reason、529 映射 |

`go test ./...` 全绿。端到端用 mock 上游验证过：三协议非流式/流式、工具调用、跨协议转换、
故障注入（429 换号、内容政策、半截断流）、报文落盘。

### 17.5 拿到真实抓包后要回填的四个位置

```bash
# 1) 用真实凭据起服务并落盘
GOOGLE_REFRESH_TOKEN='1//0...' ./scripts/capture-upstream.sh
# 2) 打开 /tmp/agdump/*-req.http 与 *-resp.http 比对
```

| 位置 | 核对点 |
|---|---|
| `internal/config/config.go`：`DefaultUserAgent` / `DefaultAPIClient` / `DefaultClientMetadata` | 版本号与 metadata 字面量 |
| `internal/upstream/client.go:applyHeaders` | 头部集合与取值（缺一个都可能露馅） |
| `internal/upstream/client.go:BuildEnvelope` | `requestType`/`userAgent` 取值、`labels` 键名、`requestId` 形态 |
| `config/gateway.yaml:upstream.endpoints` | daily / prod 的优先顺序 |

### 17.6 关于"装 CLI 抓包"

- 官方 Antigravity 是桌面 IDE（Electron），**没有公开 CLI**。
- npm 包 `antigravity` 是 2013 年的占位包（`version 0.0.0`，`description: placeholder for the haters`）。
- 真正可用的三条路：`-dump` 自测（推荐，能验证信封是否被接受）、官方 IDE + 本地代理、社区实现对照。
- **当前唯一阻塞项**：需要一个可用的 `refresh_token` 才能发出真实请求。没有它，所有上游字段都停留在
  "对照实现推断"级别。

### 17.7 真实抓包结果（官方 CLI `agy`，2026-12-09）

本机已装官方 CLI：`/home/kaliuser/.local/bin/agy`（Linux ELF，323MB，Bun 壳 + Go 语言服务器 sidecar）。
用 PTY 驱动其登录菜单（`script -qec` + 回车选 `1. Google OAuth`）拿到了**真实授权 URL**：

```
https://accounts.google.com/o/oauth2/auth
  ?access_type=offline
  &client_id=<YOUR_GOOGLE_OAUTH_CLIENT_ID>
  &code_challenge=<43 字符 base64url>
  &code_challenge_method=S256
  &prompt=consent
  &redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback
  &response_type=code
  &scope=https://www.googleapis.com/auth/cloud-platform
        +userinfo.email +userinfo.profile +cclog +experimentsandconfigs +aicode
        +openid
  &state=<22 字符随机>
```

**与之前从 npm 包推断的差异（必须修正）：**

| 项 | npm 推断 | 官方 CLI 实抓 | 影响 |
|---|---|---|---|
| `redirect_uri` | `http://localhost:36742/oauth-callback` | **`https://antigravity.google/oauth-callback`** | 不存在本地回调端口；code 由用户在页面手动复制后粘贴回 CLI |
| PKCE | 未体现 | **S256 必选**（`code_challenge` + `code_verifier`） | 网关自建授权流程必须自己生成 verifier，不能复用 agy 的 code |
| `scope` | 5 项 | **6 项 + openid**（多 `aicode`） | 网关辅助工具按 6 项申请 |
| `prompt` | 无 | `consent` | 每次授权都会重新要求同意 |
| `client_secret` | `GOCSPX-...` | **不参与** | 公共客户端 + PKCE，无 secret |

CLI 侧提示文案：`paste the authorization code from the sign-in page`，超时提示
`Authorization code submission timed out. Please try again.` —— 确认是"浏览器授权 → 复制 code → 粘贴"模式。

**对网关的影响**：`cmd/gateway` 的 `-auth-url` 不再假设本地回调端口，改为
「打印授权 URL → 用户贴回 code（`-code`）」；`Exchange` 必须带 `code_verifier`。
最省事的路径是**不自己走 OAuth**：先用 `agy` 登录一次，再从它落盘的位置取 `refresh_token`。

CLI 版本线索：日志中 `Language server version: 1.5.27`；`User-Agent: antigravity/<ver>` 的确切版本
仍需登录后抓一次真实请求才能确定（`§17.5` 的四个回填位置不变）。

登录凭据位置（日志明示，首次登录后才会创建）：
`/home/kaliuser/.config/antigravity/plugin-secrets.json`。
本机 `~/.config/antigravity/` 当前**不存在**，Windows 侧 `%LOCALAPPDATA%\agy` 只有 `bin/agy.exe` —
即**这台机器从未登录过**，无障碍抓包前必须先完成一次登录。
