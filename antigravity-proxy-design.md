# antigravity 反代 —— 需求分析与技术方案

> 目标：把 Antigravity（Google 的 Gemini 编码代理客户端）的上游通道，包装成三协议兼容的
> Gateway（OpenAI / Claude / Gemini），支持模型映射、请求内容透传、账号池调度、
> 前缀缓存亲和、异常换号重试，并把封号概率压到可接受区间。

---

## 0. 结论先行

1. **这个项目的本质不是"反向代理"**。Nginx 那套"转发字节"的思路在这里只占 20% 工作量。
   真正的主体是三个东西的组合：
   - **协议网关**（3 种下游协议 ↔ 1 种上游协议的双向翻译，含流式与工具调用）
   - **账号调度器**（配额、健康度、并发、粘性亲和、熔断）
   - **拟真层**（TLS/HTTP2 指纹、请求头、节律、会话标识）
   三者共用一套 IR（中间表示）和一套上下文，缺一个整体都不成立。

2. **需求里存在一组硬冲突**，方案必须先把它们显式化，否则实现阶段会互相踩：
   | 冲突 | 一侧 | 另一侧 | 结论 |
   |---|---|---|---|
   | 透传 vs 换号重试 | 一字节不改 | 出错了换号重发 | 重试只在「首个上游字节到达之前」成立 |
   | 透传 vs 缓存 | 每次都是真实响应 | 命中缓存就不打上游 | 响应缓存默认关闭，只做前缀缓存 |
   | 缓存命中 vs 负载均衡 | 粘住一个号才命中 | 轮流用摊平配额 | 软粘性 + 溢出阈值，不要硬轮询 |
   | 降封号 vs 高并发 | 单号低频、拟人 | 池子打满 | 配额水位线 + 队列快速失败 |

3. **最容易被低估的三个实现坑**：
   - 上游流式不是 SSE，是 **chunked JSON 数组分片**（`[{...},\n{...}]`），解析器要能处理半截对象；
   - Gemini 3 的 **`thoughtSignature`** 必须原样回传给上游，丢了直接 400，所以 IR 里必须留 opaque 字段；
   - **TLS 指纹（JA3/JA4）与 HTTP/2 帧顺序**：Node/Python 的 `https` 模块改不动，跟真客户端对不上时，
     后面所有账号都会加速衰减。这一层要在选型阶段就定，不能等上线再补。

---

## 1. 需求拆解（把一句话需求展开成可验收项）

| 原文 | 拆解 | 验收口径 |
|---|---|---|
| 反代 antigravity | 逆向并封装 cloudcode/v1internal 通道 | 能用池内 OAuth 凭据稳定跑通 generateContent 与流式 |
| 支持 gemini / oai / claude 协议 | 3 套入站路由 + 3 套出站编码 | 三家官方 SDK 各自冒烟通过（含流式、工具调用、多模态） |
| 模型映射 | 下游 model 名 → 上游 model + generationConfig 模板 | mapping 配置热更新，未命中返回明确 404/400 而非静默降级 |
| 完全透传所有请求内容 | 内容不裁剪、不改写、不注入、不合并历史 | 逐字段 diff 测试：同一请求进出的 token 内容一致 |
| 尽可能降低封号 | 指纹 + 节律 + 隔离 + 风控信号熔断 | 池子 7 天存活率、单号日均 429 率、风控 403 次数可度量 |
| 缓存命中率 | 上游前缀缓存（隐式/显式）优先 | `cachedContentTokenCount / promptTokenCount` 有持续观测曲线 |
| 并发选号 | 多账号并行，按配额/健康度挑 | 选号 P99 延迟、池水位、并发上限生效 |
| 异常换号重试 | 失败换号，首字节前可重试 | 故障注入下恢复率 > 95%，且不重复打同一号 |

---

## 2. 架构分层

```
            ┌──────────────────────────────────────────────┐
  OpenAI SDK│  /v1/chat/completions  /v1/models  /v1/responses
  Claude SDK│  /v1/messages
  Gemini SDK│  /v1beta/models/{m}:generateContent / :streamGenerateContent
            └───────────────┬──────────────────────────────┘
                            │  ① 路由 + 鉴权（下游自建 key / 直通）
            ┌───────────────▼──────────────────────────────┐
            │  ② Adapter：Inbound Decode → IR              │
            │     - openai.json2ir / claude.json2ir / gemini.json2ir
            │     - 保存 raw_body + unknown_fields（透传护栏）
            └───────────────┬──────────────────────────────┘
            ┌───────────────▼──────────────────────────────┐
            │  ③ Model Mapper：model alias → upstream model │
            │     + capability 检查（tools/vision/thinking） │
            │     + generationConfig 模板合并                │
            └───────────────┬──────────────────────────────┘
            ┌───────────────▼──────────────────────────────┐
            │  ④ Scheduler：选号（排除集/亲和/配额/健康）    │
            └───────────────┬──────────────────────────────┘
            ┌───────────────▼──────────────────────────────┐
            │  ⑤ Upstream Client：IR → Antigravity body     │
            │     - OAuth token 缓存与刷新                   │
            │     - 拟真：uTLS/JA4、h2 头序、固定 sessionId   │
            │     - 流式 JSON-array 分片解析                 │
            └───────────────┬──────────────────────────────┘
            ┌───────────────▼──────────────────────────────┐
            │  ⑥ Outbound Encoder：IR events → 三套 SSE     │
            └───────────────┬──────────────────────────────┘
                            │  ⑦ Retry/换号状态机贯穿 ④~⑥
  旁路：Account Store（Redis/内存） · Metrics · Config Watcher · Prompt Guard（默认关）
```

**为什么要 IR**：3 入站 × 1 上游，直接写 3 条转换链是 3 份重复逻辑，且流式状态机要写 3 遍。
IR 定义一次，入站 3 个 decoder，出站 3 个 encoder，测试可以用「各家 SDK 同一 IR 输出一致性」做契约测试。

---

## 3. 上游通道（Antigravity → 实际后端）

> 以下按 cloudcode-pa 形态设计，字段以实际抓包为准；设计上把这些差异全部收进 `upstream/` 包，
> 换端点或换协议只改这一层。

- **端点族**：`/v1internal:loadCodeAssist`、`/v1internal:onboardUser`、
  `/v1internal:generateContent`、`/v1internal:streamGenerateContent`。
- **鉴权**：Google OAuth2 access token（1h 有效），用 refresh token 换；刷新要有单飞锁，
  并发刷新会把 refresh token 打脏。
- **body 形态**：外层包一层 `request`（`{model, project, request:{contents, systemInstruction,
  generationConfig, tools, toolConfig, safetySettings, sessionId}}`），
  与公网 generativelanguage 的裸 `{contents}` 不同 —— 转换器必须按这层包。
- **流式形态**：chunked 的 JSON 数组，元素之间是 `,\n`，不是 `data:` 行。解析要流式扫描 + 半截对象缓冲。
- **opaque 字段**：`thoughtSignature`、`sessionId`、`traceId` 这类上游私有字段必须在 IR 里挂 opaque，
  出站时按对应位置还原；跨账号重试时 `sessionId` 的处置要单独决策（沿用旧的更省配额，也更像同一会话）。

---

## 4. 三协议 ↔ IR 映射细则

### 4.1 结构映射表

| 概念 | OpenAI | Claude | Gemini / 上游 |
|---|---|---|---|
| system | `messages[role=system]` | 顶层 `system` | `systemInstruction.parts[]` |
| 用户文本 | `role=user, content=str` | `role=user, content:[{type:text}]` | `contents[role=user].parts[{text}]` |
| 图片 | `image_url: data:` / http | `source:{type:base64,media_type,data}` | `inlineData:{mimeType,data}` / `fileData` |
| 工具定义 | `tools[].function{name,parameters}` | `tools[].{name,input_schema}` | `tools[].functionDeclarations[]` |
| 工具调用 | `tool_calls[].function{name,arguments(JSON串)}` | `tool_use{id,name,input(obj)}` | `functionCall{name,args(obj)}` |
| 工具结果 | `role=tool, tool_call_id` | `user.content[{type:tool_result, tool_use_id}]` | `functionResponse{name,response}` |
| 强制工具 | `tool_choice` | `tool_choice{type}` | `toolConfig.functionCallingConfig.mode` |
| 停止 | `finish_reason` | `stop_reason` | `finishReason`（需转发 `STOP_` 语义差异） |
| 用量 | `usage.{prompt,completion}_tokens` | `usage.{input,output}_tokens` | `usageMetadata.{promptTokenCount,candidatesTokenCount,cachedContentTokenCount}` |
| 流式 | `data: {...choices[].delta}` + `[DONE]` | `event: message_start/content_block_delta/message_stop` | JSON 数组分片 |

### 4.2 已知有损点（必须写进文档，别指望"完全等价"）

- **`arguments` 是 JSON 字符串还是对象**：OpenAI 串 ↔ Claude/Gemini 对象，空参、嵌套、`null` 都要覆盖测试。
- **Claude `max_tokens` 必填**、`temperature` 0–1，而 OpenAI 0–2、Gemini 0–2：越界值要 clamp 并回写在响应里（或直接 400，按配置）。
- **`response_format.json_schema`**：Gemini 的 `responseSchema` 支持子集（无 `oneOf`、无任意 `additionalProperties`），
  映射时要降级成 `responseMimeType + 描述内嵌`，并在 `X-Mapping-Warnings` 头里暴露。
- **Claude 的 `stop_sequences` 语义**、**OpenAI 的 `n>1`**（上游只出 1 个 candidate）→ 显式拒绝或忽略并告警。
- **`tool_result` 顺序**：Claude 要求 tool_use 之后紧跟 tool_result，IR 要做校验，否则上游 400。
- **thinking/推理内容**：Claude `thinking` block、OpenAI `reasoning_content`、Gemini `thought` + `thoughtSignature`，
  三者的回传要求不同，尤其 Gemini 3 的签名是强制的。

---

## 5. "完全透传"的工程定义（这条不定清楚，后面全是扯皮）

需求里的透传应当拆成三级，由请求头 `X-Passthrough-Level` 选择：

| 级别 | 含义 | 适用 | 代价 |
|---|---|---|---|
| **L2 字节级** | body 原字节转发，只重写 `model` 与鉴权 | 仅 gemini→gemini（同协议） | 真正做到零损 |
| **L1 语义级（默认）** | 解析成 IR 后再编码，但：不裁剪内容、不改写文本、不注入 system、不合并/丢历史、不做 prompt 优化、未知字段进 `unknown` 旁路 | 跨协议必须走这级 | 字段级等价，字节级不等价 |
| **L0 兼容级** | 允许丢弃上游不支持的字段并告警 | 客户端发了上游做不到的参数 | 有损，但可控 |

**实现要点**：
- 入站时把原始 body 存一份（`raw_body`），响应头回 `X-Request-Hash`，便于对账。
- IR 的每个节点挂 `unknown map[string]json.RawMessage`，出站时按目标协议尝试回填同名扩展字段。
- 默认**不做**任何"系统提示词增强/记忆注入/安全过滤" —— 这类增强是封号与语义偏移的主要来源，
  要开就走 `Prompt Guard` 独立开关，并在响应里标注。
- token 计数必须来自上游 `usageMetadata`，本地不做估算（估算值会污染下游计费）。

---

## 6. 模型映射

```yaml
models:
  - alias: ["gpt-4o", "gpt-4.1", "openai/gpt-4o"]      # 下游可命中多个名字
    upstream: "gemini-3-pro-high"
    caps: {tools: true, vision: true, thinking: true}
    params:                            # 只合并“下游没显式给”的字段
      generationConfig: {maxOutputTokens: 65536, thinkingConfig: {thinkingBudget: 8192}}
  - alias: ["claude-sonnet-4-5", "claude-3-7-sonnet"]
    upstream: "gemini-3-flash"
    caps: {tools: true, vision: true, thinking: false}
fallback: ["gemini-3-flash", "gemini-2.5-pro"]   # 同协议内的降级链（可选）
```

设计要点：
- **别名 → 上游**是纯配置，热加载（fsnotify + 版本号），模型下线当天改配置不用发版。
- **capability 检查在选号之前**：下游要 tools 而上游映射目标不支持，直接 400 + 明确 reason，别打到上游拿个莫名其妙的报错。
- **参数合并优先级**：下游显式值 > 模型模板 > 全局默认。下游没给才补，避免"改写了客户端意图"。
- **`/v1/models`** 要按下游协议格式渲染别名表，SDK 靠它做能力发现。
- 上游 404（模型不存在）与 429 要区分：404 是配置错，立刻告警；429 才是配额。

---

## 7. 账号池与并发选号

### 7.1 账号模型

```
Account{
  id, email, refresh_token(加密), access_token, exp,
  project, tier(free/pro/ultra), egress_ip, device_id, session_id,   // 稳定性字段
  state: active | cooling | quota_exhausted | suspected_banned | dead,
  limits{rpm, concurrent, daily_tokens},
  usage{window counters, reset_at},
  health{success_ewma, err_429_ewma, latency_p95, consecutive_fail},
  affinity{conversation_hash → weight}    // 粘性
}
```

### 7.2 选号算法

```
pick(ctx, excludeSet) :
  cands = accounts where state==active
                     and id ∉ exclude
                     and inflight < limits.concurrent
                     and rpmWindow.remain > 0
                     and dailyTokens.remain > reserve(=20%)
  if empty -> promote cooling accounts whose cooldown expired; else nil
  score = w1*affinity(conv) + w2*health.success_ewma
        + w3*remainingQuotaRatio - w4*inflight/limit - w5*recentUsePenalty
  返回 加权随机(score)  // 不要 argmax，argmax 会形成羊群，把好号打穿
```

- **全局并发闸门**：进程级 `semaphore` + 池级上限，超过直接 429 + `Retry-After`，别排队到客户端超时。
- **粘性（缓存命中率的关键）**：`conversation_id`（下游 body 里没有就用 system+首条 user 的 hash）
  做一致性哈希映射到账号；亲和权重随时间衰减，只有在账号不可用或溢出时才漂移。
  **漂移率是核心指标**，漂移越少，上游前缀缓存命中越高。
- **单号并发上限要保守**：单账号同时 3–5 路已足够；把 50 并发分给 10 个号，比堆在 2 个号上安全得多。
- **配额水位**：日配额用量到 80% 就降权（不是打满再切），留缓冲给对方风控系统。

---

## 8. 缓存命中率（两种缓存要分开做）

### 8.1 上游前缀缓存（重点，直接省钱省配额）

- **隐式缓存**：要求 (a) 前缀 token 数超过阈值（Flash 约 1k，Pro 约 2k）；
  (b) 请求前缀**逐字节稳定**；(c) **同一 project/账号**。
  → 所以命中率 = f(前缀稳定性 × 账号粘性)。这也是为什么"缓存"和"选号"必须一起设计。
- **我们的责任**：
  1. 序列化稳定：`systemInstruction` 与 `tools` 固定在最前、key 顺序固定（禁用 map 随机序）、
     不插入时间戳/request-id/用户名这类动态前缀内容。
  2. 账号粘性（见 7.2），同会话不轻易换号。
  3. 观测 `cachedContentTokenCount`，命中率按账号聚合 —— 命中率低的号说明前缀被污染，回去查注入。
- **显式缓存**：`cachedContents.create(ttl)`，key = `hash(prefix)`，LRU + TTL 管理，
  适合长 system/长文档场景；要算清存储成本与命中间隔。
- **注意**：换号重试跨了 project，前缀缓存必然全部失效。所以重试造成的缓存损失要计入成本评估。

### 8.2 响应级缓存（默认关闭）

- 只对 `temperature == 0`（或 `seed` 固定）且 `X-Cache-Policy: enable` 生效，key = `hash(model+规范化body)`。
- 流式命中时按原 chunk 时间轴回放（或用加速回放），要明确告知客户端来自缓存（响应头）。
- 默认关闭的理由：它和"完全透传/真实响应"直接冲突，也会掩盖上游故障。

---

## 9. 异常换号重试（状态机）

```
send(req, clientCtx):
  tried = {}; attempt = 0
  deadline = now + min(15s, clientBudget*0.5)
  loop:
    acct = pick(exclude=tried)          // 排除集防止撞同一号
    if acct == nil: return 429 {"pool_exhausted", retry_after}
    tried.add(acct); attempt++
    r = upstream.send(acct, req)        // 只等到首个字节/首个事件
    switch classify(r):
      case OK:                 stream_to_client(r); return
      case AuthExpired:        refresh_once(acct); continue
      case Quota/Risk(429,403风控): mark(acct, cooling); continue
      case Transport(5xx/超时/连接): mark(acct, degraded); continue
      case Client(400/内容政策):  return 原样错误（不重试、不换号）
    if attempt >= 3 or now > deadline: return last_error
```

关键语义：

1. **首字节分界**：一旦有任何内容写给下游，就失去重试资格 —— 流中断只能发错误事件
   （OpenAI `data: {"error":...}`、Claude `event: error`、Gemini 直接断流），
   可选做"续写"（带着已输出内容重发剩余），但那是另一个功能，默认不做。
2. **不可重试分类**：400 参数错、内容政策/安全拦截（换号也没用，还会让每个号都吃一次违规）、
   下游鉴权失败。**内容违规触发换号是封号加速器**，必须立刻打住。
3. **重复计费**：上游调用无副作用，但重放会消耗配额。重试上限 3 次、每次必须换号，
   且同一请求的失败号要进短冷却（30–120s），防止连续踩雷。
4. **客户端断开**：`ctx.Done()` 立刻 cancel 上游请求，否则白白烧配额（这是并发下最常见的浪费）。
5. **熔断**：账号连续 3 次失败 → 冷却 5min；出现 `suspected_banned` 信号 → 直接下线 + 告警，不再自动重试。
6. **幂等提示**：给下游响应头 `X-Upstream-Attempts`、`X-Upstream-Account-Hash`（脱敏），便于排查。

---

## 10. 降低封号：按攻击面分层（这是本项目真正的护城河）

### 10.1 传输指纹

- **TLS/HTTP2 指纹**：真客户端的 JA3/JA4、ALPN、h2 SETTINGS 帧顺序、头序（伪头 → 小写头）都要对齐。
  Go + `utls` 能精确控制；Node/Python 标准库做不到，得用 `curl-impersonate` 子进程或指纹转发代理。
  **这一条决定选型**。
- **必需头部**齐全（客户端版本、api-client 标识、gzip、accept-language），缺失项比多出来的项更容易被识别。
- 头部顺序稳定，不要因为 map 遍历出现随机序。

### 10.2 账号行为节律

- 单号 RPM 远离上限（建议 ≤ 上限的 40%），请求间隔加 jitter（200–800ms），不要毫秒级匀速。
- 活跃时段落在人类时区，避免 24 小时匀速机器节律。
- 日配额留 20% 缓冲，不要打满。

### 10.3 隔离

- 一号一出口 IP（或小号池分组共享，但组内指纹要与 IP 地理一致）。
- `sessionId` / `device_id` 一旦确定就**保持不变**，随机轮换比固定更容易被判定异常。
- 同 IP 同指纹挂多个号 → 连坐风险，宁可牺牲并发。

### 10.4 风控信号响应

| 信号 | 处置 |
|---|---|
| 429 `RESOURCE_EXHAUSTED` | 冷却到 reset，换号，不告警 |
| 403 / `PERMISSION_DENIED` / 地区限制 | 立即下线该号，人工复核 |
| token 刷新持续失败 / refresh 被吊销 | dead，停用 |
| 突然延迟飙升 + 成功率下降 | 降权，减少曝光 |
| 内容政策连续命中 | 该账号进入观察期（内容违规是最常见封号原因） |

### 10.5 内容层

默认零干预（符合"透传"要求）。可选 `Prompt Guard` 开关做违规内容预检，
但它是**有损**的，开启必须显式标注，并记入 `X-Passthrough-Level: L0`。

---

## 11. 可观测性（没有这些，调优就是玄学）

- **指标**：TTFT、tokens/s、`upstream_attempts` 分布、换号率、账号成功率 EWMA、
  429/403 分布、池水位、`cache_hit_ratio = Σcached/Σprompt`、亲和漂移率。
- **日志**：请求 ID 贯穿全链路；prompt 内容默认只记 hash + 长度 + token 数（避免明文落库）；
  错误日志带上游原始 error JSON（这是定位风控的唯一线索）。
- **账号看板**：每号 状态/今日 RPM/剩余配额/成功率/最近错误/上次换出原因。
- **对账**：`X-Request-Hash` 能把"客户端发的内容"和"上游收到的内容"逐条比对，验证透传承诺。

---

## 12. 技术选型与目录

**Go 1.23** 是首选（流式、并发、`utls` 指纹控制、单二进制）。若团队强 Node，则主进程 Node + 指纹旁路服务（Go/curl-impersonate）。

```
cmd/gateway/main.go
internal/
  inbound/    openai/  claude/  gemini/      # 解码 + 编码 + SSE 状态机
  ir/         types.go  unknown.go           # 中间表示 + opaque 透传槽
  upstream/   antigravity/ oauth/  stream_jsonarray/
  sched/      pool.go  score.go  affinity.go  semaphore.go
  retry/      classify.go  loop.go
  cache/      prefix.go  response.go
  guard/      nop.go  policy.go              # 默认 nop
  obs/        metrics.go  logging.go
config/models.yaml  accounts.yaml(加密)
test/contract/  三协议 golden 用例
```

存储：单机可用内存 + 定期快照；多实例用 Redis（账号状态、配额窗口、亲和、熔断计数）。
凭据加密：AES-GCM，主密钥来自环境变量/KMS，不落配置文件明文。

---

## 13. 分期与验收

| 里程碑 | 范围 | 验收 |
|---|---|---|
| M1 直通 | 单账号 + Gemini 协议 + 流式 JSON-array 解析 | 上游能出流，TTFT 正常 |
| M2 网关 | 三协议 decoder/encoder + 工具调用 + 多模态 | 三家官方 SDK 契约测试全绿 |
| M3 调度 | 账号池、选号、并发闸门、换号状态机 | 故障注入恢复率 > 95%，无重复撞号 |
| M4 缓存 | 请求前缀规范化 + 粘性亲和 + 命中率指标 | 同会话二次请求命中率显著上升 |
| M5 拟真 | uTLS 指纹、头序、节律、隔离 | 指纹检测站与真客户端一致；7 天存活率达标 |
| M6 稳态 | 压测、看板、告警、灰度 | 500 并发流式稳定，P99 达标 |

压测必须包含：慢客户端（背压）、客户端中途断开（配额浪费）、上游半截断开（流中断处理）、
账号批量 429（池耗尽路径）。

---

## 14. 风险清单

1. **上游协议变动**（端点、字段、签名要求）→ 全部收在 `upstream/`，用抓包回归用例守护。
2. **指纹对抗是持续军备竞赛**，一次大规模特征识别会让池子集体衰减 → 保持小流量、可快速下线、账号来源分散。
3. **重试与缓存的成本互斥**：换号必然丢前缀缓存，要按命中率损失做容量规划。
4. **内容违规是最强封号因素**，纯透传放大了这个风险 → 至少要有观察与止损机制（不阻断，但统计与限流）。
5. **配额模型差异**：free/pro/ultra 的窗口不同，限流器要按 tier 参数化，别用一套常量。
