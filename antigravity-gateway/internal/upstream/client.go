// Package upstream 实现 Antigravity 上游通道：信封构造、SSE 流解析、错误分类。
//
// 已核实的 wire 事实（来源：公开客户端的请求构造实现，抓包可复核）：
//   - 端点：POST {endpoint}/v1internal:generateContent
//           POST {endpoint}/v1internal:streamGenerateContent?alt=sse
//   - 端点回退链：daily-cloudcode-pa → cloudcode-pa
//   - 请求体外层信封：{project, model, request, requestType, userAgent, requestId, labels?}
//     其中 request 就是标准 Gemini 的 {contents, systemInstruction, generationConfig,
//     tools, toolConfig, safetySettings, sessionId}
//   - 流式响应是 SSE（?alt=sse），每行 `data: {…}`，每片外层包了一层
//     {"response": {...Gemini GenerateContentResponse...}, "traceId": "..."}
//   - 必需头：Authorization / Content-Type / User-Agent / X-Goog-Api-Client / Client-Metadata
package upstream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/ir"
	"github.com/local/antigravity-gateway/internal/upstream/oauth"
)

// Envelope 是 Antigravity 上游的请求外壳。
type Envelope struct {
	Project     string          `json:"project"`
	Model       string          `json:"model"`
	Request     json.RawMessage `json:"request"`
	RequestType string          `json:"requestType,omitempty"`
	UserAgent   string          `json:"userAgent,omitempty"`
	RequestID   string          `json:"requestId,omitempty"`
	// 注意：上游当前版本不接受 labels（实测 400 Unknown name "labels"），
	// 因此本字段保留仅供对照，不参与序列化。
	Labels      map[string]string `json:"-"`
}

// Client 是上游调用客户端。
type Client struct {
	cfg        config.Upstream
	transports *transportPool
	dumper     *Dumper
}

// SetDumper 打开报文落盘（抓包核对用）。
func (c *Client) SetDumper(d *Dumper) { c.dumper = d }

// New 构造客户端，内置 uTLS Chrome 指纹与按账号出口隔离的代理连接池。
func New(cfg config.Upstream) *Client {
	return &Client{
		cfg:        cfg,
		transports: newTransportPool(cfg.ConnectTimeout, cfg.TLSFingerprint),
	}
}

// Account 是一次上游调用需要的账号上下文。
type Account struct {
	ID        string
	Project   string
	SessionID string // 稳定值，禁止每次随机
	Tier      string
	Egress    string // 账号专属出口代理（http:// / https:// / socks5://），留空表示直连
}

// ---- 信封构造 ----

// BuildEnvelope 把已编码好的 Gemini request 包进 Antigravity 信封。
// requestBody 必须是标准 Gemini GenerateContentRequest 的 JSON 字节。
func BuildEnvelope(acct Account, upModel string, requestBody []byte, step, requestIndex int, isClaude, isNonGemini bool) ([]byte, error) {
	env := Envelope{
		Project:     acct.Project,
		Model:       upModel,
		Request:     requestBody,
		RequestType: "agent",
		UserAgent:   "antigravity",
		RequestID:   buildRequestID(acct, step),
		Labels:      nil,
	}
	return json.Marshal(env)
}

func buildRequestID(acct Account, step int) string {
	if step < 1 {
		step = 1
	}
	traj := acct.SessionID
	if traj == "" {
		traj = randomUUID()
	}
	return fmt.Sprintf("agent/%s/%d/%s/%d", acct.ID, time.Now().UnixMilli(), traj, step)
}

func buildLabels(acct Account, step, requestIndex int, isClaude, isNonGemini bool) map[string]string {
	traj := acct.SessionID
	if traj == "" {
		traj = randomUUID()
	}
	labels := map[string]string{
		"last_step_index":          fmt.Sprintf("%d", max(0, step-1)),
		"request_id":               fmt.Sprintf("%s-%d", traj, requestIndex),
		"trajectory_id":            traj,
		"used_claude":              boolStr(isClaude),
		"used_claude_conservative": boolStr(isClaude),
		"used_non_gemini_model":    boolStr(isNonGemini),
	}
	if step > 1 {
		labels["last_execution_id"] = randomUUID()
	}
	return labels
}

func boolStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func randomUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Int64SessionID 由种子稳定生成有符号 int64 会话 ID（复用一个号时保持一致）。
func Int64SessionID(seed string) string {
	if seed == "" {
		var b [8]byte
		_, _ = rand.Read(b[:])
		return fmt.Sprintf("%d", int64(binary.LittleEndian.Uint64(b[:])))
	}
	h := fnv64a(seed)
	return fmt.Sprintf("%d", int64(h))
}

func fnv64a(s string) uint64 {
	const (
		offset uint64 = 14695981039346656037
		prime  uint64 = 1099511628211
	)
	h := offset
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}

// ---- HTTP 调用 ----

// PayloadMediaKind 参考 Antigravity-Manager upstream/client.rs，按请求媒体类型分档调整首字节超时。
type PayloadMediaKind int

const (
	MediaTextChat PayloadMediaKind = iota
	MediaImage
	MediaVideo
	MediaOther
)

// FirstByteOffset 返回相对基础 TTFT 的媒体增量。
func (m PayloadMediaKind) FirstByteOffset() time.Duration {
	switch m {
	case MediaImage:
		return 45 * time.Second
	case MediaVideo:
		return 60 * time.Second
	case MediaOther:
		return -30 * time.Second
	default:
		return 0
	}
}

// DetectPayloadMediaKind 扫描编码后的 Gemini 请求体，判定载荷所属媒体分类。
func DetectPayloadMediaKind(body []byte, method string) PayloadMediaKind {
	if method == "loadCodeAssist" || method == "onboardUser" || method == "fetchAvailableModels" {
		return MediaOther
	}
	s := strings.ToLower(string(body))
	if strings.Contains(s, `"video/`) {
		return MediaVideo
	}
	if strings.Contains(s, `"image/`) {
		return MediaImage
	}
	return MediaTextChat
}

// ComputeFirstByteTimeout 结合上下文 token 规模、思考模式与媒体分类计算统一首字节预算。
func ComputeFirstByteTimeout(base time.Duration, estimatedTokens int, isThinking bool, media PayloadMediaKind) time.Duration {
	d := AdaptiveFirstByteTimeout(estimatedTokens, isThinking, base) + media.FirstByteOffset()
	if d < 10*time.Second {
		return 10 * time.Second
	}
	return d
}

// Call 发起一次非流式请求。
func (c *Client) Call(ctx context.Context, acct Account, token, upModel string, requestBody []byte, step int) ([]byte, error) {
	return c.CallWithTimeout(ctx, acct, token, upModel, requestBody, step, 0)
}

// CallWithTimeout 发起一次带首字节/响应头超时的非流式请求。
func (c *Client) CallWithTimeout(ctx context.Context, acct Account, token, upModel string, requestBody []byte, step int, headerTimeout time.Duration) ([]byte, error) {
	body, err := BuildEnvelope(acct, upModel, requestBody, step, step-1, false, false)
	if err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "构造上游请求失败", Cause: err}
	}
	if headerTimeout <= 0 {
		media := DetectPayloadMediaKind(requestBody, "generateContent")
		headerTimeout = ComputeFirstByteTimeout(c.cfg.FirstByteTimeout, 0, false, media)
	}
	resp, dr, err := c.do(ctx, acct, token, "/v1internal:generateContent", body, headerTimeout)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		c.dumper.WriteResponse(dr, resp.StatusCode, resp.Header, raw)
		return nil, ClassifyHTTPWithHeaders(resp.StatusCode, raw, resp.Header)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 100<<20))
	if err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "读取上游响应失败", Cause: err}
	}
	c.dumper.WriteResponse(dr, resp.StatusCode, resp.Header, raw)
	return raw, nil
}

// OpenStream 发起流式请求，成功时返回未读的响应体（首字节尚未消费）。
func (c *Client) OpenStream(ctx context.Context, acct Account, token, upModel string, requestBody []byte, step int, isClaude, isNonGemini bool) (io.ReadCloser, error) {
	return c.OpenStreamWithTimeout(ctx, acct, token, upModel, requestBody, step, isClaude, isNonGemini, 0)
}

// OpenStreamWithTimeout 发起带首字节/响应头超时的流式请求（拿到响应头后自动解除头超时，不影响后续长流）。
func (c *Client) OpenStreamWithTimeout(ctx context.Context, acct Account, token, upModel string, requestBody []byte, step int, isClaude, isNonGemini bool, headerTimeout time.Duration) (io.ReadCloser, error) {
	body, err := BuildEnvelope(acct, upModel, requestBody, step, step-1, isClaude, isNonGemini)
	if err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "构造上游请求失败", Cause: err}
	}
	if headerTimeout <= 0 {
		media := DetectPayloadMediaKind(requestBody, "streamGenerateContent")
		headerTimeout = ComputeFirstByteTimeout(c.cfg.FirstByteTimeout, 0, false, media)
	}
	resp, dr, err := c.do(ctx, acct, token, "/v1internal:streamGenerateContent?alt=sse", body, headerTimeout)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		c.dumper.WriteResponse(dr, resp.StatusCode, resp.Header, raw)
		return nil, ClassifyHTTPWithHeaders(resp.StatusCode, raw, resp.Header)
	}
	if f := c.dumper.openStream(dr, resp.StatusCode, resp.Header); f != nil {
		return WrapReader(resp.Body, f), nil
	}
	return resp.Body, nil
}

func (c *Client) do(ctx context.Context, acct Account, token, path string, body []byte, headerTimeout time.Duration) (*http.Response, *DumpResult, error) {
	httpc, cerr := c.transports.clientFor(acct.Egress)
	if cerr != nil {
		return nil, nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "出口代理初始化失败", Cause: cerr}
	}
	var lastErr error
	for _, base := range c.cfg.Endpoints {
		url := strings.TrimRight(base, "/") + path
		reqCtx := ctx
		var stopHeaderTimer func() bool
		var headerTimedOut bool
		if headerTimeout > 0 {
			var cancelHeader context.CancelFunc
			reqCtx, cancelHeader = context.WithCancel(ctx)
			timer := time.AfterFunc(headerTimeout, func() {
				headerTimedOut = true
				cancelHeader()
			})
			stopHeaderTimer = timer.Stop
		}

		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			if stopHeaderTimer != nil {
				stopHeaderTimer()
			}
			return nil, nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "构造 HTTP 请求失败", Cause: err}
		}
		c.applyHeaders(req, token)

		var firstByte time.Time
		trace := &httptrace.ClientTrace{
			GotFirstResponseByte: func() { firstByte = time.Now() },
		}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))

		dr := c.dumper.DumpRequest(req, body)
		resp, err := httpc.Do(req)
		if stopHeaderTimer != nil {
			stopHeaderTimer()
		}
		if err != nil {
			if headerTimedOut {
				lastErr = &ir.GatewayError{Class: ir.ClassTimeout, HTTP: 504, Message: "等待上游响应头超时", Cause: err}
			} else if ctx.Err() != nil {
				return nil, nil, ClassifyTransport(ctx.Err())
			} else {
				lastErr = &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "上游连接失败", Cause: err}
			}
			continue
		}
		if resp.StatusCode >= 500 {
			// 5xx 允许换端点重试一次
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
			resp.Body.Close()
			c.dumper.WriteResponse(dr, resp.StatusCode, resp.Header, raw)
			lastErr = ClassifyHTTPWithHeaders(resp.StatusCode, raw, resp.Header)
			continue
		}
		_ = firstByte
		return resp, dr, nil
	}
	if lastErr == nil {
		lastErr = &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "没有可用的上游端点"}
	}
	return nil, nil, lastErr
}

// applyHeaders 按抓包得到的 wire 事实设置请求头。
// 顺序稳定（Go 会按 map 排序发送普通头，这里保证值确定即可）。
func (c *Client) applyHeaders(req *http.Request, token string) {
	ua := c.cfg.UserAgent
	if ua == "" {
		ua = config.DefaultUserAgent
	}
	apiClient := c.cfg.APIClient
	if apiClient == "" {
		apiClient = config.DefaultAPIClient
	}
	meta := c.cfg.ClientMetadata
	if meta == "" {
		meta = config.DefaultClientMetadata
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", ua)
	if apiClient != "" {
		req.Header.Set("X-Goog-Api-Client", apiClient)
	}
	if meta != "" {
		req.Header.Set("Client-Metadata", meta)
	}
}

// ---- 错误分类（参考 Antigravity-Manager policy.rs / upstream/retry.rs / error_classifier.rs）----

// ClassifyHTTP 把上游 HTTP 错误映射成内部错误类。
func ClassifyHTTP(status int, body []byte) *ir.GatewayError {
	return ClassifyHTTPWithHeaders(status, body, nil)
}

// ClassifyHTTPWithHeaders 结合响应头（Retry-After）与响应体进行精确分类。
func ClassifyHTTPWithHeaders(status int, body []byte, hdr http.Header) *ir.GatewayError {
	text := string(body)
	lower := strings.ToLower(text)
	ge := &ir.GatewayError{HTTP: status, Upstream: text}

	retryAfterHeader := ""
	if hdr != nil {
		retryAfterHeader = hdr.Get("Retry-After")
	}

	switch {
	case status == 404 || isModelNotFoundText(lower):
		ge.Class = ir.ClassModelNotFound
		ge.HTTP = 404
		ge.Message = "上游模型不存在"
	case status == 429 || status == 529:
		ge.Class = ir.ClassQuota
		ge.HTTP = status
		ge.Message = "上游配额或限流"
		ge.RetryAfter = ParseRetryDelay(text, retryAfterHeader)
		ge.HardQuota = IsHardQuota429(text)
	case status == 403:
		ge.Class = ir.ClassRisk
		ge.Message = "上游拒绝访问（可能是风控或权限）"
	case status == 401:
		ge.Class = ir.ClassAuthExpired
		ge.Message = "上游鉴权过期"
	case status == 400 && isContentPolicy(text):
		ge.Class = ir.ClassContentPolicy
		ge.Message = "内容被上游安全策略拦截"
	case status == 400:
		ge.Class = ir.ClassBadRequest
		ge.Message = "上游参数错误"
	case status >= 500:
		ge.Class = ir.ClassTransport
		ge.Message = "上游服务异常"
		ge.RetryAfter = ParseRetryDelay(text, retryAfterHeader)
	default:
		ge.Class = ir.ClassUnknown
		ge.Message = fmt.Sprintf("上游返回 %d", status)
	}
	return ge
}

func isModelNotFoundText(lower string) bool {
	for _, k := range []string{
		"model not found", "unknown model", "model_not_found",
		"not found for api version", "no such model", "unsupported model",
	} {
		if strings.Contains(lower, k) {
			return true
		}
	}
	return false
}

func isContentPolicy(s string) bool {
	upper := strings.ToUpper(s)
	for _, k := range []string{"SAFETY", "PROHIBITED_CONTENT", "RECITATION", "BLOCKED_REASON", "CONTENT_FILTER", "HARM_CATEGORY"} {
		if strings.Contains(upper, k) {
			return true
		}
	}
	return false
}

// IsHardQuota429 判断 429 是否为账号级硬配额耗尽（区别于瞬态速率限制/WAF 伪 429）。
// 注意：Google 通用瞬态/WAF 429 文案 "Resource has been exhausted (e.g. check quota)." 不含结构化配额字段，
// 不能升级为长时硬配额锁死账号。
func IsHardQuota429(body string) bool {
	lower := strings.ToLower(body)
	for _, k := range []string{
		"individual quota reached",
		`"quota_exhausted"`,
		"quotaresetdelay",
		"quotaresettimestamp",
		"insufficient_g1_credits",
		"insufficient_credits",
		"credits_balance",
		"quota exceeded",
		"exceeded your current quota",
		"insufficient_quota",
		"daily quota",
		"weekly quota",
	} {
		if strings.Contains(lower, k) {
			return true
		}
	}
	return false
}

var (
	reDuration     = regexp.MustCompile(`(?i)([\d.]+)\s*(milliseconds?|ms|seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h)`)
	reTextDelays   = []*regexp.Regexp{
		regexp.MustCompile(`(?i)quota will reset (?:after|in)\s+([^.,;\]\n]+)`),
		regexp.MustCompile(`(?i)resets in\s+([^.,;\]\n]+)`),
		regexp.MustCompile(`(?i)retry after\s+([^.,;\]\n]+)`),
		regexp.MustCompile(`(?i)reset after\s+([^.,;\]\n]+)`),
		regexp.MustCompile(`(?i)try again in\s+([^.,;\]\n]+)`),
		regexp.MustCompile(`(?i)backoff for\s+([^.,;\]\n]+)`),
	}
	retryHintKeys = map[string]struct{}{
		"retryafter": {}, "retrydelay": {}, "quotaresetdelay": {}, "backofflimit": {},
	}
)

// ParseRetryDelay 递归提取 Retry-After 头、JSON 结构化字段（retryDelay/quotaResetDelay/quotaResetTimeStamp）
// 及自然语言时长，Header 与 Body 同时存在时取 max（防止短 Retry-After 覆盖长配额重置时间）。
func ParseRetryDelay(body, retryAfterHeader string) time.Duration {
	var headerDelay time.Duration
	if s := strings.TrimSpace(retryAfterHeader); s != "" {
		if sec, err := strconv.ParseFloat(s, 64); err == nil && sec > 0 {
			headerDelay = time.Duration(sec * float64(time.Second))
		} else if d := parseDurationString(s); d > 0 {
			headerDelay = d
		}
	}

	var bodyDelay time.Duration
	var parsed any
	if json.Unmarshal([]byte(body), &parsed) == nil {
		bodyDelay = extractStructuredDelay(parsed, 0)
	}
	if bodyDelay == 0 {
		for _, re := range reTextDelays {
			if m := re.FindStringSubmatch(body); len(m) > 1 {
				if d := parseDurationString(m[1]); d > 0 {
					bodyDelay = d
					break
				}
			}
		}
	}

	if bodyDelay >= headerDelay {
		return bodyDelay
	}
	return headerDelay
}

func parseDurationString(s string) time.Duration {
	matches := reDuration.FindAllStringSubmatch(s, -1)
	if len(matches) == 0 {
		return 0
	}
	var totalMs float64
	for _, m := range matches {
		val, err := strconv.ParseFloat(m[1], 64)
		if err != nil {
			continue
		}
		u := strings.ToLower(m[2])
		switch {
		case u == "ms" || strings.HasPrefix(u, "millisecond"):
			totalMs += val
		case u == "s" || strings.HasPrefix(u, "sec"):
			totalMs += val * 1000
		case u == "m" || strings.HasPrefix(u, "min"):
			totalMs += val * 60 * 1000
		case u == "h" || strings.HasPrefix(u, "hr") || strings.HasPrefix(u, "hour"):
			totalMs += val * 3600 * 1000
		}
	}
	if totalMs <= 0 {
		return 0
	}
	return time.Duration(math.Round(totalMs)) * time.Millisecond
}

func extractStructuredDelay(v any, depth int) time.Duration {
	if depth > 8 {
		return 0
	}
	switch node := v.(type) {
	case map[string]any:
		if d := parseDurationObject(node); d > 0 {
			return d
		}
		if ts, ok := node["quotaResetTimeStamp"].(string); ok && ts != "" {
			if t, err := time.Parse(time.RFC3339, ts); err == nil {
				if d := time.Until(t); d > 0 {
					return d
				}
			}
		}
		for k, val := range node {
			norm := strings.NewReplacer("-", "", "_", "").Replace(strings.ToLower(k))
			if _, ok := retryHintKeys[norm]; ok {
				if d := parseDurationValue(val); d > 0 {
					return d
				}
			}
			if d := extractStructuredDelay(val, depth+1); d > 0 {
				return d
			}
		}
	case []any:
		for _, item := range node {
			if d := extractStructuredDelay(item, depth+1); d > 0 {
				return d
			}
		}
	}
	return 0
}

func parseDurationObject(m map[string]any) time.Duration {
	sec, _ := m["seconds"].(float64)
	if sec == 0 {
		sec, _ = m["Seconds"].(float64)
	}
	nanos, _ := m["nanos"].(float64)
	if nanos == 0 {
		nanos, _ = m["Nanos"].(float64)
	}
	if sec > 0 || nanos > 0 {
		return time.Duration(sec*float64(time.Second) + nanos)
	}
	return 0
}

func parseDurationValue(v any) time.Duration {
	switch x := v.(type) {
	case string:
		return parseDurationString(x)
	case float64:
		if x > 0 {
			return time.Duration(x * float64(time.Second))
		}
	case map[string]any:
		return parseDurationObject(x)
	}
	return 0
}

// ClassifyTransport 用于没有 HTTP 响应的错误（连接、TLS、超时、中途断流、取消）。
// 参考 Antigravity-Manager error_classifier.rs。
func ClassifyTransport(err error) *ir.GatewayError {
	if err == nil {
		return nil
	}
	if isCanceled(err) {
		return &ir.GatewayError{Class: ir.ClassClientGone, HTTP: 499, Message: "客户端已断开", Cause: err}
	}
	if isTimeout(err) {
		return &ir.GatewayError{Class: ir.ClassTimeout, HTTP: 504, Message: "上游超时", Cause: err}
	}
	if isIncompleteBody(err) {
		return &ir.GatewayError{Class: ir.ClassStreamCut, HTTP: 502, Message: "上游流中途中断", Cause: err}
	}
	return &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "上游传输错误", Cause: err}
}

func isIncompleteBody(err error) bool {
	s := strings.ToLower(err.Error())
	for _, k := range []string{
		"unexpected eof", "unexpected end of file", "broken pipe",
		"connection reset", "reset by peer", "closed before message completed",
		"incomplete message", "forcibly closed", "peer closed",
	} {
		if strings.Contains(s, k) {
			return true
		}
	}
	return false
}

// EstimateRequestTokens 参考 Antigravity-Manager context_manager.rs，估算长上下文 token 数
// （ASCII ~4 chars/token，CJK/Unicode ~1.5 chars/token，加 15% 安全余量）。
func EstimateRequestTokens(req *ir.Request) int {
	if req == nil {
		return 0
	}
	total := 0
	for _, p := range req.System {
		total += estimatePartTokens(p)
	}
	for _, m := range req.Messages {
		total += 4
		for _, p := range m.Parts {
			total += estimatePartTokens(p)
		}
	}
	for _, t := range req.Tools {
		total += estimateStrTokens(t.Name) + estimateStrTokens(t.Description) + estimateStrTokens(string(t.Parameters))
	}
	if req.Gen.ThinkingBudget != nil && *req.Gen.ThinkingBudget > 0 {
		total += *req.Gen.ThinkingBudget
	}
	return total
}

func estimatePartTokens(p ir.ContentPart) int {
	switch v := p.(type) {
	case ir.TextPart:
		return estimateStrTokens(v.Text)
	case ir.ThinkingPart:
		return estimateStrTokens(v.Text) + 100
	case ir.ToolCallPart:
		return 20 + estimateStrTokens(v.Name) + estimateStrTokens(string(v.Args))
	case ir.ToolResultPart:
		return 10 + estimateStrTokens(v.Name) + estimateStrTokens(string(v.Result))
	case ir.ImagePart:
		return 258 // Gemini image tile baseline
	case ir.FilePart:
		return 512
	}
	return 0
}

func estimateStrTokens(s string) int {
	if s == "" {
		return 0
	}
	var ascii, unicode int
	for _, r := range s {
		if r < 128 {
			ascii++
		} else {
			unicode++
		}
	}
	toks := math.Ceil(float64(ascii)/4.0) + math.Ceil(float64(unicode)/1.5)
	return int(math.Ceil(toks * 1.15))
}

// AdaptiveFirstByteTimeout 参考 Antigravity-Manager stream_peek.rs::adaptive_ttft_secs，
// 针对长上下文 prefill / 思考模型自适应放宽首字节超时，避免大上下文误杀。
func AdaptiveFirstByteTimeout(estimatedTokens int, isThinking bool, base time.Duration) time.Duration {
	var floor time.Duration
	switch {
	case estimatedTokens >= 200_000:
		floor = 150 * time.Second
	case estimatedTokens >= 100_000:
		floor = 120 * time.Second
	case estimatedTokens >= 50_000:
		floor = 90 * time.Second
	case estimatedTokens >= 20_000:
		floor = 60 * time.Second
	case isThinking:
		floor = 60 * time.Second
	default:
		floor = 30 * time.Second
	}
	if base > floor {
		return base
	}
	return floor
}

func isCanceled(err error) bool {
	return strings.Contains(err.Error(), "context canceled") || strings.Contains(err.Error(), "context.Canceled")
}

func isTimeout(err error) bool {
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return true
	}
	return strings.Contains(err.Error(), "timeout") || strings.Contains(err.Error(), "deadline exceeded")
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// TokenSource 便于测试替换。
type TokenSource interface {
	Get(ctx context.Context, key string) (string, error)
}

var _ TokenSource = (*oauth.Refresher)(nil)
