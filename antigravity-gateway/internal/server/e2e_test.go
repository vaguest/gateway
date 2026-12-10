package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/pool"
)

// e2eUpstream 支持按 token 与请求内容模拟各种真实上游场景。
type e2eUpstream struct {
	mu           sync.Mutex
	calls        atomic.Int32
	lastBodies   [][]byte
	lastTokens   []string
	srv          *httptest.Server
}

func newE2EUpstream(t *testing.T) *e2eUpstream {
	u := &e2eUpstream{}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.calls.Add(1)
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		body, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		u.lastBodies = append(u.lastBodies, body)
		u.lastTokens = append(u.lastTokens, tok)
		u.mu.Unlock()

		isStream := strings.Contains(r.URL.Path, "streamGenerateContent")

		switch {
		case strings.Contains(tok, "empty"):
			if isStream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				fmt.Fprint(w, "data: [DONE]\n\n")
				w.(http.Flusher).Flush()
				return
			}
			writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}]}}`)
			return
		case strings.Contains(tok, "sse-err"):
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			fmt.Fprint(w, "data: {\"error\":{\"code\":429,\"message\":\"Resource has been exhausted\",\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n")
			w.(http.Flusher).Flush()
			return
		case strings.Contains(tok, "risk-403"):
			writeJSONRaw(w, 403, `{"error":{"code":403,"message":"PERMISSION_DENIED","status":"PERMISSION_DENIED"}}`)
			return
		case strings.Contains(tok, "err-503"):
			writeJSONRaw(w, 503, `{"error":{"code":503,"message":"Service Unavailable","status":"UNAVAILABLE"}}`)
			return
		case strings.Contains(tok, "safety"):
			writeJSONRaw(w, 200, `{"response":{"promptFeedback":{"blockReason":"SAFETY"}}}`)
			return
		}

		// 检查请求是否带 tools，带 tools 则返回 thinking + text + 两个并行 tool call
		wantTools := strings.Contains(string(body), `"functionDeclarations"`)
		if isStream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			if wantTools {
				fmt.Fprint(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"plan\",\"thought\":true,\"thoughtSignature\":\"c2ln\"},{\"text\":\"calling\"},{\"functionCall\":{\"id\":\"tc_1\",\"name\":\"get_weather\",\"args\":{\"city\":\"Shanghai\"}}},{\"functionCall\":{\"id\":\"tc_2\",\"name\":\"get_time\",\"args\":{\"tz\":\"Asia/Shanghai\"}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":20,\"candidatesTokenCount\":10,\"totalTokenCount\":30,\"cachedContentTokenCount\":12}}}\n\n")
			} else {
				fmt.Fprint(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello \"}]}}]}}\n\n")
				fmt.Fprint(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"world\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":15,\"candidatesTokenCount\":5,\"totalTokenCount\":20,\"cachedContentTokenCount\":9}}}\n\n")
			}
			w.(http.Flusher).Flush()
			return
		}

		if wantTools {
			writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"plan","thought":true,"thoughtSignature":"c2ln"},{"functionCall":{"id":"tc_1","name":"get_weather","args":{"city":"Shanghai"}}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":20,"candidatesTokenCount\":10,"totalTokenCount":30,"cachedContentTokenCount":12}}}`)
			return
		}
		writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"hello world"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":15,"candidatesTokenCount":5,"totalTokenCount":20,"cachedContentTokenCount":9}}}`)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func e2eConfig(endpoint string) *config.Config {
	cfg := config.Default()
	cfg.Upstream.Endpoints = []string{endpoint}
	cfg.Upstream.TotalTimeout = 30 * time.Second
	cfg.Upstream.FirstByteTimeout = 5 * time.Second
	cfg.Upstream.IdleTimeout = 2 * time.Second
	cfg.Limits.MaxAttempts = 3
	cfg.Passthrough.DefaultLevel = "L1"
	cfg.Passthrough.AllowL2 = false
	cfg.Models.Entries = []config.ModelEntry{
		{Alias: []string{"gpt-4o", "gemini-3-flash"}, Upstream: "gemini-3-flash"},
		{Alias: []string{"claude-sonnet-4-5"}, Upstream: "claude-sonnet-5-5-medium"},
	}
	cfg.Models.PatternRules = []config.PatternRule{
		{Regex: `^gemini-3\.(\d+)-auto$`, Upstream: `gemini-3.$1-flash-lite`},
	}
	return cfg
}

// 1. 三协议全场景冒烟：非流式 / 流式 / 工具调用 / 多模态 / 长上下文
func TestThreeProtocols_FullMatrix(t *testing.T) {
	u := newE2EUpstream(t)
	cfg := e2eConfig(u.srv.URL)
	p := pool.NewPool(pool.DefaultPoolConfig(), mkAccounts("good-1"))
	srv := New(cfg, p)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	tinyPNG := base64.StdEncoding.EncodeToString([]byte("fakepng"))
	tinyPDF := base64.StdEncoding.EncodeToString([]byte("%PDF-1.4"))
	longText := strings.Repeat("长上下文测试片段-long-context-", 4000) // ~120KB

	// 1A. OpenAI 非流式 + 多模态 + 长上下文
	oaiBody := fmt.Sprintf(`{
		"model":"gpt-4o",
		"messages":[{"role":"user","content":[
			{"type":"text","text":%q},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,%s"}}
		]}]
	}`, longText, tinyPNG)
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(oaiBody))
	if err != nil {
		t.Fatalf("OpenAI non-stream: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(raw), "hello world") {
		t.Fatalf("OpenAI 非流式失败: status=%d body=%s", resp.StatusCode, string(raw))
	}
	if resp.Header.Get("X-Cache-Hit") != "prefix" || resp.Header.Get("X-Cached-Tokens") != "9" {
		t.Fatalf("OpenAI 缓存头异常: hit=%q tokens=%q", resp.Header.Get("X-Cache-Hit"), resp.Header.Get("X-Cached-Tokens"))
	}

	// 1B. OpenAI 流式 + 并行工具调用 + JSON Schema 清洗（含 $defs/$ref/additionalProperties）
	oaiToolStream := `{
		"model":"gpt-4o",
		"stream":true,
		"messages":[{"role":"user","content":"weather and time"}],
		"tools":[{"type":"function","function":{
			"name":"get_weather",
			"parameters":{
				"$schema":"http://json-schema.org/draft-07/schema#",
				"$defs":{"Loc":{"type":"object","additionalProperties":false,"properties":{"city":{"type":["string","null"]}}}},
				"type":"object",
				"properties":{"loc":{"$ref":"#/$defs/Loc"}}
			}
		}}]
	}`
	resp, err = http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(oaiToolStream))
	if err != nil {
		t.Fatalf("OpenAI tool stream: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(raw), "get_weather") || !strings.Contains(string(raw), "get_time") || !strings.Contains(string(raw), "[DONE]") {
		t.Fatalf("OpenAI 流式工具调用失败: status=%d body=%s", resp.StatusCode, string(raw))
	}
	if resp.Trailer.Get("X-Cache-Hit") != "prefix" || resp.Trailer.Get("X-Cached-Tokens") != "12" {
		t.Fatalf("OpenAI 流式缓存 trailer 异常: hit=%q tokens=%q", resp.Trailer.Get("X-Cache-Hit"), resp.Trailer.Get("X-Cached-Tokens"))
	}

	// 1C. Claude 流式 + thinking + text + 并行 tool_use + document 多模态
	claudeToolStream := fmt.Sprintf(`{
		"model":"anthropic/claude-sonnet-4.5[1m]",
		"max_tokens":1024,
		"stream":true,
		"thinking":{"type":"enabled","budget_tokens":1024},
		"messages":[{"role":"user","content":[
			{"type":"text","text":"analyze pdf"},
			{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"%s"}}
		]}],
		"tools":[{"name":"get_weather","input_schema":{"type":"object","properties":{"city":{"type":"string"}}}}]
	}`, tinyPDF)
	resp, err = http.Post(ts.URL+"/v1/messages", "application/json", strings.NewReader(claudeToolStream))
	if err != nil {
		t.Fatalf("Claude stream: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	bodyStr := string(raw)
	if resp.StatusCode != 200 {
		t.Fatalf("Claude 流式失败: status=%d body=%s", resp.StatusCode, bodyStr)
	}
	// 验证块索引正确递增（thinking=0, text=1, tool1=2, tool2=3）且带 cache_read_input_tokens
	for _, want := range []string{
		`"type":"thinking"`,
		`"type":"text"`,
		`"name":"get_weather"`,
		`"name":"get_time"`,
		`"index":3`,
		`"cache_read_input_tokens":12`,
		`"type":"message_stop"`,
	} {
		if !strings.Contains(bodyStr, want) {
			t.Fatalf("Claude 流式缺少 %s，实际:\n%s", want, bodyStr)
		}
	}

	// 1D. Gemini 正则兜底模型 + 流式
	gemBody := fmt.Sprintf(`{"contents":[{"role":"user","parts":[{"text":"hi"},{"inlineData":{"mimeType":"image/png","data":"%s"}}]}]}`, tinyPNG)
	resp, err = http.Post(ts.URL+"/v1beta/models/gemini-3.5-auto:streamGenerateContent", "application/json", strings.NewReader(gemBody))
	if err != nil {
		t.Fatalf("Gemini stream: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("X-Upstream-Model") != "gemini-3.5-flash-lite" || !strings.Contains(string(raw), "world") {
		t.Fatalf("Gemini 正则兜底流式失败: status=%d model=%q body=%s", resp.StatusCode, resp.Header.Get("X-Upstream-Model"), string(raw))
	}

	// 1E. OpenAI Responses API (/v1/responses) 流式 + 非流式（Codex 形态）
	codexReq := `{
		"model":"gpt-4o",
		"instructions":"You are a coding assistant.",
		"stream":true,
		"reasoning":{"effort":"high"},
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"check weather and time"}]}
		],
		"tools":[{"type":"function","name":"get_weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}]
	}`
	resp, err = http.Post(ts.URL+"/v1/responses", "application/json", strings.NewReader(codexReq))
	if err != nil {
		t.Fatalf("Responses stream: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	respStr := string(raw)
	if resp.StatusCode != 200 {
		t.Fatalf("Responses 流式失败: status=%d body=%s", resp.StatusCode, respStr)
	}
	for _, want := range []string{
		"event: response.created",
		"event: response.reasoning_summary_text.delta",
		"event: response.output_text.delta",
		"event: response.function_call_arguments.delta",
		"event: response.completed",
		`"name":"get_weather"`,
		`"cached_tokens":12`,
	} {
		if !strings.Contains(respStr, want) {
			t.Fatalf("Responses 流式缺少 %s，实际:\n%s", want, respStr)
		}
	}

	// 非流式 /v1/responses
	resp, err = http.Post(ts.URL+"/v1/responses", "application/json",
		strings.NewReader(`{"model":"gpt-4o","input":"say hi"}`))
	if err != nil {
		t.Fatalf("Responses non-stream: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(raw), `"object":"response"`) || !strings.Contains(string(raw), "hello world") {
		t.Fatalf("Responses 非流式失败: status=%d body=%s", resp.StatusCode, string(raw))
	}
}

// 2. 热加载模型映射：热更新后新模型立即生效，未命中 404 不打上游
func TestHotReloadModelMapping(t *testing.T) {
	u := newE2EUpstream(t)
	cfg := e2eConfig(u.srv.URL)
	p := pool.NewPool(pool.DefaultPoolConfig(), mkAccounts("good-1"))
	srv := New(cfg, p)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 热加载前未命中 → 404 且不打上游
	resp, _ := http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"brand-new-model","messages":[{"role":"user","content":"hi"}]}`))
	resp.Body.Close()
	if resp.StatusCode != 404 || u.calls.Load() != 0 {
		t.Fatalf("热加载前应 404 且 0 次上游调用，实际 status=%d calls=%d", resp.StatusCode, u.calls.Load())
	}

	// 热加载新增别名
	newCfg := e2eConfig(u.srv.URL)
	newCfg.Models.Entries = append(newCfg.Models.Entries, config.ModelEntry{
		Alias: []string{"brand-new-model"}, Upstream: "gemini-3-flash",
	})
	if err := srv.ReloadConfig(newCfg); err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}

	resp, _ = http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"brand-new-model","messages":[{"role":"user","content":"hi"}]}`))
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("X-Upstream-Model") != "gemini-3-flash" {
		t.Fatalf("热加载后新模型应成功，实际 status=%d model=%q", resp.StatusCode, resp.Header.Get("X-Upstream-Model"))
	}
}

// 3. 换号重试：空回复 / 首字节前 SSE 错误 / 403 / 503 必须换号成功；内容政策绝不重试
func TestFailover_EmptyReply_PreFirstByteError_403_503_VsContentPolicy(t *testing.T) {
	u := newE2EUpstream(t)
	cfg := e2eConfig(u.srv.URL)
	cfg.Limits.MaxAttempts = 4

	// 3A. 非流式空回复 + 403 + 503 -> 换到 good-ok 成功
	p := pool.NewPool(pool.DefaultPoolConfig(), mkAccounts("empty-1", "risk-403", "err-503", "good-ok"))
	srv := New(cfg, p)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(raw), "hello world") {
		t.Fatalf("期望换号后成功，实际 status=%d body=%s", resp.StatusCode, string(raw))
	}

	// 3B. 流式：首字节前空流 + 首字节前 SSE 429 帧 -> 换到 good-ok 成功（未提前提交 200 损坏流）
	p2 := pool.NewPool(pool.DefaultPoolConfig(), mkAccounts("empty-stream", "sse-err-429", "good-ok"))
	srv2 := New(cfg, p2)
	ts2 := httptest.NewServer(srv2.Handler())
	defer ts2.Close()

	resp2, err := http.Post(ts2.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("stream post: %v", err)
	}
	raw2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != 200 || !strings.Contains(string(raw2), "hello ") || !strings.Contains(string(raw2), "world") {
		t.Fatalf("流式首字节前换号失败: status=%d body=%s", resp2.StatusCode, string(raw2))
	}

	// 3C. 非流式 promptFeedback.blockReason=SAFETY 绝不重试
	u3 := newE2EUpstream(t)
	p3 := pool.NewPool(pool.DefaultPoolConfig(), mkAccounts("safety-1", "good-ok"))
	// 让 safety-1 唯一可用先命中
	p3.Accounts()[1].State = pool.StateCooling
	p3.Accounts()[1].CooldownUntil = time.Now().Add(time.Minute)
	srv3 := New(e2eConfig(u3.srv.URL), p3)
	ts3 := httptest.NewServer(srv3.Handler())
	defer ts3.Close()

	resp3, _ := http.Post(ts3.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"unsafe"}]}`))
	resp3.Body.Close()
	if resp3.StatusCode != 400 || u3.calls.Load() != 1 {
		t.Fatalf("内容政策拦截必须返回 400 且仅调用 1 次，实际 status=%d calls=%d", resp3.StatusCode, u3.calls.Load())
	}
}

// 4. 缓存亲和：携带不同 <system-reminder> 动态标签的多轮对话保持同一账号粘性
func TestPrefixNormalizationAffinityStickiness(t *testing.T) {
	u := newE2EUpstream(t)
	cfg := e2eConfig(u.srv.URL)
	pcfg := pool.DefaultPoolConfig()
	pcfg.MinInterval = 0 // 禁用节律限制便于连续发请求测亲和
	p := pool.NewPool(pcfg, mkAccounts("acct-alpha", "acct-beta", "acct-gamma"))
	srv := New(cfg, p)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	sendTurn := func(reminder string) string {
		body := fmt.Sprintf(`{"model":"gpt-4o","messages":[{"role":"user","content":"<system-reminder>%s</system-reminder>\nHow does Go scheduler work?"}]}`, reminder)
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("status=%d", resp.StatusCode)
		}
		return resp.Header.Get("X-Upstream-Account")
	}

	first := sendTurn("ts=1001")
	sameCount := 0
	for i := 0; i < 10; i++ {
		if got := sendTurn(fmt.Sprintf("ts=%d", 2000+i)); got == first {
			sameCount++
		}
	}
	if sameCount < 9 {
		t.Fatalf("前缀规范化亲和未生效：首号 %s 在 10 轮里只粘住 %d 次", first, sameCount)
	}
}

var _ = json.Unmarshal
