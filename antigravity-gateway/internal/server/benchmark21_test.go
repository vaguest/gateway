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

// benchUpstream 是一个高度仿真的本地 Mock Antigravity 上游，覆盖 21 项验收测试所需全部行为：
// - 校验官方 CLI User-Agent；
// - 模拟 Google Cloud Code WAF（未清洗的 x-anthropic-billing-header / You are Codex 返回伪 429）；
// - 严格校验 Gemini 3/4 functionCall 必须带 thoughtSignature（否则返回 400）；
// - 按 sessionId + 首轮前缀模拟真实前缀缓存命中递增；
// - 按 token 关键字注入 429 / 403 / 503 / empty / sse-err / safety / midstream 故障。
type benchUpstream struct {
	mu           sync.Mutex
	calls        atomic.Int32
	byToken      map[string]int
	seenPrefix   map[string]int // sessionId -> cached token baseline
	lastUA       string
	lastReqBody  []byte
	srv          *httptest.Server
}

func newBenchUpstream(t *testing.T) *benchUpstream {
	b := &benchUpstream{
		byToken:    map[string]int{},
		seenPrefix: map[string]int{},
	}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.calls.Add(1)
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		rawBody, _ := io.ReadAll(r.Body)

		b.mu.Lock()
		b.byToken[tok]++
		b.lastUA = r.Header.Get("User-Agent")
		b.lastReqBody = rawBody
		b.mu.Unlock()

		isStream := strings.Contains(r.URL.Path, "streamGenerateContent")

		// 1. 故障注入路由
		switch {
		case strings.Contains(tok, "bad-429"):
			w.Header().Set("Retry-After", "5")
			writeJSONRaw(w, 429, `{"error":{"code":429,"message":"Resource has been exhausted","status":"RESOURCE_EXHAUSTED"}}`)
			return
		case strings.Contains(tok, "bad-403"):
			writeJSONRaw(w, 403, `{"error":{"code":403,"message":"PERMISSION_DENIED","status":"PERMISSION_DENIED"}}`)
			return
		case strings.Contains(tok, "bad-503"):
			writeJSONRaw(w, 503, `{"error":{"code":503,"message":"Service Unavailable","status":"UNAVAILABLE"}}`)
			return
		case strings.Contains(tok, "bad-empty"):
			if isStream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				fmt.Fprint(w, "data: [DONE]\n\n")
				w.(http.Flusher).Flush()
				return
			}
			writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}]}}`)
			return
		case strings.Contains(tok, "bad-sse-err"):
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			fmt.Fprint(w, "data: {\"error\":{\"code\":429,\"message\":\"Resource has been exhausted\",\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n")
			w.(http.Flusher).Flush()
			return
		case strings.Contains(tok, "bad-safety"):
			writeJSONRaw(w, 400, `{"error":{"code":400,"message":"blocked by SAFETY","status":"INVALID_ARGUMENT"}}`)
			return
		case strings.Contains(tok, "bad-midstream"):
			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				return
			}
			fmt.Fprint(buf, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
			payload := "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"PARTIAL_CHUNK\"}]}}]}}\n\n"
			fmt.Fprintf(buf, "%x\r\n%s\r\n", len(payload), payload)
			buf.Flush()
			conn.Close()
			return
		}

		var env struct {
			Model   string          `json:"model"`
			Request json.RawMessage `json:"request"`
		}
		_ = json.Unmarshal(rawBody, &env)
		var inner map[string]any
		_ = json.Unmarshal(env.Request, &inner)

		// 2. 模拟 Google Cloud Code WAF：systemInstruction 中含未清洗的计费头或 Codex 身份直接伪 429
		if si, ok := inner["systemInstruction"]; ok {
			siStr := string(mustMarshal(si))
			if strings.Contains(siStr, "x-anthropic-billing-header") || strings.Contains(siStr, "You are Codex") {
				writeJSONRaw(w, 429, `{"error":{"code":429,"message":"Resource has been exhausted (e.g. check quota).","status":"RESOURCE_EXHAUSTED"}}`)
				return
			}
		}

		// 3. 严格校验 Gemini 3/4 functionCall 必须携带 thoughtSignature
		if strings.Contains(strings.ToLower(env.Model), "gemini") {
			if contents, ok := inner["contents"].([]any); ok {
				for _, c := range contents {
					cm, _ := c.(map[string]any)
					parts, _ := cm["parts"].([]any)
					for _, p := range parts {
						pm, _ := p.(map[string]any)
						if _, hasFC := pm["functionCall"]; hasFC {
							if _, hasSig := pm["thoughtSignature"]; !hasSig {
								writeJSONRaw(w, 400, `{"error":{"code":400,"message":"Function call is missing a thought_signature in functionCall parts.","status":"INVALID_ARGUMENT"}}`)
								return
							}
						}
					}
				}
			}
		}

		// 4. 模拟前缀缓存命中递增
		sid, _ := inner["sessionId"].(string)
		promptToks := max(10, len(env.Request)/4)
		cachedToks := 0
		if sid != "" {
			b.mu.Lock()
			if prev, ok := b.seenPrefix[sid]; ok {
				cachedToks = min(prev, promptToks-1)
			}
			b.seenPrefix[sid] = promptToks
			b.mu.Unlock()
		}

		// 5. 根据请求内容构造响应（工具调用 / 多模态 / 长上下文大海捞针 / 普通对话）
		reqStr := string(env.Request)
		hasToolDecl := strings.Contains(reqStr, `"functionDeclarations"`)
		hasToolResp := strings.Contains(reqStr, `"functionResponse"`)
		hasInline := strings.Contains(reqStr, `"inlineData"`)
		hasNeedle := strings.Contains(reqStr, "NEEDLE_21_OK")

		replyText := "MOCK_OK"
		if hasToolResp {
			replyText = "TOOL_RESULT_4242"
		} else if hasInline {
			replyText = "MULTIMODAL_OK"
		} else if hasNeedle {
			replyText = "FOUND_NEEDLE_21_OK"
		}

		// 工具调用第一轮：返回带真实 thoughtSignature 的 functionCall
		if hasToolDecl && !hasToolResp {
			sigB64 := base64.StdEncoding.EncodeToString([]byte("real-gemini-sig-12345"))
			if isStream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				fmt.Fprintf(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"thoughtSignature\":%q,\"functionCall\":{\"id\":\"call_b05\",\"name\":\"get_magic\",\"args\":{\"k\":\"v\"}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":%d,\"candidatesTokenCount\":12,\"totalTokenCount\":%d,\"cachedContentTokenCount\":%d}}}\n\n",
					sigB64, promptToks, promptToks+12, cachedToks)
				w.(http.Flusher).Flush()
				return
			}
			writeJSONRaw(w, 200, fmt.Sprintf(`{"response":{"candidates":[{"content":{"role":"model","parts":[{"thoughtSignature":%q,"functionCall":{"id":"call_b05","name":"get_magic","args":{"k":"v"}}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":%d,"candidatesTokenCount":12,"totalTokenCount":%d,"cachedContentTokenCount":%d}}}`,
				sigB64, promptToks, promptToks+12, cachedToks))
			return
		}

		if isStream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			// 轻微延迟用于验证并发计数
			if strings.Contains(reqStr, "CONC_TEST") {
				time.Sleep(40 * time.Millisecond)
			}
			fmt.Fprintf(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":%q}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":%d,\"candidatesTokenCount\":8,\"totalTokenCount\":%d,\"cachedContentTokenCount\":%d}}}\n\n",
				replyText, promptToks, promptToks+8, cachedToks)
			w.(http.Flusher).Flush()
			return
		}

		writeJSONRaw(w, 200, fmt.Sprintf(`{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":%q}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":%d,"candidatesTokenCount":8,"totalTokenCount":%d,"cachedContentTokenCount":%d}}}`,
			replyText, promptToks, promptToks+8, cachedToks))
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *benchUpstream) tokenCalls(tok string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.byToken[tok]
}

func mustMarshal(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

func benchConfig(endpoint string) *config.Config {
	cfg, err := config.Load("../../config/gateway.yaml")
	if err != nil {
		cfg = config.Default()
	}
	cfg.Upstream.Endpoints = []string{endpoint}
	cfg.Upstream.TotalTimeout = 20 * time.Second
	cfg.Upstream.FirstByteTimeout = 5 * time.Second
	cfg.Upstream.IdleTimeout = 2 * time.Second
	cfg.Limits.MaxAttempts = 5
	cfg.Limits.QueueMaxWait = 300 * time.Millisecond
	return cfg
}

func httpPost(t *testing.T, url, body string, hdrs map[string]string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do req: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(raw)
}

func TestAcceptanceBenchmark21(t *testing.T) {
	passed := 0
	total := 21
	mark := func(id, name string, fn func(t *testing.T)) {
		ok := t.Run(id+"_"+name, fn)
		if ok {
			passed++
		}
	}

	tinyPNG := base64.StdEncoding.EncodeToString([]byte("fakepng"))
	tinyPDF := base64.StdEncoding.EncodeToString([]byte("%PDF-1.4"))

	// 共用基础服务
	u := newBenchUpstream(t)
	cfg := benchConfig(u.srv.URL)
	pcfg := pool.DefaultPoolConfig()
	pcfg.MinInterval = 0
	p := pool.NewPool(pcfg, mkAccounts("good-1"))
	srv := New(cfg, p)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// ---- 模块 A: 三协议兼容 (B01-B06) ----
	mark("B01", "OpenAI_Chat_NonStream", func(t *testing.T) {
		resp, body := httpPost(t, ts.URL+"/v1/chat/completions",
			`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
		if resp.StatusCode != 200 || !strings.Contains(body, `"chat.completion"`) || !strings.Contains(body, "MOCK_OK") {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
	})

	mark("B02", "OpenAI_Chat_And_Responses_Stream", func(t *testing.T) {
		r1, b1 := httpPost(t, ts.URL+"/v1/chat/completions",
			`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, "[DONE]") || !strings.Contains(b1, "MOCK_OK") {
			t.Fatalf("chat stream failed: %d %s", r1.StatusCode, b1)
		}
		r2, b2 := httpPost(t, ts.URL+"/v1/responses",
			`{"model":"gpt-4.1","stream":true,"input":"hi"}`, nil)
		if r2.StatusCode != 200 || !strings.Contains(b2, "event: response.completed") || !strings.Contains(b2, "MOCK_OK") {
			t.Fatalf("responses stream failed: %d %s", r2.StatusCode, b2)
		}
	})

	mark("B03", "Claude_NonStream_And_Stream", func(t *testing.T) {
		r1, b1 := httpPost(t, ts.URL+"/v1/messages",
			`{"model":"claude-sonnet-4-5","max_tokens":128,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, `"type":"message"`) || !strings.Contains(b1, "MOCK_OK") {
			t.Fatalf("claude non-stream: %d %s", r1.StatusCode, b1)
		}
		r2, b2 := httpPost(t, ts.URL+"/messages",
			`{"model":"claude-sonnet-4-5","max_tokens":128,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r2.StatusCode != 200 || !strings.Contains(b2, "message_stop") || !strings.Contains(b2, "MOCK_OK") {
			t.Fatalf("claude stream: %d %s", r2.StatusCode, b2)
		}
	})

	mark("B04", "Gemini_NonStream_And_Stream", func(t *testing.T) {
		r1, b1 := httpPost(t, ts.URL+"/v1beta/models/gemini-3-flash:generateContent", simpleBody, nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, "MOCK_OK") {
			t.Fatalf("gemini non-stream: %d %s", r1.StatusCode, b1)
		}
		r2, b2 := httpPost(t, ts.URL+"/models/gemini-3-flash:streamGenerateContent", simpleBody, nil)
		if r2.StatusCode != 200 || !strings.Contains(b2, "MOCK_OK") {
			t.Fatalf("gemini stream: %d %s", r2.StatusCode, b2)
		}
	})

	mark("B05", "MultiTurn_ToolCall_ThoughtSignature", func(t *testing.T) {
		tools := `[{"type":"function","name":"get_magic","parameters":{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","additionalProperties":false,"properties":{"k":{"type":"string"}}}}]`
		r1, b1 := httpPost(t, ts.URL+"/v1/responses",
			fmt.Sprintf(`{"model":"gemini-3-flash","input":"call tool","tools":%s}`, tools), nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, `"call_b05"`) {
			t.Fatalf("turn 1 failed: %d %s", r1.StatusCode, b1)
		}
		r2, b2 := httpPost(t, ts.URL+"/v1/responses",
			fmt.Sprintf(`{"model":"gemini-3-flash","input":[{"type":"message","role":"user","content":"call tool"},{"type":"function_call","call_id":"call_b05","name":"get_magic","arguments":"{\"k\":\"v\"}"},{"type":"function_call_output","call_id":"call_b05","output":"{\"v\":4242}"}],"tools":%s}`, tools), nil)
		if r2.StatusCode != 200 || !strings.Contains(b2, "TOOL_RESULT_4242") {
			t.Fatalf("turn 2 failed (thoughtSignature backfill): %d %s", r2.StatusCode, b2)
		}
	})

	mark("B06", "ThreeProtocol_Multimodal", func(t *testing.T) {
		r1, b1 := httpPost(t, ts.URL+"/v1/chat/completions",
			fmt.Sprintf(`{"model":"gpt-4o","messages":[{"role":"user","content":[{"type":"text","text":"img"},{"type":"image_url","image_url":{"url":"data:image/png;base64,%s"}}]}]}`, tinyPNG), nil)
		r2, b2 := httpPost(t, ts.URL+"/v1/messages",
			fmt.Sprintf(`{"model":"claude-sonnet-4-5","max_tokens":64,"messages":[{"role":"user","content":[{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"%s"}}]}]}`, tinyPDF), nil)
		r3, b3 := httpPost(t, ts.URL+"/v1beta/models/gemini-3-flash:generateContent",
			fmt.Sprintf(`{"contents":[{"role":"user","parts":[{"inlineData":{"mimeType":"image/png","data":"%s"}}]}]}`, tinyPNG), nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, "MULTIMODAL_OK") ||
			r2.StatusCode != 200 || !strings.Contains(b2, "MULTIMODAL_OK") ||
			r3.StatusCode != 200 || !strings.Contains(b3, "MULTIMODAL_OK") {
			t.Fatalf("multimodal failed: oai=%d claude=%d gem=%d", r1.StatusCode, r2.StatusCode, r3.StatusCode)
		}
	})

	// ---- 模块 B: 模型映射 (B07-B09) ----
	mark("B07", "ModelMap_Alias_And_Canonical", func(t *testing.T) {
		r1, _ := httpPost(t, ts.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
		r2, _ := httpPost(t, ts.URL+"/v1/messages", `{"model":"anthropic/claude-sonnet-4.5[1m]","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.Header.Get("X-Upstream-Model") != "gemini-4-neon-medium" || r2.Header.Get("X-Upstream-Model") != "claude-sonnet-5-5-medium" {
			t.Fatalf("mapping mismatch: oai=%q claude=%q", r1.Header.Get("X-Upstream-Model"), r2.Header.Get("X-Upstream-Model"))
		}
	})

	mark("B08", "ModelMap_Regex_Fallback", func(t *testing.T) {
		r, _ := httpPost(t, ts.URL+"/v1/messages", `{"model":"claude-sonnet-4-5-20250929","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r.StatusCode != 200 || r.Header.Get("X-Upstream-Model") != "claude-sonnet-5-5-medium" {
			t.Fatalf("regex fallback failed: status=%d up=%q", r.StatusCode, r.Header.Get("X-Upstream-Model"))
		}
	})

	mark("B09", "ModelMap_404_NoUpstream_And_HotReload", func(t *testing.T) {
		before := u.calls.Load()
		r1, _ := httpPost(t, ts.URL+"/v1/chat/completions", `{"model":"brand-new-b09","messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.StatusCode != 404 || u.calls.Load() != before {
			t.Fatalf("expected 404 & 0 upstream calls: status=%d delta=%d", r1.StatusCode, u.calls.Load()-before)
		}
		newCfg := benchConfig(u.srv.URL)
		newCfg.Models.Entries = append(newCfg.Models.Entries, config.ModelEntry{Alias: []string{"brand-new-b09"}, Upstream: "gemini-3-flash"})
		if err := srv.ReloadConfig(newCfg); err != nil {
			t.Fatalf("ReloadConfig: %v", err)
		}
		r2, _ := httpPost(t, ts.URL+"/v1/chat/completions", `{"model":"brand-new-b09","messages":[{"role":"user","content":"hi"}]}`, nil)
		if r2.StatusCode != 200 || r2.Header.Get("X-Upstream-Model") != "gemini-3-flash" {
			t.Fatalf("hot reload failed: status=%d up=%q", r2.StatusCode, r2.Header.Get("X-Upstream-Model"))
		}
	})

	// ---- 模块 C: 完全透传 (B10-B12) ----
	mark("B10", "Passthrough_L2_ByteLevel", func(t *testing.T) {
		rawGem := `{"contents":[{"role":"user","parts":[{"text":"EXACT_L2_PAYLOAD_CHECK"}]}]}`
		r, _ := httpPost(t, ts.URL+"/v1beta/models/gemini-3-flash:generateContent", rawGem, nil)
		if r.StatusCode != 200 || r.Header.Get("X-Passthrough-Level") != "L2" {
			t.Fatalf("expected L2 passthrough: status=%d level=%q", r.StatusCode, r.Header.Get("X-Passthrough-Level"))
		}
		if !strings.Contains(string(u.lastReqBody), "EXACT_L2_PAYLOAD_CHECK") || strings.Contains(string(u.lastReqBody), `"systemInstruction"`) {
			t.Fatalf("L2 content altered or system injected: %s", string(u.lastReqBody))
		}
	})

	mark("B11", "Passthrough_L1_SemanticAndCodeBlock", func(t *testing.T) {
		payload := `{"model":"gpt-4o","messages":[{"role":"user","content":"keep:\n` + "```" + `txt\nx-anthropic-billing-header: keep_in_code\n` + "```" + `"}]}`
		r, _ := httpPost(t, ts.URL+"/v1/chat/completions", payload, nil)
		if r.StatusCode != 200 || r.Header.Get("X-Passthrough-Level") != "L1" {
			t.Fatalf("L1 failed: status=%d level=%q", r.StatusCode, r.Header.Get("X-Passthrough-Level"))
		}
		if !strings.Contains(string(u.lastReqBody), "keep_in_code") {
			t.Fatalf("code block content lost: %s", string(u.lastReqBody))
		}
	})

	mark("B12", "LongContext_100KB_Needle", func(t *testing.T) {
		longText := strings.Repeat("long-context-segment-0123456789-", 3500) + "NEEDLE_21_OK"
		body, _ := json.Marshal(map[string]any{
			"model":    "gpt-4o",
			"messages": []map[string]any{{"role": "user", "content": longText}},
		})
		r, out := httpPost(t, ts.URL+"/v1/chat/completions", string(body), nil)
		if r.StatusCode != 200 || !strings.Contains(out, "FOUND_NEEDLE_21_OK") {
			t.Fatalf("long context failed: status=%d out=%s", r.StatusCode, out)
		}
	})

	// ---- 模块 D: 降封号与防风控 (B13-B15) ----
	mark("B13", "TLSFingerprint_And_CLI_UserAgent", func(t *testing.T) {
		if cfg.Upstream.TLSFingerprint != "chrome" {
			t.Fatalf("expected chrome TLS fingerprint, got %q", cfg.Upstream.TLSFingerprint)
		}
		if !strings.HasPrefix(u.lastUA, "antigravity/cli/") {
			t.Fatalf("unexpected upstream UA: %q", u.lastUA)
		}
	})

	mark("B14", "EgressProxyIsolation_And_LocalRPM", func(t *testing.T) {
		var proxyHits atomic.Int32
		px := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHits.Add(1)
			writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"PROXY_OK"}]},"finishReason":"STOP"}]}}`)
		}))
		defer px.Close()

		c := benchConfig("http://upstream.invalid")
		a := &pool.Account{ID: "px-1", Project: "p", StaticToken: "tok", Egress: px.URL, Limits: pool.Limits{RPM: 1, Concurrent: 2, DailyTokens: 1e6}}
		ps := pool.NewPool(pcfg, []*pool.Account{a})
		s2 := httptest.NewServer(New(c, ps).Handler())
		defer s2.Close()

		r1, b1 := httpPost(t, s2.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"1"}]}`, nil)
		r2, _ := httpPost(t, s2.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"2"}]}`, nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, "PROXY_OK") || proxyHits.Load() != 1 {
			t.Fatalf("egress proxy failed: status=%d hits=%d", r1.StatusCode, proxyHits.Load())
		}
		if r2.StatusCode != 429 {
			t.Fatalf("local RPM=1 gate failed: expected 429, got %d", r2.StatusCode)
		}
	})

	mark("B15", "Harness_WAF_Sanitizer", func(t *testing.T) {
		body := `{"model":"gpt-4o","messages":[{"role":"system","content":"x-anthropic-billing-header: cc_version=2.1\nYou are Codex, a coding agent."},{"role":"user","content":"hi"}]}`
		r, out := httpPost(t, ts.URL+"/v1/chat/completions", body, nil)
		if r.StatusCode != 200 || r.Header.Get("X-Prompt-Sanitized") != "1" || !strings.Contains(out, "MOCK_OK") {
			t.Fatalf("sanitizer WAF bypass failed: status=%d san=%q out=%s", r.StatusCode, r.Header.Get("X-Prompt-Sanitized"), out)
		}
	})

	// ---- 模块 E: 缓存命中率 (B16-B17) ----
	mark("B16", "MultiTurn_PrefixCache_Growth", func(t *testing.T) {
		hdr := map[string]string{"X-Session-Id": "bench-cache-b16"}
		var prevCached int
		for turn := 1; turn <= 4; turn++ {
			msg := strings.Repeat("turn-history-block ", turn*20)
			r, _ := httpPost(t, ts.URL+"/v1/chat/completions",
				fmt.Sprintf(`{"model":"gpt-4o","messages":[{"role":"user","content":%q}]}`, msg), hdr)
			if r.StatusCode != 200 {
				t.Fatalf("turn %d status=%d", turn, r.StatusCode)
			}
			var ct int
			fmt.Sscanf(r.Header.Get("X-Cached-Tokens"), "%d", &ct)
			if turn >= 2 && (r.Header.Get("X-Cache-Hit") != "prefix" || ct <= prevCached) {
				t.Fatalf("turn %d cache did not grow: hit=%q ct=%d prev=%d", turn, r.Header.Get("X-Cache-Hit"), ct, prevCached)
			}
			prevCached = ct
		}
	})

	mark("B17", "DynamicTag_AffinityStickiness", func(t *testing.T) {
		p3 := pool.NewPool(pcfg, mkAccounts("aff-1", "aff-2", "aff-3"))
		s3 := httptest.NewServer(New(cfg, p3).Handler())
		defer s3.Close()
		var first string
		same := 0
		for i := 0; i < 8; i++ {
			r, _ := httpPost(t, s3.URL+"/v1/chat/completions",
				fmt.Sprintf(`{"model":"gpt-4o","messages":[{"role":"user","content":"<system-reminder>ts=%d</system-reminder>\nDesign a rate limiter"}]}`, i), nil)
			acct := r.Header.Get("X-Upstream-Account")
			if i == 0 {
				first = acct
			} else if acct == first {
				same++
			}
		}
		if same < 6 {
			t.Fatalf("affinity failed: first=%s same=%d/7", first, same)
		}
	})

	// ---- 模块 F: 并发选号 (B18-B19) ----
	mark("B18", "Concurrent_MultiAccount_Selection", func(t *testing.T) {
		accs := mkAccounts("conc-1", "conc-2", "conc-3")
		for _, a := range accs {
			a.Limits.Concurrent = 4
		}
		pm := pool.NewPool(pcfg, accs)
		sm := New(cfg, pm)
		tsm := httptest.NewServer(sm.Handler())
		defer tsm.Close()

		var wg sync.WaitGroup
		var okCnt atomic.Int32
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				r, _ := httpPost(t, tsm.URL+"/v1/chat/completions",
					fmt.Sprintf(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"CONC_TEST_%d"}]}`, idx), nil)
				if r.StatusCode == 200 {
					okCnt.Add(1)
				}
			}(i)
		}
		wg.Wait()
		if okCnt.Load() != 12 {
			t.Fatalf("expected 12/12 concurrent OK, got %d", okCnt.Load())
		}
		if sm.inflight.Load() != 0 {
			t.Fatalf("expected inflight=0 after completion, got %d", sm.inflight.Load())
		}
	})

	mark("B19", "QuotaSkip_And_PoolExhausted_RetryAfter", func(t *testing.T) {
		accs := mkAccounts("good-q1", "good-q2")
		accs[0].Limits.DailyTokens = 100
		accs[0].Usage.Add(time.Now(), 99) // >95%
		pq := pool.NewPool(pcfg, accs)
		tsq := httptest.NewServer(New(cfg, pq).Handler())
		defer tsq.Close()
		r1, _ := httpPost(t, tsq.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.StatusCode != 200 || r1.Header.Get("X-Upstream-Account") == shortID(accs[0].ID) {
			t.Fatalf("daily quota >95%% account should be skipped: status=%d acct=%q", r1.StatusCode, r1.Header.Get("X-Upstream-Account"))
		}

		// 全池冷却 -> 429 + Retry-After
		pe := pool.NewPool(pcfg, mkAccounts("bad-429"))
		tse := httptest.NewServer(New(cfg, pe).Handler())
		defer tse.Close()
		r2, _ := httpPost(t, tse.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
		if r2.StatusCode != 429 || r2.Header.Get("Retry-After") == "" {
			t.Fatalf("pool exhausted expected 429 + Retry-After, got status=%d ra=%q", r2.StatusCode, r2.Header.Get("Retry-After"))
		}
	})

	// ---- 模块 G: 异常换号重试 (B20-B21) ----
	mark("B20", "Failover_429_403_503_Empty_SSEErr", func(t *testing.T) {
		uFail := newBenchUpstream(t)
		pf := pool.NewPool(pcfg, mkAccounts("bad-429", "bad-403", "bad-503", "bad-empty", "good-ok"))
		tsf := httptest.NewServer(New(benchConfig(uFail.srv.URL), pf).Handler())
		defer tsf.Close()

		r1, b1 := httpPost(t, tsf.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
		if r1.StatusCode != 200 || !strings.Contains(b1, "MOCK_OK") {
			t.Fatalf("failover failed: status=%d body=%s", r1.StatusCode, b1)
		}
		for _, bad := range []string{"bad-429", "bad-403", "bad-503", "bad-empty"} {
			if n := uFail.tokenCalls(bad); n > 1 {
				t.Fatalf("bad account %s hit %d times in single request", bad, n)
			}
		}

		// 流式首字节前 SSE 错误帧换号
		pf2 := pool.NewPool(pcfg, mkAccounts("bad-sse-err", "good-ok"))
		tsf2 := httptest.NewServer(New(benchConfig(uFail.srv.URL), pf2).Handler())
		defer tsf2.Close()
		r2, b2 := httpPost(t, tsf2.URL+"/v1/chat/completions", `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r2.StatusCode != 200 || !strings.Contains(b2, "MOCK_OK") {
			t.Fatalf("pre-first-byte SSE error failover failed: %d %s", r2.StatusCode, b2)
		}
	})

	mark("B21", "RetryRedlines_Safety_And_MidstreamCut", func(t *testing.T) {
		uRed := newBenchUpstream(t)
		// 1. SAFETY 内容政策绝不换号
		ps := pool.NewPool(pcfg, mkAccounts("bad-safety"))
		tss := httptest.NewServer(New(benchConfig(uRed.srv.URL), ps).Handler())
		defer tss.Close()
		r1, _ := httpPost(t, tss.URL+"/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"unsafe"}]}`, nil)
		if r1.StatusCode != 400 || uRed.tokenCalls("bad-safety") != 1 {
			t.Fatalf("SAFETY must not retry: status=%d calls=%d", r1.StatusCode, uRed.tokenCalls("bad-safety"))
		}

		// 2. 首字节后断流绝不换号，输出 error 事件 + X-Stream-Interrupted: 1
		pm := pool.NewPool(pcfg, mkAccounts("bad-midstream"))
		tsm := httptest.NewServer(New(benchConfig(uRed.srv.URL), pm).Handler())
		defer tsm.Close()
		r2, b2 := httpPost(t, tsm.URL+"/v1/chat/completions", `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`, nil)
		if r2.StatusCode != 200 || uRed.tokenCalls("bad-midstream") != 1 || !strings.Contains(b2, "PARTIAL_CHUNK") || !strings.Contains(b2, `"error"`) || r2.Trailer.Get("X-Stream-Interrupted") != "1" {
			t.Fatalf("midstream redline failed: status=%d calls=%d trailer=%q body=%s", r2.StatusCode, uRed.tokenCalls("bad-midstream"), r2.Trailer.Get("X-Stream-Interrupted"), b2)
		}
	})

	t.Logf("=== ACCEPTANCE BENCHMARK SCORECARD: %d / %d PASSED (target >= 15) ===", passed, total)
	if passed < 15 {
		t.Fatalf("benchmark below passing threshold: %d/%d", passed, total)
	}
}
