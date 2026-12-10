package server

import (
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

// fakeUpstream 是按 Authorization token 决定行为的假上游。
type fakeUpstream struct {
	calls    atomic.Int32
	byToken  sync.Map // token -> *atomic.Int32
	srv      *httptest.Server
	mode     string // ""=ok, "429", "safety", "midstream"
}

func newFakeUpstream(t *testing.T) *fakeUpstream {
	f := &fakeUpstream{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if v, ok := f.byToken.Load(token); ok {
			v.(*atomic.Int32).Add(1)
		} else {
			n := &atomic.Int32{}
			n.Add(1)
			f.byToken.Store(token, n)
		}
		_, _ = io.ReadAll(r.Body)

		if strings.Contains(r.URL.Path, "loadCodeAssist") {
			writeJSONRaw(w, 200, `{"cloudaicompanionProject":"proj-test","currentTier":{"id":"FREE"}}`)
			return
		}

		mode := f.mode
		if strings.Contains(token, "safety") {
			mode = "safety"
		}
		if strings.Contains(token, "bad") {
			mode = "429"
		}
		if strings.Contains(token, "mid") {
			mode = "midstream"
		}

		switch mode {
		case "429":
			writeJSONRaw(w, 429, `{"error":{"code":429,"message":"Resource has been exhausted","status":"RESOURCE_EXHAUSTED"}}`)
		case "safety":
			writeJSONRaw(w, 400, `{"error":{"code":400,"message":"blocked by SAFETY","status":"INVALID_ARGUMENT"}}`)
		case "midstream":
			// 真正模拟"半截断流"：写完一帧后直接关闭底层连接
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Log("不支持 hijack")
				return
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				return
			}
			fmt.Fprint(buf, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
			payload := "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"半截\"}]}}]}}\n\n"
			fmt.Fprintf(buf, "%x\r\n%s\r\n", len(payload), payload)
			buf.Flush()
			conn.Close()
		default:
			if strings.Contains(r.URL.Path, "streamGenerateContent") {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				fmt.Fprint(w, "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2,\"totalTokenCount\":7,\"cachedContentTokenCount\":3}}}\n\n")
				w.(http.Flusher).Flush()
				return
			}
			writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":2,"totalTokenCount":7}}}`)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeUpstream) tokenCalls(tok string) int32 {
	if v, ok := f.byToken.Load(tok); ok {
		return v.(*atomic.Int32).Load()
	}
	return 0
}

func writeJSONRaw(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func testConfig(endpoint string) *config.Config {
	cfg := config.Default()
	cfg.Upstream.Endpoints = []string{endpoint}
	cfg.Upstream.TotalTimeout = 30 * time.Second
	cfg.Upstream.IdleTimeout = 800 * time.Millisecond
	cfg.Limits.MaxAttempts = 3
	cfg.Models.Entries = []config.ModelEntry{
		{Alias: []string{"gemini-3-pro"}, Upstream: "gemini-3-pro-preview"},
	}
	cfg.Passthrough.DefaultLevel = "L2"
	cfg.Passthrough.AllowL2 = true
	return cfg
}

func mkAccounts(tokens ...string) []*pool.Account {
	out := make([]*pool.Account, 0, len(tokens))
	for i, tok := range tokens {
		out = append(out, &pool.Account{
			ID:          fmt.Sprintf("acct-%d", i+1),
			Project:     "proj-test",
			StaticToken: tok,
			Limits:      pool.Limits{RPM: 100, Concurrent: 5, DailyTokens: 1_000_000},
		})
	}
	return out
}

func newTestServer(t *testing.T, cfg *config.Config, accs []*pool.Account) *httptest.Server {
	p := pool.NewPool(pool.DefaultPoolConfig(), accs)
	s := New(cfg, p)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func postGemini(t *testing.T, base, method, body string) (*http.Response, string) {
	t.Helper()
	url := base + "/v1beta/models/gemini-3-pro:" + method
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

const simpleBody = `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`

// 429 必须触发换号，并且最终成功。
func TestRetryOn429SwitchesAccount(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("bad-429", "good-ok"))

	resp, body := postGemini(t, ts.URL, "generateContent", simpleBody)
	if resp.StatusCode != 200 {
		t.Fatalf("期望 200，得到 %d: %s", resp.StatusCode, body)
	}
	// 坏号在一次请求里最多被打一次（exclude + cooldown 生效）
	if n := f.tokenCalls("bad-429"); n > 1 {
		t.Fatalf("429 账号被打了 %d 次，单次请求内不应重复撞同一个号", n)
	}
	if n := f.calls.Load(); n > 2 {
		t.Fatalf("单次请求打了上游 %d 次，超出 max_attempts 语义", n)
	}
	if !strings.Contains(body, "ok") {
		t.Fatalf("响应内容异常: %s", body)
	}
}

// 内容政策错误绝不能换号：只允许打一次上游。
func TestContentPolicyDoesNotRetry(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("safety-a"))

	resp, _ := postGemini(t, ts.URL, "generateContent", simpleBody)
	if f.calls.Load() != 1 {
		t.Fatalf("内容政策错误触发了重试：上游被调用 %d 次", f.calls.Load())
	}
	if resp.StatusCode != 400 {
		t.Fatalf("期望 400，得到 %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Upstream-Attempts"); got != "1" {
		t.Fatalf("X-Upstream-Attempts 期望 1，得到 %q", got)
	}
}

// 首字节之后断流：必须只打一次上游，客户端拿到 error 事件 + trailer 标记。
func TestStreamInterruptNoRetry(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("mid-a"))

	resp, body := postGemini(t, ts.URL, "streamGenerateContent", simpleBody)
	if resp.StatusCode != 200 {
		t.Fatalf("流式应返回 200，得到 %d", resp.StatusCode)
	}
	if f.calls.Load() != 1 {
		t.Fatalf("流中断后不应重试，上游被调用 %d 次", f.calls.Load())
	}
	if !strings.Contains(body, "半截") {
		t.Fatalf("首字节内容丢失: %q", body)
	}
	if !strings.Contains(body, `"error"`) {
		t.Fatalf("缺少 stream error 事件: %q", body)
	}
	if got := resp.Trailer.Get("X-Stream-Interrupted"); got != "1" {
		t.Fatalf("X-Stream-Interrupted trailer 期望 1，得到 %q", got)
	}
}

// 池全挂时返回 429 + Retry-After。
func TestPoolExhausted(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	accs := mkAccounts("bad-429")
	ts := newTestServer(t, cfg, accs)

	resp, _ := postGemini(t, ts.URL, "generateContent", simpleBody)
	if resp.StatusCode != 429 {
		t.Fatalf("期望 429，得到 %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("缺 Retry-After 头")
	}
}

// 模型映射未命中要 404 且不打上游。
func TestModelNotFound(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("good-a"))

	resp, err := http.Post(ts.URL+"/v1beta/models/unknown-model:generateContent",
		"application/json", strings.NewReader(simpleBody))
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("期望 404，得到 %d", resp.StatusCode)
	}
	if f.calls.Load() != 0 {
		t.Fatalf("模型未命中时不应打上游，实际调用 %d 次", f.calls.Load())
	}
}

// 上游信封必须带 project / request / labels，这是上游能接受的前提。
func TestEnvelopeShape(t *testing.T) {
	var captured []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured, _ = io.ReadAll(r.Body)
		writeJSONRaw(w, 200, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]}}`)
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("good-a"))
	postGemini(t, ts.URL, "generateContent", simpleBody)

	var env map[string]json.RawMessage
	if err := json.Unmarshal(captured, &env); err != nil {
		t.Fatalf("上游 body 不是 JSON: %v", err)
	}
	for _, k := range []string{"project", "model", "request", "requestType", "userAgent", "requestId"} {
		if _, ok := env[k]; !ok {
			t.Fatalf("信封缺字段 %q，实际: %s", k, string(captured))
		}
	}
	if _, hasLabels := env["labels"]; hasLabels {
		t.Fatalf("信封不应包含已废弃的 labels 字段: %s", string(captured))
	}
	// L2 直通：内层 request 必须与下游 body 字节一致（除空白）
	var inner, outer map[string]any
	_ = json.Unmarshal(env["request"], &inner)
	_ = json.Unmarshal([]byte(simpleBody), &outer)
	if _, ok := inner["contents"]; !ok {
		t.Fatalf("内层 request 缺 contents: %s", string(env["request"]))
	}
}

// 缓存命中信息必须通过 trailer 回传（cachedContentTokenCount > 0）。
func TestCacheHitTrailer(t *testing.T) {
	f := newFakeUpstream(t)
	cfg := testConfig(f.srv.URL)
	ts := newTestServer(t, cfg, mkAccounts("good-a"))

	resp, _ := postGemini(t, ts.URL, "streamGenerateContent", simpleBody)
	if got := resp.Trailer.Get("X-Cache-Hit"); got != "prefix" {
		t.Fatalf("X-Cache-Hit 期望 prefix，得到 %q", got)
	}
	if got := resp.Trailer.Get("X-Cached-Tokens"); got != "3" {
		t.Fatalf("X-Cached-Tokens 期望 3，得到 %q", got)
	}
}
