package upstream

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/contract"
	"github.com/local/antigravity-gateway/internal/ir"
	"github.com/local/antigravity-gateway/internal/upstream/oauth"
)

func TestTransportPool_PerAccountEgressAndUTLS(t *testing.T) {
	// 1. 指纹配置开关验证
	tpChrome := newTransportPool(5*time.Second, "chrome")
	c1, err := tpChrome.clientFor("")
	if err != nil {
		t.Fatalf("clientFor direct: %v", err)
	}
	if _, ok := c1.Transport.(*utlsRoundTripper); !ok {
		t.Fatalf("chrome 模式应使用 *utlsRoundTripper，实际 %T", c1.Transport)
	}
	c1Again, _ := tpChrome.clientFor("")
	if c1 != c1Again {
		t.Fatal("相同 egress 应复用同一 *http.Client")
	}
	c2, err := tpChrome.clientFor("http://127.0.0.1:18080")
	if err != nil {
		t.Fatalf("clientFor proxy: %v", err)
	}
	if c1 == c2 {
		t.Fatal("不同 egress 必须隔离为独立 *http.Client")
	}

	tpNone := newTransportPool(5*time.Second, "none")
	cn, err := tpNone.clientFor("")
	if err != nil {
		t.Fatalf("clientFor none: %v", err)
	}
	if _, ok := cn.Transport.(*http.Transport); !ok {
		t.Fatalf("none 模式应使用标准 *http.Transport，实际 %T", cn.Transport)
	}

	// 2. 实际经由账号专属 HTTP 代理转发请求
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"via-proxy"}]},"finishReason":"STOP"}]}}`)
	}))
	defer proxySrv.Close()

	cfg := config.Default().Upstream
	cfg.Endpoints = []string{"http://example.invalid"}
	client := New(cfg)
	raw, err := client.Call(context.Background(), Account{
		ID: "acct-proxy", Project: "p", Egress: proxySrv.URL,
	}, "tok", "gemini-3-flash", []byte(`{"contents":[]}`), 1)
	if err != nil {
		t.Fatalf("代理请求失败: %v", err)
	}
	if proxyHits.Load() != 1 || !strings.Contains(string(raw), "via-proxy") {
		t.Fatalf("未命中账号专属出口代理: hits=%d raw=%s", proxyHits.Load(), string(raw))
	}
}

func TestMediaAwareFirstByteAndHeaderTimeout(t *testing.T) {
	if got := DetectPayloadMediaKind([]byte(`{"contents":[{"parts":[{"inlineData":{"mimeType":"image/png"}}]}]}`), "generateContent"); got != MediaImage {
		t.Fatalf("期望 MediaImage，实际 %v", got)
	}
	if got := DetectPayloadMediaKind([]byte(`{"contents":[{"parts":[{"fileData":{"mimeType":"video/mp4"}}]}]}`), "generateContent"); got != MediaVideo {
		t.Fatalf("期望 MediaVideo，实际 %v", got)
	}
	if got := ComputeFirstByteTimeout(30*time.Second, 1000, false, MediaImage); got != 75*time.Second {
		t.Fatalf("图片请求首字节超时应为 75s，实际 %v", got)
	}
	if got := ComputeFirstByteTimeout(30*time.Second, 1000, false, MediaVideo); got != 90*time.Second {
		t.Fatalf("视频请求首字节超时应为 90s，实际 %v", got)
	}

	// 上游不回响应头时，CallWithTimeout 必须在 headerTimeout 内超时返回 ClassTimeout
	hangSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer hangSrv.Close()

	cfg := config.Default().Upstream
	cfg.Endpoints = []string{hangSrv.URL}
	client := New(cfg)
	start := time.Now()
	_, err := client.CallWithTimeout(context.Background(), Account{ID: "a", Project: "p"}, "tok", "m", []byte(`{}`), 1, 150*time.Millisecond)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("挂死上游应触发超时错误")
	}
	ge, ok := err.(*ir.GatewayError)
	if !ok || ge.Class != ir.ClassTimeout {
		t.Fatalf("期望 ClassTimeout，实际 %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("响应头超时未及时生效，耗时 %v", elapsed)
	}
}

type mockAcctLike struct {
	id, project, tier, egress, tok string
}

func (m *mockAcctLike) GetID() string                       { return m.id }
func (m *mockAcctLike) GetProject() string                  { return m.project }
func (m *mockAcctLike) GetEgress() string                   { return m.egress }
func (m *mockAcctLike) SetProject(p string)                 { m.project = p }
func (m *mockAcctLike) SetTier(t string)                    { m.tier = t }
func (m *mockAcctLike) GetToken(context.Context) (string, error) { return m.tok, nil }

func TestDiscoverProjects_OnboardUserAndFetchAvailableModels(t *testing.T) {
	var onboardCalled atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "loadCodeAssist"):
			// 返回空 project + allowedTiers，触发自动 onboardUser
			fmt.Fprint(w, `{"currentTier":{"id":"FREE"},"allowedTiers":[{"id":"free-tier","isDefault":true}]}`)
		case strings.Contains(r.URL.Path, "onboardUser"):
			onboardCalled.Add(1)
			fmt.Fprint(w, `{"done":true,"response":{"cloudaicompanionProject":{"id":"proj-onboarded-123"}}}`)
		case strings.Contains(r.URL.Path, "fetchAvailableModels"):
			fmt.Fprint(w, `{"models":{"gemini-3-flash":{"displayName":"Gemini 3 Flash","quotaInfo":{"remainingFraction":0.85,"resetTime":"2026-12-11T00:00:00Z"}}},"deprecatedModelIds":{"gemini-2.5-flash":{"newModelId":"gemini-3-flash"}}}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	cfg := config.Default().Upstream
	cfg.Endpoints = []string{srv.URL}
	client := New(cfg)

	acct := &mockAcctLike{id: "new-acct", tok: "tok-1"}
	created, failed, err := client.DiscoverProjects(context.Background(), []contract.AccountLike{acct})
	if err != nil || created != 1 || failed != 0 {
		t.Fatalf("DiscoverProjects 失败: created=%d failed=%d err=%v", created, failed, err)
	}
	if onboardCalled.Load() != 1 || acct.project != "proj-onboarded-123" {
		t.Fatalf("onboardUser 未自动回填 project: called=%d project=%q", onboardCalled.Load(), acct.project)
	}

	modelsRes, err := client.FetchAvailableModels(context.Background(), "tok-1", "", acct.project)
	if err != nil {
		t.Fatalf("FetchAvailableModels: %v", err)
	}
	info, ok := modelsRes.Models["gemini-3-flash"]
	if !ok || info.RemainingFraction == nil || *info.RemainingFraction != 0.85 {
		t.Fatalf("模型与配额解析异常: %+v", modelsRes.Models)
	}
	if got := modelsRes.DeprecatedModelIDs["gemini-2.5-flash"]; got != "gemini-3-flash" {
		t.Fatalf("废弃模型转发表解析异常: %+v", modelsRes.DeprecatedModelIDs)
	}
}

func TestOAuthRefresherInvalidate(t *testing.T) {
	r := oauth.NewRefresher(&oauth.Token{
		AccessToken:  "cached-token",
		RefreshToken: "refresh-xyz",
		ExpiresAt:    time.Now().Add(time.Hour),
	})
	if !r.Invalidate() {
		t.Fatal("持有 refresh_token 时 Invalidate 应返回 true")
	}
	snap := r.Snapshot()
	if snap.AccessToken != "" || snap.Valid(time.Now()) {
		t.Fatalf("Invalidate 后缓存 token 应被清空: %+v", snap)
	}
}
