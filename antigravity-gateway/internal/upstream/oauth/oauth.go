// Package oauth 负责 Antigravity 通道的 Google OAuth2 凭据管理。
//
// 关键实现要求：
//   - 刷新必须单飞：同一账号并发刷新会把 refresh_token 打脏（Google 侧会吊销旧 token）。
//   - 提前 5 分钟刷新，避免请求中途过期。
//   - access_token 只在内存中，落盘只存 refresh_token 的密文。
package oauth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

// Antigravity 的 OAuth 端点参数；ClientID 与 ClientSecret 通过环境变量注入，禁止硬编码进仓库：
//   - ANTIGRAVITY_OAUTH_CLIENT_ID
//   - ANTIGRAVITY_OAUTH_CLIENT_SECRET
const (
	TokenURL    = "https://oauth2.googleapis.com/token"
	CallbackURI = "http://localhost:36742/oauth-callback"
)

// ClientID 从环境变量 ANTIGRAVITY_OAUTH_CLIENT_ID 读取 OAuth Client ID。
func ClientID() string {
	return strings.TrimSpace(os.Getenv("ANTIGRAVITY_OAUTH_CLIENT_ID"))
}

// ClientSecret 从环境变量 ANTIGRAVITY_OAUTH_CLIENT_SECRET 读取 OAuth Client Secret。
func ClientSecret() string {
	return strings.TrimSpace(os.Getenv("ANTIGRAVITY_OAUTH_CLIENT_SECRET"))
}

// Scopes 是 Antigravity 客户端申请的最小 scope 集合。
var Scopes = []string{
	"https://www.googleapis.com/auth/cloud-platform",
	"https://www.googleapis.com/auth/userinfo.email",
	"https://www.googleapis.com/auth/userinfo.profile",
	"https://www.googleapis.com/auth/cclog",
	"https://www.googleapis.com/auth/experimentsandconfigs",
}

// AuthURL 生成手动授权链接（本机无浏览器时用）。
func AuthURL(state, codeChallenge string) string {
	q := url.Values{}
	q.Set("client_id", ClientID())
	q.Set("redirect_uri", CallbackURI)
	q.Set("response_type", "code")
	q.Set("scope", strings.Join(Scopes, " "))
	q.Set("access_type", "offline")
	q.Set("prompt", "consent")
	if state != "" {
		q.Set("state", state)
	}
	if codeChallenge != "" {
		q.Set("code_challenge", codeChallenge)
		q.Set("code_challenge_method", "S256")
	}
	return "https://accounts.google.com/o/oauth2/v2/auth?" + q.Encode()
}

// Token 是一份可用的访问凭据。
type Token struct {
	AccessToken  string    `json:"access_token"`
	RefreshToken string    `json:"refresh_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	Scope        string    `json:"scope,omitempty"`
	TokenType    string    `json:"token_type,omitempty"`
}

// Valid 判断是否需要在本次请求前刷新。
func (t *Token) Valid(now time.Time) bool {
	return t.AccessToken != "" && now.Add(5*time.Minute).Before(t.ExpiresAt)
}

// Exchanger 用授权码换 token（首次登录用）。
func Exchanger(ctx context.Context, code, codeVerifier string) (*Token, error) {
	cid, csec := ClientID(), ClientSecret()
	if cid == "" || csec == "" {
		return nil, &ir.GatewayError{Class: ir.ClassAuthFailed, HTTP: 500, Message: "未设置环境变量 ANTIGRAVITY_OAUTH_CLIENT_ID 或 ANTIGRAVITY_OAUTH_CLIENT_SECRET"}
	}
	form := url.Values{}
	form.Set("code", code)
	form.Set("client_id", cid)
	form.Set("client_secret", csec)
	form.Set("redirect_uri", CallbackURI)
	form.Set("grant_type", "authorization_code")
	if codeVerifier != "" {
		form.Set("code_verifier", codeVerifier)
	}
	return postToken(ctx, form)
}

// Refresher 负责单账号的 token 刷新，内部单飞。
type Refresher struct {
	mu      sync.Mutex
	tok     *Token
	http    *http.Client
	flights map[string]*refreshFlight
}

type refreshFlight struct {
	done chan struct{}
	tok  *Token
	err  error
}

// NewRefresher 传入初始 token（至少要有 refresh_token）。
func NewRefresher(tok *Token) *Refresher {
	return &Refresher{
		tok:     tok,
		http:    &http.Client{Timeout: 30 * time.Second},
		flights: make(map[string]*refreshFlight),
	}
}

// Get 返回可用的 access token，必要时刷新。key 用于单飞去重（通常用账号 ID）。
func (r *Refresher) Get(ctx context.Context, key string) (string, error) {
	r.mu.Lock()
	if r.tok.Valid(time.Now()) {
		at := r.tok.AccessToken
		r.mu.Unlock()
		return at, nil
	}
	if f, ok := r.flights[key]; ok {
		r.mu.Unlock()
		select {
		case <-f.done:
			if f.err != nil {
				return "", f.err
			}
			return f.tok.AccessToken, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	f := &refreshFlight{done: make(chan struct{})}
	r.flights[key] = f
	refreshToken := r.tok.RefreshToken
	r.mu.Unlock()

	tok, err := Refresh(ctx, r.http, refreshToken)

	r.mu.Lock()
	f.tok, f.err = tok, err
	if err == nil {
		if tok.RefreshToken == "" {
			tok.RefreshToken = refreshToken
		}
		r.tok = tok
	}
	delete(r.flights, key)
	r.mu.Unlock()
	close(f.done)

	if err != nil {
		return "", err
	}
	return tok.AccessToken, nil
}

// Invalidate 清空内存中的 access_token 缓存（上游返回 401 时触发一次强制重刷）。
func (r *Refresher) Invalidate() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tok == nil || r.tok.RefreshToken == "" {
		return false
	}
	r.tok.AccessToken = ""
	r.tok.ExpiresAt = time.Unix(0, 0)
	return true
}

// Snapshot 返回当前 token 副本（用于落盘）。
func (r *Refresher) Snapshot() Token {
	r.mu.Lock()
	defer r.mu.Unlock()
	return *r.tok
}

// Refresh 用 refresh_token 换新的 access_token。
func Refresh(ctx context.Context, httpc *http.Client, refreshToken string) (*Token, error) {
	cid, csec := ClientID(), ClientSecret()
	if cid == "" || csec == "" {
		return nil, &ir.GatewayError{Class: ir.ClassAuthFailed, HTTP: 500, Message: "未设置环境变量 ANTIGRAVITY_OAUTH_CLIENT_ID 或 ANTIGRAVITY_OAUTH_CLIENT_SECRET"}
	}
	form := url.Values{}
	form.Set("client_id", cid)
	form.Set("client_secret", csec)
	form.Set("refresh_token", refreshToken)
	form.Set("grant_type", "refresh_token")
	tok, err := postTokenWith(ctx, httpc, form)
	if err != nil {
		return nil, err
	}
	tok.RefreshToken = refreshToken
	return tok, nil
}

func postToken(ctx context.Context, form url.Values) (*Token, error) {
	return postTokenWith(ctx, &http.Client{Timeout: 30 * time.Second}, form)
}

func postTokenWith(ctx context.Context, httpc *http.Client, form url.Values) (*Token, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := httpc.Do(req)
	if err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "oauth 请求失败", Cause: err}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		class := ir.ClassAuthFailed
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			class = ir.ClassTransport
		}
		return nil, &ir.GatewayError{
			Class:    class,
			HTTP:     502,
			Message:  fmt.Sprintf("oauth 返回 %d", resp.StatusCode),
			Upstream: string(body),
		}
	}
	var payload struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int    `json:"expires_in"`
		Scope        string `json:"scope"`
		TokenType    string `json:"token_type"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassUnknown, HTTP: 502, Message: "oauth 响应解析失败", Cause: err}
	}
	return &Token{
		AccessToken:  payload.AccessToken,
		RefreshToken: payload.RefreshToken,
		ExpiresAt:    time.Now().Add(time.Duration(payload.ExpiresIn) * time.Second),
		Scope:        payload.Scope,
		TokenType:    payload.TokenType,
	}, nil
}
