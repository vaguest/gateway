// Package server 组装 HTTP 层：路由、三协议分发、换号重试、首字节探测、流式输出与配置热加载。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/local/antigravity-gateway/internal/cache"
	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/inbound/claude"
	"github.com/local/antigravity-gateway/internal/inbound/gemini"
	"github.com/local/antigravity-gateway/internal/inbound/openai"
	"github.com/local/antigravity-gateway/internal/ir"
	"github.com/local/antigravity-gateway/internal/modelmap"
	"github.com/local/antigravity-gateway/internal/outbound"
	"github.com/local/antigravity-gateway/internal/pool"
	"github.com/local/antigravity-gateway/internal/retry"
	"github.com/local/antigravity-gateway/internal/sanitizer"
	"github.com/local/antigravity-gateway/internal/upstream"
)

const maxRequestBodyBytes = 100 << 20 // 100MB，支持长上下文与高分辨率多模态输入

// Server 是网关主对象。
type Server struct {
	cfgMu     sync.RWMutex
	cfg       *config.Config
	mapper    *modelmap.Mapper
	sanitizer *sanitizer.Sanitizer
	pool      *pool.Pool
	upstream  *upstream.Client
	inflight  atomic.Int32
	started   time.Time
}

// SetDumper 打开上游报文落盘。
func (s *Server) SetDumper(d *upstream.Dumper) { s.upstream.SetDumper(d) }

// New 构造网关。
func New(cfg *config.Config, p *pool.Pool) *Server {
	m, err := modelmap.New(cfg.Models)
	if err != nil {
		// 容错：即便某条正则配置异常，也先以空规则启动避免 panic
		m, _ = modelmap.New(config.Models{})
	}
	san, err := sanitizer.New(cfg.PromptSanitizer)
	if err != nil {
		san, _ = sanitizer.New(config.PromptSanitizer{Enabled: cfg.PromptSanitizer.Enabled})
	}
	return &Server{
		cfg:       cfg,
		mapper:    m,
		sanitizer: san,
		pool:      p,
		upstream:  upstream.New(cfg.Upstream),
		started:   time.Now(),
	}
}

func (s *Server) getConfig() *config.Config {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

// ReloadConfig 原子热更新模型映射、提示词清洗规则与运行时配置；若正则非法则返回错误并保留旧配置。
func (s *Server) ReloadConfig(cfg *config.Config) error {
	if cfg == nil {
		return fmt.Errorf("配置不能为空")
	}
	if err := s.mapper.Reload(cfg.Models); err != nil {
		return err
	}
	if err := s.sanitizer.Reload(cfg.PromptSanitizer); err != nil {
		return err
	}
	s.cfgMu.Lock()
	s.cfg = cfg
	s.cfgMu.Unlock()
	return nil
}

// Handler 返回路由。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/v1/models", s.handleModels)
	mux.HandleFunc("/models", s.handleModels)
	mux.HandleFunc("/v1beta/models", s.handleModels)
	mux.HandleFunc("/v1/models/", s.handleGemini)
	mux.HandleFunc("/models/", s.handleGemini)
	mux.HandleFunc("/v1/chat/completions", s.handleOpenAI)
	mux.HandleFunc("/chat/completions", s.handleOpenAI)
	mux.HandleFunc("/v1/responses", s.handleOpenAIResponses)
	mux.HandleFunc("/responses", s.handleOpenAIResponses)
	mux.HandleFunc("/v1/messages", s.handleClaude)
	mux.HandleFunc("/messages", s.handleClaude)
	mux.HandleFunc("/v1/messages/count_tokens", s.handleClaudeCountTokens)
	mux.HandleFunc("/messages/count_tokens", s.handleClaudeCountTokens)
	mux.HandleFunc("/v1/internal/discover", s.handleDiscover)
	mux.HandleFunc("/v1/internal/upstream-models", s.handleUpstreamModels)
	mux.HandleFunc("/v1beta/", s.handleGemini)
	return s.withCommon(mux)
}

func (s *Server) withCommon(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				writeGatewayErrorFor(w, outbound.ProtoGemini, &ir.GatewayError{
					Class: ir.ClassUnknown, HTTP: 500, Message: fmt.Sprintf("网关内部错误: %v", rec),
				})
			}
		}()
		// CORS 支持（兼容浏览器 / Webview 类客户端）
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "*")
		w.Header().Set("Access-Control-Expose-Headers", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// 兼容客户端 URL 重复拼接前缀（如 /v1/v1/messages 或 /v1beta/v1beta/models/...）
		for strings.HasPrefix(r.URL.Path, "/v1/v1/") {
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1")
		}
		for strings.HasPrefix(r.URL.Path, "/v1beta/v1beta/") {
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1beta")
		}

		w.Header().Set("X-Request-Id", fmt.Sprintf("req_%d", time.Now().UnixNano()))
		cfg := s.getConfig()
		if len(cfg.Server.APIKeys) > 0 && !s.authOK(cfg, r) {
			writeGatewayErrorFor(w, outbound.ProtoGemini,
				&ir.GatewayError{Class: ir.ClassAuthFailed, HTTP: 401, Message: "下游鉴权失败"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authOK(cfg *config.Config, r *http.Request) bool {
	key := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if key == "" {
		key = strings.TrimSpace(r.Header.Get("x-api-key"))
	}
	if key == "" {
		key = strings.TrimSpace(r.Header.Get("x-goog-api-key"))
	}
	if key == "" {
		key = strings.TrimSpace(r.URL.Query().Get("key"))
	}
	for _, k := range cfg.Server.APIKeys {
		if k != "" && k == key {
			return true
		}
	}
	return false
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	cfg := s.getConfig()
	accs := s.pool.Accounts()
	active := 0
	for _, a := range accs {
		if a.State == pool.StateActive {
			active++
		}
	}
	writeJSON(w, 200, map[string]any{
		"ok":        true,
		"uptime_s":  int(time.Since(s.started).Seconds()),
		"accounts":  len(accs),
		"active":    active,
		"inflight":  s.inflight.Load(),
		"endpoints": cfg.Upstream.Endpoints,
	})
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	models := s.mapper.List()
	out := make([]map[string]any, 0, len(models))
	for _, m := range models {
		out = append(out, map[string]any{
			"id": m.ID, "object": "model", "owned_by": "antigravity", "upstream": m.Upstream,
		})
	}
	writeJSON(w, 200, map[string]any{"object": "list", "data": out})
}

// ---- 三协议入口 ----

func (s *Server) handleGemini(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	for _, prefix := range []string{"/v1beta/models/", "/v1/models/", "/models/"} {
		if strings.HasPrefix(path, prefix) {
			path = strings.TrimPrefix(path, prefix)
			break
		}
	}
	idx := strings.Index(path, ":")
	if idx < 0 {
		writeGatewayErrorFor(w, outbound.ProtoGemini,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 404, Message: "路径需形如 /v1beta/models/{model}:generateContent"})
		return
	}
	model, method := path[:idx], path[idx+1:]
	stream := method == "streamGenerateContent"

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeGatewayErrorFor(w, outbound.ProtoGemini,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "读取请求体失败"})
		return
	}
	req, gerr := gemini.Decode(model, body)
	if gerr != nil {
		log.Printf("[gemini-decode-err] path=%s len=%d err=%v", r.URL.Path, len(body), gerr)
		writeGatewayError(w, outbound.ProtoGemini, gerr)
		return
	}
	req.Stream = stream
	s.dispatch(w, r, req, outbound.ProtoGemini, body)
}

func (s *Server) handleOpenAI(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeGatewayErrorFor(w, outbound.ProtoOpenAI,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "读取请求体失败"})
		return
	}
	req, gerr := openai.Decode(body)
	if gerr != nil {
		writeGatewayError(w, outbound.ProtoOpenAI, gerr)
		return
	}
	s.dispatch(w, r, req, outbound.ProtoOpenAI, body)
}

func (s *Server) handleOpenAIResponses(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeGatewayErrorFor(w, outbound.ProtoOpenAIResponses,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "读取请求体失败"})
		return
	}
	req, gerr := openai.DecodeResponses(body)
	if gerr != nil {
		writeGatewayError(w, outbound.ProtoOpenAIResponses, gerr)
		return
	}
	s.dispatch(w, r, req, outbound.ProtoOpenAIResponses, body)
}

func (s *Server) handleClaude(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeGatewayErrorFor(w, outbound.ProtoClaude,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "读取请求体失败"})
		return
	}
	req, gerr := claude.Decode(body)
	if gerr != nil {
		writeGatewayError(w, outbound.ProtoClaude, gerr)
		return
	}
	s.dispatch(w, r, req, outbound.ProtoClaude, body)
}

func (s *Server) handleClaudeCountTokens(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeGatewayErrorFor(w, outbound.ProtoClaude,
			&ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "读取请求体失败"})
		return
	}
	req, gerr := claude.DecodeCountTokens(body)
	if gerr != nil {
		writeGatewayError(w, outbound.ProtoClaude, gerr)
		return
	}
	writeJSON(w, 200, map[string]any{
		"input_tokens":   upstream.EstimateRequestTokens(req),
		"local_estimate": true,
	})
}

// dispatch 是三种协议共用的一段流程：映射模型 → 能力校验与默认参数合并 → 编码上游 → 选流式/非流式。
func (s *Server) dispatch(w http.ResponseWriter, r *http.Request, req *ir.Request, proto outbound.Protocol, rawBody []byte) {
	cfg := s.getConfig()

	resolved, gerr := s.mapper.Resolve(req.Model)
	if gerr != nil {
		writeGatewayError(w, proto, gerr)
		return
	}
	if capErr := checkCapabilities(req, resolved.Caps); capErr != nil {
		writeGatewayError(w, proto, capErr)
		return
	}
	applyModelParamDefaults(req, resolved.Params)

	// 显式会话头优先于消息体 metadata
	if hdrSid := strings.TrimSpace(r.Header.Get("X-Session-Id")); hdrSid != "" {
		req.SessionID = hdrSid
	}
	convKey := cache.ConvKey(req.SessionID, req)

	// 工具结果需要带函数名才能映射到上游 functionResponse
	normalizeToolNames(req)

	// L2 字节直通只对 Gemini 同协议成立
	passthrough := proto == outbound.ProtoGemini &&
		cfg.Passthrough.DefaultLevel == "L2" && cfg.Passthrough.AllowL2

	// 为 L1 路径写入稳定的上游 sessionId，提升前缀缓存命中率
	if !passthrough && req.SessionID == "" && convKey != "" {
		req.SessionID = cache.UpstreamSessionID(convKey, "")
	}

	upModel := resolved.Upstream
	upBody, eerr := gemini.Encode(req, upModel, passthrough)
	if eerr != nil {
		writeGatewayError(w, proto, &ir.GatewayError{
			Class: ir.ClassBadRequest, HTTP: 400, Message: "编码上游请求失败", Cause: eerr,
		})
		return
	}
	if cleanedBody, sanitized := s.sanitizer.SanitizeGeminiBody(upBody); sanitized {
		upBody = cleanedBody
		w.Header().Set("X-Prompt-Sanitized", "1")
	}

	sum := sha256.Sum256(rawBody)
	w.Header().Set("X-Request-Hash", hex.EncodeToString(sum[:])[:16])
	w.Header().Set("X-Upstream-Model", upModel)
	w.Header().Set("X-Passthrough-Level", passthroughLevel(passthrough))

	s.inflight.Add(1)
	defer s.inflight.Add(-1)

	if req.Stream {
		s.serveStream(w, r, cfg, req, upModel, upBody, convKey, proto)
		return
	}
	s.serveOnce(w, r, cfg, req, upModel, upBody, convKey, proto)
}

func checkCapabilities(req *ir.Request, caps config.Capabilities) *ir.GatewayError {
	if caps.Tools != nil && !*caps.Tools && len(req.Tools) > 0 {
		return &ir.GatewayError{Class: ir.ClassUnsupported, HTTP: 400, Message: "目标模型不支持工具调用"}
	}
	if caps.JSONMode != nil && !*caps.JSONMode && req.Gen.JSON != nil {
		return &ir.GatewayError{Class: ir.ClassUnsupported, HTTP: 400, Message: "目标模型不支持 JSON 结构化输出"}
	}
	if caps.Vision != nil && !*caps.Vision {
		for _, m := range req.Messages {
			for _, p := range m.Parts {
				if _, ok := p.(ir.ImagePart); ok {
					return &ir.GatewayError{Class: ir.ClassUnsupported, HTTP: 400, Message: "目标模型不支持多模态图片输入"}
				}
			}
		}
	}
	return nil
}

func applyModelParamDefaults(req *ir.Request, params config.ModelParams) {
	if req.Gen.MaxTokens == nil && params.MaxOutputTokens > 0 {
		v := params.MaxOutputTokens
		req.Gen.MaxTokens = &v
	}
	if req.Gen.Temperature == nil && params.Temperature != nil {
		v := *params.Temperature
		req.Gen.Temperature = &v
	}
	if req.Gen.TopP == nil && params.TopP != nil {
		v := *params.TopP
		req.Gen.TopP = &v
	}
	if req.Gen.ThinkingBudget == nil && params.ThinkingBudget != nil {
		v := *params.ThinkingBudget
		req.Gen.ThinkingBudget = &v
	}
}

func passthroughLevel(l2 bool) string {
	if l2 {
		return "L2"
	}
	return "L1"
}

// normalizeToolNames 给 ToolResultPart 补上函数名（Claude 的 tool_result 不带 name）。
func normalizeToolNames(req *ir.Request) {
	nameByID := map[string]string{}
	for _, m := range req.Messages {
		for _, p := range m.Parts {
			if tc, ok := p.(ir.ToolCallPart); ok && tc.ID != "" {
				nameByID[tc.ID] = tc.Name
			}
		}
	}
	for i, m := range req.Messages {
		for j, p := range m.Parts {
			tr, ok := p.(ir.ToolResultPart)
			if !ok {
				continue
			}
			if tr.Name == "" {
				tr.Name = nameByID[tr.CallID]
			}
			if tr.Name == "" {
				tr.Name = "tool"
			}
			req.Messages[i].Parts[j] = tr
		}
	}
}

// ---- 非流式 ----

func (s *Server) serveOnce(w http.ResponseWriter, r *http.Request, cfg *config.Config, req *ir.Request, upModel string, upBody []byte, convKey string, proto outbound.Protocol) {
	ctx := r.Context()
	estTokens := upstream.EstimateRequestTokens(req)
	isThinking := (req.Gen.IncludeThoughts != nil && *req.Gen.IncludeThoughts) ||
		(req.Gen.ThinkingBudget != nil && *req.Gen.ThinkingBudget > 0)
	media := upstream.DetectPayloadMediaKind(upBody, "generateContent")
	firstByteTimeout := upstream.ComputeFirstByteTimeout(cfg.Upstream.FirstByteTimeout, estTokens, isThinking, media)
	retryBudget := retry.Budget(cfg.Upstream.TotalTimeout, cfg.Limits.RetryDeadlineRatio, cfg.Upstream.TotalTimeout)

	var respResult *ir.Response
	outcome := retry.Execute(ctx, cfg.Limits.MaxAttempts, retryBudget, func(attempt int, exclude map[string]struct{}) (*ir.GatewayError, bool) {
		acct, perr := s.pool.PickWait(ctx, convKey, exclude, cfg.Limits.QueueMaxWait)
		if perr != nil {
			return perr, true
		}
		exclude[acct.ID] = struct{}{}
		w.Header().Set("X-Upstream-Account", shortID(acct.ID))
		w.Header().Set("X-Upstream-Attempts", fmt.Sprint(attempt))

		s.pool.Acquire(acct)
		upAcct := upstream.Account{
			ID: acct.ID, Project: acct.Project, SessionID: acct.SessionID, Tier: acct.Tier, Egress: acct.Egress,
		}

		var raw []byte
		var callErr error
		for authTry := 0; authTry < 2; authTry++ {
			token, terr := s.pool.RefreshToken(ctx, acct)
			if terr != nil {
				ge := &ir.GatewayError{Class: ir.ClassAuthExpired, HTTP: 401, Message: "账号凭据刷新失败", Cause: terr}
				s.pool.Release(acct, convKey, 0, ge)
				return ge, false
			}
			raw, callErr = s.upstream.CallWithTimeout(ctx, upAcct, token, upModel, upBody, attempt, firstByteTimeout)
			if callErr != nil {
				ge := asGatewayError(callErr)
				log.Printf("[upstream-err] proto=%s model=%s->%s acct=%s attempt=%d class=%s http=%d retryAfter=%v hardQuota=%v upstream=%s",
					proto, req.Model, upModel, acct.ID, attempt, ge.Class, ge.HTTP, ge.RetryAfter, ge.HardQuota, truncLog(ge.Upstream, 300))
				// 401 时先清空本账号内存 token 缓存并原地强制重刷重试一次
				if ge.Class == ir.ClassAuthExpired && authTry == 0 && s.pool.InvalidateToken(acct) {
					continue
				}
				s.pool.Release(acct, convKey, 0, ge)
				return ge, false
			}
			break
		}

		resp, rerr := upstream.NonStreamResult(raw)
		if rerr != nil {
			ge := asGatewayError(rerr)
			if _, ok := rerr.(*ir.GatewayError); !ok {
				ge = &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "上游响应解析失败", Cause: rerr}
			}
			s.pool.Release(acct, convKey, 0, ge)
			return ge, false
		}
		// 空回复检测（参考 Antigravity-Manager）：无任何内容且非安全拦截时视为可换号重试的空回复
		if len(resp.Parts) == 0 && resp.StopReason != ir.StopSafety {
			ge := &ir.GatewayError{Class: ir.ClassEmptyReply, HTTP: 502, Message: "上游返回空回复"}
			s.pool.Release(acct, convKey, resp.Usage.TotalTokens, ge)
			return ge, false
		}

		s.pool.Release(acct, convKey, resp.Usage.TotalTokens, nil)
		respResult = resp
		return nil, true
	}, nil)

	if outcome.Err == nil && respResult != nil {
		w.Header().Set("X-Cache-Hit", cacheStatus(respResult.Usage))
		w.Header().Set("X-Cached-Tokens", fmt.Sprint(respResult.Usage.CachedTokens))
		writeJSON(w, 200, renderNonStream(proto, respResult, req.Model))
		return
	}

	lastErr := outcome.Err
	if lastErr == nil {
		lastErr = &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "上游调用失败"}
	}
	s.setRetryAfterIfNeeded(w, lastErr)
	writeGatewayError(w, proto, lastErr)
}

func renderNonStream(proto outbound.Protocol, resp *ir.Response, model string) any {
	switch proto {
	case outbound.ProtoOpenAI:
		return openai.RenderResponse(resp, model)
	case outbound.ProtoOpenAIResponses:
		return openai.RenderResponses(resp, model)
	case outbound.ProtoClaude:
		return claude.RenderResponse(resp, model)
	default:
		return geminiResponseJSON(resp)
	}
}

func geminiResponseJSON(r *ir.Response) map[string]any {
	parts := make([]map[string]any, 0, len(r.Parts))
	for _, p := range r.Parts {
		switch v := p.(type) {
		case ir.TextPart:
			parts = append(parts, map[string]any{"text": v.Text})
		case ir.ThinkingPart:
			part := map[string]any{"text": v.Text, "thought": true}
			if len(v.Signature) > 0 {
				part["thoughtSignature"] = base64.StdEncoding.EncodeToString(v.Signature)
			}
			parts = append(parts, part)
		case ir.ToolCallPart:
			var args any = map[string]any{}
			if len(v.Args) > 0 {
				_ = json.Unmarshal(v.Args, &args)
			}
			fc := map[string]any{"name": v.Name, "args": args}
			if v.ID != "" {
				fc["id"] = v.ID
			}
			parts = append(parts, map[string]any{"functionCall": fc})
		case ir.ImagePart:
			parts = append(parts, map[string]any{
				"inlineData": map[string]any{
					"mimeType": v.MimeType,
					"data":     base64.StdEncoding.EncodeToString(v.Data),
				},
			})
		}
	}
	return map[string]any{
		"candidates": []map[string]any{{
			"content":      map[string]any{"role": "model", "parts": parts},
			"finishReason": geminiFinishOf(r.StopReason),
			"index":        0,
		}},
		"usageMetadata": map[string]any{
			"promptTokenCount":        r.Usage.PromptTokens,
			"candidatesTokenCount":    r.Usage.CompletionTokens,
			"totalTokenCount":         r.Usage.TotalTokens,
			"cachedContentTokenCount": r.Usage.CachedTokens,
		},
		"modelVersion": r.Model,
		"responseId":   r.ID,
	}
}

func geminiFinishOf(r ir.StopReason) string {
	switch r {
	case ir.StopMaxTokens:
		return "MAX_TOKENS"
	case ir.StopSafety:
		return "SAFETY"
	}
	return "STOP"
}

// ---- 流式（首字节探测 + 首字节后禁止换号）----

type peekResult struct {
	events []ir.StreamEvent
	usage  ir.Usage
	err    *ir.GatewayError
}

// peekFirstRealEvent 在向客户端写出 HTTP 200 与首帧之前，先读取上游首个真实数据事件
//（参考 Antigravity-Manager stream_peek.rs）。
// 若首包前遇到空流（EOF）、流内错误帧或传输错误，返回可判定的 GatewayError 供外层换号重试。
func peekFirstRealEvent(ctx context.Context, parser *upstream.StreamParser, firstByteTimeout time.Duration) peekResult {
	type step struct {
		ev  ir.StreamEvent
		err error
	}
	var collected []ir.StreamEvent
	var usage ir.Usage

	deadline := time.Now().Add(firstByteTimeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return peekResult{err: &ir.GatewayError{Class: ir.ClassTimeout, HTTP: 504, Message: "等待上游首字节超时"}}
		}
		ch := make(chan step, 1)
		go func() {
			ev, err := parser.Next()
			ch <- step{ev: ev, err: err}
		}()

		var res step
		select {
		case res = <-ch:
		case <-ctx.Done():
			return peekResult{err: &ir.GatewayError{Class: ir.ClassClientGone, HTTP: 499, Message: "客户端已断开"}}
		case <-time.After(remaining):
			return peekResult{err: &ir.GatewayError{Class: ir.ClassTimeout, HTTP: 504, Message: "等待上游首字节超时"}}
		}

		if res.err == io.EOF {
			if len(collected) == 0 {
				return peekResult{err: &ir.GatewayError{Class: ir.ClassEmptyReply, HTTP: 502, Message: "上游流返回空回复"}}
			}
			return peekResult{events: collected, usage: usage}
		}
		if res.err != nil {
			return peekResult{err: upstream.ClassifyTransport(res.err)}
		}

		switch e := res.ev.(type) {
		case ir.EvUsage:
			usage = e.Usage
			continue
		case ir.EvError:
			return peekResult{err: e.Err}
		case ir.EvEnd:
			if len(collected) == 0 {
				return peekResult{err: &ir.GatewayError{Class: ir.ClassEmptyReply, HTTP: 502, Message: "上游流提前结束（空回复）"}}
			}
			return peekResult{events: collected, usage: usage}
		case ir.EvStop:
			if len(collected) == 0 && e.Reason != ir.StopSafety {
				return peekResult{err: &ir.GatewayError{Class: ir.ClassEmptyReply, HTTP: 502, Message: "上游流无内容即结束（空回复）"}}
			}
			collected = append(collected, e)
			return peekResult{events: collected, usage: usage}
		default:
			collected = append(collected, res.ev)
			return peekResult{events: collected, usage: usage}
		}
	}
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request, cfg *config.Config, req *ir.Request, upModel string, upBody []byte, convKey string, proto outbound.Protocol) {
	ctx := r.Context()
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeGatewayError(w, proto, &ir.GatewayError{Class: ir.ClassUnknown, HTTP: 500, Message: "服务器不支持流式输出"})
		return
	}

	estTokens := upstream.EstimateRequestTokens(req)
	isThinking := (req.Gen.IncludeThoughts != nil && *req.Gen.IncludeThoughts) ||
		(req.Gen.ThinkingBudget != nil && *req.Gen.ThinkingBudget > 0)
	media := upstream.DetectPayloadMediaKind(upBody, "streamGenerateContent")
	firstByteTimeout := upstream.ComputeFirstByteTimeout(cfg.Upstream.FirstByteTimeout, estTokens, isThinking, media)
	retryBudget := retry.Budget(cfg.Upstream.TotalTimeout, cfg.Limits.RetryDeadlineRatio, cfg.Upstream.TotalTimeout)

	var (
		chosenAcct   *pool.Account
		chosenBody   io.ReadCloser
		chosenParser *upstream.StreamParser
		chosenCancel context.CancelFunc
		peeked       peekResult
	)

	outcome := retry.Execute(ctx, cfg.Limits.MaxAttempts, retryBudget, func(attempt int, exclude map[string]struct{}) (*ir.GatewayError, bool) {
		acct, perr := s.pool.PickWait(ctx, convKey, exclude, cfg.Limits.QueueMaxWait)
		if perr != nil {
			return perr, true
		}
		exclude[acct.ID] = struct{}{}

		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		s.pool.Acquire(acct)
		w.Header().Set("X-Upstream-Account", shortID(acct.ID))
		w.Header().Set("X-Upstream-Attempts", fmt.Sprint(attempt))

		upAcct := upstream.Account{
			ID: acct.ID, Project: acct.Project, SessionID: acct.SessionID, Tier: acct.Tier, Egress: acct.Egress,
		}
		var body io.ReadCloser
		var oerr error
		for authTry := 0; authTry < 2; authTry++ {
			token, terr := s.pool.RefreshToken(ctx, acct)
			if terr != nil {
				cancelAttempt()
				ge := &ir.GatewayError{Class: ir.ClassAuthExpired, HTTP: 401, Message: "账号凭据刷新失败", Cause: terr}
				s.pool.Release(acct, convKey, 0, ge)
				return ge, false
			}
			body, oerr = s.upstream.OpenStreamWithTimeout(attemptCtx, upAcct, token, upModel, upBody, attempt, proto == outbound.ProtoClaude, proto != outbound.ProtoGemini, firstByteTimeout)
			if oerr != nil {
				ge := asGatewayError(oerr)
				log.Printf("[upstream-err] proto=%s stream=true model=%s->%s acct=%s attempt=%d class=%s http=%d retryAfter=%v hardQuota=%v upstream=%s",
					proto, req.Model, upModel, acct.ID, attempt, ge.Class, ge.HTTP, ge.RetryAfter, ge.HardQuota, truncLog(ge.Upstream, 300))
				if ge.Class == ir.ClassAuthExpired && authTry == 0 && s.pool.InvalidateToken(acct) {
					continue
				}
				cancelAttempt()
				s.pool.Release(acct, convKey, 0, ge)
				return ge, false
			}
			break
		}

		// ===== 首字节前探测：空回复 / 首帧错误 / 首字节前断流仍可换号重试 =====
		parser := upstream.NewStreamParser(body)
		pr := peekFirstRealEvent(attemptCtx, parser, firstByteTimeout)
		if pr.err != nil {
			cancelAttempt()
			body.Close()
			s.pool.Release(acct, convKey, pr.usage.TotalTokens, pr.err)
			return pr.err, false
		}

		chosenAcct = acct
		chosenBody = body
		chosenParser = parser
		chosenCancel = cancelAttempt
		peeked = pr
		return nil, true
	}, nil)

	if outcome.Err != nil || chosenBody == nil {
		lastErr := outcome.Err
		if lastErr == nil {
			lastErr = &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "上游调用失败"}
		}
		s.setRetryAfterIfNeeded(w, lastErr)
		writeGatewayError(w, proto, lastErr)
		return
	}

	// ===== 首字节已经拿到，从这里开始禁止换号重试 =====
	w.Header().Set("Trailer", "X-Cache-Hit, X-Cached-Tokens, X-Usage-Total, X-Stream-Interrupted")
	writer := outbound.New(proto, w, flusher, req.Model)
	_ = writer.Start("msg_"+shortID(chosenAcct.ID), req.Model)

	usage := peeked.usage
	if usage.TotalTokens > 0 {
		writer.SetUsage(usage)
	}
	var streamErr *ir.GatewayError
	interrupted := false

	// 先写出探测阶段拿到的首个事件
	for _, ev := range peeked.events {
		if err := writer.Event(ev); err != nil {
			chosenCancel()
			chosenBody.Close()
			s.pool.Release(chosenAcct, convKey, usage.TotalTokens, &ir.GatewayError{Class: ir.ClassClientGone})
			return
		}
	}

	// 空闲看门狗：上游挂住不动时及时掐断，避免请求悬到 total_timeout
	var lastActivity atomic.Int64
	lastActivity.Store(time.Now().UnixNano())
	watchDone := make(chan struct{})
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if cfg.Upstream.IdleTimeout > 0 && time.Since(time.Unix(0, lastActivity.Load())) > cfg.Upstream.IdleTimeout {
					chosenCancel()
					return
				}
			case <-watchDone:
				return
			}
		}
	}()

	for {
		ev, perr := chosenParser.Next()
		lastActivity.Store(time.Now().UnixNano())
		if perr == io.EOF {
			break
		}
		if perr != nil {
			streamErr = upstream.ClassifyTransport(perr)
			_ = writer.Event(ir.EvError{Err: streamErr})
			interrupted = true
			break
		}
		if e, ok := ev.(ir.EvUsage); ok {
			usage = e.Usage
			writer.SetUsage(e.Usage)
			continue
		}
		if err := writer.Event(ev); err != nil {
			close(watchDone)
			chosenCancel()
			chosenBody.Close()
			s.pool.Release(chosenAcct, convKey, usage.TotalTokens, &ir.GatewayError{Class: ir.ClassClientGone})
			return
		}
		if ee, ok := ev.(ir.EvError); ok {
			streamErr = ee.Err
		}
	}

	close(watchDone)
	chosenCancel()
	chosenBody.Close()
	_ = writer.Close()

	s.pool.Release(chosenAcct, convKey, usage.TotalTokens, streamErr)
	w.Header().Set("X-Cache-Hit", cacheStatus(usage))
	w.Header().Set("X-Cached-Tokens", fmt.Sprint(usage.CachedTokens))
	w.Header().Set("X-Usage-Total", fmt.Sprint(usage.TotalTokens))
	if interrupted {
		w.Header().Set("X-Stream-Interrupted", "1")
	}
}

func (s *Server) setRetryAfterIfNeeded(w http.ResponseWriter, ge *ir.GatewayError) {
	if ge == nil {
		return
	}
	if ge.Class == ir.ClassPoolExhausted || ge.Class == ir.ClassQuota {
		sec := int(math.Ceil(ge.RetryAfter.Seconds()))
		if sec <= 0 {
			sec = int(math.Ceil(s.pool.NextRetryAfter(nil).Seconds()))
		}
		if sec < 1 {
			sec = 2
		}
		w.Header().Set("Retry-After", fmt.Sprint(sec))
	}
}

// ---- 工具函数 ----

func truncLog(s string, n int) string {
	s = strings.ReplaceAll(strings.ReplaceAll(s, "\r", " "), "\n", " ")
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func shortID(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:8]
}

func cacheStatus(u ir.Usage) string {
	if u.CachedTokens > 0 {
		return "prefix"
	}
	return "none"
}

func asGatewayError(err error) *ir.GatewayError {
	if err == nil {
		return nil
	}
	if ge, ok := err.(*ir.GatewayError); ok {
		return ge
	}
	return upstream.ClassifyTransport(err)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeGatewayError 按入站协议渲染错误体。
func writeGatewayError(w http.ResponseWriter, proto outbound.Protocol, err error) {
	ge := asGatewayError(err)
	status := ge.HTTP
	if status == 0 {
		status = 500
	}
	if proto == outbound.ProtoClaude {
		status = claude.HTTPStatus(ge.Class, status)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(claude.RenderError(status, ge.Class, ge.Message))
		return
	}
	if proto == outbound.ProtoOpenAI || proto == outbound.ProtoOpenAIResponses {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(openai.RenderError(status, ge.Class, ge.Message))
		return
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"code": status, "message": ge.Message, "status": strings.ToUpper(string(ge.Class)),
		},
	})
}

func writeGatewayErrorFor(w http.ResponseWriter, proto outbound.Protocol, ge *ir.GatewayError) {
	writeGatewayError(w, proto, ge)
}

// handleDiscover 触发一次账号项目发现（loadCodeAssist + onboardUser）。
func (s *Server) handleDiscover(w http.ResponseWriter, r *http.Request) {
	created, failed, err := s.upstream.DiscoverProjects(r.Context(), s.pool.AccountLikes())
	if err != nil {
		writeGatewayError(w, outbound.ProtoGemini, err)
		return
	}
	writeJSON(w, 200, map[string]any{"discovered": created, "failed": failed})
}

// handleUpstreamModels 拉取账号当前真实可用上游模型与配额摘要（fetchAvailableModels）。
func (s *Server) handleUpstreamModels(w http.ResponseWriter, r *http.Request) {
	acct, perr := s.pool.Pick("", nil)
	if perr != nil {
		s.setRetryAfterIfNeeded(w, perr)
		writeGatewayError(w, outbound.ProtoGemini, perr)
		return
	}
	token, terr := s.pool.RefreshToken(r.Context(), acct)
	if terr != nil {
		writeGatewayError(w, outbound.ProtoGemini, terr)
		return
	}
	res, err := s.upstream.FetchAvailableModels(r.Context(), token, acct.Egress, acct.Project)
	if err != nil {
		writeGatewayError(w, outbound.ProtoGemini, err)
		return
	}
	writeJSON(w, 200, res)
}

// Discover 供 main 在启动时调用。
func (s *Server) Discover(ctx context.Context) (int, int, error) {
	return s.upstream.DiscoverProjects(ctx, s.pool.AccountLikes())
}
