package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/ir"
	"github.com/local/antigravity-gateway/internal/pool"
	"github.com/local/antigravity-gateway/internal/sanitizer"
	"github.com/local/antigravity-gateway/internal/upstream"
)

func main() {
	var (
		cfgPath  = flag.String("config", "config/gateway.yaml", "配置文件路径")
		acctPath = flag.String("accounts", "config/accounts.json", "账号文件路径")
		model    = flag.String("model", "gemini-3-flash", "测试用的上游模型名")
		tlsFP    = flag.String("tls", "", "覆盖 tls_fingerprint (chrome|none)")
		replay   = flag.String("replay", "", "重放 -dump 生成的 *-req.http 文件（先经 Sanitizer 清洗）")
		timeout  = flag.Duration("timeout", 45*time.Second, "单步超时")
	)
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatalf("加载配置失败: %v", err)
	}
	if *tlsFP != "" {
		cfg.Upstream.TLSFingerprint = *tlsFP
	}
	accs, err := pool.LoadAccounts(*acctPath)
	if err != nil {
		fatalf("加载账号失败: %v", err)
	}
	p := pool.NewPool(pool.DefaultPoolConfig(), accs)
	acct := p.Accounts()[0]

	fmt.Printf("== 配置摘要 ==\nendpoints=%v\ntls_fingerprint=%s\naccount=%s project=%s egress=%q\n\n",
		cfg.Upstream.Endpoints, cfg.Upstream.TLSFingerprint, acct.ID, acct.Project, acct.Egress)

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	// 1. OAuth 刷新
	t0 := time.Now()
	token, err := p.RefreshToken(ctx, acct)
	if err != nil {
		fatalf("[1/4 OAuth] 失败: %v", err)
	}
	fmt.Printf("[1/4 OAuth] OK (%v, token_len=%d)\n", time.Since(t0).Round(time.Millisecond), len(token))

	client := upstream.New(cfg.Upstream)

	// 2. loadCodeAssist
	t0 = time.Now()
	proj, tier, err := client.LoadCodeAssist(ctx, token)
	if err != nil {
		fmt.Printf("[2/4 loadCodeAssist] WARN: %v\n", err)
	} else {
		fmt.Printf("[2/4 loadCodeAssist] OK (%v) project=%q tier=%q\n", time.Since(t0).Round(time.Millisecond), proj, tier)
		if proj != "" && acct.Project == "" {
			acct.Project = proj
		}
	}

	// 3. fetchAvailableModels
	t0 = time.Now()
	modelsRes, err := client.FetchAvailableModels(ctx, token, acct.Egress, acct.Project)
	if err != nil {
		fmt.Printf("[3/4 fetchAvailableModels] WARN: %v\n", err)
	} else {
		ids := make([]string, 0, len(modelsRes.Models))
		for id := range modelsRes.Models {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		fmt.Printf("[3/4 fetchAvailableModels] OK (%v) count=%d models=%v\n",
			time.Since(t0).Round(time.Millisecond), len(ids), ids)
	}

	upAcct := upstream.Account{
		ID:        acct.ID,
		Project:   acct.Project,
		SessionID: acct.SessionID,
		Tier:      acct.Tier,
		Egress:    acct.Egress,
	}
	reqBody, _ := json.Marshal(map[string]any{
		"contents": []map[string]any{{
			"role":  "user",
			"parts": []map[string]any{{"text": "Reply with exactly: PONG"}},
		}},
		"generationConfig": map[string]any{"maxOutputTokens": 64},
	})
	if *replay != "" {
		rawDump, rerr := os.ReadFile(*replay)
		if rerr != nil {
			fatalf("读取 replay 文件失败: %v", rerr)
		}
		parts := strings.SplitN(string(rawDump), "\r\n\r\n", 2)
		if len(parts) < 2 {
			parts = strings.SplitN(string(rawDump), "\n\n", 2)
		}
		var env struct {
			Model   string          `json:"model"`
			Request json.RawMessage `json:"request"`
		}
		if err := json.Unmarshal([]byte(parts[len(parts)-1]), &env); err != nil {
			fatalf("解析 replay 信封失败: %v", err)
		}
		san, err := sanitizer.New(cfg.PromptSanitizer)
		if err != nil {
			fatalf("初始化 sanitizer 失败: %v", err)
		}
		cleaned, changed := san.SanitizeGeminiBody(env.Request)
		fmt.Printf("[replay] file=%s model=%s sanitized=%v orig_len=%d clean_len=%d\n",
			*replay, env.Model, changed, len(env.Request), len(cleaned))
		reqBody = cleaned
		if env.Model != "" {
			*model = env.Model
		}
	}

	// 4A. 非流式 generateContent
	t0 = time.Now()
	raw, err := client.Call(ctx, upAcct, token, *model, reqBody, 1)
	if err != nil {
		fmt.Printf("[4A/4 generateContent 非流式] FAIL (%v): %v\n", time.Since(t0).Round(time.Millisecond), err)
	} else {
		resp, perr := upstream.NonStreamResult(raw)
		if perr != nil {
			fmt.Printf("[4A/4 generateContent 非流式] PARSE FAIL: %v\n", perr)
		} else {
			fmt.Printf("[4A/4 generateContent 非流式] OK (%v) text=%q stop=%s usage=%+v\n",
				time.Since(t0).Round(time.Millisecond), joinText(resp.Parts), resp.StopReason, resp.Usage)
		}
	}

	// 4B. 流式 streamGenerateContent?alt=sse
	t0 = time.Now()
	streamBody, err := client.OpenStream(ctx, upAcct, token, *model, reqBody, 1, false, false)
	if err != nil {
		fmt.Printf("[4B/4 streamGenerateContent 流式] FAIL (%v): %v\n", time.Since(t0).Round(time.Millisecond), err)
		os.Exit(1)
	}
	defer streamBody.Close()

	parser := upstream.NewStreamParser(streamBody)
	var sb strings.Builder
	var usage ir.Usage
	var stop ir.StopReason
	var ttft time.Duration
	for {
		ev, perr := parser.Next()
		if perr == io.EOF {
			break
		}
		if perr != nil {
			fatalf("[4B/4 streamGenerateContent 流式] READ FAIL: %v", perr)
		}
		if ttft == 0 {
			ttft = time.Since(t0)
		}
		switch e := ev.(type) {
		case ir.EvDelta:
			if tp, ok := e.Part.(ir.TextPart); ok {
				sb.WriteString(tp.Text)
			}
		case ir.EvUsage:
			usage = e.Usage
		case ir.EvStop:
			stop = e.Reason
		case ir.EvError:
			fatalf("[4B/4 streamGenerateContent 流式] UPSTREAM ERROR: %v", e.Err)
		}
	}
	fmt.Printf("[4B/4 streamGenerateContent 流式] OK (ttft=%v total=%v) text=%q stop=%s usage=%+v\n",
		ttft.Round(time.Millisecond), time.Since(t0).Round(time.Millisecond), sb.String(), stop, usage)
}

func joinText(parts []ir.ContentPart) string {
	var sb strings.Builder
	for _, p := range parts {
		if tp, ok := p.(ir.TextPart); ok {
			sb.WriteString(tp.Text)
		}
	}
	return sb.String()
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
