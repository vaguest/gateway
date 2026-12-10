package modelmap

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
)

func TestResolveAliasRegexCanonicalAndNotFound(t *testing.T) {
	m, err := New(config.Models{
		Defaults: config.ModelParams{MaxOutputTokens: 4096},
		Entries: []config.ModelEntry{
			{Alias: []string{"gpt-4o", "gemini-3-flash"}, Upstream: "gemini-3-flash"},
			{Alias: []string{"claude-sonnet-4-5"}, Upstream: "claude-sonnet-5-5-medium"},
		},
		PatternRules: []config.PatternRule{
			{Regex: `^gemini-3\.(\d+)-custom$`, Upstream: `gemini-3.$1-flash-lite`},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 1. 精确别名
	res, gerr := m.Resolve("gpt-4o")
	if gerr != nil || res.Upstream != "gemini-3-flash" {
		t.Fatalf("精确别名失败: res=%+v err=%v", res, gerr)
	}
	if res.Params.MaxOutputTokens != 4096 {
		t.Fatalf("默认参数未合并: %+v", res.Params)
	}

	// 2. 规范化别名（anthropic/ 前缀 + 点号版本 + [1m] 上下文后缀）
	res, gerr = m.Resolve("anthropic/claude-sonnet-4.5[1m]")
	if gerr != nil || res.Upstream != "claude-sonnet-5-5-medium" {
		t.Fatalf("规范化别名失败: res=%+v err=%v", res, gerr)
	}

	// 3. 正则兜底（含捕获组替换）
	res, gerr = m.Resolve("gemini-3.5-custom")
	if gerr != nil || res.Upstream != "gemini-3.5-flash-lite" {
		t.Fatalf("正则兜底失败: res=%+v err=%v", res, gerr)
	}

	// 4. 未命中必须 404
	_, gerr = m.Resolve("totally-unknown-model")
	if gerr == nil || gerr.HTTP != 404 {
		t.Fatalf("未命中应返回 404，实际: %v", gerr)
	}
}

func TestReloadAndInvalidRegexRollback(t *testing.T) {
	m, err := New(config.Models{
		Entries: []config.ModelEntry{{Alias: []string{"a"}, Upstream: "up-a"}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 非法正则应拒绝切换，保留旧快照
	if err := m.Reload(config.Models{
		PatternRules: []config.PatternRule{{Regex: `[invalid`, Upstream: "x"}},
	}); err == nil {
		t.Fatal("非法正则应报错")
	}
	if res, gerr := m.Resolve("a"); gerr != nil || res.Upstream != "up-a" {
		t.Fatalf("失败重载不应破坏旧快照: res=%+v err=%v", res, gerr)
	}

	// 合法重载立即生效
	if err := m.Reload(config.Models{
		Entries: []config.ModelEntry{{Alias: []string{"b"}, Upstream: "up-b"}},
	}); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if res, gerr := m.Resolve("b"); gerr != nil || res.Upstream != "up-b" {
		t.Fatalf("重载后新模型未生效: res=%+v err=%v", res, gerr)
	}
	if _, gerr := m.Resolve("a"); gerr == nil || gerr.HTTP != 404 {
		t.Fatalf("重载后旧模型应失效: %v", gerr)
	}
}

func TestWatchConfigFileHotReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gateway.yaml")
	if err := os.WriteFile(path, []byte("models:\n  entries:\n    - alias: [\"m1\"]\n      upstream: \"u1\"\n"), 0o600); err != nil {
		t.Fatalf("write initial: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reloaded := make(chan *config.Config, 1)
	go WatchConfigFile(ctx, path, 20*time.Millisecond, func(c *config.Config) {
		select {
		case reloaded <- c:
		default:
		}
	})

	time.Sleep(40 * time.Millisecond)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte("models:\n  entries:\n    - alias: [\"m2\"]\n      upstream: \"u2\"\n"), 0o600); err != nil {
		t.Fatalf("write updated: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("rename updated: %v", err)
	}

	select {
	case c := <-reloaded:
		if len(c.Models.Entries) != 1 || c.Models.Entries[0].Upstream != "u2" {
			t.Fatalf("热加载内容不符: %+v", c.Models.Entries)
		}
	case <-time.After(time.Second):
		t.Fatal("超时未触发配置文件热加载")
	}
}

func TestProductionGatewayYAMLConfig(t *testing.T) {
	cfg, err := config.Load("../../config/gateway.yaml")
	if err != nil {
		t.Fatalf("加载 gateway.yaml 失败: %v", err)
	}
	m, err := New(cfg.Models)
	if err != nil {
		t.Fatalf("编译 gateway.yaml 模型映射失败: %v", err)
	}
	cases := map[string]string{
		"gpt-4o":                     "gemini-4-neon-medium",
		"gpt-4o-mini":                "gemini-3.8-flash-tiered",
		"claude-sonnet-4-5":          "claude-sonnet-5-5-medium",
		"claude-sonnet-4-5-20250929": "claude-sonnet-5-5-medium",
		"claude-haiku-4-5-20251001":  "claude-sonnet-5-5-low",
		"gemini-4-neon-high":         "gemini-4-neon-high",
		"gemini-3-flash":             "gemini-3-flash",
		"gemini-3.1-flash-image":     "gemini-3.1-flash-image",
	}
	for in, want := range cases {
		res, gerr := m.Resolve(in)
		if gerr != nil || res.Upstream != want {
			t.Fatalf("model=%q: 期望 %q，实际 res=%+v err=%v", in, want, res, gerr)
		}
	}
	if _, gerr := m.Resolve("not-a-real-model"); gerr == nil || gerr.HTTP != 404 {
		t.Fatalf("未知模型应返回 404，实际 %v", gerr)
	}
}
