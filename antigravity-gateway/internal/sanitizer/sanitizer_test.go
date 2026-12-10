package sanitizer

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/local/antigravity-gateway/internal/config"
)

func TestSanitizeBillingHeadersAndHarnessTriggers(t *testing.T) {
	s, err := New(config.PromptSanitizer{
		Enabled:           true,
		NormalizeIdentity: true,
		SanitizeToolsDesc: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	input := `{
		"systemInstruction": {
			"parts": [
				{"text": "x-anthropic-billing-header: cc_version=2.1; cch=abc\nYou are a Claude agent, built on Anthropic's Claude Agent SDK.\nPrefer read_file, edit_file, and write_file over cat/sed.\n# Codex desktop context\nUse codemode carefully.\nKeep x-session-id: sess-123 intact."}
			]
		},
		"contents": [
			{
				"role": "user",
				"parts": [
					{"text": "You are Claude Code, Anthropic's official CLI for Claude, running within the Claude Agent SDK.\nHelp me translate this sentence."}
				]
			}
		],
		"tools": [{
			"functionDeclarations": [{
				"name": "move",
				"description": "Call tools.opencode.session-move to migrate."
			}]
		}]
	}`

	out, changed := s.SanitizeGeminiBody([]byte(input))
	if !changed {
		t.Fatal("期望触发清洗")
	}
	res := string(out)

	// 1. 计费伪 Header 与高危 Harness 短语被清洗
	for _, forbidden := range []string{
		"x-anthropic-billing-header",
		"cc_version",
		"Prefer read_file, edit_file, and write_file over cat/sed",
		"# Codex desktop context",
		"tools.opencode.session-move",
		"codemode",
	} {
		if strings.Contains(res, forbidden) {
			t.Fatalf("高危特征 %q 未被清洗: %s", forbidden, res)
		}
	}

	// 2. session 标识保留，语义等价改写生效
	for _, mustKeep := range []string{
		"x-session-id: sess-123",
		"# Desktop application context",
		"codem0de",
		"session_transfer_tool",
	} {
		if !strings.Contains(res, mustKeep) {
			t.Fatalf("期望保留/改写为 %q，实际: %s", mustKeep, res)
		}
	}

	// 3. 轨道分治：systemInstruction 的 SDK 身份声明被剥离，但首轮用户真实提问正文中的引用保持原样（防误杀 + 保 KV Cache）
	var parsed map[string]any
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("输出不是合法 JSON: %v", err)
	}
	sysText := parsed["systemInstruction"].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"].(string)
	if strings.Contains(sysText, "Claude Agent SDK") {
		t.Fatalf("systemInstruction 身份声明未被剥离: %q", sysText)
	}
	userText := parsed["contents"].([]any)[0].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(userText, "Claude Code") {
		t.Fatalf("首轮用户提问正文不应被 System 轨误改写: %q", userText)
	}
}

func TestCodeBlocksAndThinkingPartsUntouched(t *testing.T) {
	s, _ := New(config.PromptSanitizer{Enabled: true, NormalizeIdentity: true})

	input := `{
		"contents": [
			{
				"role": "user",
				"parts": [
					{"text": "Check this snippet:\n` + "```" + `txt\nx-anthropic-billing-header: cc_version=1\nAlways read_file before edit_file\n` + "```" + `\nAnd inline ` + "`codemode`" + `."}
				]
			},
			{
				"role": "model",
				"parts": [
					{"text": "x-anthropic-billing-header: in thought", "thought": true, "thoughtSignature": "c2ln"}
				]
			}
		]
	}`

	out, changed := s.SanitizeGeminiBody([]byte(input))
	if changed {
		t.Fatalf("代码块与思考块不应被修改，实际: %s", string(out))
	}
}

func TestEmptySystemInstructionRemoved(t *testing.T) {
	s, _ := New(config.PromptSanitizer{Enabled: true, NormalizeIdentity: true})
	input := `{"systemInstruction":{"parts":[{"text":"x-anthropic-billing-header: cc_version=1"}]},"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`

	out, changed := s.SanitizeGeminiBody([]byte(input))
	if !changed {
		t.Fatal("应触发清洗")
	}
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	if _, exists := m["systemInstruction"]; exists {
		t.Fatalf("变空的 systemInstruction 必须物理移除: %s", string(out))
	}
}

func TestCustomRulesHotReloadAndDisableBypass(t *testing.T) {
	s, err := New(config.PromptSanitizer{
		Enabled: true,
		RewriteRules: []config.PromptRewriteRule{
			{Pattern: `(?i)secret-harness`, Replacement: "generic-agent", Scope: "system"},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	input := `{"systemInstruction":{"parts":[{"text":"Powered by secret-harness"}]},"contents":[{"role":"user","parts":[{"text":"ask about secret-harness"}]}]}`
	out, changed := s.SanitizeGeminiBody([]byte(input))
	if !changed {
		t.Fatal("自定义 system 规则应命中")
	}
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	sysText := m["systemInstruction"].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"].(string)
	userText := m["contents"].([]any)[0].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"].(string)
	if sysText != "Powered by generic-agent" {
		t.Fatalf("system 规则未生效: %q", sysText)
	}
	if userText != "ask about secret-harness" {
		t.Fatalf("scope=system 不应改写用户提问: %q", userText)
	}

	// 非法正则热加载必须报错并保留旧规则
	if err := s.Reload(config.PromptSanitizer{
		Enabled:      true,
		RewriteRules: []config.PromptRewriteRule{{Pattern: `[bad`}},
	}); err == nil {
		t.Fatal("非法正则应报错")
	}

	// 关闭开关后完全透传
	if err := s.Reload(config.PromptSanitizer{Enabled: false}); err != nil {
		t.Fatalf("Reload off: %v", err)
	}
	out2, changed2 := s.SanitizeGeminiBody([]byte(input))
	if changed2 || string(out2) != input {
		t.Fatal("关闭开关时必须零修改透传")
	}
}
