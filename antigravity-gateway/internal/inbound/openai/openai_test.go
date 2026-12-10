package openai

import (
	"strings"
	"testing"

	"github.com/local/antigravity-gateway/internal/ir"
)

func TestDecodeSystemAndTools(t *testing.T) {
	body := `{
	  "model":"gpt-4o",
	  "messages":[
	    {"role":"system","content":"be nice"},
	    {"role":"user","content":[{"type":"text","text":"北京天气"}]},
	    {"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Beijing\"}"}}]},
	    {"role":"tool","tool_call_id":"call_1","content":"{\"temp\":20}"}
	  ],
	  "tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}]
	}`
	req, err := Decode([]byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(req.System) != 1 {
		t.Fatalf("system 提取失败: %d", len(req.System))
	}
	if len(req.Messages) != 3 {
		t.Fatalf("消息数错误: %d", len(req.Messages))
	}
	asst := req.Messages[1]
	if asst.Role != ir.RoleAssistant {
		t.Fatalf("角色错误: %v", asst.Role)
	}
	tc, ok := asst.Parts[0].(ir.ToolCallPart)
	if !ok || tc.Name != "get_weather" {
		t.Fatalf("tool_call 解析失败: %+v", asst.Parts[0])
	}
	if !strings.Contains(string(tc.Args), "Beijing") {
		t.Fatalf("参数未保留原始字节: %s", tc.Args)
	}
	tr, ok := req.Messages[2].Parts[0].(ir.ToolResultPart)
	if !ok || tr.CallID != "call_1" {
		t.Fatalf("tool 结果解析失败: %+v", req.Messages[2].Parts[0])
	}
	if len(req.Tools) != 1 || req.Tools[0].Name != "get_weather" {
		t.Fatalf("工具定义解析失败")
	}
}

func TestDecodeImageDataURL(t *testing.T) {
	body := `{"model":"gpt-4o","messages":[{"role":"user","content":[
	  {"type":"text","text":"看图"},
	  {"type":"image_url","image_url":{"url":"data:image/png;base64,aGVsbG8="}}]}]}`
	req, err := Decode([]byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	img, ok := req.Messages[0].Parts[1].(ir.ImagePart)
	if !ok {
		t.Fatalf("图片块解析失败")
	}
	if img.MimeType != "image/png" || string(img.Data) != "hello" {
		t.Fatalf("图片解码错误: %s %q", img.MimeType, string(img.Data))
	}
}

func TestDecodeRejectsN(t *testing.T) {
	body := `{"model":"gpt-4o","n":3,"messages":[{"role":"user","content":"x"}]}`
	if _, err := Decode([]byte(body)); err == nil {
		t.Fatal("n>1 应被拒绝（上游只产 1 个 candidate）")
	}
}

func TestDecodeToolChoice(t *testing.T) {
	body := `{"model":"m","messages":[{"role":"user","content":"x"}],
	  "tools":[{"type":"function","function":{"name":"f","parameters":{}}}],
	  "tool_choice":{"type":"function","function":{"name":"f"}}}`
	req, err := Decode([]byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if req.ToolChoice == nil || req.ToolChoice.Mode != ir.ToolNamed || req.ToolChoice.Name != "f" {
		t.Fatalf("tool_choice 解析错误: %+v", req.ToolChoice)
	}
}

func TestRenderResponse(t *testing.T) {
	resp := &ir.Response{
		Parts:      []ir.ContentPart{ir.TextPart{Text: "hi"}, ir.ToolCallPart{ID: "call_1", Name: "f", Args: []byte(`{"a":1}`)}},
		StopReason: ir.StopToolUse,
		Usage:      ir.Usage{PromptTokens: 3, CompletionTokens: 2, TotalTokens: 5, CachedTokens: 1},
	}
	out := RenderResponse(resp, "gpt-4o")
	m := out.(map[string]any)
	choice := m["choices"].([]map[string]any)[0]
	if choice["finish_reason"] != "tool_calls" {
		t.Fatalf("finish_reason 错误: %v", choice["finish_reason"])
	}
	msg := choice["message"].(map[string]any)
	tcs := msg["tool_calls"].([]map[string]any)
	fn := tcs[0]["function"].(map[string]any)
	if fn["arguments"] != `{"a":1}` {
		t.Fatalf("arguments 必须是 JSON 字符串: %v", fn["arguments"])
	}
}
