package claude

import (
	"testing"

	"github.com/local/antigravity-gateway/internal/ir"
)

func TestDecodeRequiresMaxTokens(t *testing.T) {
	body := `{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"x"}]}`
	if _, err := Decode([]byte(body)); err == nil {
		t.Fatal("缺 max_tokens 应被拒绝（Claude 协议强制）")
	}
}

func TestDecodeSystemBlocksAndTools(t *testing.T) {
	body := `{
	  "model":"claude-sonnet-4-5","max_tokens":100,
	  "system":[{"type":"text","text":"part1"},{"type":"text","text":"part2"}],
	  "messages":[
	    {"role":"user","content":[{"type":"text","text":"hi"}]},
	    {"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"f","input":{"a":1}}]},
	    {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}
	  ],
	  "tools":[{"name":"f","input_schema":{"type":"object"}}]
	}`
	req, err := Decode([]byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(req.System) != 2 {
		t.Fatalf("system blocks 解析失败: %d", len(req.System))
	}
	tc, ok := req.Messages[1].Parts[0].(ir.ToolCallPart)
	if !ok || tc.Name != "f" || string(tc.Args) != `{"a":1}` {
		t.Fatalf("tool_use 解析失败: %+v", req.Messages[1].Parts[0])
	}
	tr, ok := req.Messages[2].Parts[0].(ir.ToolResultPart)
	if !ok || tr.CallID != "toolu_1" {
		t.Fatalf("tool_result 解析失败: %+v", req.Messages[2].Parts[0])
	}
}

func TestDecodeThinking(t *testing.T) {
	body := `{"model":"m","max_tokens":10,"messages":[{"role":"assistant","content":[
	  {"type":"thinking","thinking":"思考中","signature":"sig"}]}]}`
	req, err := Decode([]byte(body))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	th, ok := req.Messages[0].Parts[0].(ir.ThinkingPart)
	if !ok || th.Text != "思考中" || string(th.Signature) != "sig" {
		t.Fatalf("thinking 解析失败: %+v", req.Messages[0].Parts[0])
	}
}

func TestRenderStopReason(t *testing.T) {
	resp := &ir.Response{
		Parts:      []ir.ContentPart{ir.ToolCallPart{ID: "t1", Name: "f", Args: []byte(`{}`)}},
		StopReason: ir.StopToolUse,
		Usage:      ir.Usage{PromptTokens: 1, CompletionTokens: 2},
	}
	m := RenderResponse(resp, "claude-sonnet-4-5").(map[string]any)
	if m["stop_reason"] != "tool_use" {
		t.Fatalf("stop_reason 错误: %v", m["stop_reason"])
	}
	block := m["content"].([]map[string]any)[0]
	if block["type"] != "tool_use" {
		t.Fatalf("content 块类型错误: %v", block["type"])
	}
	if _, ok := block["input"].(map[string]any); !ok {
		t.Fatalf("input 必须是对象: %T", block["input"])
	}
}

func TestHTTPStatusOverloaded(t *testing.T) {
	if got := HTTPStatus(ir.ClassTransport, 502); got != 529 {
		t.Fatalf("上游过载应映射 529（SDK 会自动退避），实际 %d", got)
	}
}
