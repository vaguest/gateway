package gemini

import (
	"encoding/json"
	"testing"

	"github.com/local/antigravity-gateway/internal/ir"
)

func TestCleanJSONSchema_RefAndCyclicAndUnion(t *testing.T) {
	raw := json.RawMessage(`{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"$defs": {
			"Address": {
				"type": "OBJECT",
				"additionalProperties": false,
				"properties": {
					"city": {"type": ["string", "null"], "default": "Beijing"},
					"parent": {"$ref": "#/$defs/Address"}
				},
				"required": ["city", "nonexistent"]
			}
		},
		"type": "object",
		"additionalProperties": false,
		"properties": {
			"addr": {"$ref": "#/$defs/Address"},
			"mode": {"const": "fast"},
			"opt": {"anyOf": [{"type": "integer", "exclusiveMinimum": 0}, {"type": "null"}]}
		},
		"required": ["addr"]
	}`)

	cleaned := CleanJSONSchema(raw)
	b, err := json.Marshal(cleaned)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if _, ok := m["$schema"]; ok {
		t.Fatal("$schema 应被移除")
	}
	if _, ok := m["$defs"]; ok {
		t.Fatal("$defs 应被移除")
	}
	if _, ok := m["additionalProperties"]; ok {
		t.Fatal("additionalProperties 应被移除")
	}
	props := m["properties"].(map[string]any)
	addr := props["addr"].(map[string]any)
	if addr["type"] != "object" {
		t.Fatalf("addr.type 期望 object，得到 %v", addr["type"])
	}
	addrProps := addr["properties"].(map[string]any)
	city := addrProps["city"].(map[string]any)
	if city["type"] != "string" {
		t.Fatalf("联合类型应展平为 string，得到 %v", city["type"])
	}
	if _, ok := city["default"]; ok {
		t.Fatal("default 应被移除")
	}
	parent := addrProps["parent"].(map[string]any)
	if parent["type"] != "object" {
		t.Fatalf("循环引用应安全降级为 object，得到 %v", parent["type"])
	}
	mode := props["mode"].(map[string]any)
	if _, ok := mode["const"]; ok {
		t.Fatal("const 应转为 enum")
	}
	if _, ok := mode["enum"]; !ok {
		t.Fatal("const 转换后应存在 enum")
	}
	opt := props["opt"].(map[string]any)
	if opt["type"] != "integer" {
		t.Fatalf("可空 anyOf 应简化为 integer，得到 %v", opt["type"])
	}
	if _, ok := opt["exclusiveMinimum"]; ok {
		t.Fatal("exclusiveMinimum 应被移除")
	}
}

func TestEncodeMergesConsecutiveToolResults(t *testing.T) {
	req := &ir.Request{
		Model: "gemini-3-flash",
		Messages: []ir.Message{
			{Role: ir.RoleUser, Parts: []ir.ContentPart{ir.TextPart{Text: "check both"}}},
			{Role: ir.RoleAssistant, Parts: []ir.ContentPart{
				ir.ToolCallPart{ID: "c1", Name: "f1", Args: json.RawMessage(`{"a":1}`)},
				ir.ToolCallPart{ID: "c2", Name: "f2", Args: json.RawMessage(`{"b":2}`)},
			}},
			{Role: ir.RoleTool, Parts: []ir.ContentPart{ir.ToolResultPart{CallID: "c1", Name: "f1", Result: json.RawMessage(`{"result":"ok1"}`)}}},
			{Role: ir.RoleTool, Parts: []ir.ContentPart{ir.ToolResultPart{CallID: "c2", Name: "f2", Result: json.RawMessage(`{"result":"ok2"}`)}}},
		},
	}
	b, err := Encode(req, "gemini-3-flash", false)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	var out struct {
		Contents []struct {
			Role  string `json:"role"`
			Parts []any  `json:"parts"`
		} `json:"contents"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(out.Contents) != 3 {
		t.Fatalf("连续 tool 消息应合并为 1 个 user 轮次，期望 3 轮，实际 %d", len(out.Contents))
	}
	if len(out.Contents[2].Parts) != 2 {
		t.Fatalf("合并后的 user 轮次应含 2 个 functionResponse，实际 %d", len(out.Contents[2].Parts))
	}
}
