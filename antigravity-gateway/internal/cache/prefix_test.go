package cache

import (
	"testing"

	"github.com/local/antigravity-gateway/internal/ir"
)

func TestSanitizeAndConvKeyStability(t *testing.T) {
	r1 := &ir.Request{
		Model:  "claude-sonnet-4-5",
		System: []ir.ContentPart{ir.TextPart{Text: "You are helpful.\n<environment>time=10:00:01</environment>"}},
		Messages: []ir.Message{
			{Role: ir.RoleUser, Parts: []ir.ContentPart{
				ir.TextPart{Text: "<system-reminder>turn=1</system-reminder>\nExplain Go interfaces."},
			}},
		},
		Tools: []ir.ToolDef{{Name: "read_file"}, {Name: "grep"}},
	}
	r2 := &ir.Request{
		Model:  "gpt-4o", // 即使别名不同，前缀一致仍应稳定
		System: []ir.ContentPart{ir.TextPart{Text: "You are helpful.\n<environment>time=10:05:99</environment>"}},
		Messages: []ir.Message{
			{Role: ir.RoleUser, Parts: []ir.ContentPart{
				ir.TextPart{Text: "<system-reminder>turn=2</system-reminder>\r\nExplain Go interfaces. [System: extra]"},
			}},
			{Role: ir.RoleAssistant, Parts: []ir.ContentPart{ir.TextPart{Text: "Interfaces are..."}}},
			{Role: ir.RoleUser, Parts: []ir.ContentPart{ir.TextPart{Text: "Give an example."}}},
		},
		Tools: []ir.ToolDef{{Name: "grep"}, {Name: "read_file"}}, // 顺序不同但集合相同
	}

	k1 := ConvKey("", r1)
	k2 := ConvKey("", r2)
	if k1 == "" || k1 != k2 {
		t.Fatalf("同一对话携带不同动态标签时 ConvKey 应一致: k1=%q k2=%q", k1, k2)
	}

	// 不同工具集应区分开
	r3 := *r1
	r3.Tools = []ir.ToolDef{{Name: "bash"}}
	if k3 := ConvKey("", &r3); k3 == k1 {
		t.Fatalf("不同工具集不应碰撞: k1=%q k3=%q", k1, k3)
	}

	// 显式 SessionID 优先
	if ks := ConvKey("user-session-42", r1); ks != ConvKey("user-session-42", &r3) {
		t.Fatal("相同显式 SessionID 应生成相同 ConvKey")
	}
}
