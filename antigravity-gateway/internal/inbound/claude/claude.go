// Package claude 实现 Anthropic /v1/messages 协议的入站解码与出站编码。
package claude

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

// ---- 入站解码 ----

type rawRequest struct {
	Model         string          `json:"model"`
	MaxTokens     *int            `json:"max_tokens"`
	System        json.RawMessage `json:"system"`
	Messages      []rawMessage    `json:"messages"`
	Tools         []rawTool       `json:"tools"`
	ToolChoice    json.RawMessage `json:"tool_choice"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	TopK          *int            `json:"top_k"`
	StopSequences []string        `json:"stop_sequences"`
	Stream        bool            `json:"stream"`
	Metadata      json.RawMessage `json:"metadata"`
	Thinking      *struct {
		Type         string `json:"type"`
		BudgetTokens int    `json:"budget_tokens"`
	} `json:"thinking"`
}

type rawMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type rawBlock struct {
	Type string `json:"type"`

	// text
	Text string `json:"text"`

	// image
	Source *struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type"`
		Data      string `json:"data"`
		URL       string `json:"url"`
	} `json:"source"`

	// tool_use
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`

	// tool_result
	ToolUseID string          `json:"tool_use_id"`
	Content   json.RawMessage `json:"content"`
	IsError   bool            `json:"is_error"`

	// thinking
	Thinking  string `json:"thinking"`
	Signature string `json:"signature"`

	// document
	Title string `json:"title"`
}

type rawTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// Decode 把 Claude 请求解析成 IR。
func Decode(body []byte) (*ir.Request, error) {
	return decode(body, true)
}

// DecodeCountTokens 解析 /v1/messages/count_tokens 请求（按官方规范不强制要求 max_tokens）。
func DecodeCountTokens(body []byte) (*ir.Request, error) {
	return decode(body, false)
}

func decode(body []byte, requireMaxTokens bool) (*ir.Request, error) {
	var r rawRequest
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "请求体不是合法 JSON", Cause: err}
	}
	// Claude /v1/messages 协议强制要求 max_tokens；count_tokens 不要求
	if requireMaxTokens && (r.MaxTokens == nil || *r.MaxTokens <= 0) {
		return nil, &ir.GatewayError{
			Class:   ir.ClassBadRequest,
			HTTP:    400,
			Message: "max_tokens 是必填字段",
		}
	}
	if len(r.Messages) == 0 {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "messages 不能为空"}
	}

	req := &ir.Request{
		Model:   r.Model,
		RawBody: body,
		Stream:  r.Stream,
		Gen: ir.GenConfig{
			Temperature: r.Temperature,
			TopP:        r.TopP,
			TopK:        r.TopK,
			MaxTokens:   r.MaxTokens,
			Stop:        r.StopSequences,
		},
	}
	if r.Thinking != nil {
		if strings.EqualFold(r.Thinking.Type, "disabled") {
			zero := 0
			inc := false
			req.Gen.ThinkingBudget = &zero
			req.Gen.IncludeThoughts = &inc
		} else {
			budget := r.Thinking.BudgetTokens
			req.Gen.ThinkingBudget = &budget
			include := true
			req.Gen.IncludeThoughts = &include
		}
	}
	if len(r.Metadata) > 0 {
		var meta struct {
			UserID string `json:"user_id"`
		}
		if json.Unmarshal(r.Metadata, &meta) == nil && strings.TrimSpace(meta.UserID) != "" {
			req.SessionID = strings.TrimSpace(meta.UserID)
		}
	}

	// system：字符串或 blocks 数组
	if len(r.System) > 0 && string(r.System) != "null" {
		var s string
		if err := json.Unmarshal(r.System, &s); err == nil {
			if s != "" {
				req.System = append(req.System, ir.TextPart{Text: s})
			}
		} else {
			parts, err := decodeBlocks(r.System)
			if err != nil {
				return nil, err
			}
			req.System = append(req.System, parts...)
		}
	}

	for _, m := range r.Messages {
		switch m.Role {
		case "user":
			parts, err := decodeBlocks(m.Content)
			if err != nil {
				return nil, err
			}
			req.Messages = append(req.Messages, ir.Message{Role: ir.RoleUser, Parts: parts})
		case "assistant":
			parts, err := decodeBlocks(m.Content)
			if err != nil {
				return nil, err
			}
			req.Messages = append(req.Messages, ir.Message{Role: ir.RoleAssistant, Parts: parts})
		default:
			return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "不支持的消息角色: " + m.Role}
		}
	}

	for _, t := range r.Tools {
		req.Tools = append(req.Tools, ir.ToolDef{
			Name:        t.Name,
			Description: t.Description,
			Parameters:  t.InputSchema,
		})
	}

	if tc := decodeToolChoice(r.ToolChoice); tc != nil {
		req.ToolChoice = tc
	} else if len(req.Tools) > 0 {
		req.ToolChoice = &ir.ToolChoice{Mode: ir.ToolAuto}
	}

	return req, nil
}

func decodeBlocks(raw json.RawMessage) ([]ir.ContentPart, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return []ir.ContentPart{ir.TextPart{Text: s}}, nil
	}
	var blocks []rawBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "content 格式不支持", Cause: err}
	}
	out := make([]ir.ContentPart, 0, len(blocks))
	for _, b := range blocks {
		switch b.Type {
		case "text":
			out = append(out, ir.TextPart{Text: b.Text})
		case "image":
			if b.Source == nil || b.Source.Data == "" {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "image 缺少 source.data"}
			}
			cleanB64 := strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(b.Source.Data)
			data, err := base64.StdEncoding.DecodeString(cleanB64)
			if err != nil {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "图片 base64 解码失败", Cause: err}
			}
			out = append(out, ir.ImagePart{MimeType: b.Source.MediaType, Data: data})
		case "document":
			if b.Source == nil {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "document 缺少 source"}
			}
			switch b.Source.Type {
			case "base64":
				cleanB64 := strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(b.Source.Data)
				data, err := base64.StdEncoding.DecodeString(cleanB64)
				if err != nil {
					return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "文档 base64 解码失败", Cause: err}
				}
				mime := b.Source.MediaType
				if mime == "" {
					mime = "application/pdf"
				}
				out = append(out, ir.ImagePart{MimeType: mime, Data: data})
			case "text":
				out = append(out, ir.TextPart{Text: b.Source.Data})
			default:
				return nil, &ir.GatewayError{
					Class: ir.ClassUnsupported, HTTP: 400,
					Message: "不支持的 document source.type: " + b.Source.Type,
				}
			}
		case "tool_use":
			args := b.Input
			if len(args) == 0 {
				args = json.RawMessage(`{}`)
			}
			out = append(out, ir.ToolCallPart{ID: b.ID, Name: b.Name, Args: args})
		case "tool_result":
			content := b.Content
			if len(content) == 0 || string(content) == "null" {
				content = json.RawMessage(`""`)
			}
			// 若 tool_result.content 是 blocks 数组，提取文本并保底序列化，避免嵌套结构引发上游 400
			var innerBlocks []rawBlock
			if json.Unmarshal(content, &innerBlocks) == nil {
				var texts []string
				for _, ib := range innerBlocks {
					if ib.Type == "text" && ib.Text != "" {
						texts = append(texts, ib.Text)
					}
				}
				if len(texts) > 0 {
					if encoded, err := json.Marshal(strings.Join(texts, "\n")); err == nil {
						content = encoded
					}
				}
			}
			var wrapped json.RawMessage
			if b.IsError {
				wrapped = json.RawMessage(fmt.Sprintf(`{"error":%s}`, string(content)))
			} else {
				wrapped = json.RawMessage(fmt.Sprintf(`{"result":%s}`, string(content)))
			}
			out = append(out, ir.ToolResultPart{
				CallID:  b.ToolUseID,
				Result:  wrapped,
				IsError: b.IsError,
			})
		case "thinking":
			out = append(out, ir.ThinkingPart{Text: b.Thinking, Signature: []byte(b.Signature)})
		case "redacted_thinking":
			out = append(out, ir.ThinkingPart{Redacted: []byte(b.Text)})
		default:
			return nil, &ir.GatewayError{
				Class: ir.ClassUnsupported, HTTP: 400,
				Message: "不支持的 content 块类型: " + b.Type,
			}
		}
	}
	return out, nil
}

func decodeToolChoice(raw json.RawMessage) *ir.ToolChoice {
	if len(raw) == 0 {
		return nil
	}
	var obj struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	switch obj.Type {
	case "auto":
		return &ir.ToolChoice{Mode: ir.ToolAuto}
	case "any":
		return &ir.ToolChoice{Mode: ir.ToolRequired}
	case "tool":
		return &ir.ToolChoice{Mode: ir.ToolNamed, Name: obj.Name}
	case "none":
		return &ir.ToolChoice{Mode: ir.ToolNone}
	}
	return nil
}

// ---- 出站编码（非流式）----

// RenderResponse 生成 Anthropic message 响应体。
func RenderResponse(resp *ir.Response, model string) any {
	content := make([]map[string]any, 0, len(resp.Parts))
	var textSeen []string

	for _, p := range resp.Parts {
		switch v := p.(type) {
		case ir.TextPart:
			if v.Text == "" {
				continue
			}
			textSeen = append(textSeen, v.Text)
			content = append(content, map[string]any{"type": "text", "text": v.Text})
		case ir.ThinkingPart:
			if v.Text != "" {
				content = append(content, map[string]any{
					"type": "thinking", "thinking": v.Text, "signature": string(v.Signature),
				})
			}
		case ir.ToolCallPart:
			var input any = map[string]any{}
			if len(v.Args) > 0 {
				_ = json.Unmarshal(v.Args, &input)
			}
			content = append(content, map[string]any{
				"type": "tool_use", "id": v.ID, "name": v.Name, "input": input,
			})
		}
	}
	if len(content) == 0 {
		content = append(content, map[string]any{"type": "text", "text": ""})
	}

	stop := "end_turn"
	switch resp.StopReason {
	case ir.StopMaxTokens:
		stop = "max_tokens"
	case ir.StopToolUse:
		stop = "tool_use"
	case ir.StopSequence:
		stop = "stop_sequence"
	case ir.StopSafety:
		stop = "refusal"
	}

	id := resp.ID
	if id == "" {
		id = fmt.Sprintf("msg_%d", time.Now().UnixNano())
	}

	return map[string]any{
		"id":            id,
		"type":          "message",
		"role":          "assistant",
		"model":         model,
		"content":       content,
		"stop_reason":   stop,
		"stop_sequence": nil,
		"usage": map[string]any{
			"input_tokens":  resp.Usage.PromptTokens,
			"output_tokens": resp.Usage.CompletionTokens,
			"cache_read_input_tokens": resp.Usage.CachedTokens,
		},
	}
}

// RenderError 生成 Anthropic 风格的错误体。
func RenderError(status int, class ir.ErrClass, msg string) any {
	return map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errorType(class),
			"message": msg,
		},
	}
}

func errorType(c ir.ErrClass) string {
	switch c {
	case ir.ClassBadRequest, ir.ClassUnsupported:
		return "invalid_request_error"
	case ir.ClassModelNotFound:
		return "not_found_error"
	case ir.ClassAuthFailed, ir.ClassAuthExpired:
		return "authentication_error"
	case ir.ClassRisk:
		return "permission_error"
	case ir.ClassQuota, ir.ClassPoolExhausted:
		return "rate_limit_error"
	case ir.ClassTransport, ir.ClassTimeout:
		return "overloaded_error" // 529 语义，SDK 会自动退避
	case ir.ClassContentPolicy:
		return "invalid_request_error"
	}
	return "api_error"
}

// HTTPStatus 修正 Claude 的 5xx 语义：上游过载用 529 更贴近原生。
func HTTPStatus(class ir.ErrClass, fallback int) int {
	switch class {
	case ir.ClassTransport, ir.ClassTimeout:
		return 529
	}
	if fallback == 0 {
		return 500
	}
	return fallback
}
