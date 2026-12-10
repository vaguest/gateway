package openai

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

// ---- OpenAI Responses API (/v1/responses) 入站解码 ----

type rawResponsesRequest struct {
	Model           string          `json:"model"`
	Instructions    string          `json:"instructions"`
	Input           json.RawMessage `json:"input"`
	Tools           []json.RawMessage `json:"tools"`
	ToolChoice      json.RawMessage `json:"tool_choice"`
	Temperature     *float64        `json:"temperature"`
	TopP            *float64        `json:"top_p"`
	MaxOutputTokens *int            `json:"max_output_tokens"`
	MaxTokens       *int            `json:"max_tokens"`
	Stream          bool            `json:"stream"`
	PromptCacheKey  string          `json:"prompt_cache_key"`
	SessionID       string          `json:"session_id"`
	Reasoning       *struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
	ReasoningEffort string          `json:"reasoning_effort"`
	Text            json.RawMessage `json:"text"`
}

// DecodeResponses 把 OpenAI /v1/responses 请求（如 Codex CLI）解析为统一 IR。
func DecodeResponses(body []byte) (*ir.Request, error) {
	var r rawResponsesRequest
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "请求体不是合法 JSON", Cause: err}
	}
	if strings.TrimSpace(r.Model) == "" {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "model 不能为空"}
	}

	req := &ir.Request{
		Model:     r.Model,
		RawBody:   body,
		Stream:    r.Stream,
		SessionID: strings.TrimSpace(r.SessionID),
		Gen: ir.GenConfig{
			Temperature: r.Temperature,
			TopP:        r.TopP,
		},
	}
	if req.SessionID == "" && strings.TrimSpace(r.PromptCacheKey) != "" {
		req.SessionID = strings.TrimSpace(r.PromptCacheKey)
	}
	if r.MaxOutputTokens != nil {
		req.Gen.MaxTokens = r.MaxOutputTokens
	} else if r.MaxTokens != nil {
		req.Gen.MaxTokens = r.MaxTokens
	}
	if strings.TrimSpace(r.Instructions) != "" {
		req.System = append(req.System, ir.TextPart{Text: r.Instructions})
	}

	effort := strings.TrimSpace(r.ReasoningEffort)
	if effort == "" && r.Reasoning != nil {
		effort = strings.TrimSpace(r.Reasoning.Effort)
	}
	applyReasoningEffort(&req.Gen, effort)

	if mode := decodeResponsesTextFormat(r.Text); mode != nil {
		req.Gen.JSON = mode
	}

	// input：支持字符串或对象数组
	if err := decodeResponsesInput(r.Input, req); err != nil {
		return nil, err
	}
	if len(req.Messages) == 0 {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "input 不能为空"}
	}

	// tools：兼容 Responses 扁平格式 {type:"function", name, description, parameters}
	// 与 Chat 嵌套格式 {type:"function", function:{...}}，以及 Codex custom 工具
	for _, rawT := range r.Tools {
		var t struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
			Function    *struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
			} `json:"function"`
		}
		if err := json.Unmarshal(rawT, &t); err != nil {
			continue
		}
		switch t.Type {
		case "function", "":
			name, desc, params := t.Name, t.Description, t.Parameters
			if t.Function != nil {
				if name == "" {
					name = t.Function.Name
				}
				if desc == "" {
					desc = t.Function.Description
				}
				if len(params) == 0 {
					params = t.Function.Parameters
				}
			}
			if name != "" {
				req.Tools = append(req.Tools, ir.ToolDef{Name: name, Description: desc, Parameters: params})
			}
		case "custom":
			if t.Name != "" {
				params := t.Parameters
				if len(params) == 0 {
					params = json.RawMessage(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"]}`)
				}
				req.Tools = append(req.Tools, ir.ToolDef{Name: t.Name, Description: t.Description, Parameters: params})
			}
		default:
			// 跳过上游不支持的内置工具类型（如 web_search_preview），避免直接 400 阻断 Codex
			continue
		}
	}

	if tc := decodeResponsesToolChoice(r.ToolChoice); tc != nil {
		req.ToolChoice = tc
	} else if len(req.Tools) > 0 {
		req.ToolChoice = &ir.ToolChoice{Mode: ir.ToolAuto}
	}

	return req, nil
}

func applyReasoningEffort(gen *ir.GenConfig, effort string) {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "none", "off":
		zero := 0
		inc := false
		gen.ThinkingBudget = &zero
		gen.IncludeThoughts = &inc
	case "low":
		b := 2048
		inc := true
		gen.ThinkingBudget = &b
		gen.IncludeThoughts = &inc
	case "medium":
		b := 8192
		inc := true
		gen.ThinkingBudget = &b
		gen.IncludeThoughts = &inc
	case "high", "xhigh":
		b := 16384
		inc := true
		gen.ThinkingBudget = &b
		gen.IncludeThoughts = &inc
	}
}

func decodeResponsesTextFormat(raw json.RawMessage) *ir.JSONMode {
	if len(raw) == 0 {
		return nil
	}
	var wrapper struct {
		Format *struct {
			Type   string          `json:"type"`
			Schema json.RawMessage `json:"schema"`
		} `json:"format"`
	}
	if json.Unmarshal(raw, &wrapper) != nil || wrapper.Format == nil {
		return nil
	}
	switch wrapper.Format.Type {
	case "json_object":
		return &ir.JSONMode{Mode: "object"}
	case "json_schema":
		if len(wrapper.Format.Schema) > 0 {
			return &ir.JSONMode{Mode: "schema", Schema: wrapper.Format.Schema}
		}
		return &ir.JSONMode{Mode: "object"}
	}
	return nil
}

func decodeResponsesToolChoice(raw json.RawMessage) *ir.ToolChoice {
	if tc := decodeToolChoice(raw); tc != nil {
		return tc
	}
	var flat struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &flat) == nil && flat.Name != "" {
		return &ir.ToolChoice{Mode: ir.ToolNamed, Name: flat.Name}
	}
	return nil
}

func decodeResponsesInput(raw json.RawMessage, req *ir.Request) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	// 1. 纯字符串输入
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if s != "" {
			req.Messages = append(req.Messages, ir.Message{
				Role:  ir.RoleUser,
				Parts: []ir.ContentPart{ir.TextPart{Text: s}},
			})
		}
		return nil
	}

	// 2. 数组输入
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "input 必须是字符串或数组", Cause: err}
	}
	for _, itemRaw := range items {
		var item struct {
			Type      string          `json:"type"`
			Role      string          `json:"role"`
			Content   json.RawMessage `json:"content"`
			ID        string          `json:"id"`
			CallID    string          `json:"call_id"`
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
			Input     json.RawMessage `json:"input"`
			Output    json.RawMessage `json:"output"`
		}
		if err := json.Unmarshal(itemRaw, &item); err != nil {
			continue
		}

		switch item.Type {
		case "function_call":
			callID := item.CallID
			if callID == "" {
				callID = item.ID
			}
			args := normalizeArgsRaw(item.Arguments)
			req.Messages = append(req.Messages, ir.Message{
				Role:  ir.RoleAssistant,
				Parts: []ir.ContentPart{ir.ToolCallPart{ID: callID, Name: item.Name, Args: args}},
			})
		case "custom_tool_call":
			callID := item.CallID
			if callID == "" {
				callID = item.ID
			}
			args := normalizeArgsRaw(item.Input)
			req.Messages = append(req.Messages, ir.Message{
				Role:  ir.RoleAssistant,
				Parts: []ir.ContentPart{ir.ToolCallPart{ID: callID, Name: item.Name, Args: args}},
			})
		case "function_call_output", "custom_tool_call_output":
			outRaw := item.Output
			if len(outRaw) == 0 || string(outRaw) == "null" {
				outRaw = json.RawMessage(`""`)
			}
			wrapped := json.RawMessage(fmt.Sprintf(`{"result":%s}`, string(outRaw)))
			req.Messages = append(req.Messages, ir.Message{
				Role: ir.RoleTool,
				Parts: []ir.ContentPart{ir.ToolResultPart{
					CallID: item.CallID,
					Result: wrapped,
				}},
			})
		case "reasoning":
			// 历史 reasoning 项无需重放无签名文本，避免触发上游思考块校验 400
			continue
		default:
			// message 或无 type 的标准 role/content 项
			parts, err := decodeResponsesContent(item.Content)
			if err != nil {
				return err
			}
			if len(parts) == 0 {
				continue
			}
			switch item.Role {
			case "system", "developer":
				req.System = append(req.System, parts...)
			case "assistant":
				req.Messages = append(req.Messages, ir.Message{Role: ir.RoleAssistant, Parts: parts})
			default:
				req.Messages = append(req.Messages, ir.Message{Role: ir.RoleUser, Parts: parts})
			}
		}
	}
	return nil
}

func decodeResponsesContent(raw json.RawMessage) ([]ir.ContentPart, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []ir.ContentPart{ir.TextPart{Text: s}}, nil
	}
	var blocks []struct {
		Type     string          `json:"type"`
		Text     string          `json:"text"`
		ImageURL json.RawMessage `json:"image_url"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "responses content 格式不支持", Cause: err}
	}
	out := make([]ir.ContentPart, 0, len(blocks))
	for _, b := range blocks {
		switch b.Type {
		case "input_text", "output_text", "text", "summary_text":
			out = append(out, ir.TextPart{Text: b.Text})
		case "input_image", "image_url":
			var urlStr string
			if json.Unmarshal(b.ImageURL, &urlStr) != nil {
				var obj struct {
					URL string `json:"url"`
				}
				_ = json.Unmarshal(b.ImageURL, &obj)
				urlStr = obj.URL
			}
			if urlStr == "" {
				continue
			}
			mime, data, err := parseDataURL(urlStr)
			if err != nil {
				return nil, err
			}
			out = append(out, ir.ImagePart{MimeType: mime, Data: data, URL: urlStr})
		default:
			if b.Text != "" {
				out = append(out, ir.TextPart{Text: b.Text})
			}
		}
	}
	return out, nil
}

func normalizeArgsRaw(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		s = strings.TrimSpace(s)
		if s == "" {
			return json.RawMessage(`{}`)
		}
		if json.Valid([]byte(s)) && strings.HasPrefix(s, "{") {
			return json.RawMessage(s)
		}
		b, _ := json.Marshal(map[string]string{"input": s})
		return b
	}
	return raw
}

// ---- OpenAI Responses API 非流式渲染 ----

// RenderResponses 生成标准 OpenAI /v1/responses 非流式响应体。
func RenderResponses(resp *ir.Response, model string) any {
	id := resp.ID
	if id == "" {
		id = fmt.Sprintf("resp_%d", time.Now().UnixNano())
	} else if !strings.HasPrefix(id, "resp_") {
		id = "resp_" + id
	}

	var output []map[string]any
	var textBuf strings.Builder
	var reasoningBuf strings.Builder

	for i, p := range resp.Parts {
		switch v := p.(type) {
		case ir.ThinkingPart:
			if v.Text != "" {
				reasoningBuf.WriteString(v.Text)
			}
		case ir.TextPart:
			textBuf.WriteString(v.Text)
		case ir.ToolCallPart:
			args := string(v.Args)
			if args == "" {
				args = "{}"
			}
			callID := v.ID
			if callID == "" {
				callID = fmt.Sprintf("call_%d_%d", time.Now().UnixNano(), i)
			}
			output = append(output, map[string]any{
				"id":        "fc_" + callID,
				"type":      "function_call",
				"status":    "completed",
				"call_id":   callID,
				"name":      v.Name,
				"arguments": args,
			})
		}
	}

	if reasoningBuf.Len() > 0 {
		output = append([]map[string]any{{
			"id":     "rs_" + id,
			"type":   "reasoning",
			"status": "completed",
			"summary": []map[string]any{{
				"type": "summary_text",
				"text": reasoningBuf.String(),
			}},
		}}, output...)
	}

	if textBuf.Len() > 0 || len(output) == 0 {
		msgItem := map[string]any{
			"id":     "msg_" + id,
			"type":   "message",
			"status": "completed",
			"role":   "assistant",
			"content": []map[string]any{{
				"type":        "output_text",
				"text":        textBuf.String(),
				"annotations": []any{},
			}},
		}
		output = append(output, msgItem)
	}

	total := resp.Usage.TotalTokens
	if total == 0 {
		total = resp.Usage.PromptTokens + resp.Usage.CompletionTokens
	}

	return map[string]any{
		"id":          id,
		"object":      "response",
		"created_at":  time.Now().Unix(),
		"status":      "completed",
		"model":       model,
		"output":      output,
		"output_text": textBuf.String(),
		"usage": map[string]any{
			"input_tokens":  resp.Usage.PromptTokens,
			"output_tokens": resp.Usage.CompletionTokens,
			"total_tokens":  total,
			"input_tokens_details": map[string]any{
				"cached_tokens": resp.Usage.CachedTokens,
			},
			"output_tokens_details": map[string]any{
				"reasoning_tokens": resp.Usage.ThoughtsTokens,
			},
		},
	}
}
