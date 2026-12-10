// Package openai 实现 OpenAI /v1/chat/completions 协议的入站解码与出站编码。
package openai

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
	Model       string          `json:"model"`
	Messages    []rawMessage    `json:"messages"`
	Tools       []rawTool       `json:"tools"`
	ToolChoice  json.RawMessage `json:"tool_choice"`
	Temperature *float64        `json:"temperature"`
	TopP        *float64        `json:"top_p"`
	MaxTokens   *int            `json:"max_tokens"`
	MaxCompletionTokens *int    `json:"max_completion_tokens"`
	Stop        json.RawMessage `json:"stop"`
	Seed        *int64          `json:"seed"`
	Presence    *float64        `json:"presence_penalty"`
	Frequency   *float64        `json:"frequency_penalty"`
	ResponseFmt json.RawMessage `json:"response_format"`
	Stream      bool            `json:"stream"`
	StreamOpts  *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	ReasoningEffort string `json:"reasoning_effort"`
	N               int    `json:"n"`
}

type rawMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCalls  []rawToolCall   `json:"tool_calls"`
	ToolCallID string          `json:"tool_call_id"`
	Name       string          `json:"name"`
}

type rawToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type rawTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

// Decode 把 OpenAI 请求解析成 IR。
func Decode(body []byte) (*ir.Request, error) {
	var r rawRequest
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "请求体不是合法 JSON", Cause: err}
	}
	if len(r.Messages) == 0 {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "messages 不能为空"}
	}
	if r.N > 1 {
		return nil, &ir.GatewayError{
			Class:   ir.ClassUnsupported,
			HTTP:    400,
			Message: "上游只支持 n=1，请拆成多次请求",
		}
	}

	req := &ir.Request{
		Model:   r.Model,
		RawBody: body,
		Stream:  r.Stream,
		Gen: ir.GenConfig{
			Temperature:      r.Temperature,
			TopP:             r.TopP,
			Seed:             r.Seed,
			PresencePenalty:  r.Presence,
			FrequencyPenalty: r.Frequency,
		},
	}
	// max_completion_tokens 优先于 max_tokens
	if r.MaxCompletionTokens != nil {
		req.Gen.MaxTokens = r.MaxCompletionTokens
	} else if r.MaxTokens != nil {
		req.Gen.MaxTokens = r.MaxTokens
	}
	if stops := decodeStop(r.Stop); len(stops) > 0 {
		req.Gen.Stop = stops
	}
	if mode := decodeResponseFormat(r.ResponseFmt); mode != nil {
		req.Gen.JSON = mode
	}
	if effort := strings.ToLower(strings.TrimSpace(r.ReasoningEffort)); effort != "" {
		switch effort {
		case "none", "off":
			zero := 0
			inc := false
			req.Gen.ThinkingBudget = &zero
			req.Gen.IncludeThoughts = &inc
		case "low":
			b := 2048
			inc := true
			req.Gen.ThinkingBudget = &b
			req.Gen.IncludeThoughts = &inc
		case "medium":
			b := 8192
			inc := true
			req.Gen.ThinkingBudget = &b
			req.Gen.IncludeThoughts = &inc
		case "high":
			b := 16384
			inc := true
			req.Gen.ThinkingBudget = &b
			req.Gen.IncludeThoughts = &inc
		}
	}

	for _, m := range r.Messages {
		switch m.Role {
		case "system", "developer":
			parts, err := decodeContent(m.Content)
			if err != nil {
				return nil, err
			}
			req.System = append(req.System, parts...)
		case "user":
			parts, err := decodeContent(m.Content)
			if err != nil {
				return nil, err
			}
			req.Messages = append(req.Messages, ir.Message{Role: ir.RoleUser, Parts: parts})
		case "assistant":
			msg := ir.Message{Role: ir.RoleAssistant}
			if len(m.Content) > 0 && string(m.Content) != "null" {
				parts, err := decodeContent(m.Content)
				if err != nil {
					return nil, err
				}
				msg.Parts = append(msg.Parts, parts...)
			}
			for _, tc := range m.ToolCalls {
				args := tc.Function.Arguments
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				msg.Parts = append(msg.Parts, ir.ToolCallPart{
					ID:   tc.ID,
					Name: tc.Function.Name,
					Args: json.RawMessage(args),
				})
			}
			req.Messages = append(req.Messages, msg)
		case "tool", "function":
			res := m.Content
			if len(res) == 0 || string(res) == "null" {
				res = json.RawMessage(`""`)
			}
			// 工具结果按上游要求包成对象：{"result": ...}
			wrapped := json.RawMessage(fmt.Sprintf(`{"result":%s}`, string(res)))
			req.Messages = append(req.Messages, ir.Message{
				Role: ir.RoleTool,
				Parts: []ir.ContentPart{ir.ToolResultPart{
					CallID: m.ToolCallID,
					Name:   m.Name,
					Result: wrapped,
				}},
			})
		default:
			return nil, &ir.GatewayError{
				Class: ir.ClassBadRequest, HTTP: 400,
				Message: "不支持的消息角色: " + m.Role,
			}
		}
	}

	for _, t := range r.Tools {
		if t.Type != "" && t.Type != "function" {
			return nil, &ir.GatewayError{
				Class: ir.ClassUnsupported, HTTP: 400,
				Message: "只支持 type=function 的工具",
			}
		}
		req.Tools = append(req.Tools, ir.ToolDef{
			Name:        t.Function.Name,
			Description: t.Function.Description,
			Parameters:  t.Function.Parameters,
		})
	}

	if tc := decodeToolChoice(r.ToolChoice); tc != nil {
		req.ToolChoice = tc
	} else if len(req.Tools) > 0 {
		req.ToolChoice = &ir.ToolChoice{Mode: ir.ToolAuto}
	}

	return req, nil
}

func decodeContent(raw json.RawMessage) ([]ir.ContentPart, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	// 字符串形式
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return []ir.ContentPart{ir.TextPart{Text: s}}, nil
	}
	// 数组形式
	var blocks []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL *struct {
			URL string `json:"url"`
		} `json:"image_url"`
		InputAudio *struct {
			Data   string `json:"data"`
			Format string `json:"format"`
		} `json:"input_audio"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "content 格式不支持", Cause: err}
	}
	out := make([]ir.ContentPart, 0, len(blocks))
	for _, b := range blocks {
		switch b.Type {
		case "text", "input_text":
			out = append(out, ir.TextPart{Text: b.Text})
		case "image_url":
			if b.ImageURL == nil || b.ImageURL.URL == "" {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "image_url 缺少 url"}
			}
			mime, data, err := parseDataURL(b.ImageURL.URL)
			if err != nil {
				return nil, err
			}
			out = append(out, ir.ImagePart{MimeType: mime, Data: data, URL: b.ImageURL.URL})
		case "input_audio":
			if b.InputAudio == nil || b.InputAudio.Data == "" {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "input_audio 缺少 data"}
			}
			cleanB64 := strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(b.InputAudio.Data)
			data, err := base64.StdEncoding.DecodeString(cleanB64)
			if err != nil {
				return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "音频 base64 解码失败", Cause: err}
			}
			mime := "audio/wav"
			switch strings.ToLower(b.InputAudio.Format) {
			case "mp3":
				mime = "audio/mpeg"
			case "ogg":
				mime = "audio/ogg"
			case "flac":
				mime = "audio/flac"
			}
			out = append(out, ir.ImagePart{MimeType: mime, Data: data})
		default:
			return nil, &ir.GatewayError{
				Class: ir.ClassUnsupported, HTTP: 400,
				Message: "不支持的 content 类型: " + b.Type,
			}
		}
	}
	return out, nil
}

func parseDataURL(u string) (string, []byte, error) {
	if !strings.HasPrefix(u, "data:") {
		return "", nil, &ir.GatewayError{
			Class: ir.ClassUnsupported, HTTP: 400,
			Message: "只支持 data: URL 形式的图片（远程 URL 需客户端自行下载）",
		}
	}
	// data:image/png;base64,xxxx
	rest := strings.TrimPrefix(u, "data:")
	comma := strings.Index(rest, ",")
	if comma < 0 {
		return "", nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "data URL 格式错误"}
	}
	meta := rest[:comma]
	payload := strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(rest[comma+1:])
	mime := strings.TrimSuffix(meta, ";base64")
	if mime == "" {
		mime = "image/png"
	}
	data, err := base64.StdEncoding.DecodeString(payload)
	if err != nil {
		return "", nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "图片 base64 解码失败", Cause: err}
	}
	return mime, data, nil
}

func decodeStop(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if s == "" {
			return nil
		}
		return []string{s}
	}
	var arr []string
	if json.Unmarshal(raw, &arr) == nil {
		return arr
	}
	return nil
}

func decodeResponseFormat(raw json.RawMessage) *ir.JSONMode {
	if len(raw) == 0 {
		return nil
	}
	var rf struct {
		Type       string          `json:"type"`
		JSONSchema json.RawMessage `json:"json_schema"`
	}
	if err := json.Unmarshal(raw, &rf); err != nil {
		return nil
	}
	switch rf.Type {
	case "json_object":
		return &ir.JSONMode{Mode: "object"}
	case "json_schema":
		// 取出内层 schema.schema
		var wrapper struct {
			Schema json.RawMessage `json:"schema"`
		}
		_ = json.Unmarshal(rf.JSONSchema, &wrapper)
		if len(wrapper.Schema) > 0 {
			return &ir.JSONMode{Mode: "schema", Schema: wrapper.Schema}
		}
		return &ir.JSONMode{Mode: "object"}
	}
	return nil
}

func decodeToolChoice(raw json.RawMessage) *ir.ToolChoice {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		switch s {
		case "auto":
			return &ir.ToolChoice{Mode: ir.ToolAuto}
		case "none":
			return &ir.ToolChoice{Mode: ir.ToolNone}
		case "required":
			return &ir.ToolChoice{Mode: ir.ToolRequired}
		}
		return nil
	}
	var obj struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &obj) == nil && obj.Function.Name != "" {
		return &ir.ToolChoice{Mode: ir.ToolNamed, Name: obj.Function.Name}
	}
	return nil
}

// ---- 出站编码（非流式）----

// RenderResponse 生成 OpenAI chat.completion 响应体。
func RenderResponse(resp *ir.Response, model string) any {
	var text strings.Builder
	var reasoning strings.Builder
	var toolCalls []map[string]any

	for _, p := range resp.Parts {
		switch v := p.(type) {
		case ir.TextPart:
			text.WriteString(v.Text)
		case ir.ImagePart:
			if len(v.Data) > 0 {
				mime := v.MimeType
				if mime == "" {
					mime = "image/png"
				}
				text.WriteString(fmt.Sprintf("![image](data:%s;base64,%s)", mime, base64.StdEncoding.EncodeToString(v.Data)))
			}
		case ir.ThinkingPart:
			reasoning.WriteString(v.Text)
		case ir.ToolCallPart:
			args := string(v.Args)
			if args == "" {
				args = "{}"
			}
			toolCalls = append(toolCalls, map[string]any{
				"id":   v.ID,
				"type": "function",
				"function": map[string]any{
					"name":      v.Name,
					"arguments": args,
				},
			})
		}
	}

	message := map[string]any{"role": "assistant"}
	if text.Len() > 0 {
		message["content"] = text.String()
	} else {
		message["content"] = nil
	}
	if reasoning.Len() > 0 {
		message["reasoning_content"] = reasoning.String()
	}
	if len(toolCalls) > 0 {
		message["tool_calls"] = toolCalls
	}

	finish := "stop"
	switch resp.StopReason {
	case ir.StopMaxTokens:
		finish = "length"
	case ir.StopToolUse:
		finish = "tool_calls"
	case ir.StopSafety:
		finish = "content_filter"
	}

	id := resp.ID
	if id == "" {
		id = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}

	return map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       message,
			"finish_reason": finish,
		}},
		"usage": map[string]any{
			"prompt_tokens":     resp.Usage.PromptTokens,
			"completion_tokens": resp.Usage.CompletionTokens,
			"total_tokens":      resp.Usage.TotalTokens,
			"prompt_tokens_details": map[string]any{
				"cached_tokens": resp.Usage.CachedTokens,
			},
		},
	}
}

// RenderError 生成 OpenAI 风格的错误体。
func RenderError(status int, class ir.ErrClass, msg string) any {
	return map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    errorType(class),
			"code":    string(class),
			"param":   nil,
		},
	}
}

func errorType(c ir.ErrClass) string {
	switch c {
	case ir.ClassBadRequest, ir.ClassUnsupported, ir.ClassModelNotFound, ir.ClassContentPolicy:
		return "invalid_request_error"
	case ir.ClassAuthFailed, ir.ClassAuthExpired:
		return "authentication_error"
	case ir.ClassQuota, ir.ClassPoolExhausted:
		return "rate_limit_exceeded"
	case ir.ClassRisk:
		return "permission_error"
	}
	return "upstream_error"
}
