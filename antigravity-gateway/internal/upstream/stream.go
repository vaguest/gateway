package upstream

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/local/antigravity-gateway/internal/cache"
	"github.com/local/antigravity-gateway/internal/ir"
)

// StreamParser 把上游流解析成 IR 事件序列。
//
// 上游两种形态都要能吃：
//   - ?alt=sse  → 每行 `data: {"response":{…}}`，偶尔有 `data: [DONE]`
//   - 无 alt=sse → chunked JSON 数组分片 `[{…},\n{…}]`
//
// 两种形态的元素外层都是 {"response": <GenerateContentResponse>, "traceId": "..."}，
// 因此统一先剥一层 response 再解析 Gemini 结构。
type StreamParser struct {
	r         *bufio.Reader
	mode      mode
	pending   []ir.StreamEvent
	toolCount int
	usage     ir.Usage
	model     string
	id        string
	stop      ir.StopReason
	sawTool   bool
	tail      tailState
	usageSent bool
	sawErr    error
}

type tailState int

const (
	tailNone tailState = iota
	tailUsage
	tailStop
)

type mode int

const (
	modeUnknown mode = iota
	modeSSE
	modeArray
)

// NewStreamParser 构造解析器。
func NewStreamParser(r io.Reader) *StreamParser {
	return &StreamParser{
		r:    bufio.NewReaderSize(r, 64<<10),
		mode: modeUnknown,
	}
}

// Next 读取下一个 IR 事件。返回 io.EOF 表示流正常结束。
func (p *StreamParser) Next() (ir.StreamEvent, error) {
	for {
		if len(p.pending) > 0 {
			ev := p.pending[0]
			p.pending = p.pending[1:]
			return ev, nil
		}
		line, err := p.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				// 上游结束：补发尾部的 stop / usage，然后才报 EOF
				if ev, ok := p.drainTail(); ok {
					return ev, nil
				}
				return nil, io.EOF
			}
			return nil, err
		}
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}

		if strings.HasPrefix(line, "data:") {
			p.mode = modeSSE
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "" {
				continue
			}
			if payload == "[DONE]" {
				if ev, ok := p.drainTail(); ok {
					return ev, nil
				}
				return ir.EvEnd{}, nil
			}
			if ev, ok := p.parseElementOpt(payload); ok {
				return ev, nil
			}
			// 解析不出来（半截对象）就丢掉这一片，继续读
			continue
		}

		// JSON-array 模式：`[{…},` / `{…}]` / 孤立 `{…}`
		if strings.HasPrefix(strings.TrimSpace(line), "{") || strings.HasPrefix(strings.TrimSpace(line), "[") {
			p.mode = modeArray
			trimmed := strings.Trim(strings.TrimSpace(line), "[],")
			if trimmed == "" {
				continue
			}
			if ev := p.parseArraySafe(trimmed); ev != nil {
				return ev, nil
			}
			continue
		}
	}
}

// drainTail 在流结束时按顺序补发 EvUsage 与 EvStop，只发一次。
func (p *StreamParser) drainTail() (ir.StreamEvent, bool) {
	switch p.tail {
	case tailNone:
		if p.usage.TotalTokens > 0 {
			p.tail = tailUsage
			return ir.EvUsage{Usage: p.usage}, true
		}
		p.tail = tailStop
		return p.finalStop(), true
	case tailUsage:
		p.tail = tailStop
		return p.finalStop(), true
	}
	return nil, false
}

func (p *StreamParser) finalStop() ir.EvStop {
	if p.sawTool {
		return ir.EvStop{Reason: ir.StopToolUse}
	}
	if p.stop == "" {
		p.stop = ir.StopNormal
	}
	return ir.EvStop{Reason: p.stop}
}

func (p *StreamParser) readLine() (string, error) {
	line, err := p.r.ReadString('\n')
	if err != nil {
		if len(line) > 0 {
			return strings.TrimRight(line, "\r\n"), nil
		}
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// parseArraySafe 处理数组分片里可能被截断的对象，截断则补齐后重试。
func (p *StreamParser) parseArraySafe(s string) ir.StreamEvent {
	if ev, ok := p.parseElementOpt(s); ok {
		return ev
	}
	// 尝试补齐右括号
	for i := 0; i < 4; i++ {
		s += "}"
		if ev, ok := p.parseElementOpt(s); ok {
			return ev
		}
	}
	return nil
}

// parseElementOpt 成功时返回事件与 true。
func (p *StreamParser) parseElementOpt(s string) (ir.StreamEvent, bool) {
	var envelope struct {
		Response json.RawMessage `json:"response"`
		TraceID  string          `json:"traceId"`
		Error    *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(s), &envelope); err != nil {
		return nil, false
	}
	if envelope.Error != nil {
		class := classifyUpstreamCode(envelope.Error.Code, envelope.Error.Status, envelope.Error.Message)
		return ir.EvError{Err: &ir.GatewayError{
			Class:    class,
			HTTP:     envelope.Error.Code,
			Message:  "上游流内错误: " + envelope.Error.Status,
			Upstream: envelope.Error.Message,
		}}, true
	}
	raw := envelope.Response
	if len(raw) == 0 {
		// 有的端点直接吐裸 Gemini 响应
		raw = json.RawMessage(s)
	}
	ev, ok := p.parseGeminiResponse(raw)
	return ev, ok
}

func classifyUpstreamCode(code int, status, msg string) ir.ErrClass {
	switch {
	case code == 429 || status == "RESOURCE_EXHAUSTED":
		return ir.ClassQuota
	case code == 403 || status == "PERMISSION_DENIED":
		return ir.ClassRisk
	case code == 401 || status == "UNAUTHENTICATED":
		return ir.ClassAuthExpired
	case code == 404:
		return ir.ClassModelNotFound
	case code == 400 && isContentPolicy(msg):
		return ir.ClassContentPolicy
	case code >= 500:
		return ir.ClassTransport
	}
	return ir.ClassUnknown
}

// geminiResponse 是剥壳后的 Gemini GenerateContentResponse 子集。
type geminiResponse struct {
	ResponseID     string `json:"responseId"`
	ModelVersion   string `json:"modelVersion"`
	Candidates     []struct {
		Content struct {
			Role  string        `json:"role"`
			Parts []geminiPart  `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
		Index        int    `json:"index"`
	} `json:"candidates"`
	UsageMetadata struct {
		PromptTokenCount        int `json:"promptTokenCount"`
		CandidatesTokenCount    int `json:"candidatesTokenCount"`
		TotalTokenCount         int `json:"totalTokenCount"`
		CachedContentTokenCount int `json:"cachedContentTokenCount"`
		ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
	} `json:"usageMetadata"`
	PromptFeedback *struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
}

type geminiPart struct {
	Text             *string          `json:"text"`
	Thought          bool             `json:"thought"`
	ThoughtSignature []byte           `json:"thoughtSignature"`
	FunctionCall     *json.RawMessage `json:"functionCall"`
	InlineData       *struct {
		MimeType string `json:"mimeType"`
		Data     []byte `json:"data"`
	} `json:"inlineData"`
}

// parseGeminiResponse 把一个分片翻译成 IR 事件。
func (p *StreamParser) parseGeminiResponse(raw []byte) (ir.StreamEvent, bool) {
	var gr geminiResponse
	if err := json.Unmarshal(raw, &gr); err != nil {
		return nil, false
	}

	if gr.PromptFeedback != nil && gr.PromptFeedback.BlockReason != "" {
		return ir.EvError{Err: &ir.GatewayError{
			Class:    ir.ClassContentPolicy,
			HTTP:     400,
			Message:  "提示词被上游拦截: " + gr.PromptFeedback.BlockReason,
			Upstream: string(raw),
		}}, true
	}

	if gr.ResponseID != "" && p.id == "" {
		p.id = gr.ResponseID
	}
	if gr.ModelVersion != "" {
		p.model = gr.ModelVersion
	}

	// 用量：优先级最高，通常出现在最后一个分片
	if gr.UsageMetadata.TotalTokenCount > 0 {
		p.usage = ir.Usage{
			PromptTokens:     gr.UsageMetadata.PromptTokenCount,
			CompletionTokens: gr.UsageMetadata.CandidatesTokenCount,
			TotalTokens:      gr.UsageMetadata.TotalTokenCount,
			CachedTokens:     gr.UsageMetadata.CachedContentTokenCount,
			ThoughtsTokens:   gr.UsageMetadata.ThoughtsTokenCount,
		}
	}

	if len(gr.Candidates) == 0 {
		// 只有用量没有候选：先把用量事件抛出去
		if gr.UsageMetadata.TotalTokenCount > 0 {
			return ir.EvUsage{Usage: p.usage}, true
		}
		return nil, false
	}

	cand := gr.Candidates[0]
	if cand.FinishReason != "" {
		p.stop = mapFinishReason(cand.FinishReason)
	}

	var events []ir.StreamEvent
	for i, part := range cand.Content.Parts {
		switch {
		case part.FunctionCall != nil:
			var fc struct {
				ID   string          `json:"id"`
				Name string          `json:"name"`
				Args json.RawMessage `json:"args"`
			}
			if err := json.Unmarshal(*part.FunctionCall, &fc); err != nil {
				continue
			}
			p.sawTool = true
			id := fc.ID
			if id == "" {
				id = toolCallID(fc.Name, fc.Args)
			}
			if len(part.ThoughtSignature) > 0 {
				cache.StoreToolSignature(id, base64.StdEncoding.EncodeToString(part.ThoughtSignature))
			}
			idx := p.toolCount
			p.toolCount++
			events = append(events, ir.EvToolDelta{
				Index:            idx,
				ID:               id,
				Name:             fc.Name,
				ArgsFragment:     string(fc.Args),
				ThoughtSignature: part.ThoughtSignature,
			})
		case part.Text != nil:
			text := *part.Text
			// 铁律（对齐 Antigravity-Manager）：只认 thought=true 为思考块；
			// 若 thought=false 且 text 非空但附带 thoughtSignature（Gemini 3 非流式/收尾常见形态），
			// 必须先输出真实 TextPart，再额外保留签名，绝不能把正文吞成 ThinkingPart。
			if part.Thought {
				events = append(events, ir.EvThinking{Index: i, Text: text, Signature: part.ThoughtSignature})
			} else if text != "" {
				events = append(events, ir.EvDelta{Index: i, Part: ir.TextPart{Text: text}})
				if len(part.ThoughtSignature) > 0 {
					events = append(events, ir.EvThinking{Index: i, Signature: part.ThoughtSignature})
				}
			} else if len(part.ThoughtSignature) > 0 {
				events = append(events, ir.EvThinking{Index: i, Signature: part.ThoughtSignature})
			}
		case len(part.ThoughtSignature) > 0:
			events = append(events, ir.EvThinking{Index: i, Signature: part.ThoughtSignature})
		case part.InlineData != nil:
			events = append(events, ir.EvDelta{Index: i, Part: ir.ImagePart{
				MimeType: part.InlineData.MimeType,
				Data:     part.InlineData.Data,
			}})
		}
	}

	if len(events) > 0 {
		if len(events) > 1 {
			p.pending = append(p.pending, events[1:]...)
		}
		return events[0], true
	}

	// 本片只有 finishReason + usage
	if cand.FinishReason != "" {
		if gr.UsageMetadata.TotalTokenCount > 0 {
			return ir.EvUsage{Usage: p.usage}, true
		}
		return ir.EvStop{Reason: p.stop}, true
	}
	return nil, false
}

func mapFinishReason(s string) ir.StopReason {
	switch s {
	case "STOP":
		return ir.StopNormal
	case "MAX_TOKENS":
		return ir.StopMaxTokens
	case "SAFETY", "PROHIBITED_CONTENT", "RECITATION", "BLOCKLIST":
		return ir.StopSafety
	case "MALFORMED_FUNCTION_CALL", "UNEXPECTED_TOOL_CALL":
		return ir.StopToolUse
	case "OTHER", "FINISH_REASON_UNSPECIFIED", "":
		return ir.StopOther
	}
	return ir.StopOther
}

func (p *StreamParser) parseErrorPayload(line string) *ir.GatewayError {
	var payload struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(line), &payload); err != nil {
		return nil
	}
	if payload.Error.Message == "" && payload.Error.Status == "" {
		return nil
	}
	return &ir.GatewayError{
		Class:    classifyUpstreamCode(payload.Error.Code, payload.Error.Status, payload.Error.Message),
		HTTP:     payload.Error.Code,
		Message:  "上游错误: " + payload.Error.Status,
		Upstream: payload.Error.Message,
	}
}

// NonStreamResult 从完整响应体（非流式）中提取文本与工具调用。
func NonStreamResult(raw []byte) (*ir.Response, error) {
	var envelope struct {
		Response json.RawMessage `json:"response"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	inner := envelope.Response
	if len(inner) == 0 {
		inner = raw
	}
	var gr geminiResponse
	if err := json.Unmarshal(inner, &gr); err != nil {
		return nil, err
	}
	if gr.PromptFeedback != nil && gr.PromptFeedback.BlockReason != "" {
		return nil, &ir.GatewayError{
			Class:    ir.ClassContentPolicy,
			HTTP:     400,
			Message:  "提示词被上游拦截: " + gr.PromptFeedback.BlockReason,
			Upstream: string(inner),
		}
	}
	resp := &ir.Response{
		ID:    gr.ResponseID,
		Model: gr.ModelVersion,
		Usage: ir.Usage{
			PromptTokens:     gr.UsageMetadata.PromptTokenCount,
			CompletionTokens: gr.UsageMetadata.CandidatesTokenCount,
			TotalTokens:      gr.UsageMetadata.TotalTokenCount,
			CachedTokens:     gr.UsageMetadata.CachedContentTokenCount,
			ThoughtsTokens:   gr.UsageMetadata.ThoughtsTokenCount,
		},
		StopReason: ir.StopNormal,
	}
	if len(gr.Candidates) > 0 {
		c := gr.Candidates[0]
		resp.StopReason = mapFinishReason(c.FinishReason)
		for _, part := range c.Content.Parts {
			switch {
			case part.FunctionCall != nil:
				var fc struct {
					ID   string          `json:"id"`
					Name string          `json:"name"`
					Args json.RawMessage `json:"args"`
				}
				if json.Unmarshal(*part.FunctionCall, &fc) == nil {
					id := fc.ID
					if id == "" {
						id = toolCallID(fc.Name, fc.Args)
					}
					if len(part.ThoughtSignature) > 0 {
						cache.StoreToolSignature(id, base64.StdEncoding.EncodeToString(part.ThoughtSignature))
					}
					resp.Parts = append(resp.Parts, ir.ToolCallPart{ID: id, Name: fc.Name, Args: fc.Args})
					resp.StopReason = ir.StopToolUse
				}
			case part.Text != nil:
				text := *part.Text
				if part.Thought {
					resp.Parts = append(resp.Parts, ir.ThinkingPart{Text: text, Signature: part.ThoughtSignature})
				} else if text != "" {
					resp.Parts = append(resp.Parts, ir.TextPart{Text: text})
					if len(part.ThoughtSignature) > 0 {
						resp.Parts = append(resp.Parts, ir.ThinkingPart{Signature: part.ThoughtSignature})
					}
				} else if len(part.ThoughtSignature) > 0 {
					resp.Parts = append(resp.Parts, ir.ThinkingPart{Signature: part.ThoughtSignature})
				}
			case len(part.ThoughtSignature) > 0:
				resp.Parts = append(resp.Parts, ir.ThinkingPart{Signature: part.ThoughtSignature})
			case part.InlineData != nil:
				resp.Parts = append(resp.Parts, ir.ImagePart{
					MimeType: part.InlineData.MimeType,
					Data:     part.InlineData.Data,
				})
			}
		}
	}
	return resp, nil
}

// toolCallID 生成稳定的工具调用 ID。上游 functionCall 通常不带 id，
// 用 name+args 的哈希保证同一调用在重试与多轮回传时保持一致。
func toolCallID(name string, args []byte) string {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write(args)
	return "call_" + hex.EncodeToString(h.Sum(nil))[:12]
}

// IsSSE 判断响应是不是 SSE（用于日志与调试）。
func IsSSE(body []byte) bool {
	return bytes.HasPrefix(bytes.TrimSpace(body), []byte("data:"))
}
