// Package outbound 把 IR 事件编码成三种下游协议的流式输出。
package outbound

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

// Protocol 标明出站协议。
type Protocol string

const (
	ProtoOpenAI          Protocol = "openai"
	ProtoOpenAIResponses Protocol = "openai_responses"
	ProtoClaude          Protocol = "claude"
	ProtoGemini          Protocol = "gemini"
)

// Writer 是流式编码器接口。
type Writer interface {
	// Start 写首事件（协议头 + 起始块）。
	Start(id, model string) error
	// Event 写一个 IR 事件。
	Event(ev ir.StreamEvent) error
	// Close 写终止事件并 flush。
	Close() error
	// WroteBytes 表示是否已经写出去过内容（首字节分界判断用）。
	WroteBytes() bool
	// SetUsage 在拿到用量后回填，供终止事件使用。
	SetUsage(u ir.Usage)
}

// New 按协议构造 Writer。
func New(p Protocol, w http.ResponseWriter, flusher http.Flusher, model string) Writer {
	base := base{w: w, f: flusher, model: model}
	switch p {
	case ProtoOpenAIResponses:
		return &responsesWriter{base: base}
	case ProtoClaude:
		return &claudeWriter{base: base}
	case ProtoGemini:
		return &geminiWriter{base: base}
	default:
		return &openaiWriter{base: base}
	}
}

type base struct {
	w       http.ResponseWriter
	f       http.Flusher
	model   string
	wrote   bool
	started bool
	closed  bool
	seq     int
	toolIdx int
	usage   ir.Usage
	id      string
}

func (b *base) WroteBytes() bool { return b.wrote }

func (b *base) SetUsage(u ir.Usage) { b.usage = u }

func (b *base) setSSEHeader() {
	h := b.w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
}

func (b *base) writeRaw(s string) error {
	b.wrote = true
	if _, err := b.w.Write([]byte(s)); err != nil {
		return err
	}
	if b.f != nil {
		b.f.Flush()
	}
	return nil
}

func (b *base) writeData(payload any) error {
	buf, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return b.writeRaw("data: " + string(buf) + "\n\n")
}

func (b *base) writeEvent(name string, payload any) error {
	buf, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return b.writeRaw("event: " + name + "\ndata: " + string(buf) + "\n\n")
}

// ---- OpenAI ----

type openaiWriter struct {
	base
	errSent bool
}

func (o *openaiWriter) Start(id, model string) error {
	o.setSSEHeader()
	o.started = true
	o.id = id
	return o.writeData(map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"delta":         map[string]any{"role": "assistant"},
			"finish_reason": nil,
		}},
	})
}

func (o *openaiWriter) Event(ev ir.StreamEvent) error {
	switch e := ev.(type) {
	case ir.EvDelta:
		if tp, ok := e.Part.(ir.TextPart); ok {
			return o.writeData(map[string]any{
				"id": o.id, "object": "chat.completion.chunk",
				"created": time.Now().Unix(), "model": o.model,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": tp.Text}, "finish_reason": nil}},
			})
		}
		if ip, ok := e.Part.(ir.ImagePart); ok && len(ip.Data) > 0 {
			mime := ip.MimeType
			if mime == "" {
				mime = "image/png"
			}
			md := fmt.Sprintf("![image](data:%s;base64,%s)", mime, b64(ip.Data))
			return o.writeData(map[string]any{
				"id": o.id, "object": "chat.completion.chunk",
				"created": time.Now().Unix(), "model": o.model,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": md}, "finish_reason": nil}},
			})
		}
	case ir.EvThinking:
		if e.Text == "" {
			return nil
		}
		return o.writeData(map[string]any{
			"id": o.id, "object": "chat.completion.chunk",
			"created": time.Now().Unix(), "model": o.model,
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"reasoning_content": e.Text}, "finish_reason": nil}},
		})
	case ir.EvToolDelta:
		idx := e.Index
		if idx < 0 {
			idx = o.toolIdx
		} else {
			o.toolIdx = idx
		}
		tc := map[string]any{"index": idx, "function": map[string]any{"arguments": e.ArgsFragment}}
		if e.ID != "" {
			tc["id"] = e.ID
			tc["type"] = "function"
			tc["function"] = map[string]any{"name": e.Name, "arguments": e.ArgsFragment}
		}
		return o.writeData(map[string]any{
			"id": o.id, "object": "chat.completion.chunk",
			"created": time.Now().Unix(), "model": o.model,
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"tool_calls": []any{tc}}, "finish_reason": nil}},
		})
	case ir.EvUsage:
		o.usage = e.Usage
	case ir.EvStop:
		return o.writeData(map[string]any{
			"id": o.id, "object": "chat.completion.chunk",
			"created": time.Now().Unix(), "model": o.model,
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": stopToOpenAI(e.Reason)}},
			"usage":   openaiUsage(o.usage),
		})
	case ir.EvError:
		return o.errorEvent(e.Err)
	}
	return nil
}

func (o *openaiWriter) errorEvent(e *ir.GatewayError) error {
	if e == nil {
		return nil
	}
	o.errSent = true
	return o.writeData(map[string]any{"error": map[string]any{
		"type":    "upstream_error",
		"code":    string(e.Class),
		"message": e.Message,
	}})
}

func (o *openaiWriter) Close() error {
	if o.closed {
		return nil
	}
	o.closed = true
	if !o.errSent {
		_ = o.writeRaw("data: [DONE]\n\n")
	}
	return nil
}

func openaiUsage(u ir.Usage) map[string]any {
	pt := u.PromptTokens
	ct := u.CompletionTokens
	tt := u.TotalTokens
	if tt == 0 {
		tt = pt + ct
	}
	m := map[string]any{"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": tt}
	if u.CachedTokens > 0 {
		m["prompt_tokens_details"] = map[string]any{"cached_tokens": u.CachedTokens}
	}
	return m
}

func stopToOpenAI(r ir.StopReason) string {
	switch r {
	case ir.StopMaxTokens:
		return "length"
	case ir.StopToolUse:
		return "tool_calls"
	case ir.StopSafety:
		return "content_filter"
	}
	return "stop"
}

// ---- OpenAI Responses API (/v1/responses) ----

type responsesWriter struct {
	base
	createdAt     int64
	outputIndex   int
	openKind      string // "" | "reasoning" | "message" | "function_call"
	openItemID    string
	openCallID    string
	openToolName  string
	textBuf       strings.Builder
	reasonBuf     strings.Builder
	argsBuf       strings.Builder
	completedOuts []map[string]any
	errSent       bool
	completedSent bool
}

func (r *responsesWriter) nextSeq() int {
	n := r.seq
	r.seq++
	return n
}

func (r *responsesWriter) emit(eventType string, payload map[string]any) error {
	payload["type"] = eventType
	payload["sequence_number"] = r.nextSeq()
	return r.writeEvent(eventType, payload)
}

func (r *responsesWriter) baseResponse(status string, output []map[string]any) map[string]any {
	if output == nil {
		output = []map[string]any{}
	}
	total := r.usage.TotalTokens
	if total == 0 {
		total = r.usage.PromptTokens + r.usage.CompletionTokens
	}
	resp := map[string]any{
		"id":         r.id,
		"object":     "response",
		"created_at": r.createdAt,
		"status":     status,
		"model":      r.model,
		"output":     output,
	}
	if status == "completed" {
		resp["usage"] = map[string]any{
			"input_tokens":  r.usage.PromptTokens,
			"output_tokens": r.usage.CompletionTokens,
			"total_tokens":  total,
			"input_tokens_details": map[string]any{
				"cached_tokens": r.usage.CachedTokens,
			},
			"output_tokens_details": map[string]any{
				"reasoning_tokens": r.usage.ThoughtsTokens,
			},
		}
	}
	return resp
}

func (r *responsesWriter) Start(id, model string) error {
	r.setSSEHeader()
	r.started = true
	if !strings.HasPrefix(id, "resp_") {
		id = "resp_" + id
	}
	r.id = id
	r.createdAt = time.Now().Unix()
	if err := r.emit("response.created", map[string]any{
		"response": r.baseResponse("in_progress", nil),
	}); err != nil {
		return err
	}
	return r.emit("response.in_progress", map[string]any{
		"response": r.baseResponse("in_progress", nil),
	})
}

func (r *responsesWriter) closeOpenItem() error {
	switch r.openKind {
	case "reasoning":
		txt := r.reasonBuf.String()
		if err := r.emit("response.reasoning_summary_text.done", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"summary_index": 0,
			"text":          txt,
		}); err != nil {
			return err
		}
		if err := r.emit("response.reasoning_summary_part.done", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"summary_index": 0,
			"part":          map[string]any{"type": "summary_text", "text": txt},
		}); err != nil {
			return err
		}
		item := map[string]any{
			"id":      r.openItemID,
			"type":    "reasoning",
			"status":  "completed",
			"summary": []map[string]any{{"type": "summary_text", "text": txt}},
		}
		if err := r.emit("response.output_item.done", map[string]any{
			"output_index": r.outputIndex,
			"item":         item,
		}); err != nil {
			return err
		}
		r.completedOuts = append(r.completedOuts, item)
		r.reasonBuf.Reset()
		r.outputIndex++
	case "message":
		txt := r.textBuf.String()
		if err := r.emit("response.output_text.done", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"content_index": 0,
			"text":          txt,
		}); err != nil {
			return err
		}
		if err := r.emit("response.content_part.done", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"content_index": 0,
			"part":          map[string]any{"type": "output_text", "text": txt, "annotations": []any{}},
		}); err != nil {
			return err
		}
		item := map[string]any{
			"id":     r.openItemID,
			"type":   "message",
			"status": "completed",
			"role":   "assistant",
			"content": []map[string]any{{
				"type":        "output_text",
				"text":        txt,
				"annotations": []any{},
			}},
		}
		if err := r.emit("response.output_item.done", map[string]any{
			"output_index": r.outputIndex,
			"item":         item,
		}); err != nil {
			return err
		}
		r.completedOuts = append(r.completedOuts, item)
		r.textBuf.Reset()
		r.outputIndex++
	case "function_call":
		args := r.argsBuf.String()
		if args == "" {
			args = "{}"
		}
		if err := r.emit("response.function_call_arguments.done", map[string]any{
			"item_id":      r.openItemID,
			"output_index": r.outputIndex,
			"arguments":    args,
		}); err != nil {
			return err
		}
		item := map[string]any{
			"id":        r.openItemID,
			"type":      "function_call",
			"status":    "completed",
			"call_id":   r.openCallID,
			"name":      r.openToolName,
			"arguments": args,
		}
		if err := r.emit("response.output_item.done", map[string]any{
			"output_index": r.outputIndex,
			"item":         item,
		}); err != nil {
			return err
		}
		r.completedOuts = append(r.completedOuts, item)
		r.argsBuf.Reset()
		r.outputIndex++
	}
	r.openKind = ""
	r.openItemID = ""
	r.openCallID = ""
	r.openToolName = ""
	return nil
}

func (r *responsesWriter) Event(ev ir.StreamEvent) error {
	switch e := ev.(type) {
	case ir.EvThinking:
		if e.Text == "" {
			return nil
		}
		if r.openKind != "reasoning" {
			if err := r.closeOpenItem(); err != nil {
				return err
			}
			r.openKind = "reasoning"
			r.openItemID = fmt.Sprintf("rs_%s_%d", r.id, r.outputIndex)
			if err := r.emit("response.output_item.added", map[string]any{
				"output_index": r.outputIndex,
				"item": map[string]any{
					"id":      r.openItemID,
					"type":    "reasoning",
					"status":  "in_progress",
					"summary": []any{},
				},
			}); err != nil {
				return err
			}
			if err := r.emit("response.reasoning_summary_part.added", map[string]any{
				"item_id":       r.openItemID,
				"output_index":  r.outputIndex,
				"summary_index": 0,
				"part":          map[string]any{"type": "summary_text", "text": ""},
			}); err != nil {
				return err
			}
		}
		r.reasonBuf.WriteString(e.Text)
		return r.emit("response.reasoning_summary_text.delta", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"summary_index": 0,
			"delta":         e.Text,
		})
	case ir.EvDelta:
		tp, ok := e.Part.(ir.TextPart)
		if !ok {
			return nil
		}
		if r.openKind != "message" {
			if err := r.closeOpenItem(); err != nil {
				return err
			}
			r.openKind = "message"
			r.openItemID = fmt.Sprintf("msg_%s_%d", r.id, r.outputIndex)
			if err := r.emit("response.output_item.added", map[string]any{
				"output_index": r.outputIndex,
				"item": map[string]any{
					"id":      r.openItemID,
					"type":    "message",
					"status":  "in_progress",
					"role":    "assistant",
					"content": []any{},
				},
			}); err != nil {
				return err
			}
			if err := r.emit("response.content_part.added", map[string]any{
				"item_id":       r.openItemID,
				"output_index":  r.outputIndex,
				"content_index": 0,
				"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
			}); err != nil {
				return err
			}
		}
		r.textBuf.WriteString(tp.Text)
		return r.emit("response.output_text.delta", map[string]any{
			"item_id":       r.openItemID,
			"output_index":  r.outputIndex,
			"content_index": 0,
			"delta":         tp.Text,
		})
	case ir.EvToolDelta:
		if r.openKind != "function_call" || (e.ID != "" && e.ID != r.openCallID) {
			if err := r.closeOpenItem(); err != nil {
				return err
			}
			callID := e.ID
			if callID == "" {
				callID = fmt.Sprintf("call_%d", r.outputIndex)
			}
			r.openKind = "function_call"
			r.openCallID = callID
			r.openToolName = e.Name
			r.openItemID = "fc_" + callID
			if err := r.emit("response.output_item.added", map[string]any{
				"output_index": r.outputIndex,
				"item": map[string]any{
					"id":        r.openItemID,
					"type":      "function_call",
					"status":    "in_progress",
					"call_id":   r.openCallID,
					"name":      r.openToolName,
					"arguments": "",
				},
			}); err != nil {
				return err
			}
		}
		if e.ArgsFragment != "" {
			r.argsBuf.WriteString(e.ArgsFragment)
			return r.emit("response.function_call_arguments.delta", map[string]any{
				"item_id":      r.openItemID,
				"output_index": r.outputIndex,
				"delta":        e.ArgsFragment,
			})
		}
	case ir.EvUsage:
		r.usage = e.Usage
	case ir.EvStop:
		if err := r.closeOpenItem(); err != nil {
			return err
		}
		r.completedSent = true
		return r.emit("response.completed", map[string]any{
			"response": r.baseResponse("completed", r.completedOuts),
		})
	case ir.EvError:
		if e.Err == nil {
			return nil
		}
		r.errSent = true
		return r.emit("response.failed", map[string]any{
			"response": map[string]any{
				"id":     r.id,
				"object": "response",
				"status": "failed",
				"error": map[string]any{
					"code":    string(e.Err.Class),
					"message": e.Err.Message,
				},
			},
		})
	}
	return nil
}

func (r *responsesWriter) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.errSent || r.completedSent {
		return nil
	}
	_ = r.closeOpenItem()
	r.completedSent = true
	return r.emit("response.completed", map[string]any{
		"response": r.baseResponse("completed", r.completedOuts),
	})
}

// ---- Claude ----

type claudeWriter struct {
	base
	blockIndex int
	openKind   string // "" | "thinking" | "text" | "tool"
	openToolID string
	errSent    bool
}

func (c *claudeWriter) closeOpenBlock() error {
	if c.openKind == "" {
		return nil
	}
	err := c.writeEvent("content_block_stop", map[string]any{
		"type":  "content_block_stop",
		"index": c.blockIndex,
	})
	c.blockIndex++
	c.openKind = ""
	c.openToolID = ""
	return err
}

func (c *claudeWriter) Start(id, model string) error {
	c.setSSEHeader()
	c.started = true
	return c.writeEvent("message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": id, "type": "message", "role": "assistant", "model": c.model,
			"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
			"usage": map[string]any{"input_tokens": 0, "output_tokens": 0},
		},
	})
}

func (c *claudeWriter) Event(ev ir.StreamEvent) error {
	switch e := ev.(type) {
	case ir.EvDelta:
		tp, ok := e.Part.(ir.TextPart)
		if !ok {
			return nil
		}
		if c.openKind != "text" {
			if err := c.closeOpenBlock(); err != nil {
				return err
			}
			if err := c.writeEvent("content_block_start", map[string]any{
				"type": "content_block_start", "index": c.blockIndex,
				"content_block": map[string]any{"type": "text", "text": ""},
			}); err != nil {
				return err
			}
			c.openKind = "text"
		}
		return c.writeEvent("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": c.blockIndex,
			"delta": map[string]any{"type": "text_delta", "text": tp.Text},
		})
	case ir.EvThinking:
		if e.Text == "" && len(e.Signature) == 0 {
			return nil
		}
		if c.openKind != "thinking" {
			if err := c.closeOpenBlock(); err != nil {
				return err
			}
			if err := c.writeEvent("content_block_start", map[string]any{
				"type": "content_block_start", "index": c.blockIndex,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			}); err != nil {
				return err
			}
			c.openKind = "thinking"
		}
		if e.Text != "" {
			if err := c.writeEvent("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": c.blockIndex,
				"delta": map[string]any{"type": "thinking_delta", "thinking": e.Text},
			}); err != nil {
				return err
			}
		}
		if len(e.Signature) > 0 {
			return c.writeEvent("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": c.blockIndex,
				"delta": map[string]any{"type": "signature_delta", "signature": b64(e.Signature)},
			})
		}
	case ir.EvToolDelta:
		if c.openKind != "tool" || (e.ID != "" && e.ID != c.openToolID) {
			if err := c.closeOpenBlock(); err != nil {
				return err
			}
			if err := c.writeEvent("content_block_start", map[string]any{
				"type": "content_block_start", "index": c.blockIndex,
				"content_block": map[string]any{"type": "tool_use", "id": e.ID, "name": e.Name, "input": map[string]any{}},
			}); err != nil {
				return err
			}
			c.openKind = "tool"
			c.openToolID = e.ID
		}
		if e.ArgsFragment != "" {
			return c.writeEvent("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": c.blockIndex,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": e.ArgsFragment},
			})
		}
	case ir.EvUsage:
		c.usage = e.Usage
	case ir.EvStop:
		if err := c.closeOpenBlock(); err != nil {
			return err
		}
		usageMap := map[string]any{
			"input_tokens":  c.usage.PromptTokens,
			"output_tokens": c.usage.CompletionTokens,
		}
		if c.usage.CachedTokens > 0 {
			usageMap["cache_read_input_tokens"] = c.usage.CachedTokens
		}
		return c.writeEvent("message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": stopToClaude(e.Reason), "stop_sequence": nil},
			"usage": usageMap,
		})
	case ir.EvError:
		return c.errorEvent(e.Err)
	}
	return nil
}

func (c *claudeWriter) errorEvent(e *ir.GatewayError) error {
	if e == nil {
		return nil
	}
	c.errSent = true
	return c.writeEvent("error", map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    "api_error",
			"message": e.Message,
		},
	})
}

func (c *claudeWriter) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	if c.errSent {
		return nil
	}
	return c.writeEvent("message_stop", map[string]any{"type": "message_stop"})
}

func stopToClaude(r ir.StopReason) string {
	switch r {
	case ir.StopMaxTokens:
		return "max_tokens"
	case ir.StopToolUse:
		return "tool_use"
	case ir.StopSequence:
		return "stop_sequence"
	}
	return "end_turn"
}

// ---- Gemini ----

type geminiWriter struct {
	base
}

func (g *geminiWriter) Start(id, model string) error {
	g.setSSEHeader()
	g.started = true
	return nil
}

func (g *geminiWriter) Event(ev ir.StreamEvent) error {
	switch e := ev.(type) {
	case ir.EvDelta:
		if tp, ok := e.Part.(ir.TextPart); ok {
			return g.geminiChunk(map[string]any{"text": tp.Text}, nil)
		}
		if ip, ok := e.Part.(ir.ImagePart); ok {
			return g.geminiChunk(map[string]any{
				"inlineData": map[string]any{"mimeType": ip.MimeType, "data": b64(ip.Data)},
			}, nil)
		}
	case ir.EvThinking:
		// 纯签名帧与上游保持一致：只有 thoughtSignature，不带 text/thought
		if e.Text == "" && len(e.Signature) > 0 {
			return g.geminiChunk(map[string]any{"thoughtSignature": b64(e.Signature)}, nil)
		}
		part := map[string]any{"text": e.Text, "thought": true}
		if len(e.Signature) > 0 {
			part["thoughtSignature"] = b64(e.Signature)
		}
		return g.geminiChunk(part, nil)
	case ir.EvToolDelta:
		var args any = map[string]any{}
		if e.ArgsFragment != "" {
			_ = json.Unmarshal([]byte(e.ArgsFragment), &args)
		}
		fc := map[string]any{"name": e.Name, "args": args}
		if e.ID != "" {
			fc["id"] = e.ID
		}
		part := map[string]any{"functionCall": fc}
		if len(e.ThoughtSignature) > 0 {
			part["thoughtSignature"] = b64(e.ThoughtSignature)
		}
		return g.geminiChunk(part, nil)
	case ir.EvUsage:
		g.usage = e.Usage
	case ir.EvStop:
		finish := geminiFinish(e.Reason)
		return g.writeData(map[string]any{
			"candidates": []map[string]any{{
				"content":      map[string]any{"role": "model", "parts": []any{}},
				"finishReason": finish,
				"index":        0,
			}},
			"usageMetadata": map[string]any{
				"promptTokenCount":        g.usage.PromptTokens,
				"candidatesTokenCount":    g.usage.CompletionTokens,
				"totalTokenCount":         g.usage.TotalTokens,
				"cachedContentTokenCount": g.usage.CachedTokens,
			},
		})
	case ir.EvError:
		if e.Err == nil {
			return nil
		}
		return g.writeData(map[string]any{"error": map[string]any{
			"code":    e.Err.HTTP,
			"message": e.Err.Message,
			"status":  strings.ToUpper(string(e.Err.Class)),
		}})
	}
	return nil
}

func (g *geminiWriter) geminiChunk(part map[string]any, finish any) error {
	cand := map[string]any{
		"content": map[string]any{"role": "model", "parts": []any{part}},
		"index":   0,
	}
	if finish != nil {
		cand["finishReason"] = finish
	}
	return g.writeData(map[string]any{"candidates": []any{cand}})
}

func (g *geminiWriter) Close() error {
	g.closed = true
	return nil
}

func geminiFinish(r ir.StopReason) string {
	switch r {
	case ir.StopMaxTokens:
		return "MAX_TOKENS"
	case ir.StopToolUse:
		return "STOP"
	case ir.StopSafety:
		return "SAFETY"
	case ir.StopSequence:
		return "STOP"
	}
	return "STOP"
}

func b64(b []byte) string {
	// 标准 base64，带 padding
	const tbl = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	var sb strings.Builder
	for i := 0; i < len(b); i += 3 {
		var n uint32
		rem := len(b) - i
		n = uint32(b[i]) << 16
		if rem > 1 {
			n |= uint32(b[i+1]) << 8
		}
		if rem > 2 {
			n |= uint32(b[i+2])
		}
		sb.WriteByte(tbl[(n>>18)&63])
		sb.WriteByte(tbl[(n>>12)&63])
		if rem > 1 {
			sb.WriteByte(tbl[(n>>6)&63])
		} else {
			sb.WriteByte('=')
		}
		if rem > 2 {
			sb.WriteByte(tbl[n&63])
		} else {
			sb.WriteByte('=')
		}
	}
	return sb.String()
}

var _ = fmt.Sprintf
