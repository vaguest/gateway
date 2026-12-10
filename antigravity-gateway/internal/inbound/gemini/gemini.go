// Package gemini 实现 Gemini 协议（v1beta）的入站解码。
//
// 单机 M1 阶段：解码成 IR 后重新编码成上游标准 Gemini GenerateContentRequest。
// L2（字节直通）路径跳过 IR，直接把下游 body 作为 request 塞进信封，
// 这样上游看到的内容与客户端发的完全一致（只改 model/project）。
package gemini

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/local/antigravity-gateway/internal/cache"
	"github.com/local/antigravity-gateway/internal/ir"
)

// rawRequest 是下游 Gemini 请求的原始结构。
type rawRequest struct {
	Contents          []rawContent     `json:"contents"`
	SystemInstruction *rawContent      `json:"systemInstruction"`
	GenerationConfig  json.RawMessage  `json:"generationConfig"`
	Tools             []json.RawMessage `json:"tools"`
	ToolConfig        json.RawMessage  `json:"toolConfig"`
	SafetySettings    json.RawMessage  `json:"safetySettings"`
	Model             string           `json:"-"`
}

type rawContent struct {
	Role  string    `json:"role"`
	Parts []rawPart `json:"parts"`
}

type rawPart struct {
	Text             *string          `json:"text"`
	Thought          bool             `json:"thought"`
	ThoughtSignature string           `json:"thoughtSignature"`
	FunctionCall     *json.RawMessage `json:"functionCall"`
	FunctionResponse *json.RawMessage `json:"functionResponse"`
	InlineData       *struct {
		MimeType string `json:"mimeType"`
		Data     string `json:"data"`
	} `json:"inlineData"`
	FileData *struct {
		MimeType string `json:"mimeType"`
		FileURI  string `json:"fileUri"`
	} `json:"fileData"`
}

// Decode 把下游 Gemini 请求解析成 IR。
func Decode(model string, body []byte) (*ir.Request, error) {
	var r rawRequest
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "请求体不是合法 JSON", Cause: err}
	}

	req := &ir.Request{
		Model:   model,
		RawBody: body,
		Stream:  false,
	}

	if r.SystemInstruction != nil {
		for _, p := range r.SystemInstruction.Parts {
			if p.Text != nil {
				req.System = append(req.System, ir.TextPart{Text: *p.Text})
			}
		}
	}

	for _, c := range r.Contents {
		msg := ir.Message{Role: mapRole(c.Role)}
		for _, p := range c.Parts {
			part, err := convertPart(p)
			if err != nil {
				return nil, err
			}
			if part != nil {
				msg.Parts = append(msg.Parts, part)
			}
		}
		req.Messages = append(req.Messages, msg)
	}

	if len(r.GenerationConfig) > 0 {
		req.Gen = decodeGenConfig(r.GenerationConfig)
	}

	for _, t := range r.Tools {
		req.Tools = append(req.Tools, decodeTools(t)...)
	}

	if len(r.ToolConfig) > 0 {
		req.ToolChoice = decodeToolConfig(r.ToolConfig)
	}

	return req, nil
}

func mapRole(role string) ir.Role {
	switch role {
	case "model":
		return ir.RoleAssistant
	case "user", "":
		return ir.RoleUser
	}
	return ir.RoleUser
}

func convertPart(p rawPart) (ir.ContentPart, error) {
	switch {
	case p.FunctionCall != nil:
		var fc struct {
			ID   string          `json:"id"`
			Name string          `json:"name"`
			Args json.RawMessage `json:"args"`
		}
		if err := json.Unmarshal(*p.FunctionCall, &fc); err != nil {
			return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "functionCall 解析失败", Cause: err}
		}
		id := fc.ID
		if id == "" {
			id = fc.Name
		}
		return ir.ToolCallPart{ID: id, Name: fc.Name, Args: fc.Args}, nil
	case p.FunctionResponse != nil:
		var fr struct {
			ID       string          `json:"id"`
			Name     string          `json:"name"`
			Response json.RawMessage `json:"response"`
		}
		if err := json.Unmarshal(*p.FunctionResponse, &fr); err != nil {
			return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "functionResponse 解析失败", Cause: err}
		}
		callID := fr.ID
		if callID == "" {
			callID = fr.Name
		}
		return ir.ToolResultPart{CallID: callID, Name: fr.Name, Result: fr.Response}, nil
	case p.InlineData != nil:
		data, err := decodeBase64(p.InlineData.Data)
		if err != nil {
			return nil, &ir.GatewayError{Class: ir.ClassBadRequest, HTTP: 400, Message: "inlineData 不是合法 base64", Cause: err}
		}
		return ir.ImagePart{MimeType: p.InlineData.MimeType, Data: data}, nil
	case p.FileData != nil:
		return ir.FilePart{URI: p.FileData.FileURI, MimeType: p.FileData.MimeType}, nil
	case p.Text != nil:
		if p.Thought || len(p.ThoughtSignature) > 0 {
			return ir.ThinkingPart{Text: *p.Text, Signature: decodeSigLenient(p.ThoughtSignature)}, nil
		}
		return ir.TextPart{Text: *p.Text}, nil
	case len(p.ThoughtSignature) > 0:
		return ir.ThinkingPart{Signature: decodeSigLenient(p.ThoughtSignature)}, nil
	}
	// 空 part 或上游私有扩展字段：跳过而不阻断 L2 透传
	return nil, nil
}

func decodeSigLenient(s string) []byte {
	if s == "" {
		return nil
	}
	if b, err := decodeBase64(s); err == nil {
		return b
	}
	return []byte(s)
}

// ---- 编码：IR → 标准 Gemini request（上游信封内层）----

// Encode 把 IR 编码成上游需要的 Gemini GenerateContentRequest。
// passthrough=true 时优先用 RawBody（L2：内容零改动，仅在 Gemini 目标模型缺失 functionCall.thoughtSignature 时补齐防 400）。
func Encode(req *ir.Request, upModel string, passthrough bool) ([]byte, error) {
	if passthrough && len(req.RawBody) > 0 {
		var probe map[string]any
		if err := json.Unmarshal(req.RawBody, &probe); err == nil {
			if strings.Contains(strings.ToLower(upModel), "gemini") && backfillRawToolSignatures(probe) {
				if patched, merr := json.Marshal(probe); merr == nil {
					return patched, nil
				}
			}
			return req.RawBody, nil
		}
	}

	out := map[string]any{}

	if len(req.System) > 0 {
		parts := make([]map[string]any, 0, len(req.System))
		for _, p := range req.System {
			if tp, ok := p.(ir.TextPart); ok {
				parts = append(parts, map[string]any{"text": tp.Text})
			}
		}
		out["systemInstruction"] = map[string]any{"parts": parts}
	}

	contents := make([]map[string]any, 0, len(req.Messages))
	for _, m := range req.Messages {
		parts := make([]map[string]any, 0, len(m.Parts))
		for _, p := range m.Parts {
			switch v := p.(type) {
			case ir.TextPart:
				parts = append(parts, map[string]any{"text": v.Text})
			case ir.ThinkingPart:
				mp := map[string]any{"text": v.Text, "thought": true}
				if len(v.Signature) > 0 {
					mp["thoughtSignature"] = v.Signature
				}
				parts = append(parts, mp)
			case ir.ToolCallPart:
				var args any = map[string]any{}
				if len(v.Args) > 0 {
					_ = json.Unmarshal(v.Args, &args)
				}
				fc := map[string]any{"name": v.Name, "args": args}
				if v.ID != "" && v.ID != v.Name {
					fc["id"] = v.ID
				}
				partObj := map[string]any{"functionCall": fc}
				// Gemini 3/4 强制要求 functionCall part 带 thoughtSignature；
				// 优先从会话缓存回填真实签名，跨协议缺失时回退到 Google 官方哨兵签名防 400。
				if strings.Contains(strings.ToLower(upModel), "gemini") {
					sig := cache.LookupToolSignature(v.ID)
					if sig == "" {
						sig = cache.SentinelThoughtSignature
					}
					partObj["thoughtSignature"] = sig
				}
				parts = append(parts, partObj)
			case ir.ToolResultPart:
				var resp any = map[string]any{}
				if len(v.Result) > 0 {
					_ = json.Unmarshal(v.Result, &resp)
				}
				fr := map[string]any{"name": v.Name, "response": resp}
				if v.CallID != "" && v.CallID != v.Name {
					fr["id"] = v.CallID
				}
				parts = append(parts, map[string]any{"functionResponse": fr})
			case ir.ImagePart:
				parts = append(parts, map[string]any{
					"inlineData": map[string]any{
						"mimeType": v.MimeType,
						"data":     encodeBase64(v.Data),
					},
				})
			case ir.FilePart:
				parts = append(parts, map[string]any{
					"fileData": map[string]any{"mimeType": v.MimeType, "fileUri": v.URI},
				})
			}
		}
		if len(parts) == 0 {
			continue
		}
		role := encodeRole(m.Role)
		// Gemini 要求 user / model 交替；多条连续同角色消息（如 OpenAI 并行 tool_result）合并到同一轮。
		if n := len(contents); n > 0 && contents[n-1]["role"] == role {
			prev := contents[n-1]["parts"].([]map[string]any)
			contents[n-1]["parts"] = append(prev, parts...)
			continue
		}
		contents = append(contents, map[string]any{
			"role":  role,
			"parts": parts,
		})
	}
	out["contents"] = contents
	if req.SessionID != "" {
		out["sessionId"] = req.SessionID
	}

	gen := map[string]any{}
	if req.Gen.Temperature != nil {
		gen["temperature"] = *req.Gen.Temperature
	}
	if req.Gen.TopP != nil {
		gen["topP"] = *req.Gen.TopP
	}
	if req.Gen.TopK != nil {
		gen["topK"] = *req.Gen.TopK
	}
	if req.Gen.MaxTokens != nil {
		gen["maxOutputTokens"] = *req.Gen.MaxTokens
	}
	if len(req.Gen.Stop) > 0 {
		gen["stopSequences"] = req.Gen.Stop
	}
	if req.Gen.Seed != nil {
		gen["seed"] = *req.Gen.Seed
	}
	if req.Gen.PresencePenalty != nil {
		gen["presencePenalty"] = *req.Gen.PresencePenalty
	}
	if req.Gen.FrequencyPenalty != nil {
		gen["frequencyPenalty"] = *req.Gen.FrequencyPenalty
	}
	if req.Gen.JSON != nil {
		switch req.Gen.JSON.Mode {
		case "object":
			gen["responseMimeType"] = "application/json"
		case "schema":
			gen["responseMimeType"] = "application/json"
			if len(req.Gen.JSON.Schema) > 0 {
				if schema := CleanJSONSchema(req.Gen.JSON.Schema); schema != nil {
					gen["responseSchema"] = schema
				}
			}
		}
	}
	if req.Gen.ThinkingBudget != nil || req.Gen.IncludeThoughts != nil {
		tc := map[string]any{}
		if req.Gen.ThinkingBudget != nil {
			tc["thinkingBudget"] = *req.Gen.ThinkingBudget
		}
		if req.Gen.IncludeThoughts != nil {
			tc["includeThoughts"] = *req.Gen.IncludeThoughts
		}
		gen["thinkingConfig"] = tc
	}
	if len(gen) > 0 {
		out["generationConfig"] = gen
	}

	if len(req.Tools) > 0 {
		decls := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			d := map[string]any{"name": t.Name}
			if t.Description != "" {
				d["description"] = t.Description
			}
			if len(t.Parameters) > 0 {
				if schema := CleanJSONSchema(t.Parameters); schema != nil {
					d["parameters"] = schema
				}
			}
			decls = append(decls, d)
		}
		out["tools"] = []map[string]any{{"functionDeclarations": decls}}
	}

	if req.ToolChoice != nil {
		mode := "AUTO"
		switch req.ToolChoice.Mode {
		case ir.ToolNone:
			mode = "NONE"
		case ir.ToolRequired, ir.ToolNamed:
			mode = "ANY"
		}
		fcc := map[string]any{"mode": mode}
		if req.ToolChoice.Mode == ir.ToolNamed && req.ToolChoice.Name != "" {
			fcc["allowedFunctionNames"] = []string{req.ToolChoice.Name}
		}
		out["toolConfig"] = map[string]any{"functionCallingConfig": fcc}
	}

	return json.Marshal(out)
}

func encodeRole(r ir.Role) string {
	if r == ir.RoleAssistant {
		return "model"
	}
	return "user"
}

func decodeGenConfig(raw json.RawMessage) ir.GenConfig {
	var g struct {
		Temperature      *float64 `json:"temperature"`
		TopP             *float64 `json:"topP"`
		TopK             *int     `json:"topK"`
		MaxOutputTokens  *int     `json:"maxOutputTokens"`
		StopSequences    []string `json:"stopSequences"`
		Seed             *int64   `json:"seed"`
		PresencePenalty  *float64 `json:"presencePenalty"`
		FrequencyPenalty *float64 `json:"frequencyPenalty"`
		ResponseMimeType string   `json:"responseMimeType"`
		ResponseSchema   json.RawMessage `json:"responseSchema"`
		ThinkingConfig   *struct {
			ThinkingBudget  *int  `json:"thinkingBudget"`
			IncludeThoughts *bool `json:"includeThoughts"`
		} `json:"thinkingConfig"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		return ir.GenConfig{}
	}
	cfg := ir.GenConfig{
		Temperature:      g.Temperature,
		TopP:             g.TopP,
		TopK:             g.TopK,
		MaxTokens:        g.MaxOutputTokens,
		Stop:             g.StopSequences,
		Seed:             g.Seed,
		PresencePenalty:  g.PresencePenalty,
		FrequencyPenalty: g.FrequencyPenalty,
	}
	if g.ResponseMimeType == "application/json" {
		if len(g.ResponseSchema) > 0 {
			cfg.JSON = &ir.JSONMode{Mode: "schema", Schema: g.ResponseSchema}
		} else {
			cfg.JSON = &ir.JSONMode{Mode: "object"}
		}
	}
	if g.ThinkingConfig != nil {
		cfg.ThinkingBudget = g.ThinkingConfig.ThinkingBudget
		cfg.IncludeThoughts = g.ThinkingConfig.IncludeThoughts
	}
	return cfg
}

func decodeTools(raw json.RawMessage) []ir.ToolDef {
	var wrapper struct {
		FunctionDeclarations []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		} `json:"functionDeclarations"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return nil
	}
	out := make([]ir.ToolDef, 0, len(wrapper.FunctionDeclarations))
	for _, d := range wrapper.FunctionDeclarations {
		out = append(out, ir.ToolDef{Name: d.Name, Description: d.Description, Parameters: d.Parameters})
	}
	return out
}

func decodeToolConfig(raw json.RawMessage) *ir.ToolChoice {
	var tc struct {
		FunctionCallingConfig struct {
			Mode                 string   `json:"mode"`
			AllowedFunctionNames []string `json:"allowedFunctionNames"`
		} `json:"functionCallingConfig"`
	}
	if err := json.Unmarshal(raw, &tc); err != nil {
		return nil
	}
	switch tc.FunctionCallingConfig.Mode {
	case "NONE":
		return &ir.ToolChoice{Mode: ir.ToolNone}
	case "ANY":
		if len(tc.FunctionCallingConfig.AllowedFunctionNames) == 1 {
			return &ir.ToolChoice{Mode: ir.ToolNamed, Name: tc.FunctionCallingConfig.AllowedFunctionNames[0]}
		}
		return &ir.ToolChoice{Mode: ir.ToolRequired}
	case "AUTO":
		return &ir.ToolChoice{Mode: ir.ToolAuto}
	}
	return nil
}

func decodeBase64(s string) ([]byte, error) {
	// inlineData.data 在协议上是 base64，但部分客户端会直接传原始字节的字符串
	if len(s) == 0 {
		return nil, nil
	}
	dec := make([]byte, (len(s)*3)/4+4)
	n, err := stdBase64.Decode(dec, []byte(s))
	if err != nil {
		return nil, err
	}
	return dec[:n], nil
}

func encodeBase64(b []byte) string { return stdBase64.EncodeToString(b) }

func backfillRawToolSignatures(root map[string]any) bool {
	contents, ok := root["contents"].([]any)
	if !ok {
		return false
	}
	changed := false
	for _, c := range contents {
		cm, ok := c.(map[string]any)
		if !ok {
			continue
		}
		parts, ok := cm["parts"].([]any)
		if !ok {
			continue
		}
		for _, p := range parts {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			fc, hasFC := pm["functionCall"].(map[string]any)
			if !hasFC {
				continue
			}
			if _, hasSig := pm["thoughtSignature"]; hasSig {
				continue
			}
			if _, hasSig := pm["thought_signature"]; hasSig {
				continue
			}
			id, _ := fc["id"].(string)
			sig := cache.LookupToolSignature(id)
			if sig == "" {
				sig = cache.SentinelThoughtSignature
			}
			pm["thoughtSignature"] = sig
			changed = true
		}
	}
	return changed
}

var _ = fmt.Sprintf
