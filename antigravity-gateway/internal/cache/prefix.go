// Package cache 实现前缀规范化与稳定会话指纹（参考 Antigravity-Manager session_manager.rs）。
package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/local/antigravity-gateway/internal/ir"
)

// SanitizeTextForFingerprint 清理用户消息与系统提示词中由 IDE/Agent 注入的动态包裹标签
//（如 <system-reminder>、<environment>、[System: ...]），并规范化换行与空白，
// 确保同一对话在多轮调用时即便携带动态时间戳，前缀指纹依然保持稳定。
func SanitizeTextForFingerprint(raw string) string {
	s := strings.ReplaceAll(raw, "\r\n", "\n")

	for _, tag := range [][2]string{
		{"<system-reminder>", "</system-reminder>"},
		{"<environment>", "</environment>"},
	} {
		for {
			start := strings.Index(s, tag[0])
			if start < 0 {
				break
			}
			end := strings.Index(s[start:], tag[1])
			if end < 0 {
				s = s[:start]
				break
			}
			s = s[:start] + s[start+end+len(tag[1]):]
		}
	}

	// 移除 [System: ...] 或 [System ...]
	searchFrom := 0
	for searchFrom < len(s) {
		rel := strings.Index(s[searchFrom:], "[System")
		if rel < 0 {
			break
		}
		start := searchFrom + rel
		after := s[start+len("[System"):]
		if strings.HasPrefix(after, ":") || strings.HasPrefix(after, " ") || strings.HasPrefix(after, "]") {
			if end := strings.IndexByte(s[start:], ']'); end >= 0 {
				s = s[:start] + s[start+end+1:]
				continue
			}
		}
		searchFrom = start + len("[System")
	}

	return strings.TrimSpace(s)
}

// ConvKey 生成用于账号亲和与前缀缓存命中的稳定会话键。
//
// 规则：
//  1. 若客户端显式提供 sessionID（如 X-Session-Id 或 Claude metadata.user_id），优先使用；
//  2. 否则锚定第一条有效 user 消息（对多模态数据取轻量摘要防大 base64 哈希雪崩）+
//     规范化后的 system prompt + 排序后的工具名列表（避免多窗口同首句“你好”碰撞）。
//  3. 不混入下游模型别名或动态时间戳，最大化上游前缀缓存命中率。
func ConvKey(explicitSessionID string, req *ir.Request) string {
	h := sha256.New()
	if sid := strings.TrimSpace(explicitSessionID); sid != "" {
		h.Write([]byte("sid:"))
		h.Write([]byte(sid))
		return hex.EncodeToString(h.Sum(nil))[:16]
	}
	if req == nil {
		return ""
	}

	// 1. 第一条有效用户消息（清洗后非空优先，否则退回原文摘要，再退回最后一条消息）
	found := false
	for _, m := range req.Messages {
		if m.Role != ir.RoleUser {
			continue
		}
		clean := SanitizeTextForFingerprint(summarizeParts(m.Parts))
		if clean != "" {
			h.Write([]byte(clean))
			found = true
			break
		}
	}
	if !found {
		for _, m := range req.Messages {
			if m.Role != ir.RoleUser {
				continue
			}
			raw := strings.TrimSpace(summarizeParts(m.Parts))
			if raw != "" {
				h.Write([]byte(raw))
				found = true
				break
			}
		}
	}
	if !found && len(req.Messages) > 0 {
		h.Write([]byte(strings.TrimSpace(summarizeParts(req.Messages[len(req.Messages)-1].Parts))))
	}

	// 2. 融合规范化 System Prompt
	h.Write([]byte{0xff})
	if len(req.System) > 0 {
		h.Write([]byte(SanitizeTextForFingerprint(summarizeParts(req.System))))
	}

	// 3. 融合工具名称集合（排序保证顺序无关的稳定性）
	h.Write([]byte{0xff})
	if len(req.Tools) > 0 {
		names := make([]string, 0, len(req.Tools))
		for _, t := range req.Tools {
			if t.Name != "" {
				names = append(names, t.Name)
			}
		}
		sort.Strings(names)
		h.Write([]byte(strings.Join(names, ",")))
	}

	return hex.EncodeToString(h.Sum(nil))[:16]
}

// UpstreamSessionID 根据 convKey 生成稳定的有符号 int64 字符串，供上游 request.sessionId 使用。
func UpstreamSessionID(convKey, fallback string) string {
	seed := convKey
	if seed == "" {
		seed = fallback
	}
	if seed == "" {
		return ""
	}
	var h uint64 = 14695981039346656037
	for i := 0; i < len(seed); i++ {
		h ^= uint64(seed[i])
		h *= 1099511628211
	}
	return strconv.FormatInt(int64(h), 10)
}

func summarizeParts(parts []ir.ContentPart) string {
	var out []string
	for _, p := range parts {
		switch v := p.(type) {
		case ir.TextPart:
			if v.Text != "" {
				out = append(out, v.Text)
			}
		case ir.ImagePart:
			mime := v.MimeType
			if mime == "" {
				mime = "image"
			}
			out = append(out, fmt.Sprintf("[inline:%s:%d]", mime, len(v.Data)))
		case ir.FilePart:
			out = append(out, fmt.Sprintf("[file:%s]", v.URI))
		case ir.ToolCallPart:
			out = append(out, fmt.Sprintf("[tool_call:%s]", v.Name))
		case ir.ToolResultPart:
			out = append(out, fmt.Sprintf("[tool_result:%s:%v]", v.CallID, v.IsError))
		}
	}
	return strings.Join(out, " ")
}
