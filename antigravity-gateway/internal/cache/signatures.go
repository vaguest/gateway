package cache

import (
	"sync"
	"time"
)

// SentinelThoughtSignature 是 Google 官方文档规定的占位 thoughtSignature
//（base64("skip_thought_signature_validator")），用于在 OpenAI/Claude 跨协议多轮工具调用
// 无法携带原生 thoughtSignature 时，防止 Gemini 3/4 返回 400 missing thought_signature。
const SentinelThoughtSignature = "c2tpcF90aG91Z2h0X3NpZ25hdHVyZV92YWxpZGF0b3I="

type sigEntry struct {
	sig string
	exp time.Time
}

var (
	toolSigMu sync.RWMutex
	toolSigs  = map[string]sigEntry{}
)

// StoreToolSignature 按 tool call ID 缓存上游返回的真实 base64 thoughtSignature（TTL 2 小时）。
func StoreToolSignature(callID, sig string) {
	if callID == "" || sig == "" {
		return
	}
	now := time.Now()
	toolSigMu.Lock()
	if len(toolSigs) > 10000 {
		for k, v := range toolSigs {
			if now.After(v.exp) || len(toolSigs) > 8000 {
				delete(toolSigs, k)
			}
		}
	}
	toolSigs[callID] = sigEntry{sig: sig, exp: now.Add(2 * time.Hour)}
	toolSigMu.Unlock()
}

// LookupToolSignature 查询已缓存的真实 thoughtSignature；未命中返回空字符串。
func LookupToolSignature(callID string) string {
	if callID == "" {
		return ""
	}
	toolSigMu.RLock()
	e, ok := toolSigs[callID]
	toolSigMu.RUnlock()
	if !ok || time.Now().After(e.exp) {
		return ""
	}
	return e.sig
}
