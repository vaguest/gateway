// Package modelmap 实现线程安全的模型映射（别名 + 正则兜底 + 未命中 404 + 热加载）。
package modelmap

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/ir"
)

// Resolved 是命中映射后的结果。
type Resolved struct {
	Upstream string
	Params   config.ModelParams
	Caps     config.Capabilities
}

// ModelInfo 供 /v1/models 与 /v1beta/models 渲染。
type ModelInfo struct {
	ID       string
	Upstream string
	Caps     config.Capabilities
}

type compiledRule struct {
	re       *regexp.Regexp
	upstream string
	caps     config.Capabilities
}

type snapshot struct {
	defaults config.ModelParams
	exact    map[string]Resolved
	rules    []compiledRule
	list     []ModelInfo
}

// Mapper 维护预编译的映射快照，支持并发无锁读与原子热加载。
type Mapper struct {
	snap atomic.Pointer[snapshot]
}

// New 根据配置构造 Mapper。
func New(cfg config.Models) (*Mapper, error) {
	m := &Mapper{}
	if err := m.Reload(cfg); err != nil {
		return nil, err
	}
	return m, nil
}

// Reload 编译新规则并原子切换；若存在非法正则则拒绝切换，保留旧快照。
func (m *Mapper) Reload(cfg config.Models) error {
	s := &snapshot{
		defaults: cfg.Defaults,
		exact:    make(map[string]Resolved, len(cfg.Entries)*2),
		rules:    make([]compiledRule, 0, len(cfg.PatternRules)),
		list:     make([]ModelInfo, 0, len(cfg.Entries)*2),
	}
	for _, e := range cfg.Entries {
		merged := mergeParams(cfg.Defaults, e.Params)
		res := Resolved{
			Upstream: e.Upstream,
			Params:   merged,
			Caps:     e.Caps,
		}
		for _, alias := range e.Alias {
			a := strings.TrimSpace(alias)
			if a == "" {
				continue
			}
			s.exact[a] = res
			s.list = append(s.list, ModelInfo{
				ID:       a,
				Upstream: e.Upstream,
				Caps:     e.Caps,
			})
		}
	}
	for _, r := range cfg.PatternRules {
		re, err := regexp.Compile(r.Regex)
		if err != nil {
			return fmt.Errorf("模型映射正则 %q 非法: %w", r.Regex, err)
		}
		s.rules = append(s.rules, compiledRule{
			re:       re,
			upstream: r.Upstream,
			caps:     r.Caps,
		})
	}
	m.snap.Store(s)
	return nil
}

// Resolve 解析下游模型名：精确别名 → 规范化别名（去供应商前缀/方括号上下文后缀/短版本号点转连字符）→ 正则兜底。
// 未命中返回 404（ClassModelNotFound），绝不打上游。
func (m *Mapper) Resolve(downstream string) (Resolved, *ir.GatewayError) {
	s := m.snap.Load()
	if s == nil {
		return Resolved{}, &ir.GatewayError{
			Class: ir.ClassModelNotFound, HTTP: 404,
			Message: fmt.Sprintf("模型 %s 没有映射到上游", downstream),
		}
	}
	raw := strings.TrimSpace(downstream)
	if res, ok := s.exact[raw]; ok {
		return res, nil
	}
	canon := CanonicalizeModelID(raw)
	if canon != raw {
		if res, ok := s.exact[canon]; ok {
			return res, nil
		}
	}
	for _, candidate := range uniqueStrings(raw, canon) {
		for _, r := range s.rules {
			if r.re.MatchString(candidate) {
				return Resolved{
					Upstream: r.re.ReplaceAllString(candidate, r.upstream),
					Params:   s.defaults,
					Caps:     r.caps,
				}, nil
			}
		}
	}
	return Resolved{}, &ir.GatewayError{
		Class:   ir.ClassModelNotFound,
		HTTP:    404,
		Message: fmt.Sprintf("模型 %s 没有映射到上游", downstream),
	}
}

// List 返回当前所有已配置别名，用于 /v1/models。
func (m *Mapper) List() []ModelInfo {
	s := m.snap.Load()
	if s == nil {
		return nil
	}
	return s.list
}

// CanonicalizeModelID 参考 Antigravity-Manager model_mapping.rs::canonicalize_claude_client_model_id：
// 去掉 anthropic/、models/ 前缀，去掉 [1m]/[200k] 上下文后缀，将 Claude 短版本号里的点转为连字符。
func CanonicalizeModelID(input string) string {
	id := strings.TrimSpace(input)
	lower := strings.ToLower(id)
	for _, prefix := range []string{"anthropic/", "models/", "openai/"} {
		if strings.HasPrefix(lower, prefix) {
			id = id[len(prefix):]
			lower = lower[len(prefix):]
		}
	}
	if bi := strings.IndexByte(id, '['); bi >= 0 {
		if ci := strings.IndexByte(id[bi:], ']'); ci >= 0 {
			id = id[:bi] + id[bi+ci+1:]
			lower = strings.ToLower(id)
		}
	}
	if !strings.Contains(lower, "claude") {
		return id
	}
	// 仅把短版本号（如 4.5 / 3.7）的点换成连字符，不影响 8 位日期
	var b strings.Builder
	b.Grow(len(lower))
	for i := 0; i < len(lower); {
		if lower[i] >= '0' && lower[i] <= '9' {
			start := i
			for i < len(lower) && lower[i] >= '0' && lower[i] <= '9' {
				i++
			}
			if i < len(lower) && lower[i] == '.' {
				dot := i
				j := i + 1
				for j < len(lower) && lower[j] >= '0' && lower[j] <= '9' {
					j++
				}
				if j > dot+1 && j-(dot+1) <= 2 {
					b.WriteString(lower[start:dot])
					b.WriteByte('-')
					b.WriteString(lower[dot+1 : j])
					i = j
					continue
				}
			}
			b.WriteString(lower[start:i])
		} else {
			b.WriteByte(lower[i])
			i++
		}
	}
	return b.String()
}

func mergeParams(base, override config.ModelParams) config.ModelParams {
	out := base
	if override.MaxOutputTokens > 0 {
		out.MaxOutputTokens = override.MaxOutputTokens
	}
	if override.Temperature != nil {
		out.Temperature = override.Temperature
	}
	if override.TopP != nil {
		out.TopP = override.TopP
	}
	if override.ThinkingBudget != nil {
		out.ThinkingBudget = override.ThinkingBudget
	}
	return out
}

func uniqueStrings(a, b string) []string {
	if b == "" || a == b {
		return []string{a}
	}
	return []string{a, b}
}

// WatchConfigFile 轮询配置文件内容哈希实现跨平台、抗原子替换的热加载。
// 仅当内容变化且新配置合法时触发 onReload。
func WatchConfigFile(ctx context.Context, path string, interval time.Duration, onReload func(*config.Config)) {
	if path == "" {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	lastHash := fileHash(path)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h := fileHash(path)
			if h == "" || h == lastHash {
				continue
			}
			cfg, err := config.Load(path)
			if err != nil {
				continue
			}
			lastHash = h
			if onReload != nil {
				onReload(cfg)
			}
		}
	}
}

func fileHash(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return fmt.Sprintf("%x", sum[:])
}
