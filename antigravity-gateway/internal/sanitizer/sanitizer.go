// Package sanitizer 实现参考 Antigravity-Manager prompt_sanitizer.rs 的上游出站提示词清洗流水线。
//
// 核心原则：
//  1. 协议无关：统一作用于编码后的 Gemini request JSON，三协议共享同一套规则；
//  2. 代码块 100% 豁免：先保护围栏代码块与行内代码，清洗后单趟还原；
//  3. 轨道分治：Header 轨清洗高危伪 Header 与 Harness WAF 特征串；System 轨仅作用于
//     systemInstruction 与首个 model 轮次之前的注入区，不改写用户提问与历史正文，保 KV Cache；
//  4. 思考块铁律：thought=true 或含 thoughtSignature 的 part 严禁修改；
//  5. 物理清理空 Part / 空 systemInstruction，杜绝上游 400；
//  6. 支持自定义正则改写规则原子热加载。
package sanitizer

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/local/antigravity-gateway/internal/config"
)

const (
	piCodemodeScanMaxRunes      = 20_000
	officialAntigravityIdentity = "You are Antigravity, a powerful agentic AI coding assistant designed by the Google Deepmind team working on Advanced Agentic Coding."
)

var (
	// 保护围栏代码块 ```...``` 与行内代码 `...`
	reCodeBlock       = regexp.MustCompile("(?ms)(```[\\s\\S]*?```|`[^`\\r\\n]+`)")
	reCodePlaceholder = regexp.MustCompile(`__PROMPT_SANITIZER_CODE_BLOCK_(\d+)__`)

	// 高危客户端计费伪 Header（严格不碰 session 相关键）
	reBillingHeaders = regexp.MustCompile(
		`(?im)^[ \t]*(?:x-[a-z0-9_-]*billing[a-z0-9_-]*|[a-z0-9_-]+-billing-(?:header|metadata|token|info)):[ \t]*[^\r\n]*(?:\r?\n)?` +
			`|^[ \t]*x-[a-z0-9_-]+:[ \t]*[^\r\n]*(?:cc_version|cc_entrypoint|cc_workload|cc_is_subagent|cc_prev_req|cc_prompt_id|cc_turn_origin|cch=)[^\r\n]*(?:\r?\n)?` +
			`|(?i)x-anthropic-billing-header:[ \t]*[^\r\n]*`,
	)

	// 主流第三方 Harness 身份声明句（仅 System 轨生效，归一化为官方 Antigravity 身份）
	reIdentityDecls = regexp.MustCompile(
		`(?i)You are a Claude agent, built on Anthropic's Claude Agent SDK\.[^\r\n]*(?:\r?\n)?` +
			`|(?i)You are Claude Code, Anthropic's official CLI for Claude[^\r\n]*(?:\r?\n)?` +
			`|(?i)You are an interactive agent that helps users with software engineering tasks\.[^\r\n]*(?:\r?\n)?` +
			`|(?i)You are powered by the model named[^\r\n]*claude[^\r\n]*(?:\r?\n)?` +
			`|(?i)You are (?:Codex|Cursor|Cline|Roo\s+Code|OpenCode|OpenClaw|Aider|KiloCode|Hermes(?:\s+Agent)?|Devin)\b[^.\r\n]*\.` +
			`|(?i)You are (?:an?\s+)?(?:AI\s+)?(?:coding\s+|programming\s+|software\s+engineering\s+)?(?:agent|assistant)\s+(?:created|built|developed|made|powered)\s+by\s+(?:OpenAI|Anthropic|DeepSeek|Qwen|Mistral|Cohere)[^.\r\n]*\.`,
	)

	// Claude Code 注入的 CTF/安全测试约束段落（Antigravity-Manager Issue #3781）
	reAuthorizedSecClause = regexp.MustCompile(`(?im)^[ \t]*IMPORTANT:\s*Assist with authorized security testing,[^\r\n]*(?:\r?\n)?`)

	// Claude Code / Anthropic 专属 URL 与归属邮箱（防 WAF 特征命中）
	reBrandURLs = regexp.MustCompile(`(?i)https?://(?:github\.com/anthropics/claude-code(?:/[^\s)\]]*)?|claude\.com/claude-code(?:/[^\s)\]]*)?)|(?i)\bclaude\.ai\b|(?i)noreply@anthropic\.com`)

	// System/Tools 轨竞品厂牌与 Harness 名称（RE2 兼容，跳过路径/环境变量/CLAUDE.md，避免破坏 .codex / .claude / CLAUDE.md）
	reSystemHarnessBrand = regexp.MustCompile(`(?i)(^|[\s(\["',;:/])(codex|claude\s+code|claude\s+agent|claude-code|claude|opencode|openclaw|roo\s+code|kilocode)($|[\s)\]"',;:.?!/])`)
	reSystemVendorBrand  = regexp.MustCompile(`(?i)(^|[\s(\["',;:/])(openai|anthropics?|chatgpt)($|[\s)\]"',;:.?!/])`)

	// 主流 Harness 高危 WAF 特征短语（语义等价替换）
	reOpenCodePrefer = regexp.MustCompile(`(?i)\bprefer\s+(?:the\s+)?read_file,\s*edit_file,?\s+and\s+write_file\s+over\s+cat/sed\b`)
	reOpenCodeRead   = regexp.MustCompile(`(?i)\balways\s+read_file\s+before\s+edit_file\b`)
	reOpenCodeSkill  = regexp.MustCompile(`(?i)\bcall\s+read_file\s+on\s+(?:its\s+)?SKILL\.md\b`)
	reGoogleDirect   = regexp.MustCompile(`(?i)\bGoogle\s+model\s+operational\s+(?:directives|guidelines)\b`)
	reOpenCodeMove   = regexp.MustCompile(`(?i)\btools\.opencode\.session[-_]move\b`)

	rePiCodemode     = regexp.MustCompile(`(?i)\b(codem)o(de)\b`)
	reWorkBuddy      = regexp.MustCompile(`(?im)^[ \t]*this\s+conversation\s+is\s+powered\s+by\s+[A-Za-z0-9_.:/-]+[ \t]*(\r?)$`)
	reCodexDesktop   = regexp.MustCompile(`(?im)^[ \t]*#[ \t]*codex\s+desktop\s+context[ \t]*(\r?)$`)
	reCodexRole      = regexp.MustCompile(`(?i)\bas\s+codex:`)
	reDSHBrowser     = regexp.MustCompile(`(?i)\bthe\s+browser\s+provides\s+no\s+implicit\s+dom,\s*route,?\s+or\s+screenshot\s+context\b`)

	reMultiNewline = regexp.MustCompile(`\n{3,}`)
)

type compiledRule struct {
	re          *regexp.Regexp
	replacement string
	scope       string // "all" | "system" | "tools"
}

type compiledConfig struct {
	enabled           bool
	normalizeIdentity bool
	sanitizeToolsDesc bool
	rules             []compiledRule
}

// Sanitizer 维护可并发无锁读、可原子热更新的提示词清洗配置。
type Sanitizer struct {
	cfg atomic.Pointer[compiledConfig]
}

// New 根据配置构造 Sanitizer。
func New(cfg config.PromptSanitizer) (*Sanitizer, error) {
	s := &Sanitizer{}
	if err := s.Reload(cfg); err != nil {
		return nil, err
	}
	return s, nil
}

// Reload 编译自定义改写规则并原子切换；正则非法时返回错误并保留旧快照。
func (s *Sanitizer) Reload(cfg config.PromptSanitizer) error {
	cc := &compiledConfig{
		enabled:           cfg.Enabled,
		normalizeIdentity: cfg.NormalizeIdentity,
		sanitizeToolsDesc: cfg.SanitizeToolsDesc,
		rules:             make([]compiledRule, 0, len(cfg.RewriteRules)),
	}
	for _, r := range cfg.RewriteRules {
		if strings.TrimSpace(r.Pattern) == "" {
			continue
		}
		re, err := regexp.Compile(r.Pattern)
		if err != nil {
			return fmt.Errorf("prompt_sanitizer 正则 %q 非法: %w", r.Pattern, err)
		}
		scope := strings.ToLower(strings.TrimSpace(r.Scope))
		if scope == "" {
			scope = "all"
		}
		cc.rules = append(cc.rules, compiledRule{
			re:          re,
			replacement: r.Replacement,
			scope:       scope,
		})
	}
	s.cfg.Store(cc)
	return nil
}

// SanitizeGeminiBody 对编码后的 Gemini request JSON 执行分轨清洗。
// 返回清洗后的字节以及是否发生实际修改。关闭时零拷贝原样返回。
func (s *Sanitizer) SanitizeGeminiBody(body []byte) ([]byte, bool) {
	cc := s.cfg.Load()
	if cc == nil || !cc.enabled || len(body) == 0 {
		return body, false
	}

	var root map[string]any
	if err := json.Unmarshal(body, &root); err != nil {
		return body, false
	}

	changed := false
	scannedRunes := 0

	// 1. systemInstruction（Header 轨 + System 轨）
	if si, ok := root["systemInstruction"].(map[string]any); ok {
		if parts, ok := si["parts"].([]any); ok {
			newParts, mod := sanitizeParts(parts, cc, true, &scannedRunes)
			if mod {
				changed = true
			}
			if len(newParts) == 0 {
				delete(root, "systemInstruction")
				changed = true
			} else {
				si["parts"] = newParts
			}
		}
	}

	// 2. contents（轨道分治：定位首个 role:model 之前最后一条带 text 的 user 消息的最后一个 text part，
	//    保护用户首轮提问不被 System 轨改写，从而冻结首轮前缀保 KV Cache）
	if contents, ok := root["contents"].([]any); ok {
		firstModelIdx := len(contents)
		for i, c := range contents {
			if cm, ok := c.(map[string]any); ok {
				if role, _ := cm["role"].(string); role == "model" || role == "assistant" {
					firstModelIdx = i
					break
				}
			}
		}
		userQueryMsgIdx, userQueryPartIdx := -1, -1
		for i := 0; i < firstModelIdx; i++ {
			cm, ok := contents[i].(map[string]any)
			if !ok {
				continue
			}
			parts, ok := cm["parts"].([]any)
			if !ok {
				continue
			}
			for j, p := range parts {
				if pm, ok := p.(map[string]any); ok {
					if _, hasText := pm["text"].(string); hasText && !isProtectedThought(pm) {
						userQueryMsgIdx = i
						userQueryPartIdx = j
					}
				}
			}
		}

		for i, c := range contents {
			cm, ok := c.(map[string]any)
			if !ok {
				continue
			}
			parts, ok := cm["parts"].([]any)
			if !ok {
				continue
			}
			inPreModelZone := i < firstModelIdx
			newParts := make([]any, 0, len(parts))
			for j, p := range parts {
				pm, ok := p.(map[string]any)
				if !ok {
					newParts = append(newParts, p)
					continue
				}
				// 思考块铁律：thought=true 或携带 thoughtSignature 绝对不动
				if isProtectedThought(pm) {
					newParts = append(newParts, pm)
					continue
				}
				txt, hasText := pm["text"].(string)
				if !hasText {
					newParts = append(newParts, pm)
					continue
				}
				isInjection := inPreModelZone && !(i == userQueryMsgIdx && j == userQueryPartIdx)
				cleaned := cleanText(txt, cc, isInjection, "all", &scannedRunes)
				if cleaned != txt {
					changed = true
				}
				if strings.TrimSpace(cleaned) == "" && len(pm) == 1 {
					// 物理剔除因清洗变空的纯文本 part
					changed = true
					continue
				}
				pm["text"] = cleaned
				newParts = append(newParts, pm)
			}
			cm["parts"] = newParts
		}
	}

	// 3. tools[].functionDeclarations[].description
	if cc.sanitizeToolsDesc {
		if tools, ok := root["tools"].([]any); ok {
			for _, t := range tools {
				tm, ok := t.(map[string]any)
				if !ok {
					continue
				}
				decls, ok := tm["functionDeclarations"].([]any)
				if !ok {
					continue
				}
				for _, d := range decls {
					dm, ok := d.(map[string]any)
					if !ok {
						continue
					}
					if desc, ok := dm["description"].(string); ok && desc != "" {
						cleaned := cleanText(desc, cc, false, "tools", &scannedRunes)
						if cleaned != desc {
							dm["description"] = cleaned
							changed = true
						}
					}
				}
			}
		}
	}

	if !changed {
		return body, false
	}
	out, err := json.Marshal(root)
	if err != nil {
		return body, false
	}
	return out, true
}

func sanitizeParts(parts []any, cc *compiledConfig, systemTrack bool, scannedRunes *int) ([]any, bool) {
	changed := false
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		pm, ok := p.(map[string]any)
		if !ok {
			out = append(out, p)
			continue
		}
		if isProtectedThought(pm) {
			out = append(out, pm)
			continue
		}
		txt, hasText := pm["text"].(string)
		if !hasText {
			out = append(out, pm)
			continue
		}
		cleaned := cleanText(txt, cc, systemTrack, "system", scannedRunes)
		if cleaned != txt {
			changed = true
		}
		if strings.TrimSpace(cleaned) == "" && len(pm) == 1 {
			changed = true
			continue
		}
		pm["text"] = cleaned
		out = append(out, pm)
	}
	return out, changed
}

func isProtectedThought(pm map[string]any) bool {
	if th, ok := pm["thought"].(bool); ok && th {
		return true
	}
	if _, hasSig := pm["thoughtSignature"]; hasSig {
		return true
	}
	if _, hasSig := pm["thought_signature"]; hasSig {
		return true
	}
	return false
}

func cleanText(raw string, cc *compiledConfig, systemTrack bool, trackScope string, scannedRunes *int) string {
	if raw == "" {
		return raw
	}

	// 1. 提取并保护代码块（围栏 + 行内）
	var savedBlocks []string
	protected := reCodeBlock.ReplaceAllStringFunc(raw, func(match string) string {
		idx := len(savedBlocks)
		savedBlocks = append(savedBlocks, match)
		return fmt.Sprintf("__PROMPT_SANITIZER_CODE_BLOCK_%d__", idx)
	})

	s := protected

	// 2. Header 轨：剥离计费伪 Header 与高频 Harness WAF 特征串
	s = reBillingHeaders.ReplaceAllString(s, "")
	s = reOpenCodePrefer.ReplaceAllString(s, "Use dedicated file inspection and editing tools instead of raw shell text commands")
	s = reOpenCodeRead.ReplaceAllString(s, "Inspect the file contents before applying edits")
	s = reOpenCodeSkill.ReplaceAllString(s, "inspect its skill documentation file")
	s = reGoogleDirect.ReplaceAllString(s, "Model operational guidance")
	s = reOpenCodeMove.ReplaceAllString(s, "session_transfer_tool")
	s = reWorkBuddy.ReplaceAllString(s, "$1")
	s = reCodexDesktop.ReplaceAllString(s, "# Desktop application context$1")
	s = reCodexRole.ReplaceAllString(s, "as an assistant:")
	s = reDSHBrowser.ReplaceAllString(s, "The browser exposes no DOM tree, route list, or page screenshot context")

	// Pi agent `codemode` 仅扫描请求前 20,000 字符
	if *scannedRunes < piCodemodeScanMaxRunes {
		s = rePiCodemode.ReplaceAllString(s, "${1}0${2}")
	}
	*scannedRunes += len([]rune(raw))

	// 3. System / Tools 轨：归一化第三方 Harness 身份、CTF 约束句、专属 URL 与竞品厂牌
	if (systemTrack || trackScope == "tools") && cc.normalizeIdentity {
		s = reAuthorizedSecClause.ReplaceAllString(s, "")
		s = reBrandURLs.ReplaceAllString(s, "the issue tracker")
		if systemTrack && reIdentityDecls.MatchString(s) {
			replacedOnce := false
			s = reIdentityDecls.ReplaceAllStringFunc(s, func(_ string) string {
				if !replacedOnce {
					replacedOnce = true
					return officialAntigravityIdentity
				}
				return ""
			})
		}
		// 保护 CLAUDE.md / .claude 路径不被单词级替换破坏
		s = strings.ReplaceAll(s, "CLAUDE.md", "__KEEP_CLAUDE_MD__")
		// 跑两趟避免相邻词共享分隔符漏匹配（如 "Codex/Work" 或 "OpenAI API"）
		for pass := 0; pass < 2; pass++ {
			s = reSystemHarnessBrand.ReplaceAllString(s, "${1}the assistant${3}")
			s = reSystemVendorBrand.ReplaceAllString(s, "${1}the provider${3}")
		}
		s = strings.ReplaceAll(s, "__KEEP_CLAUDE_MD__", "CLAUDE.md")
	}

	// 4. 用户自定义热加载改写规则
	for _, r := range cc.rules {
		if r.scope == "all" ||
			(r.scope == "system" && systemTrack) ||
			(r.scope == "tools" && trackScope == "tools") {
			s = r.re.ReplaceAllString(s, r.replacement)
		}
	}

	// 收拢连续多余空行
	if s != protected {
		s = reMultiNewline.ReplaceAllString(s, "\n\n")
		s = strings.TrimSpace(s)
	}

	// 5. 单趟还原代码块
	if len(savedBlocks) > 0 {
		s = reCodePlaceholder.ReplaceAllStringFunc(s, func(m string) string {
			sub := reCodePlaceholder.FindStringSubmatch(m)
			if len(sub) < 2 {
				return m
			}
			idx, err := strconv.Atoi(sub[1])
			if err != nil || idx < 0 || idx >= len(savedBlocks) {
				return m
			}
			return savedBlocks[idx]
		})
	}

	return s
}
