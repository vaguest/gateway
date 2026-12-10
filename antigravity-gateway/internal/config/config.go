package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config 是单机版的全部配置。
type Config struct {
	Server     Server     `yaml:"server"`
	Upstream   Upstream   `yaml:"upstream"`
	Limits     Limits     `yaml:"limits"`
	Models     Models     `yaml:"models"`
	Passthrough     Passthrough     `yaml:"passthrough"`
	Pacing          Pacing          `yaml:"pacing"`
	PromptSanitizer PromptSanitizer `yaml:"prompt_sanitizer"`
	Obs             Obs             `yaml:"observability"`
}

type Server struct {
	Addr       string   `yaml:"addr"`
	APIKeys    []string `yaml:"api_keys"`     // 下游自建 key；为空表示不校验
	ReadHeader time.Duration `yaml:"read_header_timeout"`
	WriteTimeout time.Duration `yaml:"write_timeout"`
}

type Upstream struct {
	Endpoints        []string      `yaml:"endpoints"` // 按顺序回退
	ConnectTimeout   time.Duration `yaml:"connect_timeout"`
	FirstByteTimeout time.Duration `yaml:"first_byte_timeout"`
	IdleTimeout      time.Duration `yaml:"idle_timeout"`
	TotalTimeout     time.Duration `yaml:"total_timeout"`
	UserAgent        string        `yaml:"user_agent"`
	APIClient        string        `yaml:"api_client"`
	ClientMetadata   string        `yaml:"client_metadata"`
	TLSFingerprint   string        `yaml:"tls_fingerprint"` // chrome (默认) | none
}

type Limits struct {
	MaxAttempts       int           `yaml:"max_attempts"`
	RetryDeadlineRatio float64      `yaml:"retry_deadline_ratio"`
	QueueMaxWait      time.Duration `yaml:"queue_max_wait"`
	MaxGlobalInflight int           `yaml:"max_global_inflight"`
}

type Models struct {
	Defaults      ModelParams `yaml:"defaults"`
	Entries       []ModelEntry `yaml:"entries"`
	PatternRules  []PatternRule `yaml:"pattern_rules"`
	FallbackChain []string      `yaml:"fallback_chain"`
}

type ModelParams struct {
	MaxOutputTokens int      `yaml:"max_output_tokens"`
	Temperature     *float64 `yaml:"temperature"`
	TopP            *float64 `yaml:"top_p"`
	ThinkingBudget  *int     `yaml:"thinking_budget"`
}

type ModelEntry struct {
	Alias    []string     `yaml:"alias"`
	Upstream string       `yaml:"upstream"`
	Caps     Capabilities `yaml:"caps"`
	Params   ModelParams  `yaml:"params"`
}

type PatternRule struct {
	Regex    string       `yaml:"regex"`
	Upstream string       `yaml:"upstream"` // 支持 $0 全匹配替换
	Caps     Capabilities `yaml:"caps"`
}

type Capabilities struct {
	Tools    *bool `yaml:"tools"`
	Vision   *bool `yaml:"vision"`
	Thinking *bool `yaml:"thinking"`
	JSONMode *bool `yaml:"json_mode"`
}

type Passthrough struct {
	DefaultLevel string `yaml:"default_level"` // L2 | L1 | L0
	AllowL2      bool   `yaml:"allow_l2"`
}

type Pacing struct {
	MinInterval     time.Duration `yaml:"min_interval"`
	JitterMax       time.Duration `yaml:"jitter_max"`
	RPMCapRatio     float64       `yaml:"rpm_cap_ratio"`
	DailyReserve    float64       `yaml:"daily_reserve_ratio"`
}

type PromptSanitizer struct {
	Enabled           bool                `yaml:"enabled"`
	NormalizeIdentity bool                `yaml:"normalize_identity"`
	SanitizeToolsDesc bool                `yaml:"sanitize_tools_description"`
	RewriteRules      []PromptRewriteRule `yaml:"rewrite_rules"`
}

type PromptRewriteRule struct {
	Pattern     string `yaml:"pattern"`
	Replacement string `yaml:"replacement"`
	Scope       string `yaml:"scope"` // all (默认) | system | tools
}

type Obs struct {
	LogPromptContent bool `yaml:"log_prompt_content"`
}

// Default 返回可直接运行的单机默认值。
func Default() *Config {
	return &Config{
		Server: Server{
			Addr:         "127.0.0.1:8788",
			ReadHeader:   10 * time.Second,
			WriteTimeout: 0, // 流式响应不能设写超时
		},
		Upstream: Upstream{
			Endpoints: []string{
				"https://daily-cloudcode-pa.googleapis.com",
				"https://cloudcode-pa.googleapis.com",
			},
			ConnectTimeout:   10 * time.Second,
			FirstByteTimeout: 60 * time.Second,
			IdleTimeout:      120 * time.Second,
			TotalTimeout:     600 * time.Second,
			UserAgent:        DefaultUserAgent,
			APIClient:        DefaultAPIClient,
			ClientMetadata:   DefaultClientMetadata,
			TLSFingerprint:   "chrome",
		},
		Limits: Limits{
			MaxAttempts:        3,
			RetryDeadlineRatio: 0.5,
			QueueMaxWait:       2 * time.Second,
			MaxGlobalInflight:  64,
		},
		Models: Models{
			Defaults: ModelParams{MaxOutputTokens: 65536},
		},
		Passthrough: Passthrough{DefaultLevel: "L1", AllowL2: true},
		Pacing: Pacing{
			MinInterval:  250 * time.Millisecond,
			JitterMax:    800 * time.Millisecond,
			RPMCapRatio:  0.4,
			DailyReserve: 0.2,
		},
		PromptSanitizer: PromptSanitizer{
			Enabled:           true,
			NormalizeIdentity: true,
			SanitizeToolsDesc: true,
		},
	}
}

// Load 读取配置文件；文件不存在时返回默认配置。
func Load(path string) (*Config, error) {
	cfg := Default()
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return nil, err
	}
	if err := yaml.Unmarshal(b, cfg); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}
	if cfg.Server.Addr == "" {
		cfg.Server.Addr = ":8788"
	}
	if len(cfg.Upstream.Endpoints) == 0 {
		cfg.Upstream.Endpoints = Default().Upstream.Endpoints
	}
	if cfg.Limits.MaxAttempts <= 0 {
		cfg.Limits.MaxAttempts = 3
	}
	return cfg, nil
}

// 默认拟真值。这两组值来自公开客户端实现的 wire 指纹，替换前先抓包核对。
const (
	DefaultUserAgent      = "antigravity/cli/1.5.27 (aidev_client; os_type=linux; arch=amd64; cl=1039158183; auth_method=consumer)"
	// CLI 不发这两个头（抓包实测），留空即不发送
	DefaultAPIClient      = ""
	DefaultClientMetadata = ""
)
