// Package ir 定义网关的中间表示（Intermediate Representation）。
//
// 设计约束（写死在类型里，评审必须看）：
//  1. 凡是可以保留原始字节的位置（工具参数、JSON Schema、未知字段），一律使用
//     json.RawMessage，禁止走 map[string]any 往返 —— 这是"内容透传"承诺的技术底座。
//  2. 上游私有字段（thoughtSignature / sessionId / labels / 各类 signature）挂在
//     Opaque 槽里，跨协议转换时原样搬运，丢了上游会直接 400。
//  3. IR 不承载任何"网关自己的意图"（不注入 system、不摘要历史、不重排消息）。
package ir

import (
	"encoding/json"
	"fmt"
	"time"
)

// Role 是统一的消息角色。上游 Gemini 只有 user/model，OpenAI/Claude 有 system/tool，
// 转换时由 adapter 负责落位，IR 层保持最细粒度。
type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// Request 是归一化后的上游请求。
type Request struct {
	Model      string        // 下游原始模型名（映射前）
	System     []ContentPart // 统一存放系统指令，出站时按目标协议落位
	Messages   []Message
	Tools      []ToolDef
	ToolChoice *ToolChoice
	Gen        GenConfig
	Stream     bool

	// RawBody 是下游原始请求体。L2（字节级透传）直接用它，也用于透传对账。
	RawBody []byte
	// SessionID 是客户端显式传入的会话标识（如 X-Session-Id / metadata.user_id）。
	SessionID string
	// Unknown 保存顶层未识别的字段，出站时按名字尝试回填。
	Unknown map[string]json.RawMessage
}

// Message 是一条对话消息。
type Message struct {
	Role    Role
	Parts   []ContentPart
	Unknown map[string]json.RawMessage
}

// ContentPart 是消息内容的最小单元。所有实现都必须是值类型或不可变，避免共享写。
type ContentPart interface {
	partKind() string
}

// TextPart 普通文本。
type TextPart struct {
	Text string
}

// ImagePart 图片输入：要么内联 base64，要么给 URL（由网关或上游拉取）。
type ImagePart struct {
	MimeType string
	Data     []byte
	URL      string
}

// FilePart 引用型文件（Gemini fileData / 上游 URI）。
type FilePart struct {
	URI      string
	MimeType string
}

// ToolCallPart 模型发起的工具调用。Args 保留原始 JSON 字节。
type ToolCallPart struct {
	ID   string
	Name string
	Args json.RawMessage
}

// ToolResultPart 工具执行结果。
type ToolResultPart struct {
	CallID  string
	Name    string
	Result  json.RawMessage
	IsError bool
}

// ThinkingPart 推理内容。Signature 必须原样回传上游（Gemini thoughtSignature /
// Claude thinking signature），Redacted 对应 Claude 的 redacted_thinking。
type ThinkingPart struct {
	Text      string
	Signature []byte
	Redacted  []byte
	Opaque    map[string]json.RawMessage
}

func (TextPart) partKind() string       { return "text" }
func (ImagePart) partKind() string      { return "image" }
func (FilePart) partKind() string       { return "file" }
func (ToolCallPart) partKind() string   { return "tool_call" }
func (ToolResultPart) partKind() string { return "tool_result" }
func (ThinkingPart) partKind() string   { return "thinking" }

// ToolDef 工具定义。Parameters 保留原始 JSON Schema 字节，避免语义漂移。
type ToolDef struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	Strict      *bool
	Unknown     map[string]json.RawMessage
}

// ToolChoiceMode 是三家协议共同的工具选择模式。
type ToolChoiceMode string

const (
	ToolAuto     ToolChoiceMode = "auto"
	ToolNone     ToolChoiceMode = "none"
	ToolRequired ToolChoiceMode = "required"
	ToolNamed    ToolChoiceMode = "named"
)

// ToolChoice 统一工具选择。
type ToolChoice struct {
	Mode ToolChoiceMode
	Name string // Mode == ToolNamed 时有效
}

// GenConfig 统一生成参数。全部用指针，用来区分"下游没给"和"下游给了零值"。
type GenConfig struct {
	Temperature      *float64
	TopP             *float64
	TopK             *int
	MaxTokens        *int
	Stop             []string
	Seed             *int64
	PresencePenalty  *float64
	FrequencyPenalty *float64
	JSON             *JSONMode
	ThinkingBudget   *int  // Gemini thinkingConfig.thinkingBudget
	IncludeThoughts  *bool // Gemini thinkingConfig.includeThoughts
}

// JSONMode 描述结构化输出要求。Schema 保留原始字节。
type JSONMode struct {
	Mode   string // "object" | "schema"
	Schema json.RawMessage
}

// Usage 统一用量。CachedTokens 对应上游 usageMetadata.cachedContentTokenCount，
// 是前缀缓存命中率的唯一真实来源。
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	CachedTokens     int
	ThoughtsTokens   int
}

// StopReason 统一停止原因。
type StopReason string

const (
	StopNormal    StopReason = "normal"
	StopMaxTokens StopReason = "max_tokens"
	StopSequence  StopReason = "stop_sequence"
	StopToolUse   StopReason = "tool_use"
	StopSafety    StopReason = "safety"
	StopOther     StopReason = "other"
)

// Response 非流式结果。
type Response struct {
	ID         string
	Model      string
	Parts      []ContentPart
	StopReason StopReason
	Usage      Usage
	Unknown    map[string]json.RawMessage
}

// StreamEvent 是 IR 层的流式事件。出站 adapter 只认这一套事件，
// 因此换上游协议只需重写 upstream 的解析器，出站编码不用动。
type StreamEvent interface {
	evKind() string
}

// EvStart 首个事件。
type EvStart struct {
	ID    string
	Model string
}

// EvDelta 内容增量。
type EvDelta struct {
	Index int
	Part  ContentPart
}

// EvToolDelta 工具调用参数增量。ArgsFragment 是分片字符串，客户端负责拼接。
type EvToolDelta struct {
	Index            int
	ID               string
	Name             string
	ArgsFragment     string
	ThoughtSignature []byte
}

// EvThinking 推理内容增量（含签名）。
type EvThinking struct {
	Index     int
	Text      string
	Signature []byte
	Redacted  []byte
}

// EvUsage 用量（通常出现在流的尾部，也可能中途出现）。
type EvUsage struct {
	Usage Usage
}

// EvStop 停止原因。
type EvStop struct {
	Reason StopReason
}

// EvError 流内错误。首字节之后发生的任何错误只能走这里，不能再换号重试。
type EvError struct {
	Err *GatewayError
}

// EvEnd 流正常结束。
type EvEnd struct{}

func (EvStart) evKind() string     { return "start" }
func (EvDelta) evKind() string     { return "delta" }
func (EvToolDelta) evKind() string { return "tool_delta" }
func (EvThinking) evKind() string  { return "thinking" }
func (EvUsage) evKind() string     { return "usage" }
func (EvStop) evKind() string      { return "stop" }
func (EvError) evKind() string     { return "error" }
func (EvEnd) evKind() string       { return "end" }

// ErrClass 是错误分类，决定重试、换号、熔断行为。
type ErrClass string

const (
	ClassBadRequest    ErrClass = "bad_request"
	ClassUnsupported   ErrClass = "unsupported_feature"
	ClassModelNotFound ErrClass = "model_not_found"
	ClassAuthExpired   ErrClass = "auth_expired"
	ClassAuthFailed    ErrClass = "auth_failed"
	ClassContentPolicy ErrClass = "content_policy"
	ClassQuota         ErrClass = "quota"
	ClassRisk          ErrClass = "risk"
	ClassTransport     ErrClass = "transport"
	ClassTimeout       ErrClass = "timeout"
	ClassClientGone    ErrClass = "client_gone"
	ClassPoolExhausted ErrClass = "pool_exhausted"
	ClassStreamCut     ErrClass = "stream_interrupted"
	ClassEmptyReply    ErrClass = "empty_reply"
	ClassUnknown       ErrClass = "unknown"
)

// Retryable 表示该类错误是否允许在"首字节到达之前"换号重试。
// 内容政策错误即使可重试也会污染账号，因此固定为不可重试。
func (c ErrClass) Retryable() bool {
	switch c {
	case ClassQuota, ClassRisk, ClassTransport, ClassTimeout, ClassAuthExpired, ClassEmptyReply, ClassStreamCut:
		return true
	}
	return false
}

// CountsAsAccountFault 表示这次失败是否应记到账号健康度上。
// 下游参数错误、客户端主动断开都不算账号的锅。
func (c ErrClass) CountsAsAccountFault() bool {
	switch c {
	case ClassClientGone, ClassBadRequest, ClassUnsupported, ClassModelNotFound, ClassContentPolicy, ClassAuthFailed:
		return false
	}
	return true
}

// GatewayError 是贯穿全链路的统一错误。
type GatewayError struct {
	Class      ErrClass
	HTTP       int           // 建议回给下游的状态码
	Message    string        // 面向调用方
	Upstream   string        // 上游原始错误片段（排障用，不含凭据）
	RetryAfter time.Duration // 上游明确返回的冷却/重试等待时长（Retry-After / quotaResetDelay）
	HardQuota  bool          // 是否为账号级硬配额耗尽（区别于瞬态速率限制）
	Cause      error
}

func (e *GatewayError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Upstream != "" {
		return fmt.Sprintf("%s: %s | upstream: %s", e.Class, e.Message, truncate(e.Upstream, 512))
	}
	return fmt.Sprintf("%s: %s", e.Class, e.Message)
}

func (e *GatewayError) Unwrap() error { return e.Cause }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
