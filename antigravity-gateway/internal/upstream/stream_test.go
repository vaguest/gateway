package upstream

import (
	"io"
	"strings"
	"testing"

	"github.com/local/antigravity-gateway/internal/ir"
)

// 真实抓包形态 1：?alt=sse，每片外层包 response
const sseFixture = `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"Hel"}]},"index":0}],"modelVersion":"gemini-3-pro-preview","responseId":"abc123"},"traceId":"t1"}

data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"lo"}]},"index":0}]},"traceId":"t1"}

data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":" there"}]},"finishReason":"STOP","index":0}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":3,"totalTokenCount":15,"cachedContentTokenCount":8}},"traceId":"t1"}

data: [DONE]
`

func TestStreamParser_SSE(t *testing.T) {
	p := NewStreamParser(strings.NewReader(sseFixture))
	var text strings.Builder
	var finish string
	var gotUsage ir.Usage
	events := 0

	for {
		ev, err := p.Next()
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("Next 出错: %v", err)
		}
		events++
		switch e := ev.(type) {
		case ir.EvDelta:
			if tp, ok := e.Part.(ir.TextPart); ok {
				text.WriteString(tp.Text)
			}
		case ir.EvUsage:
			gotUsage = e.Usage
		case ir.EvStop:
			finish = string(e.Reason)
		}
		if events > 100 {
			t.Fatal("事件过多，疑似死循环")
		}
	}

	if got := text.String(); got != "Hello there" {
		t.Fatalf("文本拼接错误: %q", got)
	}
	if finish != "normal" {
		t.Fatalf("停止原因错误: %q", finish)
	}
	if gotUsage.CachedTokens != 8 {
		t.Fatalf("缓存 token 未解析: %+v", gotUsage)
	}
	if gotUsage.PromptTokens != 12 || gotUsage.TotalTokens != 15 {
		t.Fatalf("用量解析错误: %+v", gotUsage)
	}
}

// 形态 2：无 alt=sse 的 chunked JSON 数组
const arrayFixture = `[{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"A"}]}}]}},
{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"B"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":2,"totalTokenCount":7}}}]
`

func TestStreamParser_JSONArray(t *testing.T) {
	p := NewStreamParser(strings.NewReader(arrayFixture))
	var text strings.Builder
	for {
		ev, err := p.Next()
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("Next 出错: %v", err)
		}
		if e, ok := ev.(ir.EvDelta); ok {
			if tp, ok := e.Part.(ir.TextPart); ok {
				text.WriteString(tp.Text)
			}
		}
	}
	if text.String() != "AB" {
		t.Fatalf("数组模式拼接错误: %q", text.String())
	}
}

func TestStreamParser_FunctionCall(t *testing.T) {
	fixture := `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"get_weather","args":{"city":"Beijing","days":3}}}]},"finishReason":"STOP","index":0}]}}
`
	p := NewStreamParser(strings.NewReader(fixture))
	ev, err := p.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	td, ok := ev.(ir.EvToolDelta)
	if !ok {
		t.Fatalf("期望 EvToolDelta，得到 %T", ev)
	}
	if td.Name != "get_weather" {
		t.Fatalf("函数名错误: %q", td.Name)
	}
	if !strings.Contains(td.ArgsFragment, `"Beijing"`) {
		t.Fatalf("参数未保留原始字节: %q", td.ArgsFragment)
	}
}

func TestStreamParser_ThoughtSignature(t *testing.T) {
	// 上游 Gemini 3 会在 thought part 上带签名，丢了就会 400
	fixture := `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"thinking...","thought":true,"thoughtSignature":"c2lnbmF0dXJl"}]}}]}}
`
	p := NewStreamParser(strings.NewReader(fixture))
	ev, err := p.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	th, ok := ev.(ir.EvThinking)
	if !ok {
		t.Fatalf("期望 EvThinking，得到 %T", ev)
	}
	if string(th.Signature) != "signature" {
		t.Fatalf("签名丢失: %q", string(th.Signature))
	}
}

func TestStreamParser_ErrorFrame(t *testing.T) {
	fixture := `data: {"error":{"code":429,"message":"Resource has been exhausted","status":"RESOURCE_EXHAUSTED"}}
`
	p := NewStreamParser(strings.NewReader(fixture))
	ev, err := p.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	ee, ok := ev.(ir.EvError)
	if !ok {
		t.Fatalf("期望 EvError，得到 %T", ev)
	}
	if ee.Err.Class != ir.ClassQuota {
		t.Fatalf("错误分类错误: %v", ee.Err.Class)
	}
}

func TestNonStreamResult(t *testing.T) {
	raw := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":1,"totalTokenCount":4}},"traceId":"x"}`
	resp, err := NonStreamResult([]byte(raw))
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if len(resp.Parts) != 1 {
		t.Fatalf("parts 数量错误: %d", len(resp.Parts))
	}
	if tp, ok := resp.Parts[0].(ir.TextPart); !ok || tp.Text != "hi" {
		t.Fatalf("文本错误: %+v", resp.Parts[0])
	}
}

func TestClassifyHTTP(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   ir.ErrClass
	}{
		{429, `{"error":{"status":"RESOURCE_EXHAUSTED"}}`, ir.ClassQuota},
		{403, `{"error":{"status":"PERMISSION_DENIED"}}`, ir.ClassRisk},
		{401, `{}`, ir.ClassAuthExpired},
		{404, `{}`, ir.ClassModelNotFound},
		{400, `{"error":{"message":"blocked by SAFETY"}}`, ir.ClassContentPolicy},
		{400, `{"error":{"message":"bad field"}}`, ir.ClassBadRequest},
		{503, `{}`, ir.ClassTransport},
	}
	for _, c := range cases {
		got := ClassifyHTTP(c.status, []byte(c.body))
		if got.Class != c.want {
			t.Errorf("status=%d body=%s: 期望 %v，得到 %v", c.status, c.body, c.want, got.Class)
		}
	}
}

func TestContentPolicyNotRetryable(t *testing.T) {
	// 关键红线：内容政策错误绝不能触发换号
	if ir.ClassContentPolicy.Retryable() {
		t.Fatal("内容政策错误被标记为可重试，这会导致全池快速封号")
	}
	if ir.ClassQuota.Retryable() != true {
		t.Fatal("配额错误应可换号重试")
	}
	if ir.ClassEmptyReply.Retryable() != true {
		t.Fatal("首字节前空回复应可换号重试")
	}
}

func TestStreamParser_MultiPartSingleFrame(t *testing.T) {
	// 单帧包含 thinking + text + 两个并行 functionCall，不能丢任何 part
	fixture := `data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"let me think","thought":true,"thoughtSignature":"c2ln"},{"text":"calling tools"},{"functionCall":{"id":"c1","name":"tool_a","args":{"x":1}}},{"functionCall":{"id":"c2","name":"tool_b","args":{"y":2}}}]},"finishReason":"STOP"}]}}
`
	p := NewStreamParser(strings.NewReader(fixture))
	var gotKinds []string
	for {
		ev, err := p.Next()
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("Next: %v", err)
		}
		switch ev.(type) {
		case ir.EvThinking:
			gotKinds = append(gotKinds, "thinking")
		case ir.EvDelta:
			gotKinds = append(gotKinds, "text")
		case ir.EvToolDelta:
			gotKinds = append(gotKinds, "tool")
		case ir.EvStop:
			gotKinds = append(gotKinds, "stop")
		}
	}
	want := "thinking,text,tool,tool,stop"
	if got := strings.Join(gotKinds, ","); got != want {
		t.Fatalf("多 part 单帧解析丢事件: 期望 %s，实际 %s", want, got)
	}
}

func TestParseRetryDelayAndHardQuota(t *testing.T) {
	// Header 8s vs Body 1h16m -> 必须取较大值
	body := `{"error":{"code":429,"message":"Your quota will reset after 1h16m0.5s","details":[{"reason":"QUOTA_EXHAUSTED","metadata":{"quotaResetDelay":"4560s"}}]}}`
	d := ParseRetryDelay(body, "8")
	if d.Seconds() < 4500 {
		t.Fatalf("期望取较大值 >=4500s，实际 %v", d)
	}
	if !IsHardQuota429(body) {
		t.Fatal("QUOTA_EXHAUSTED 应识别为硬配额耗尽")
	}

	// 普通瞬态 RESOURCE_EXHAUSTED 不应判定为硬配额
	transient := `{"error":{"code":429,"message":"Resource has been exhausted (e.g. check rate limit)","status":"RESOURCE_EXHAUSTED"}}`
	if IsHardQuota429(transient) {
		t.Fatal("瞬态 RESOURCE_EXHAUSTED 不应误判为硬配额")
	}

	// Stream cut 分类
	ge := ClassifyTransport(io.ErrUnexpectedEOF)
	if ge.Class != ir.ClassStreamCut {
		t.Fatalf("unexpected EOF 期望 ClassStreamCut，实际 %v", ge.Class)
	}
}

func TestAdaptiveFirstByteTimeout(t *testing.T) {
	if got := AdaptiveFirstByteTimeout(250_000, false, 30_000_000_000); got.Seconds() < 150 {
		t.Fatalf("250k 长上下文首字节超时应 >=150s，实际 %v", got)
	}
	if got := AdaptiveFirstByteTimeout(1000, true, 30_000_000_000); got.Seconds() < 60 {
		t.Fatalf("思考模型首字节超时应 >=60s，实际 %v", got)
	}
}
