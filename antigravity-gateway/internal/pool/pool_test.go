package pool

import (
	"testing"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

func mkPool(n int, limits Limits) *Pool {
	accs := make([]*Account, 0, n)
	for i := 0; i < n; i++ {
		accs = append(accs, &Account{
			ID:          string(rune('a' + i)),
			Project:     "p",
			StaticToken: "tok",
			Limits:      limits,
		})
	}
	return NewPool(DefaultPoolConfig(), accs)
}

// 排除集必须生效：同一请求里不会拿到同一个号。
func TestPickHonorsExclude(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 5, DailyTokens: 1e6})
	a, err := p.Pick("conv", nil)
	if err != nil {
		t.Fatalf("首次 Pick 失败: %v", err)
	}
	exclude := map[string]struct{}{a.ID: {}}
	if _, err := p.Pick("conv", exclude); err == nil {
		t.Fatal("排除集失效：同一个号被再次选中")
	}
}

// 并发上限必须生效。
func TestPickRespectsConcurrency(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 1, DailyTokens: 1e6})
	a, err := p.Pick("c", nil)
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	p.Acquire(a)
	if _, err := p.Pick("c", nil); err == nil {
		t.Fatal("并发上限失效：inflight 已满仍被选中")
	}
	p.Release(a, "c", 0, nil)
	if _, err := p.Pick("c", nil); err != nil {
		t.Fatalf("释放后应可再次选中: %v", err)
	}
}

// RPM 窗口必须生效。
func TestPickRespectsRPM(t *testing.T) {
	p := mkPool(1, Limits{RPM: 2, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	for i := 0; i < 2; i++ {
		a.Usage.Add(time.Now(), 0)
	}
	if _, err := p.Pick("c", nil); err == nil {
		t.Fatal("RPM 上限失效")
	}
}

// 95% 配额线之后不再选该号。
func TestPickRespectsDailyQuota(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1000})
	a, _ := p.Pick("c", nil)
	a.Usage.Add(time.Now(), 960)
	if _, err := p.Pick("c", nil); err == nil {
		t.Fatal("日配额接近上限仍被选中")
	}
}

// 429 之后进入冷却，且不会被继续选中。
func TestReleaseQuotaCooldown(t *testing.T) {
	p := mkPool(2, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	p.Release(a, "c", 0, &ir.GatewayError{Class: ir.ClassQuota})
	if !a.CooldownUntil.After(time.Now()) {
		t.Fatal("429 后没有进入冷却")
	}
	for i := 0; i < 20; i++ {
		got, err := p.Pick("c", nil)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		if got.ID == a.ID {
			t.Fatal("冷却中的账号被选中")
		}
	}
}

// 风控信号直接把号下线。
func TestRiskTakesAccountOffline(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	p.Release(a, "c", 0, &ir.GatewayError{Class: ir.ClassRisk})
	if a.State != StateBanned {
		t.Fatalf("风险信号后状态应为 %v，实际 %v", StateBanned, a.State)
	}
	if _, err := p.Pick("c", nil); err == nil {
		t.Fatal("已下线的号仍被选中")
	}
}

// 连续失败 3 次进入 cooling。
func TestConsecutiveFailMeltdown(t *testing.T) {
	p := mkPool(2, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	for i := 0; i < 3; i++ {
		p.Acquire(a)
		p.Release(a, "c", 0, &ir.GatewayError{Class: ir.ClassTransport})
	}
	if a.State != StateCooling {
		t.Fatalf("连续失败后应 cooling，实际 %v", a.State)
	}
}

// 内容政策错误不计入账号故障，但也不换号（用 Retryable 保证）。
func TestContentPolicyNotAccountFault(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	before := a.Health.ConsecFail
	p.Acquire(a)
	p.Release(a, "c", 0, &ir.GatewayError{Class: ir.ClassContentPolicy})
	if a.Health.ConsecFail != before {
		t.Fatal("内容政策错误不应计入账号连续失败")
	}
	if a.State != StateActive {
		t.Fatalf("内容政策错误不应让账号离线，实际 %v", a.State)
	}
}

// 亲和：同会话优先回到同一账号。
func TestAffinityPrefersSameAccount(t *testing.T) {
	p := mkPool(2, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("conv-x", nil)
	for i := 0; i < 10; i++ {
		p.affinity.Bump("conv-x", a.ID, 1)
	}
	hits := 0
	for i := 0; i < 50; i++ {
		got, err := p.Pick("conv-x", nil)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		if got.ID == a.ID {
			hits++
		}
	}
	if hits < 35 {
		t.Fatalf("亲和未生效：50 次里只命中 %d 次", hits)
	}
}

// RPM 窗口清理不能越界（曾因切片表达式写错 panic）。
func TestUsageWindowTrim(t *testing.T) {
	var u UsageWindow
	now := time.Now()
	// 塞入大量过期记录
	for i := 0; i < 100; i++ {
		u.mu.Lock()
		u.rpmMarks = append(u.rpmMarks, now.Add(-2*time.Minute))
		u.mu.Unlock()
	}
	u.Allow(now, 10)
	u.Add(now, 5)
	if got := u.DailyTokens(now); got != 5 {
		t.Fatalf("用量统计错误: %d", got)
	}
	// 过期记录应被清掉，只留刚加的那条
	u.mu.Lock()
	n := len(u.rpmMarks)
	u.mu.Unlock()
	if n != 1 {
		t.Fatalf("过期记录未清理，剩余 %d 条", n)
	}
}

// 冷却到期可恢复。
func TestRecoverFromCooling(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	a.State = StateCooling
	a.CooldownUntil = time.Now().Add(-time.Second)
	p.Recover()
	if a.State != StateActive {
		t.Fatalf("冷却到期未恢复，实际 %v", a.State)
	}
}

// 429 携带上游 RetryAfter 时必须按上游时长冷却，且 NextRetryAfter 返回合理剩余时间。
func TestReleaseHonorsRetryAfterAndInlineRecover(t *testing.T) {
	p := mkPool(1, Limits{RPM: 100, Concurrent: 10, DailyTokens: 1e6})
	a, _ := p.Pick("c", nil)
	p.Acquire(a)
	p.Release(a, "c", 0, &ir.GatewayError{
		Class:      ir.ClassQuota,
		RetryAfter: 5 * time.Second,
		HardQuota:  true,
	})
	if a.State != StateCooling {
		t.Fatalf("硬配额 429 应进入 StateCooling，实际 %v", a.State)
	}
	rem := p.NextRetryAfter(nil)
	if rem < 2*time.Second || rem > 6*time.Second {
		t.Fatalf("NextRetryAfter 期望在 2~6s，实际 %v", rem)
	}

	// 模拟冷却到期：不调后台 Recover()，Pick 应直接内联恢复
	p.mu.Lock()
	a.CooldownUntil = time.Now().Add(-time.Millisecond)
	p.mu.Unlock()
	if got, err := p.Pick("c", nil); err != nil || got.ID != a.ID {
		t.Fatalf("冷却到期后 Pick 应自动恢复，实际 got=%v err=%v", got, err)
	}
}
