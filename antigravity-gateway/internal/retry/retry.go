// Package retry 实现"首字节前换号重试"的状态机。
package retry

import (
	"context"
	"time"

	"github.com/local/antigravity-gateway/internal/ir"
)

// Outcome 是单次尝试的结果。
type Outcome struct {
	Err      *ir.GatewayError
	Attempts int
}

// Execute 循环执行 attempt 直到成功、不可重试或超出预算。
//
// 语义约束（评审必看）：
//  1. attempt 必须是"首字节前"的原子操作：一旦写过任何字节给下游，就不能再调用。
//  2. classify 返回不可重试时立即返回，绝不换号。
//  3. exclude 跨 attempt 累积，保证不会连打同一个号。
//  4. 客户端断开（ctx.Done）立即终止，不再消耗账号。
func Execute(
	ctx context.Context,
	maxAttempts int,
	deadline time.Duration,
	next func(attempt int, exclude map[string]struct{}) (*ir.GatewayError, bool),
	onGiveUp func(*ir.GatewayError),
) Outcome {
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	exclude := make(map[string]struct{}, maxAttempts)
	hardDeadline := time.Now().Add(deadline)

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		ge, done := next(attempt, exclude)
		if done {
			return Outcome{Err: ge, Attempts: attempt}
		}
		if ge == nil {
			return Outcome{Attempts: attempt}
		}

		// 不可重试：直接交给下游
		if !ge.Class.Retryable() {
			if onGiveUp != nil {
				onGiveUp(ge)
			}
			return Outcome{Err: ge, Attempts: attempt}
		}

		// 客户端已断开：立刻停止，别再烧账号
		select {
		case <-ctx.Done():
			return Outcome{Err: &ir.GatewayError{
				Class: ir.ClassClientGone, HTTP: 499, Message: "客户端已断开",
			}, Attempts: attempt}
		default:
		}

		if time.Now().After(hardDeadline) || attempt == maxAttempts {
			if onGiveUp != nil {
				onGiveUp(ge)
			}
			return Outcome{Err: ge, Attempts: attempt}
		}

		// 指数退避 + 抖动：200ms, 400ms, ...
		backoff := time.Duration(200*(1<<(attempt-1))) * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return Outcome{Err: &ir.GatewayError{Class: ir.ClassClientGone, HTTP: 499, Message: "客户端已断开"}, Attempts: attempt}
		}
	}

	return Outcome{Err: &ir.GatewayError{Class: ir.ClassUnknown, HTTP: 502, Message: "重试耗尽"}}
}

// Budget 计算本次请求允许的重试总时长。
func Budget(clientBudget time.Duration, ratio float64, cap time.Duration) time.Duration {
	if ratio <= 0 || ratio > 1 {
		ratio = 0.5
	}
	d := time.Duration(float64(clientBudget) * ratio)
	if cap > 0 && d > cap {
		d = cap
	}
	return d
}
