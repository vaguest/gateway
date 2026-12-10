// Package pool 实现单机账号池：凭据加载、选号、健康度与熔断。
package pool

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/local/antigravity-gateway/internal/contract"
	"github.com/local/antigravity-gateway/internal/ir"
	"github.com/local/antigravity-gateway/internal/upstream/oauth"
)

// State 是账号状态机。
// Int64SessionID 由种子稳定生成 int64 字符串会话 ID（同号复用保持一致）。
func Int64SessionID(seed string) string {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(seed); i++ {
		h ^= uint64(seed[i])
		h *= 1099511628211
	}
	return strconv.FormatInt(int64(h), 10)
}

type State string

const (
	StateActive   State = "active"
	StateCooling  State = "cooling"
	StateExhaust  State = "quota_exhausted"
	StateBanned   State = "suspected_banned"
	StateDead     State = "dead"
)

// Limits 单账号限额。
type Limits struct {
	RPM            int   `json:"rpm"`
	Concurrent     int   `json:"concurrent"`
	DailyTokens    int64 `json:"daily_tokens"`
}

// Health 健康度，全部用 EWMA 维护。
type Health struct {
	SuccessEWMA float64 `json:"success_ewma"`
	Rate429EWMA float64 `json:"rate429_ewma"`
	ConsecFail  int     `json:"consec_fail"`
}

// Account 是一个上游账号。
type Account struct {
	ID         string    `json:"id"`
	Email      string    `json:"email"`
	Project    string    `json:"project"`
	SessionID  string    `json:"session_id"`
	Tier       string    `json:"tier"`
	Egress     string    `json:"egress_ip"`
	Limits     Limits    `json:"limits"`
	Refresh    string    `json:"refresh_token"` // 明文仅存本地文件，权限 0600
	// StaticToken 是本地联调用的固定 access token（配置文件里填，跳过 OAuth 刷新）。
	// 生产账号不要填这个字段。
	StaticToken string `json:"access_token,omitempty"`

	// 运行时字段
	State         State     `json:"-"`
	CooldownUntil time.Time `json:"-"`
	LastUsedAt    time.Time `json:"-"`
	Inflight      atomic.Int32 `json:"-"`
	Usage         UsageWindow  `json:"-"`
	pacer         pacer        `json:"-"`
	Health        Health       `json:"-"`
	refresher     *oauth.Refresher
}

// UsageWindow 是滑动窗口用量。
type UsageWindow struct {
	mu         sync.Mutex
	rpmMarks   []time.Time
	dailyDate  string
	dailyTok   int64
	totalTok   int64
	lastMinute int64
}

// Allow 判断是否还能再吃一个请求。
func (u *UsageWindow) Allow(now time.Time, rpm int) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.trim(now)
	if rpm > 0 && len(u.rpmMarks) >= rpm {
		return false
	}
	return true
}

// Add 记录一次调用。
func (u *UsageWindow) Add(now time.Time, tokens int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.trim(now)
	u.rpmMarks = append(u.rpmMarks, now)
	u.dailyTok += int64(tokens)
	u.totalTok += int64(tokens)
}

// DailyTokens 返回当日已用 token。
func (u *UsageWindow) DailyTokens(now time.Time) int64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.rollDay(now)
	return u.dailyTok
}

func (u *UsageWindow) trim(now time.Time) {
	cut := now.Add(-time.Minute)
	i := 0
	for i < len(u.rpmMarks) && u.rpmMarks[i].Before(cut) {
		i++
	}
	if i > 0 {
		// 只保留窗口内的记录；用 append 复制，避免长期持有旧底层数组
		u.rpmMarks = append([]time.Time(nil), u.rpmMarks[i:]...)
	}
	u.rollDay(now)
}

func (u *UsageWindow) rollDay(now time.Time) {
	d := now.Format("2006-01-02")
	if u.dailyDate != d {
		u.dailyDate = d
		u.dailyTok = 0
	}
}

// pacer 是同账号的发送节律令牌桶。
// 目的不是限流（RPM 窗口已做），而是把突发摊平 —— 同一账号毫秒级连发是最像机器人的特征。
type pacer struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
	burst  float64
}

// level 计算当前令牌数（不写状态）。
func (p *pacer) level(now time.Time, rate, burst float64) float64 {
	if rate <= 0 {
		return 1e9
	}
	if burst < 1 {
		burst = 1
	}
	if p.last.IsZero() {
		return burst
	}
	t := p.tokens + now.Sub(p.last).Seconds()*rate
	if t > burst {
		t = burst
	}
	return t
}

// available 只读判断：够不够再发一个。Pick 阶段调用，不消耗令牌。
func (p *pacer) available(now time.Time, rate, burst float64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.level(now, rate, burst) >= 1
}

// consume 实际发送时消耗令牌。
func (p *pacer) consume(now time.Time, rate, burst float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rate <= 0 {
		return
	}
	if burst < 1 {
		burst = 1
	}
	p.tokens = p.level(now, rate, burst)
	p.last = now
	if p.tokens >= 1 {
		p.tokens--
	}
}

// Pool 是账号池。
type Pool struct {
	mu       sync.RWMutex
	accounts []*Account
	affinity *Affinity
	cfg      PoolConfig
	rnd      *rand.Rand
	muRnd    sync.Mutex
}

// PoolConfig 调度参数。
type PoolConfig struct {
	WSuccess  float64
	WQuota    float64
	WInflight float64
	WRecency  float64
	WAffinity float64
	Reserve   float64 // 日配额保留比例（0.2 = 用到 80% 就降权）
	JitterMax time.Duration
	// MinInterval 是同账号两次发送的最小间隔；Burst 是允许的突发数。
	// 0 表示不做节律控制。
	MinInterval time.Duration
	Burst       float64
}

// DefaultPoolConfig 默认权重。
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		WSuccess:  0.30,
		WQuota:    0.20,
		WInflight: 0.15,
		WRecency:  0.10,
		WAffinity: 0.25,
		Reserve:   0.2,
		MinInterval: 250 * time.Millisecond,
		Burst:       2,
	}
}

// NewPool 构造账号池。
func NewPool(cfg PoolConfig, accs []*Account) *Pool {
	p := &Pool{
		accounts: accs,
		affinity: NewAffinity(30 * time.Minute),
		cfg:      cfg,
		rnd:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	for _, a := range accs {
		a.State = StateActive
		a.Health.SuccessEWMA = 1.0
		if a.Limits.Concurrent == 0 {
			a.Limits.Concurrent = 4
		}
		if a.Limits.RPM == 0 {
			a.Limits.RPM = 30
		}
		if a.Limits.DailyTokens == 0 {
			a.Limits.DailyTokens = 1_000_000
		}
		if a.SessionID == "" {
			a.SessionID = Int64SessionID("antigravity:" + a.ID)
		}
		a.refresher = oauth.NewRefresher(&oauth.Token{
			RefreshToken: a.Refresh,
			ExpiresAt:    time.Unix(0, 0),
		})
	}
	return p
}

// Accounts 返回账号快照（只读）。
func (p *Pool) Accounts() []*Account {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.accounts
}

var ErrPoolExhausted = &ir.GatewayError{
	Class:   ir.ClassPoolExhausted,
	HTTP:    429,
	Message: "账号池暂无可调度账号",
}

// Pick 选一个账号。exclude 是本次请求已经试过的账号，防撞号。
func (p *Pool) Pick(convKey string, exclude map[string]struct{}) (*Account, *ir.GatewayError) {
	now := time.Now()

	// 阶段一：亲和直选。同会话回到同一账号是上游前缀缓存命中的前提，
	// 因此优先硬命中；但必须留出余量（headroom），避免把好号打穿。
	if convKey != "" {
		if id := p.affinity.Best(convKey); id != "" {
			p.mu.RLock()
			a := p.byIDLocked(id)
			ok := a != nil && p.usableLocked(a, now, exclude) && p.hasHeadroom(a)
			p.mu.RUnlock()
			if ok {
				return a, nil
			}
		}
	}

	// 阶段二：加权随机（亲和仍作为加分项，用于漂移后的重新收敛）
	type cand struct {
		a *Account
		w float64
	}
	var cands []cand

	p.mu.RLock()
	for _, a := range p.accounts {
		if p.usableLocked(a, now, exclude) {
			quotaLeft := 1.0
			if a.Limits.DailyTokens > 0 {
				quotaLeft = 1 - float64(a.Usage.DailyTokens(now))/float64(a.Limits.DailyTokens)
			}
			inflight := float64(a.Inflight.Load()) / float64(maxInt(a.Limits.Concurrent, 1))
			recency := clamp(now.Sub(a.LastUsedAt).Seconds()/60, 0, 1)
			aff := p.affinity.Score(convKey, a.ID, now)
			tierBonus := tierWeightBonus(a.Tier)

			w := p.cfg.WAffinity*aff + p.cfg.WSuccess*a.Health.SuccessEWMA +
				p.cfg.WQuota*quotaLeft - p.cfg.WInflight*inflight + p.cfg.WRecency*recency + tierBonus
			if w < 0.001 {
				w = 0.001
			}
			cands = append(cands, cand{a: a, w: w})
		}
	}
	p.mu.RUnlock()

	if len(cands) == 0 {
		return nil, ErrPoolExhausted
	}

	total := 0.0
	for _, c := range cands {
		total += c.w
	}

	p.muRnd.Lock()
	r := p.rnd.Float64() * total
	p.muRnd.Unlock()

	acc := 0.0
	for _, c := range cands {
		acc += c.w
		if r <= acc {
			return c.a, nil
		}
	}
	return cands[len(cands)-1].a, nil
}

func tierWeightBonus(tier string) float64 {
	switch tier {
	case "ultra", "ULTRA":
		return 0.15
	case "pro", "PRO":
		return 0.08
	}
	return 0
}

// usableLocked 判断账号当前是否可被调度（调用方需持有 p.mu）。
func (p *Pool) usableLocked(a *Account, now time.Time, exclude map[string]struct{}) bool {
	if _, bad := exclude[a.ID]; bad {
		return false
	}
	if a.State == StateCooling {
		if a.CooldownUntil.After(now) {
			return false
		}
		// 冷却已到期：允许立即恢复参与调度，不等后台 ticker
	} else if a.State != StateActive {
		return false
	}
	if a.CooldownUntil.After(now) {
		return false
	}
	if int(a.Inflight.Load()) >= a.Limits.Concurrent {
		return false
	}
	if !a.Usage.Allow(now, a.Limits.RPM) {
		return false
	}
	if p.cfg.MinInterval > 0 {
		rate := 1.0 / p.cfg.MinInterval.Seconds()
		if !a.pacer.available(now, rate, p.cfg.Burst) {
			return false
		}
	}
	used := a.Usage.DailyTokens(now)
	if a.Limits.DailyTokens > 0 && used > int64(float64(a.Limits.DailyTokens)*0.95) {
		return false
	}
	return true
}

// hasHeadroom 要求亲和号仍有容量余量，超过 70% 就让出去，防止单号被打满。
func (p *Pool) hasHeadroom(a *Account) bool {
	limit := a.Limits.Concurrent
	if limit <= 1 {
		return int(a.Inflight.Load()) == 0
	}
	return int(a.Inflight.Load()) < int(float64(limit)*0.7)
}

func (p *Pool) byIDLocked(id string) *Account {
	for _, a := range p.accounts {
		if a.ID == id {
			return a
		}
	}
	return nil
}

// NextRetryAfter 返回池内最早结束冷却的剩余等待时长（供 429 Retry-After 头使用）。
func (p *Pool) NextRetryAfter(exclude map[string]struct{}) time.Duration {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()
	var shortest time.Duration
	for _, a := range p.accounts {
		if _, bad := exclude[a.ID]; bad {
			continue
		}
		if (a.State == StateActive || a.State == StateCooling) && a.CooldownUntil.After(now) {
			rem := a.CooldownUntil.Sub(now)
			if shortest == 0 || rem < shortest {
				shortest = rem
			}
		}
	}
	if shortest <= 0 {
		return 2 * time.Second
	}
	if shortest < time.Second {
		return time.Second
	}
	return shortest
}

// PickWait 在节律/并发暂时受限时短暂等待，而不是立刻把 429 甩给客户端。
// 只有"池里确实还有可用账号"时才等；全部被封或冷却时立即返回。
func (p *Pool) PickWait(ctx context.Context, convKey string, exclude map[string]struct{}, maxWait time.Duration) (*Account, *ir.GatewayError) {
	deadline := time.Now().Add(maxWait)
	for {
		a, err := p.Pick(convKey, exclude)
		if err == nil {
			return a, nil
		}
		if !p.hasRunnable(exclude) || time.Now().After(deadline) {
			return nil, ErrPoolExhausted
		}
		select {
		case <-ctx.Done():
			return nil, &ir.GatewayError{Class: ir.ClassClientGone, HTTP: 499, Message: "客户端已断开"}
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// hasRunnable 判断是否还有"仅仅是被节律/并发挡住"的账号，用于决定要不要等。
func (p *Pool) hasRunnable(exclude map[string]struct{}) bool {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, a := range p.accounts {
		if _, bad := exclude[a.ID]; bad {
			continue
		}
		if a.State == StateCooling {
			if a.CooldownUntil.After(now) {
				continue
			}
		} else if a.State != StateActive || a.CooldownUntil.After(now) {
			continue
		}
		if a.Limits.DailyTokens > 0 && a.Usage.DailyTokens(now) > int64(float64(a.Limits.DailyTokens)*0.95) {
			continue
		}
		return true
	}
	return false
}

// Acquire 占用一个并发名额并返回 token 获取函数。
func (p *Pool) Acquire(a *Account) {
	now := time.Now()
	a.Inflight.Add(1)
	p.mu.Lock()
	if a.State == StateCooling && !a.CooldownUntil.After(now) {
		a.State = StateActive
		a.Health.ConsecFail = 0
	}
	a.LastUsedAt = now
	p.mu.Unlock()
	if p.cfg.MinInterval > 0 {
		a.pacer.consume(now, 1.0/p.cfg.MinInterval.Seconds(), p.cfg.Burst)
	}
}

// Release 释放并发名额并记录结果。
func (p *Pool) Release(a *Account, convKey string, tokens int, ge *ir.GatewayError) {
	a.Inflight.Add(-1)
	now := time.Now()
	a.Usage.Add(now, tokens)

	p.mu.Lock()
	if ge == nil {
		a.Health.SuccessEWMA = ewma(a.Health.SuccessEWMA, 1.0, 0.3)
		a.Health.ConsecFail = 0
		if a.State == StateCooling && !a.CooldownUntil.After(now) {
			a.State = StateActive
		}
		p.mu.Unlock()
		if convKey != "" {
			p.affinity.Bump(convKey, a.ID, 1)
		}
		return
	}

	if !ge.Class.CountsAsAccountFault() {
		p.mu.Unlock()
		// 参数错 / 客户端断开 / 内容政策：不算账号的锅，但亲和要减
		if convKey != "" {
			p.affinity.Bump(convKey, a.ID, -1)
		}
		return
	}

	a.Health.SuccessEWMA = ewma(a.Health.SuccessEWMA, 0.0, 0.3)
	a.Health.ConsecFail++

	switch ge.Class {
	case ir.ClassQuota:
		a.Health.Rate429EWMA = ewma(a.Health.Rate429EWMA, 1.0, 0.3)
		cool := 60 * time.Second
		if ge.RetryAfter > 0 {
			cool = ge.RetryAfter
			if cool < time.Second {
				cool = time.Second
			}
			if !ge.HardQuota && cool > 5*time.Minute {
				cool = 5 * time.Minute
			}
			if ge.HardQuota && cool > 24*time.Hour {
				cool = 24 * time.Hour
			}
		} else if ge.HardQuota {
			cool = 5 * time.Minute
		}
		a.CooldownUntil = now.Add(cool)
		if ge.HardQuota {
			a.State = StateCooling
		}
	case ir.ClassRisk:
		a.State = StateBanned
	case ir.ClassAuthFailed:
		a.State = StateDead
	}

	if a.Health.ConsecFail >= 3 && a.State == StateActive {
		a.State = StateCooling
		a.CooldownUntil = now.Add(5 * time.Minute)
	}
	p.mu.Unlock()

	if convKey != "" {
		p.affinity.Bump(convKey, a.ID, -2)
	}
}

// Recover 恢复冷却到期的账号，由后台 ticker 调用。
func (p *Pool) Recover() {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range p.accounts {
		if a.State == StateCooling && !a.CooldownUntil.After(now) {
			a.State = StateActive
			a.Health.ConsecFail = 0
		}
	}
}

// InvalidateToken 清空账号内存 access_token 缓存，供上游 401 时原地强制重刷一次。
// 返回 true 表示账号持有 refresh_token，可以进行强制重刷。
func (p *Pool) InvalidateToken(a *Account) bool {
	if a == nil || a.StaticToken != "" || a.refresher == nil {
		return false
	}
	return a.refresher.Invalidate()
}

// RefreshToken 返回该账号可用的 access token（内部单飞刷新）。
func (p *Pool) RefreshToken(ctx context.Context, a *Account) (string, error) {
	if a.StaticToken != "" {
		return a.StaticToken, nil
	}
	if a.refresher == nil {
		return "", &ir.GatewayError{Class: ir.ClassAuthFailed, HTTP: 401, Message: "账号缺少凭据"}
	}
	return a.refresher.Get(ctx, a.ID)
}

// SetProject 在首次发现项目后写回。
func (p *Pool) SetProject(a *Account, project string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a.Project = project
}

// ---- 持久化 ----

// FileAccount 是 accounts.json 的条目。
type FileAccount struct {
	ID         string `json:"id"`
	Email      string `json:"email,omitempty"`
	Project    string `json:"project,omitempty"`
	Refresh    string `json:"refresh_token"`
	AccessToken string `json:"access_token,omitempty"`
	Tier       string `json:"tier,omitempty"`
	Egress     string `json:"egress_ip,omitempty"`
	Limits     Limits `json:"limits,omitempty"`
}

// LoadAccounts 从 JSON 文件加载账号。
func LoadAccounts(path string) ([]*Account, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var files []FileAccount
	if err := json.Unmarshal(b, &files); err != nil {
		return nil, fmt.Errorf("解析账号文件失败: %w", err)
	}
	out := make([]*Account, 0, len(files))
	for i, f := range files {
		id := f.ID
		if id == "" {
			id = fmt.Sprintf("acct-%d", i+1)
		}
		if f.Refresh == "" && f.AccessToken == "" {
			continue
		}
		out = append(out, &Account{
			ID: id, Email: f.Email, Project: f.Project,
			Refresh: f.Refresh, StaticToken: f.AccessToken, Tier: f.Tier, Egress: f.Egress, Limits: f.Limits,
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("账号文件里没有可用条目")
	}
	return out, nil
}

// SaveAccounts 写回账号文件（0600）。
func SaveAccounts(path string, accs []*Account) error {
	files := make([]FileAccount, 0, len(accs))
	for _, a := range accs {
		files = append(files, FileAccount{
			ID: a.ID, Email: a.Email, Project: a.Project,
			Refresh: a.Refresh, AccessToken: a.StaticToken, Tier: a.Tier, Egress: a.Egress, Limits: a.Limits,
		})
	}
	b, err := json.MarshalIndent(files, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}

// ---- 亲和 ----

// Affinity 记录 会话 → 账号 的软粘性，前缀缓存命中的前提。
type Affinity struct {
	mu       sync.Mutex
	halfLife time.Duration
	entries  map[string]map[string]*affEntry
}

type affEntry struct {
	hits int
	last time.Time
}

// NewAffinity 构造亲和表。
func NewAffinity(halfLife time.Duration) *Affinity {
	return &Affinity{halfLife: halfLife, entries: map[string]map[string]*affEntry{}}
}

// Bump 增加或减少命中。
func (a *Affinity) Bump(convKey, accountID string, delta int) {
	if convKey == "" || accountID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.entries[convKey]
	if m == nil {
		m = map[string]*affEntry{}
		a.entries[convKey] = m
	}
	e := m[accountID]
	if e == nil {
		e = &affEntry{}
		m[accountID] = e
	}
	e.hits += delta
	if e.hits < 0 {
		e.hits = 0
	}
	e.last = time.Now()

	// 简单的容量控制
	if len(a.entries) > 20000 {
		for k := range a.entries {
			delete(a.entries, k)
			if len(a.entries) <= 15000 {
				break
			}
		}
	}
}

// Score 返回 0..1 的亲和分。
func (a *Affinity) Score(convKey, accountID string, now time.Time) float64 {
	if convKey == "" {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.entries[convKey]
	if m == nil {
		return 0
	}
	e := m[accountID]
	if e == nil {
		return 0
	}
	idle := now.Sub(e.last)
	decay := 0.0
	if a.halfLife > 0 {
		decay = pow2(-idle.Seconds() / a.halfLife.Seconds())
	}
	return decay * (float64(e.hits) / (float64(e.hits) + 2))
}

// DriftRate 估算漂移率（调试用）。
func (a *Affinity) DriftRate() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.entries) == 0 {
		return 0
	}
	multi := 0
	for _, m := range a.entries {
		if len(m) > 1 {
			multi++
		}
	}
	return float64(multi) / float64(len(a.entries))
}

// Best 返回亲和分最高的账号 ID（分数过低视为没有亲和）。
func (a *Affinity) Best(convKey string) string {
	if convKey == "" {
		return ""
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.entries[convKey]
	if len(m) == 0 {
		return ""
	}
	bestID, bestScore := "", 0.0
	now := time.Now()
	for id, e := range m {
		decay := pow2(-now.Sub(e.last).Seconds() / a.halfLife.Seconds())
		s := decay * (float64(e.hits) / (float64(e.hits) + 2))
		if s > bestScore {
			bestScore, bestID = s, id
		}
	}
	if bestScore < 0.15 {
		return ""
	}
	return bestID
}

// Top 返回某会话最亲和的账号（用于观测与测试）。
func (a *Affinity) Top(convKey string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.entries[convKey]
	if len(m) == 0 {
		return ""
	}
	type kv struct {
		id string
		h  int
	}
	var list []kv
	for k, v := range m {
		list = append(list, kv{k, v.hits})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].h > list[j].h })
	return list[0].id
}

func ewma(old, sample, alpha float64) float64 {
	return old*(1-alpha) + sample*alpha
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func pow2(x float64) float64 {
	// math.Pow(2, x)，避免额外导入
	return expApprox(x * 0.6931471805599453)
}

func expApprox(x float64) float64 {
	// 精度足够的泰勒展开，x 通常在 [-20, 0]
	if x < -20 {
		return 1e-9
	}
	term := 1.0
	sum := 1.0
	for i := 1; i < 24; i++ {
		term *= x / float64(i)
		sum += term
	}
	if sum < 0 {
		return 0
	}
	return sum
}


// ---- contract.AccountLike 适配（供 upstream 发现流程使用）----

// GetID 返回账号 ID。
func (a *Account) GetID() string { return a.ID }

// GetProject 返回已发现的项目号。
func (a *Account) GetProject() string { return a.Project }

// GetEgress 返回账号绑定的出口代理。
func (a *Account) GetEgress() string { return a.Egress }

// SetProject 写回项目号。
func (a *Account) SetProject(p string) { a.Project = p }

// SetTier 写回 tier。
func (a *Account) SetTier(t string) { a.Tier = t }

// GetToken 取可用 access token（内部单飞刷新）。
func (a *Account) GetToken(ctx context.Context) (string, error) {
	if a.StaticToken != "" {
		return a.StaticToken, nil
	}
	if a.refresher == nil {
		return "", &ir.GatewayError{Class: ir.ClassAuthFailed, HTTP: 401, Message: "账号缺少凭据"}
	}
	return a.refresher.Get(ctx, a.ID)
}

// AccountLikes 把池内账号转成接口切片。
func (p *Pool) AccountLikes() []contract.AccountLike {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]contract.AccountLike, 0, len(p.accounts))
	for _, a := range p.accounts {
		out = append(out, a)
	}
	return out
}
