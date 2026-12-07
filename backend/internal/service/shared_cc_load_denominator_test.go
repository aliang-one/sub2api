//go:build unit

package service

import (
	"context"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func sharedCCInt(v int) *int { return &v }

// EffectiveLoadFactor 是负载率（LoadRate）的分母；SlotMaxConcurrency 才是槽位上限。
// 特性引入前分母一直是 load_factor ?? concurrency（最小 1），共享账号则应以组上限为分母。
func TestAccount_EffectiveLoadFactor_IsLoadRateDenominator(t *testing.T) {
	lf := sharedCCInt(8)
	tests := []struct {
		name string
		acc  *Account
		want int
	}{
		{"nil 账号", nil, 1},
		{"共享账号-以组上限为分母，忽略 load_factor 与自身并发", &Account{ID: 1, Concurrency: 10, LoadFactor: lf, Extra: map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3}}, 3},
		{"独立账号-load_factor 优先于并发", &Account{ID: 2, Concurrency: 10, LoadFactor: sharedCCInt(4)}, 4},
		{"独立账号-无 load_factor 用并发", &Account{ID: 3, Concurrency: 10}, 10},
		{"独立账号-无上限时退回 1，避免负载率恒为 0", &Account{ID: 4, Concurrency: 0}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tt.acc.EffectiveLoadFactor())
		})
	}
}

// sharedCCRecordingLoadCache 记录调度器发起的负载查询分母与抢槽上限。
type sharedCCRecordingLoadCache struct {
	schedulerTestConcurrencyCache
	mu        sync.Mutex
	loadReqs  []ScopedConcurrencyRequest
	acquires  map[int64][]int
	scopedMax map[string][]int
}

func (c *sharedCCRecordingLoadCache) GetScopedLoadBatch(_ context.Context, reqs []ScopedConcurrencyRequest) (map[string]*AccountLoadInfo, error) {
	c.mu.Lock()
	c.loadReqs = append(c.loadReqs, reqs...)
	c.mu.Unlock()
	out := make(map[string]*AccountLoadInfo, len(reqs))
	for _, r := range reqs {
		out[r.Scope] = &AccountLoadInfo{}
	}
	return out, nil
}

func (c *sharedCCRecordingLoadCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	if c.acquires == nil {
		c.acquires = make(map[int64][]int)
	}
	c.acquires[accountID] = append(c.acquires[accountID], maxConcurrency)
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCRecordingLoadCache) AcquireAccountSlotScoped(_ context.Context, scope string, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	if c.scopedMax == nil {
		c.scopedMax = make(map[string][]int)
	}
	c.scopedMax[scope] = append(c.scopedMax[scope], maxConcurrency)
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCRecordingLoadCache) denominatorFor(scope string) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int
	for _, r := range c.loadReqs {
		if r.Scope == scope {
			out = append(out, r.MaxConcurrency)
		}
	}
	return out
}

// 调度器的负载查询必须用 EffectiveLoadFactor 作分母（恢复 load_factor 语义，
// 无上限账号不再恒为 0 负载），而抢槽上限仍用 SlotMaxConcurrency。
func TestOpenAIScheduler_LoadBatchDenominatorUsesEffectiveLoadFactor(t *testing.T) {
	ctx := context.Background()
	groupID := int64(21)
	accounts := []Account{
		{ID: 4001, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 10, LoadFactor: sharedCCInt(4), Priority: 0},
		{ID: 4002, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 0, Priority: 0},
		{ID: 4003, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 10, LoadFactor: sharedCCInt(8), Priority: 0,
			Extra: map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3}},
	}

	cfg := &config.Config{}
	cfg.Gateway.OpenAIWS.LBTopK = 3
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.Priority = 0.4
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.Load = 1.0
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.Queue = 1.0
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.ErrorRate = 0.2
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.TTFT = 0.1

	cache := &sharedCCRecordingLoadCache{}
	svc := &OpenAIGatewayService{
		accountRepo:        schedulerTestOpenAIAccountRepo{accounts: accounts},
		cache:              &schedulerTestGatewayCache{},
		cfg:                cfg,
		rateLimitService:   newOpenAIAdvancedSchedulerRateLimitService("true"),
		concurrencyService: NewConcurrencyService(cache),
	}

	selection, _, err := svc.SelectAccountWithScheduler(ctx, &groupID, "", "", "gpt-5.1", nil, OpenAIUpstreamTransportAny, false)
	require.NoError(t, err)
	require.NotNil(t, selection)
	if selection.ReleaseFunc != nil {
		defer selection.ReleaseFunc()
	}

	// 负载查询分母：load_factor 4 / 无上限退回 1 / 共享组上限 3
	require.Equal(t, []int{4}, cache.denominatorFor("account:4001"), "独立账号应以 load_factor 为负载率分母")
	require.Equal(t, []int{1}, cache.denominatorFor("account:4002"), "无上限账号分母应为 1")
	require.Equal(t, []int{3}, cache.denominatorFor("shared:pool-a"), "共享账号应以组上限为负载率分母")

	// 抢槽上限：独立账号仍是自身并发 / 共享账号是组上限
	if caps := cache.acquires[4001]; len(caps) > 0 {
		require.Equal(t, []int{10}, caps, "独立账号抢槽上限应为其并发，而非 load_factor")
	}
	if caps := cache.scopedMax["shared:pool-a"]; len(caps) > 0 {
		require.Equal(t, []int{3}, caps, "共享账号抢槽上限应为组上限")
	}
}
