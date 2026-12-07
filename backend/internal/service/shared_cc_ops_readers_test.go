//go:build unit

package service

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// sharedCCOpsScopedCache 记录 ops 读取端发起的作用域负载查询。
type sharedCCOpsScopedCache struct {
	stubConcurrencyCacheForTest
	mu    sync.Mutex
	reqs  []ScopedConcurrencyRequest
	loads map[string]*AccountLoadInfo
}

func (c *sharedCCOpsScopedCache) GetScopedLoadBatch(_ context.Context, reqs []ScopedConcurrencyRequest) (map[string]*AccountLoadInfo, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, reqs...)
	c.mu.Unlock()
	out := make(map[string]*AccountLoadInfo, len(reqs))
	for _, req := range reqs {
		if load := c.loads[req.Scope]; load != nil {
			copied := *load
			out[req.Scope] = &copied
		} else {
			out[req.Scope] = &AccountLoadInfo{}
		}
	}
	return out, nil
}

func (c *sharedCCOpsScopedCache) requests() []ScopedConcurrencyRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]ScopedConcurrencyRequest(nil), c.reqs...)
}

// ops 并发看板必须按槽位作用域读负载；聚合时同一共享组只计一次：
// 组成员读的是同一份组级占用，逐成员累加会把在途数与容量都放大 N 倍。
func TestOpsConcurrency_ScopedLoadReadsAndAggregation(t *testing.T) {
	sharedExtra := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3}
	loadFactor := 4
	displayGroup := func() []*Group { return []*Group{{ID: 10, Name: "default", Platform: "anthropic"}} }
	accounts := []Account{
		{ID: 1, Platform: "anthropic", Name: "shared-a", Concurrency: 9, Extra: sharedExtra, Groups: displayGroup()},
		{ID: 2, Platform: "anthropic", Name: "shared-b", Concurrency: 1, Extra: sharedExtra, Groups: displayGroup()},
		{ID: 3, Platform: "anthropic", Name: "solo", Concurrency: 5, LoadFactor: &loadFactor, Groups: displayGroup()},
	}
	cache := &sharedCCOpsScopedCache{loads: map[string]*AccountLoadInfo{
		"shared:pool-a": {CurrentConcurrency: 2, WaitingCount: 1},
		"account:3":     {CurrentConcurrency: 1},
	}}
	svc := &OpsService{concurrencyService: NewConcurrencyService(cache)}

	loadMap := svc.getAccountsLoadMapBestEffort(context.Background(), accounts)

	require.ElementsMatch(t, []ScopedConcurrencyRequest{
		{Scope: "shared:pool-a", MaxConcurrency: 3},
		{Scope: "account:3", MaxConcurrency: 4},
	}, cache.requests(), "共享组只发一次请求，分母用 EffectiveLoadFactor")

	for name, groupFilter := range map[string]*int64{"全量": nil} {
		t.Run(name, func(t *testing.T) {
			platform, group, perAccount := aggregateConcurrencyLoads(accounts, loadMap, groupFilter)
			p := platform["anthropic"]
			require.NotNil(t, p)
			require.Equal(t, int64(8), p.MaxCapacity, "容量 = 组上限 3 + 独立账号 5")
			require.Equal(t, int64(3), p.CurrentInUse, "共享组的在途数只计一次")
			require.Equal(t, int64(1), p.WaitingInQueue)

			g := group[10]
			require.NotNil(t, g)
			require.Equal(t, int64(8), g.MaxCapacity)
			require.Equal(t, int64(3), g.CurrentInUse)
			require.Equal(t, int64(1), g.WaitingInQueue)

			require.Equal(t, int64(3), perAccount[1].MaxCapacity, "共享账号的容量显示组上限")
			require.Equal(t, int64(3), perAccount[2].MaxCapacity)
			require.Equal(t, int64(5), perAccount[3].MaxCapacity)
			require.Equal(t, int64(2), perAccount[1].CurrentInUse)
			require.Equal(t, int64(1), perAccount[3].CurrentInUse)
		})
	}

	ten := int64(10)
	_, _, filtered := aggregateConcurrencyLoads(accounts, loadMap, &ten)
	require.Len(t, filtered, 3)
}

// 指标采集器的排队深度：共享组的排队数只能计一次，读取同样按作用域进行。
func TestOpsMetricsCollector_QueueDepthCountsSharedGroupOnce(t *testing.T) {
	repo := &opsMetricsProjectionRepo{accountLoads: []AccountWithConcurrency{
		{ID: 1, MaxConcurrency: 3, Scope: "shared:pool-a"},
		{ID: 2, MaxConcurrency: 3, Scope: "shared:pool-a"},
		{ID: 3, MaxConcurrency: 5, Scope: "account:3"},
	}}
	cache := &sharedCCOpsScopedCache{loads: map[string]*AccountLoadInfo{
		"shared:pool-a": {WaitingCount: 4},
		"account:3":     {WaitingCount: 2},
	}}
	svc := NewConcurrencyService(cache)
	svc.SetAccountLoadBatchCacheTTL(0)
	collector := &OpsMetricsCollector{accountRepo: repo, concurrencyService: svc}

	depth := collector.collectConcurrencyQueueDepth(context.Background())

	require.NotNil(t, depth)
	require.Equal(t, 6, *depth, "共享组的 4 个排队者只计一次")
	require.ElementsMatch(t, []ScopedConcurrencyRequest{
		{Scope: "shared:pool-a", MaxConcurrency: 3},
		{Scope: "account:3", MaxConcurrency: 5},
	}, cache.requests())
}
