//go:build unit

package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// scopedLoadRecorder 记录服务层回源读取作用域负载的每一次调用及其请求集合。
type scopedLoadRecorder struct {
	stubConcurrencyCacheForTest
	mu    sync.Mutex
	calls int
	reqs  [][]ScopedConcurrencyRequest
}

func (c *scopedLoadRecorder) GetScopedLoadBatch(ctx context.Context, reqs []ScopedConcurrencyRequest) (map[string]*AccountLoadInfo, error) {
	c.mu.Lock()
	c.calls++
	c.reqs = append(c.reqs, append([]ScopedConcurrencyRequest(nil), reqs...))
	c.mu.Unlock()
	return c.stubConcurrencyCacheForTest.GetScopedLoadBatch(ctx, reqs)
}

func (c *scopedLoadRecorder) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *scopedLoadRecorder) requestAt(i int) []ScopedConcurrencyRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reqs[i]
}

func loadMapAccountIDs(loads map[int64]*AccountLoadInfo) map[int64]bool {
	ids := make(map[int64]bool, len(loads))
	for id := range loads {
		ids[id] = true
	}
	return ids
}

// 缓存键只由作用域与上限派生，同组的两个请求候选子集不同（例如只有部分成员支持当前
// 模型）时会命中同一条缓存。缓存里存的必须是 scope 维度的结果、按调用方的账号展开；
// 否则后来者拿到的是别人账号的负载，自己的账号查不到被当成 0%，饱和的组会被优先调度。
func TestConcurrencyService_ScopedLoadBatchCache_IsolatesAccountSubsetsOfOneSharedGroup(t *testing.T) {
	ctx := context.Background()
	cache := &scopedLoadRecorder{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{
		scopedLoadBatch: map[string]*AccountLoadInfo{
			"shared:pool-a": {CurrentConcurrency: 4, WaitingCount: 1, LoadRate: 100},
			"account:5":     {CurrentConcurrency: 1, WaitingCount: 0, LoadRate: 11},
		},
	}}
	svc := NewConcurrencyService(cache)
	svc.accountLoadCacheTTL.Store(int64(time.Minute))

	first, err := svc.GetAccountsLoadBatchScoped(ctx,
		map[int64]string{1: "shared:pool-a", 2: "shared:pool-a"}, map[int64]int{1: 4, 2: 4})
	require.NoError(t, err)
	require.Equal(t, map[int64]bool{1: true, 2: true}, loadMapAccountIDs(first))
	require.Equal(t, 4, first[1].CurrentConcurrency)
	require.Equal(t, int64(1), first[1].AccountID)

	second, err := svc.GetAccountsLoadBatchScoped(ctx,
		map[int64]string{3: "shared:pool-a", 4: "shared:pool-a"}, map[int64]int{3: 4, 4: 4})
	require.NoError(t, err)
	require.Equal(t, map[int64]bool{3: true, 4: true}, loadMapAccountIDs(second), "同组不同候选子集必须拿到自己账号的负载")
	require.Equal(t, 4, second[3].CurrentConcurrency, "饱和的组不能被当成 0% 负载")
	require.Equal(t, 1, second[4].WaitingCount)
	require.Equal(t, 100, second[3].LoadRate)
	require.Equal(t, int64(3), second[3].AccountID)
	require.Equal(t, int64(4), second[4].AccountID)
	require.Equal(t, 1, cache.callCount(), "同一作用域集合在 TTL 内共享同一次回源读取")

	// 混合集合：共享组 + 独立账号，同样按调用方的账号展开。
	third, err := svc.GetAccountsLoadBatchScoped(ctx,
		map[int64]string{2: "shared:pool-a", 5: "account:5"}, map[int64]int{2: 4, 5: 9})
	require.NoError(t, err)
	require.Equal(t, map[int64]bool{2: true, 5: true}, loadMapAccountIDs(third))
	require.Equal(t, 4, third[2].CurrentConcurrency)
	require.Equal(t, 1, third[5].CurrentConcurrency)
	require.Equal(t, int64(5), third[5].AccountID)

	// 调用方修改返回值不能污染缓存。
	second[3].LoadRate = 999
	fourth, err := svc.GetAccountsLoadBatchScoped(ctx,
		map[int64]string{3: "shared:pool-a", 4: "shared:pool-a"}, map[int64]int{3: 4, 4: 4})
	require.NoError(t, err)
	require.Equal(t, 100, fourth[3].LoadRate)

	// Fresh 变体仍然绕过缓存。
	_, err = svc.getAccountsLoadBatchFreshScoped(ctx,
		map[int64]string{3: "shared:pool-a", 4: "shared:pool-a"}, map[int64]int{3: 4, 4: 4})
	require.NoError(t, err)
	require.Equal(t, 3, cache.callCount())
}

// 同一作用域带着不同上限只可能来自脏数据（写入口校验同组上限一致）。分母必须稳定，
// 否则同一个组的负载率随 map 遍历顺序抖动，而且上限是缓存键的一部分，缓存会被打穿。
func TestConcurrencyService_ScopedLoadBatch_PicksDeterministicDenominatorForDirtyGroup(t *testing.T) {
	ctx := context.Background()
	cache := &scopedLoadRecorder{}
	svc := NewConcurrencyService(cache)
	svc.accountLoadCacheTTL.Store(int64(time.Minute))

	scopes := map[int64]string{1: "shared:pool-a", 2: "shared:pool-a", 3: "shared:pool-a"}
	limits := map[int64]int{1: 10, 2: 20, 3: 0}

	for i := 0; i < 50; i++ {
		_, err := svc.GetAccountsLoadBatchScoped(ctx, scopes, limits)
		require.NoError(t, err)
	}
	require.Equal(t, 1, cache.callCount(), "分母稳定则缓存键稳定，50 次读取只回源一次")

	reqs := cache.requestAt(0)
	require.Len(t, reqs, 1)
	require.Equal(t, "shared:pool-a", reqs[0].Scope)
	require.Equal(t, 10, reqs[0].MaxConcurrency, "取组内最小的正数上限（最紧的那一档）")

	// 没有任何正数上限时保持 0（调用方按 0 处理）。
	cache = &scopedLoadRecorder{}
	svc = NewConcurrencyService(cache)
	svc.accountLoadCacheTTL.Store(int64(time.Minute))
	_, err := svc.GetAccountsLoadBatchScoped(ctx, scopes, map[int64]int{1: 0, 2: 0})
	require.NoError(t, err)
	require.Equal(t, 0, cache.requestAt(0)[0].MaxConcurrency)
}
