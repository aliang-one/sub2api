//go:build unit

package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 作用域负载读取必须保留 legacy 路径的热路径保护：短 TTL 缓存命中时不打 Redis；
// 抢槽失败后的 Fresh 变体始终回源。返回值按账号回填 AccountID，且缓存命中不能把
// 存储中的 map 直接交给调用方修改。
func TestConcurrencyService_ScopedLoadBatch_UsesTTLCacheAndFreshBypasses(t *testing.T) {
	cache := &stubConcurrencyCacheForTest{}
	svc := NewConcurrencyService(cache)
	svc.accountLoadCacheTTL.Store(int64(time.Minute))
	scopes := map[int64]string{1: "shared:pool-a", 2: "account:2"}
	limits := map[int64]int{1: 3, 2: 5}

	first, err := svc.GetAccountsLoadBatchScoped(context.Background(), scopes, limits)
	require.NoError(t, err)
	require.Equal(t, 2, cache.scopedLoadBatchRequestCount)
	require.Equal(t, int64(1), first[1].AccountID, "按账号回填 AccountID")
	require.Equal(t, int64(2), first[2].AccountID)

	second, err := svc.GetAccountsLoadBatchScoped(context.Background(), scopes, limits)
	require.NoError(t, err)
	require.Equal(t, 2, cache.scopedLoadBatchRequestCount, "相同请求集合在 TTL 内应命中缓存")
	require.Equal(t, first[1].AccountID, second[1].AccountID)

	first[1].LoadRate = 999
	third, err := svc.GetAccountsLoadBatchScoped(context.Background(), scopes, limits)
	require.NoError(t, err)
	require.NotEqual(t, 999, third[1].LoadRate, "缓存命中必须返回副本，调用方的修改不能污染缓存")

	_, err = svc.getAccountsLoadBatchFreshScoped(context.Background(), scopes, limits)
	require.NoError(t, err)
	require.Equal(t, 4, cache.scopedLoadBatchRequestCount, "Fresh 变体必须绕过缓存回源")

	// 换一组请求集合就是另一个缓存键。
	_, err = svc.GetAccountsLoadBatchScoped(context.Background(), map[int64]string{9: "account:9"}, map[int64]int{9: 1})
	require.NoError(t, err)
	require.Equal(t, 5, cache.scopedLoadBatchRequestCount)
}

func TestConcurrencyService_ScopedLoadBatch_NoCacheWhenTTLIsZero(t *testing.T) {
	cache := &stubConcurrencyCacheForTest{}
	svc := NewConcurrencyService(cache)
	svc.SetAccountLoadBatchCacheTTL(0)
	scopes := map[int64]string{1: "shared:pool-a"}
	limits := map[int64]int{1: 3}

	for i := 0; i < 3; i++ {
		_, err := svc.GetAccountsLoadBatchScoped(context.Background(), scopes, limits)
		require.NoError(t, err)
	}
	require.Equal(t, 3, cache.scopedLoadBatchRequestCount, "TTL 为 0 时不缓存")
}

// sharedCCWaitRecordingCache 记录服务层对账号级/组级等待计数的每一次调用。
type sharedCCWaitRecordingCache struct {
	stubConcurrencyCacheForTest
	mu         sync.Mutex
	accountInc []int64
	accountDec []int64
	sharedInc  []string
	sharedDec  []string
	sharedFull bool
}

func (c *sharedCCWaitRecordingCache) IncrementAccountWaitCount(_ context.Context, accountID int64, _ int) (bool, error) {
	c.mu.Lock()
	c.accountInc = append(c.accountInc, accountID)
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCWaitRecordingCache) DecrementAccountWaitCount(_ context.Context, accountID int64) error {
	c.mu.Lock()
	c.accountDec = append(c.accountDec, accountID)
	c.mu.Unlock()
	return nil
}

func (c *sharedCCWaitRecordingCache) IncrementSharedWaitCount(_ context.Context, scope string, _ int) (bool, error) {
	c.mu.Lock()
	c.sharedInc = append(c.sharedInc, scope)
	full := c.sharedFull
	c.mu.Unlock()
	return !full, nil
}

func (c *sharedCCWaitRecordingCache) DecrementSharedWaitCount(_ context.Context, scope string) error {
	c.mu.Lock()
	c.sharedDec = append(c.sharedDec, scope)
	c.mu.Unlock()
	return nil
}

func (c *sharedCCWaitRecordingCache) GetSharedWaitingCount(_ context.Context, scope string) (int, error) {
	if scope == "shared:pool-a" {
		return 7, nil
	}
	return 0, nil
}

// 共享组的账号排队时，账号级与组级计数一起维护；组级排队已满则回滚账号计数并拒绝，
// 让 MaxWaiting 对整个组生效。独立账号的行为与特性引入前完全一致。
func TestConcurrencyService_AccountWaitCountForScope(t *testing.T) {
	ctx := context.Background()

	t.Run("共享作用域-两级计数一起递增", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{}
		svc := NewConcurrencyService(cache)
		counted, err := svc.IncrementAccountWaitCountForScope(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, counted)
		require.Equal(t, []int64{5}, cache.accountInc)
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedInc)
	})

	t.Run("共享作用域-组级排队已满则回滚账号计数", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{sharedFull: true}
		svc := NewConcurrencyService(cache)
		counted, err := svc.IncrementAccountWaitCountForScope(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.False(t, counted)
		require.Equal(t, []int64{5}, cache.accountInc)
		require.Equal(t, []int64{5}, cache.accountDec, "组级拒绝后必须回滚账号级计数")
	})

	t.Run("独立作用域-只动账号级计数", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{}
		svc := NewConcurrencyService(cache)
		counted, err := svc.IncrementAccountWaitCountForScope(ctx, 5, "account:5", 10)
		require.NoError(t, err)
		require.True(t, counted)
		require.Empty(t, cache.sharedInc)

		svc.DecrementAccountWaitCountForScope(ctx, 5, "account:5")
		require.Equal(t, []int64{5}, cache.accountDec)
		require.Empty(t, cache.sharedDec)
	})

	t.Run("共享作用域-递减同时作用于两级", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{}
		svc := NewConcurrencyService(cache)
		svc.DecrementAccountWaitCountForScope(ctx, 5, "shared:pool-a")
		require.Equal(t, []int64{5}, cache.accountDec)
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)
	})

	t.Run("等待数读取按作用域选择计数器", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{waitCount: 2}}
		svc := NewConcurrencyService(cache)
		shared, err := svc.GetAccountWaitingCountForScope(ctx, 5, "shared:pool-a")
		require.NoError(t, err)
		require.Equal(t, 7, shared, "共享作用域读组级排队数")
		plain, err := svc.GetAccountWaitingCountForScope(ctx, 5, "account:5")
		require.NoError(t, err)
		require.Equal(t, 2, plain, "独立作用域读账号级排队数")
	})
}
