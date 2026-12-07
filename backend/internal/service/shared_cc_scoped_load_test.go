//go:build unit

package service

import (
	"context"
	"errors"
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
	mu            sync.Mutex
	accountInc    []int64
	accountDec    []int64
	sharedInc     []string
	sharedDec     []string
	sharedFull    bool
	accountIncErr error
	sharedIncErr  error
}

func (c *sharedCCWaitRecordingCache) IncrementAccountWaitCount(_ context.Context, accountID int64, _ int) (bool, error) {
	c.mu.Lock()
	c.accountInc = append(c.accountInc, accountID)
	err := c.accountIncErr
	c.mu.Unlock()
	return true, err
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
	full, err := c.sharedFull, c.sharedIncErr
	c.mu.Unlock()
	return !full, err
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

// 排队计数必须严格配对：释放只递减这次真正递增过的计数器。共享组的账号同时维护账号级与
// 组级计数；任何一级失败都放行（不让计数器故障拦截请求），但释放绝不能去递减别的排队者
// 维护的计数——否则 MaxWaiting 门限会多放行一个请求，直到队列排空才恢复。
func TestConcurrencyService_AcquireAccountWaitCount(t *testing.T) {
	ctx := context.Background()

	t.Run("共享作用域-两级计数一起递增，释放同时递减两级且只生效一次", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{}
		svc := NewConcurrencyService(cache)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, counted)
		require.NotNil(t, release)
		require.Equal(t, []int64{5}, cache.accountInc)
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedInc)

		release()
		require.Equal(t, []int64{5}, cache.accountDec)
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)
		release()
		require.Equal(t, []int64{5}, cache.accountDec, "释放必须幂等")
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)
	})

	t.Run("共享作用域-组级排队已满则回滚账号级计数，释放为空操作", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{sharedFull: true}
		svc := NewConcurrencyService(cache)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.False(t, counted)
		require.Equal(t, []int64{5}, cache.accountDec, "组级拒绝后必须回滚账号级计数")

		release()
		require.Equal(t, []int64{5}, cache.accountDec, "没有需要释放的计数")
		require.Empty(t, cache.sharedDec)
	})

	t.Run("共享作用域-组级递增失败放行，释放只回滚账号级计数", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{sharedIncErr: errors.New("redis unavailable")}
		svc := NewConcurrencyService(cache)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, counted, "计数器故障不拦截请求")
		require.Equal(t, []string{"shared:pool-a"}, cache.sharedInc)

		release()
		require.Equal(t, []int64{5}, cache.accountDec, "账号级计数已经递增，必须回滚")
		require.Empty(t, cache.sharedDec, "组级计数没有递增，释放不能去吃别的排队者的名额")
	})

	t.Run("共享作用域-账号级递增失败放行，没有任何计数需要释放", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{accountIncErr: errors.New("redis unavailable")}
		svc := NewConcurrencyService(cache)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, counted)
		require.Empty(t, cache.sharedInc, "账号级没有计上数时不再去动组级计数")

		release()
		require.Empty(t, cache.accountDec)
		require.Empty(t, cache.sharedDec)
	})

	t.Run("独立作用域-只动账号级计数", func(t *testing.T) {
		cache := &sharedCCWaitRecordingCache{}
		svc := NewConcurrencyService(cache)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "account:5", 10)
		require.NoError(t, err)
		require.True(t, counted)
		require.Empty(t, cache.sharedInc)

		release()
		require.Equal(t, []int64{5}, cache.accountDec)
		require.Empty(t, cache.sharedDec)
	})

	t.Run("没有缓存时直接放行", func(t *testing.T) {
		svc := NewConcurrencyService(nil)
		release, counted, err := svc.AcquireAccountWaitCount(ctx, 5, "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, counted)
		release()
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
