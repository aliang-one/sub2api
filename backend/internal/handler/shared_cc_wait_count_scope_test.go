//go:build unit

package handler

import (
	"context"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/stretchr/testify/require"
)

type sharedCCWaitScopeCache struct {
	testutil.StubConcurrencyCache
	mu         sync.Mutex
	accountInc []int64
	accountDec []int64
	sharedInc  []string
	sharedDec  []string
}

func (c *sharedCCWaitScopeCache) IncrementAccountWaitCount(_ context.Context, accountID int64, _ int) (bool, error) {
	c.mu.Lock()
	c.accountInc = append(c.accountInc, accountID)
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCWaitScopeCache) DecrementAccountWaitCount(_ context.Context, accountID int64) error {
	c.mu.Lock()
	c.accountDec = append(c.accountDec, accountID)
	c.mu.Unlock()
	return nil
}

func (c *sharedCCWaitScopeCache) IncrementSharedWaitCount(_ context.Context, scope string, _ int) (bool, error) {
	c.mu.Lock()
	c.sharedInc = append(c.sharedInc, scope)
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCWaitScopeCache) DecrementSharedWaitCount(_ context.Context, scope string) error {
	c.mu.Lock()
	c.sharedDec = append(c.sharedDec, scope)
	c.mu.Unlock()
	return nil
}

// handler 在排队前后维护等待计数；共享并发组必须把作用域带下去，
// 组级排队数才会出现在负载率与 MaxWaiting 门限里。释放函数只递减真正递增过的计数器，
// 并且可以重复调用。
func TestConcurrencyHelper_AcquireAccountWaitCountCarriesSlotScope(t *testing.T) {
	cache := &sharedCCWaitScopeCache{}
	helper := &ConcurrencyHelper{concurrencyService: service.NewConcurrencyService(cache)}
	ctx := context.Background()

	release, counted, err := helper.AcquireAccountWaitCount(ctx, 5, 10, "shared:pool-a")
	require.NoError(t, err)
	require.True(t, counted)
	require.NotNil(t, release)
	require.Equal(t, []int64{5}, cache.accountInc)
	require.Equal(t, []string{"shared:pool-a"}, cache.sharedInc, "共享作用域的排队必须同时计入组级计数")

	release()
	require.Equal(t, []int64{5}, cache.accountDec)
	require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)
	release()
	require.Equal(t, []int64{5}, cache.accountDec, "重复释放不得再次递减")
	require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)

	// 不传作用域：与特性引入前完全一致，只动账号级计数。
	release, counted, err = helper.AcquireAccountWaitCount(ctx, 6, 10)
	require.NoError(t, err)
	require.True(t, counted)
	release()
	require.Equal(t, []int64{5, 6}, cache.accountInc)
	require.Equal(t, []int64{5, 6}, cache.accountDec)
	require.Equal(t, []string{"shared:pool-a"}, cache.sharedInc)
	require.Equal(t, []string{"shared:pool-a"}, cache.sharedDec)
}
