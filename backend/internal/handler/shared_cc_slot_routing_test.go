//go:build unit

package handler

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// sharedCCSlotRoutingCache 记录网关实际发起的抢槽调用：按账号的 legacy 路径，还是按作用域的共享路径。
type sharedCCSlotRoutingCache struct {
	testutil.StubConcurrencyCache
	mu             sync.Mutex
	legacy         []sharedCCSlotAcquire
	scoped         []sharedCCSlotScopedAcquire
	legacyRelease  []int64
	scopedRelease  []string
	legacyErr      error
	scopedErr      error
	full           bool
	fullUntilCalls int // 每条路径的前 N 次抢槽失败，之后成功；用于驱动等待循环
}

type sharedCCSlotAcquire struct {
	accountID int64
	max       int
}

type sharedCCSlotScopedAcquire struct {
	scope string
	max   int
}

func (c *sharedCCSlotRoutingCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.legacyErr != nil {
		return false, c.legacyErr
	}
	c.legacy = append(c.legacy, sharedCCSlotAcquire{accountID: accountID, max: maxConcurrency})
	return !c.full && len(c.legacy) > c.fullUntilCalls, nil
}

func (c *sharedCCSlotRoutingCache) AcquireAccountSlotScoped(_ context.Context, scope string, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.scopedErr != nil {
		return false, c.scopedErr
	}
	c.scoped = append(c.scoped, sharedCCSlotScopedAcquire{scope: scope, max: maxConcurrency})
	return !c.full && len(c.scoped) > c.fullUntilCalls, nil
}

func (c *sharedCCSlotRoutingCache) ReleaseAccountSlot(_ context.Context, accountID int64, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.legacyRelease = append(c.legacyRelease, accountID)
	return nil
}

func (c *sharedCCSlotRoutingCache) ReleaseAccountSlotScoped(_ context.Context, scope string, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.scopedRelease = append(c.scopedRelease, scope)
	return nil
}

func newSharedCCSlotRoutingHelper(cache *sharedCCSlotRoutingCache) *ConcurrencyHelper {
	return &ConcurrencyHelper{concurrencyService: service.NewConcurrencyService(cache)}
}

func newSharedCCSlotRequestContext() *gin.Context {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
	return c
}

// 抢槽的路由规则：只有共享作用域换键；独立账号（含作用域参数缺省）必须继续走按账号的原有路径，
// 否则 concurrency:account:{id} 与账号活跃索引的维护会和特性引入前不一致。
func TestTryAcquireAccountSlotScoped_RoutesByScope(t *testing.T) {
	ctx := context.Background()
	shared := sharedCCSlotParamAccount(7, 10, "pool-a", 3)
	independent := sharedCCSlotParamAccount(9, 5, "", 0)

	t.Run("共享账号-作用域缺省-按账号自身的共享作用域抢槽", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		release, acquired, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), shared, "", 3)
		require.NoError(t, err)
		require.True(t, acquired)
		require.Equal(t, []sharedCCSlotScopedAcquire{{scope: "shared:pool-a", max: 3}}, cache.scoped)
		require.Empty(t, cache.legacy, "共享账号不能去动按账号的槽位键")

		release()
		require.Equal(t, []string{"shared:pool-a"}, cache.scopedRelease, "释放必须回到同一个共享键")
		require.Empty(t, cache.legacyRelease)
	})

	t.Run("共享作用域-使用调用方给定的上限", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		_, acquired, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), shared, "shared:pool-b", 4)
		require.NoError(t, err)
		require.True(t, acquired)
		require.Equal(t, []sharedCCSlotScopedAcquire{{scope: "shared:pool-b", max: 4}}, cache.scoped)
	})

	t.Run("独立账号-account 作用域-走按账号的原有路径", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		release, acquired, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), independent, "account:9", 5)
		require.NoError(t, err)
		require.True(t, acquired)
		require.Equal(t, []sharedCCSlotAcquire{{accountID: 9, max: 5}}, cache.legacy)
		require.Empty(t, cache.scoped, "account:{id} 作用域不能被当成共享键")

		release()
		require.Equal(t, []int64{9}, cache.legacyRelease)
		require.Empty(t, cache.scopedRelease)
	})

	t.Run("独立账号-作用域缺省-同样走原有路径", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		_, acquired, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), independent, "", 5)
		require.NoError(t, err)
		require.True(t, acquired)
		require.Equal(t, []sharedCCSlotAcquire{{accountID: 9, max: 5}}, cache.legacy)
		require.Empty(t, cache.scoped)
	})

	t.Run("组已满-不返回释放函数", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{full: true}
		release, acquired, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), shared, "", 3)
		require.NoError(t, err)
		require.False(t, acquired)
		require.Nil(t, release)
	})

	t.Run("抢槽出错-原样返回错误", func(t *testing.T) {
		boom := errors.New("redis down")
		cache := &sharedCCSlotRoutingCache{scopedErr: boom, legacyErr: boom}
		_, _, err := tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), shared, "", 3)
		require.ErrorIs(t, err, boom)
		_, _, err = tryAcquireAccountSlotScoped(ctx, newSharedCCSlotRoutingHelper(cache), independent, "", 5)
		require.ErrorIs(t, err, boom)
	})
}

// 排队等待走的也是同一条路由规则；并且真的会等到有空位再返回释放函数。
func TestWaitForSlotWithPingTimeout_RoutesByScope(t *testing.T) {
	t.Run("共享作用域-只抢共享键", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		streamStarted := false
		release, err := newSharedCCSlotRoutingHelper(cache).waitForSlotWithPingTimeout(
			newSharedCCSlotRequestContext(), "account", 7, 3, time.Second, false, &streamStarted, true, "shared:pool-a")
		require.NoError(t, err)
		require.NotNil(t, release)
		require.Equal(t, []sharedCCSlotScopedAcquire{{scope: "shared:pool-a", max: 3}}, cache.scoped)
		require.Empty(t, cache.legacy)
		release()
		require.Equal(t, []string{"shared:pool-a"}, cache.scopedRelease)
	})

	t.Run("account 作用域-保持按账号的原有路径", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		streamStarted := false
		release, err := newSharedCCSlotRoutingHelper(cache).waitForSlotWithPingTimeout(
			newSharedCCSlotRequestContext(), "account", 9, 5, time.Second, false, &streamStarted, true, "account:9")
		require.NoError(t, err)
		require.NotNil(t, release)
		require.Equal(t, []sharedCCSlotAcquire{{accountID: 9, max: 5}}, cache.legacy)
		require.Empty(t, cache.scoped)
		release()
		require.Equal(t, []int64{9}, cache.legacyRelease)
	})

	t.Run("不传作用域-与特性引入前一致", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{}
		streamStarted := false
		_, err := newSharedCCSlotRoutingHelper(cache).waitForSlotWithPingTimeout(
			newSharedCCSlotRequestContext(), "account", 9, 5, time.Second, false, &streamStarted, true)
		require.NoError(t, err)
		require.Equal(t, []sharedCCSlotAcquire{{accountID: 9, max: 5}}, cache.legacy)
		require.Empty(t, cache.scoped)
	})

	t.Run("组满-等到有空位后抢到共享键", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{fullUntilCalls: 2}
		streamStarted := false
		start := time.Now()
		release, err := newSharedCCSlotRoutingHelper(cache).waitForSlotWithPingTimeout(
			newSharedCCSlotRequestContext(), "account", 7, 3, 5*time.Second, false, &streamStarted, false, "shared:pool-a")
		require.NoError(t, err)
		require.NotNil(t, release)
		require.Len(t, cache.scoped, 3, "前两次被挡，第三次拿到")
		for _, call := range cache.scoped {
			require.Equal(t, "shared:pool-a", call.scope)
			require.Equal(t, 3, call.max)
		}
		require.Empty(t, cache.legacy)
		require.Less(t, time.Since(start), 5*time.Second)
		release()
	})

	t.Run("组一直满-超时返回并发超时错误", func(t *testing.T) {
		cache := &sharedCCSlotRoutingCache{full: true}
		streamStarted := false
		release, err := newSharedCCSlotRoutingHelper(cache).waitForSlotWithPingTimeout(
			newSharedCCSlotRequestContext(), "account", 7, 3, 250*time.Millisecond, false, &streamStarted, false, "shared:pool-a")
		require.Nil(t, release)
		var concurrencyErr *ConcurrencyError
		require.ErrorAs(t, err, &concurrencyErr)
		require.True(t, concurrencyErr.IsTimeout)
		require.GreaterOrEqual(t, len(cache.scoped), 1)
		require.Empty(t, cache.scopedRelease, "没抢到槽位就没有东西可释放")
	})
}
