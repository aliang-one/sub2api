//go:build unit

package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAccount_SharedConcurrencyHelpers(t *testing.T) {
	t.Run("独立并发-默认作用域", func(t *testing.T) {
		a := &Account{ID: 42, Concurrency: 5}
		require.False(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, "account:42", a.SlotScope())
		require.Equal(t, 5, a.SlotMaxConcurrency())
	})

	t.Run("共享并发-组名与上限", func(t *testing.T) {
		a := &Account{
			ID:          7,
			Concurrency: 3,
			Extra: map[string]any{
				"shared_concurrency_group": " pool-a ",
				"shared_concurrency_limit": float64(10),
			},
		}
		require.True(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, "pool-a", a.SharedConcurrencyGroup())
		require.Equal(t, 10, a.SharedConcurrencyLimit())
		require.Equal(t, "shared:pool-a", a.SlotScope())
		require.Equal(t, 10, a.SlotMaxConcurrency())
	})

	t.Run("共享并发-字符串上限", func(t *testing.T) {
		a := &Account{
			ID: 8,
			Extra: map[string]any{
				"shared_concurrency_group": "g",
				"shared_concurrency_limit": "12",
			},
		}
		require.True(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, 12, a.SharedConcurrencyLimit())
	})

	t.Run("共享并发-非法上限视为关闭", func(t *testing.T) {
		a := &Account{
			ID:          9,
			Concurrency: 4,
			Extra: map[string]any{
				"shared_concurrency_group": "g",
				"shared_concurrency_limit": 0,
			},
		}
		require.False(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, "account:9", a.SlotScope())
		require.Equal(t, 4, a.SlotMaxConcurrency())
	})

	t.Run("共享并发-只有组名无上限视为关闭", func(t *testing.T) {
		a := &Account{
			ID:          10,
			Concurrency: 4,
			Extra:       map[string]any{"shared_concurrency_group": "g"},
		}
		require.False(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, "account:10", a.SlotScope())
	})

	t.Run("nil 账号安全", func(t *testing.T) {
		var a *Account
		require.False(t, a.IsSharedConcurrencyEnabled())
		require.Equal(t, "", a.SlotScope())
		require.Equal(t, 0, a.SlotMaxConcurrency())
	})
}

func TestConcurrencyService_AcquireAccountSlotScoped(t *testing.T) {
	t.Run("共享作用域-成功抢槽并释放到共享键", func(t *testing.T) {
		cache := &stubConcurrencyCacheForTest{
			acquireScopedResults: map[string]bool{"shared:pool-a": true},
		}
		svc := NewConcurrencyService(cache)

		result, err := svc.AcquireAccountSlotScoped(t.Context(), "shared:pool-a", 10)
		require.NoError(t, err)
		require.True(t, result.Acquired)
		require.NotNil(t, result.ReleaseFunc)
		require.NotNil(t, cache.lastAcquireScopedScope)
		require.Equal(t, "shared:pool-a", *cache.lastAcquireScopedScope)
		require.NotNil(t, cache.lastAcquireScopedMax)
		require.Equal(t, 10, *cache.lastAcquireScopedMax)

		result.ReleaseFunc()
		require.NotNil(t, cache.lastReleaseScopedScope)
		require.Equal(t, "shared:pool-a", *cache.lastReleaseScopedScope)
	})

	t.Run("零上限-直接放行", func(t *testing.T) {
		cache := &stubConcurrencyCacheForTest{}
		svc := NewConcurrencyService(cache)

		result, err := svc.AcquireAccountSlotScoped(t.Context(), "shared:g", 0)
		require.NoError(t, err)
		require.True(t, result.Acquired)
		require.Nil(t, cache.lastAcquireScopedScope)
	})

	t.Run("上限已满-未抢到", func(t *testing.T) {
		cache := &stubConcurrencyCacheForTest{
			acquireScopedResults: map[string]bool{"shared:pool-b": false},
		}
		svc := NewConcurrencyService(cache)

		result, err := svc.AcquireAccountSlotScoped(t.Context(), "shared:pool-b", 2)
		require.NoError(t, err)
		require.False(t, result.Acquired)
		require.Nil(t, result.ReleaseFunc)
	})
}

func TestConcurrencyService_GetAccountsLoadBatchScoped(t *testing.T) {
	t.Run("同组账号-合并为一次共享读取", func(t *testing.T) {
		cache := &stubConcurrencyCacheForTest{
			scopedLoadBatch: map[string]*AccountLoadInfo{
				"shared:pool-a": {LoadRate: 60},
			},
		}
		svc := NewConcurrencyService(cache)

		scopes := map[int64]string{
			1: "shared:pool-a",
			2: "shared:pool-a",
			3: "account:3",
		}
		limits := map[int64]int{1: 10, 2: 10, 3: 5}

		loadMap, err := svc.GetAccountsLoadBatchScoped(t.Context(), scopes, limits)
		require.NoError(t, err)
		// 同一共享 scope 只发一次 Redis 请求
		require.Equal(t, 2, cache.scopedLoadBatchRequestCount)
		require.Equal(t, 60, loadMap[1].LoadRate)
		require.Equal(t, 60, loadMap[2].LoadRate)
		require.NotNil(t, loadMap[3])
	})
}
