//go:build unit

package handler

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func sharedCCSlotParamAccount(id int64, concurrency int, group string, limit int) *service.Account {
	account := &service.Account{ID: id, Concurrency: concurrency}
	if group != "" {
		account.Extra = map[string]any{
			"shared_concurrency_group": group,
			"shared_concurrency_limit": limit,
		}
	}
	return account
}

// Responses WebSocket 从第 2 轮起会在已选账号上重新抢槽；作用域与上限必须成对出现。
// 曾经的实现把「共享作用域」和「按账号并发」配在一起，等于用放大后的上限去卡共享键，
// 账号并发为 0 时甚至直接变成无上限。
func TestAccountSlotAcquireParams_KeepsScopeAndLimitInPair(t *testing.T) {
	shared := sharedCCSlotParamAccount(7, 10, "pool-a", 3)

	t.Run("共享账号-无等待计划-用共享上限", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(shared, nil)
		require.Equal(t, "shared:pool-a", scope)
		require.Equal(t, 3, max)
	})

	t.Run("共享账号-等待计划-沿用计划的作用域与上限", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(shared, &service.AccountWaitPlan{
			AccountID:      7,
			SlotScope:      "shared:pool-a",
			MaxConcurrency: 3,
		})
		require.Equal(t, "shared:pool-a", scope)
		require.Equal(t, 3, max)
	})

	t.Run("共享账号-按账号并发为 0 也不会变成无上限", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(sharedCCSlotParamAccount(8, 0, "pool-a", 3), nil)
		require.Equal(t, "shared:pool-a", scope)
		require.Equal(t, 3, max)
	})

	t.Run("独立账号-无等待计划-按账号并发", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(sharedCCSlotParamAccount(9, 5, "", 0), nil)
		require.Equal(t, "account:9", scope)
		require.Equal(t, 5, max)
	})

	t.Run("独立账号-等待计划-沿用计划", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(sharedCCSlotParamAccount(9, 5, "", 0), &service.AccountWaitPlan{
			AccountID:      9,
			SlotScope:      "account:9",
			MaxConcurrency: 4,
		})
		require.Equal(t, "account:9", scope)
		require.Equal(t, 4, max)
	})

	t.Run("独立账号-无上限保持 0", func(t *testing.T) {
		scope, max := accountSlotAcquireParams(sharedCCSlotParamAccount(10, 0, "", 0), nil)
		require.Equal(t, "account:10", scope)
		require.Equal(t, 0, max)
	})

	t.Run("等待计划缺少作用域-不把计划上限配到共享键上", func(t *testing.T) {
		// 旧快照构造的 WaitPlan 可能没有 SlotScope；此时回退到账号自身的作用域/上限对。
		scope, max := accountSlotAcquireParams(shared, &service.AccountWaitPlan{AccountID: 7, MaxConcurrency: 10})
		require.Equal(t, "shared:pool-a", scope)
		require.Equal(t, 3, max)
	})

	t.Run("等待计划作用域与账号不一致-以账号为准", func(t *testing.T) {
		// 选号后账号被移出共享组：按账号当前模式抢槽，避免把共享作用域配给过期的上限。
		scope, max := accountSlotAcquireParams(sharedCCSlotParamAccount(11, 6, "", 0), &service.AccountWaitPlan{
			AccountID:      11,
			SlotScope:      "shared:pool-a",
			MaxConcurrency: 3,
		})
		require.Equal(t, "account:11", scope)
		require.Equal(t, 6, max)
	})
}
