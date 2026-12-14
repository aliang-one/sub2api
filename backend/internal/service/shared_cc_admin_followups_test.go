//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// sharedCCExtraCaptureRepo 记录同组反查时的排除集，以及交给 UpdateExtra 的增量。
type sharedCCExtraCaptureRepo struct {
	sharedCCGroupLookupStub
	excludeIDs   []int64
	extraUpdates []map[string]any
}

func (r *sharedCCExtraCaptureRepo) LookupSharedConcurrencyGroup(_ context.Context, group string, excludeAccountIDs []int64) ([]SharedConcurrencyGroupMember, error) {
	r.lookups = append(r.lookups, group)
	r.excludeIDs = append([]int64(nil), excludeAccountIDs...)
	return append([]SharedConcurrencyGroupMember(nil), r.members[group]...), nil
}

func (r *sharedCCExtraCaptureRepo) UpdateExtra(_ context.Context, _ int64, updates map[string]any) error {
	r.extraUpdates = append(r.extraUpdates, updates)
	return nil
}

// 创建路径整体写入 extra：空白组名被闸口归一成 ""（合并写入路径的清除标记）之后不能落库。
// 新账号没有任何可清除的东西，标记落库只是一条永远无效的垃圾数据。
func TestAdminServiceCreateAccount_DropsClearMarker(t *testing.T) {
	repo := &sharedCCExtraCaptureRepo{}
	svc := &adminServiceImpl{accountRepo: repo}

	account, err := svc.CreateAccount(context.Background(), &CreateAccountInput{
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key": "k",
		},
		Extra: map[string]any{
			"shared_concurrency_group": "   ",
			"shared_concurrency_limit": 5,
			"base_rpm":                 3,
		},
		SkipDefaultGroupBind: true,
	})
	require.NoError(t, err)
	require.NotNil(t, repo.createdAccount)
	for name, created := range map[string]*Account{"returned": account, "persisted": repo.createdAccount} {
		require.NotNil(t, created, name)
		require.NotContains(t, created.Extra, "shared_concurrency_group", name)
		require.NotContains(t, created.Extra, "shared_concurrency_limit", name)
		require.Equal(t, 3, created.Extra["base_rpm"], "%s: 与共享并发无关的 extra 保持不变", name)
		require.False(t, created.IsSharedConcurrencyEnabled(), name)
	}
	require.Empty(t, repo.lookups, "清除标记不代表启用，不需要反查同组")
}

// 批量更新把整组账号一起改成新上限是合法的：目标账号必须从同组一致性比较里排除，
// 否则它们会被自己现有的上限挡住。
func TestAdminServiceBulkUpdateAccounts_ExcludesTargetsFromGroupLimitCheck(t *testing.T) {
	repo := &sharedCCExtraCaptureRepo{sharedCCGroupLookupStub: sharedCCGroupLookupStub{
		members: map[string][]SharedConcurrencyGroupMember{
			"pool-a": {{ID: 1, Name: "a", Limit: 20}, {ID: 2, Name: "b", Limit: 20}},
		},
	}}
	svc := &adminServiceImpl{accountRepo: repo}

	_, err := svc.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{
		AccountIDs: []int64{1, 2},
		Extra:      map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10},
	})
	require.NoError(t, err, "整组一起改上限必须放行")
	require.Equal(t, []int64{1, 2}, repo.excludeIDs, "批量目标作为排除集传给同组反查")
	require.Equal(t, 1, repo.bulkUpdateCalls)

	// 只改组里的一部分账号、与未选中的成员上限不一致时仍然拒绝。
	repo = &sharedCCExtraCaptureRepo{sharedCCGroupLookupStub: sharedCCGroupLookupStub{
		members: map[string][]SharedConcurrencyGroupMember{
			"pool-a": {{ID: 1, Name: "a", Limit: 20}, {ID: 2, Name: "b", Limit: 20}},
		},
	}}
	svc = &adminServiceImpl{accountRepo: repo}
	_, err = svc.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{
		AccountIDs: []int64{1},
		Extra:      map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10},
	})
	isBadRequest(t, err)
	require.Equal(t, []int64{1}, repo.excludeIDs)
	require.Equal(t, 0, repo.bulkUpdateCalls)
}

// UpdateAccountExtra 是按键合并的增量入口（重新授权、局部设置都走它），
// 共享并发的校验必须与整体更新路径一致。
func TestAdminServiceUpdateAccountExtra_ValidatesSharedConcurrency(t *testing.T) {
	ctx := context.Background()

	t.Run("组名非法-400", func(t *testing.T) {
		repo := &sharedCCExtraCaptureRepo{}
		err := (&adminServiceImpl{accountRepo: repo}).UpdateAccountExtra(ctx, 1, map[string]any{
			"shared_concurrency_group": "-pool", "shared_concurrency_limit": 10,
		})
		isBadRequest(t, err)
		require.Empty(t, repo.extraUpdates)
	})

	t.Run("有组无上限-400", func(t *testing.T) {
		repo := &sharedCCExtraCaptureRepo{}
		err := (&adminServiceImpl{accountRepo: repo}).UpdateAccountExtra(ctx, 1, map[string]any{
			"shared_concurrency_group": "pool-a",
		})
		isBadRequest(t, err)
		require.Empty(t, repo.extraUpdates)
	})

	t.Run("与同组其它账号上限不一致-400，反查排除自身", func(t *testing.T) {
		repo := &sharedCCExtraCaptureRepo{sharedCCGroupLookupStub: sharedCCGroupLookupStub{
			members: map[string][]SharedConcurrencyGroupMember{"pool-a": {{ID: 2, Name: "b", Limit: 20}}},
		}}
		err := (&adminServiceImpl{accountRepo: repo}).UpdateAccountExtra(ctx, 1, map[string]any{
			"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10,
		})
		isBadRequest(t, err)
		require.Equal(t, []int64{1}, repo.excludeIDs)
		require.Empty(t, repo.extraUpdates)
	})

	t.Run("合法增量规范化后交给仓库", func(t *testing.T) {
		repo := &sharedCCExtraCaptureRepo{sharedCCGroupLookupStub: sharedCCGroupLookupStub{
			members: map[string][]SharedConcurrencyGroupMember{"pool-a": {{ID: 2, Name: "b", Limit: 10}}},
		}}
		err := (&adminServiceImpl{accountRepo: repo}).UpdateAccountExtra(ctx, 1, map[string]any{
			"shared_concurrency_group": " pool-a ", "shared_concurrency_limit": "10", "base_rpm": 3,
		})
		require.NoError(t, err)
		require.Len(t, repo.extraUpdates, 1)
		require.Equal(t, "pool-a", repo.extraUpdates[0]["shared_concurrency_group"])
		require.Equal(t, 10, repo.extraUpdates[0]["shared_concurrency_limit"])
		require.Equal(t, 3, repo.extraUpdates[0]["base_rpm"])
	})

	t.Run("空白组名保留为清除标记，交给存储层删键", func(t *testing.T) {
		repo := &sharedCCExtraCaptureRepo{}
		err := (&adminServiceImpl{accountRepo: repo}).UpdateAccountExtra(ctx, 1, map[string]any{
			"shared_concurrency_group": "  ", "shared_concurrency_limit": 10,
		})
		require.NoError(t, err)
		require.Len(t, repo.extraUpdates, 1)
		require.True(t, SharedConcurrencyClearRequested(repo.extraUpdates[0]))
		require.NotContains(t, repo.extraUpdates[0], "shared_concurrency_limit")
	})
}
