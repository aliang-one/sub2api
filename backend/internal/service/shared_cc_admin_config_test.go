//go:build unit

package service

import (
	"context"
	"net/http"
	"strings"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func isBadRequest(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
}

// 写入 extra 的共享并发字段必须规范化并校验：非空组名必须带 1..10000 的整数上限，
// 空字符串是显式关闭的清除标记（原实现会把它连同上限一起删掉，导致 merge 路径永远关不掉，
// 而 limit=0 又被静默钳成 1）。
func TestSanitizeSharedConcurrencyExtra(t *testing.T) {
	t.Run("未携带 group-不改动", func(t *testing.T) {
		extra := map[string]any{"base_rpm": 5, "shared_concurrency_limit": 9}
		require.NoError(t, SanitizeSharedConcurrencyExtra(extra))
		require.Equal(t, map[string]any{"base_rpm": 5, "shared_concurrency_limit": 9}, extra)
	})

	t.Run("开启-组名去空白、上限转整数", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "  pool-a ", "shared_concurrency_limit": "12"}
		require.NoError(t, SanitizeSharedConcurrencyExtra(extra))
		require.Equal(t, "pool-a", extra["shared_concurrency_group"])
		require.Equal(t, 12, extra["shared_concurrency_limit"])
	})

	t.Run("空字符串是显式关闭的清除标记", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "   ", "shared_concurrency_limit": 5, "base_rpm": 1}
		require.NoError(t, SanitizeSharedConcurrencyExtra(extra))
		require.Equal(t, "", extra["shared_concurrency_group"], "清除标记必须保留到存储层")
		require.NotContains(t, extra, "shared_concurrency_limit")
	})

	t.Run("有组无上限-400", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "pool-a"}
		isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
	})

	t.Run("上限为 0-400 而不是钳到 1", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 0}
		isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
	})

	t.Run("上限非法-400", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": "abc"}
		isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
	})

	t.Run("上限超出范围-400", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10001}
		isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
	})

	t.Run("组名非法-400", func(t *testing.T) {
		for _, group := range []string{"pool:a", "pool a", "-lead", "_lead", "组", strings.Repeat("a", 65)} {
			extra := map[string]any{"shared_concurrency_group": group, "shared_concurrency_limit": 5}
			isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
		}
	})

	t.Run("group 非字符串-400", func(t *testing.T) {
		extra := map[string]any{"shared_concurrency_group": 42, "shared_concurrency_limit": 5}
		isBadRequest(t, SanitizeSharedConcurrencyExtra(extra))
	})
}

// sharedCCGroupLookupStub 在现有仓库桩之上提供「按共享组反查账号」的可选能力。
type sharedCCGroupLookupStub struct {
	longContextBillingRepoStub
	members map[string][]SharedConcurrencyGroupMember
	lookups []string
}

func (s *sharedCCGroupLookupStub) LookupSharedConcurrencyGroup(_ context.Context, group string, _ []int64) ([]SharedConcurrencyGroupMember, error) {
	s.lookups = append(s.lookups, group)
	return append([]SharedConcurrencyGroupMember(nil), s.members[group]...), nil
}

func sharedCCRepoWithGroup(group string, limit int) *Account {
	return &Account{
		ID:       1,
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"shared_concurrency_group": group,
			"shared_concurrency_limit": limit,
		},
	}
}

// 同一共享组内的账号必须使用同一个上限：抢槽脚本用的是「发起请求的那个账号」的 limit，
// 上限不一致时组上限会变成成员中的最大值，排队方还会被饿死。
func TestAdminServiceUpdateAccount_ValidatesSharedGroupLimit(t *testing.T) {
	ctx := context.Background()

	t.Run("与同组其它账号上限不一致-400", func(t *testing.T) {
		repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
			"pool-a": {{ID: 2, Name: "account-b", Limit: 20}},
		}}
		repo.account = sharedCCRepoWithGroup("", 0)
		svc := &adminServiceImpl{accountRepo: repo}

		_, err := svc.UpdateAccount(ctx, 1, &UpdateAccountInput{Extra: map[string]any{
			"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10,
		}})
		isBadRequest(t, err)
		require.Equal(t, []string{"pool-a"}, repo.lookups)
	})

	t.Run("与同组其它账号上限一致-放行", func(t *testing.T) {
		repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
			"pool-a": {{ID: 1, Name: "self", Limit: 99}, {ID: 2, Name: "account-b", Limit: 10}},
		}}
		repo.account = sharedCCRepoWithGroup("", 0)
		svc := &adminServiceImpl{accountRepo: repo}

		account, err := svc.UpdateAccount(ctx, 1, &UpdateAccountInput{Extra: map[string]any{
			"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10,
		}})
		require.NoError(t, err)
		require.Equal(t, "pool-a", account.Extra["shared_concurrency_group"])
		require.Equal(t, 10, account.Extra["shared_concurrency_limit"])
	})

	t.Run("仓库不支持反查-跳过校验", func(t *testing.T) {
		repo := &longContextBillingRepoStub{}
		repo.account = sharedCCRepoWithGroup("", 0)
		svc := &adminServiceImpl{accountRepo: repo}

		_, err := svc.UpdateAccount(ctx, 1, &UpdateAccountInput{Extra: map[string]any{
			"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10,
		}})
		require.NoError(t, err)
	})

	t.Run("创建账号-同样校验", func(t *testing.T) {
		repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
			"pool-a": {{ID: 2, Name: "account-b", Limit: 20}},
		}}
		svc := &adminServiceImpl{accountRepo: repo}

		_, err := svc.CreateAccount(ctx, &CreateAccountInput{
			Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Credentials:          map[string]any{"api_key": "k"},
			Extra:                map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10},
			SkipDefaultGroupBind: true,
		})
		isBadRequest(t, err)
		require.Nil(t, repo.createdAccount)
	})
}

// 主更新路径整体替换 extra：空字符串的清除标记不能落库，两个键都要被移除。
func TestAdminServiceUpdateAccount_ClearsSharedConcurrencyOnExplicitEmptyGroup(t *testing.T) {
	repo := &longContextBillingRepoStub{account: &Account{
		ID:       1,
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"shared_concurrency_group": "pool-a",
			"shared_concurrency_limit": 10,
			"base_rpm":                 5,
		},
	}}
	svc := &adminServiceImpl{accountRepo: repo}

	account, err := svc.UpdateAccount(context.Background(), 1, &UpdateAccountInput{Extra: map[string]any{
		"shared_concurrency_group": "",
		"base_rpm":                 5,
	}})
	require.NoError(t, err)
	require.NotContains(t, account.Extra, "shared_concurrency_group")
	require.NotContains(t, account.Extra, "shared_concurrency_limit")
	require.Equal(t, 5, account.Extra["base_rpm"])
	require.False(t, account.IsSharedConcurrencyEnabled())
}

// 批量更新的 extra 走 JSONB key 级合并：同组校验以批量目标为排除集。
func TestAdminServiceBulkUpdateAccounts_ValidatesSharedGroupLimit(t *testing.T) {
	repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
		"pool-a": {{ID: 9, Name: "outsider", Limit: 20}},
	}}
	svc := &adminServiceImpl{accountRepo: repo}

	_, err := svc.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{
		AccountIDs: []int64{1, 2},
		Extra:      map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 10},
	})
	isBadRequest(t, err)
	require.Equal(t, 0, repo.bulkUpdateCalls)
}
