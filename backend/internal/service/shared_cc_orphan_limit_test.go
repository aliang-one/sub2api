//go:build unit

package service

import (
	"context"
	"net/http"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

// 未携带 shared_concurrency_group 时单独传入 shared_concurrency_limit 必须直接返回 400：
// 否则在 UpdateAccountExtra / BulkUpdateAccounts 等 JSONB 合并写入路径上，会保留库里原有的
// shared_concurrency_group 却覆盖 shared_concurrency_limit，绕过 1..10000 范围校验与同组一致性校验。
func TestSanitizeSharedConcurrencyExtra_RejectsOrphanLimit(t *testing.T) {
	cases := []struct {
		name  string
		value any
	}{
		{"正常整数也禁止无组单写", 20},
		{"超范围上限", 99999},
		{"零值上限", 0},
		{"非数字上限", "abc"},
		{"nil 值上限", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			extra := map[string]any{
				"base_rpm":                 5,
				"shared_concurrency_limit": tc.value,
			}
			err := SanitizeSharedConcurrencyExtra(extra)
			require.Error(t, err)
			require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
			require.Equal(t, "INVALID_SHARED_CONCURRENCY_LIMIT", infraerrors.Reason(err))
		})
	}
}

// 合并写入路径（UpdateAccountExtra / BulkUpdateAccounts）以及全量写入路径（CreateAccount / UpdateAccount）
// 在只传 shared_concurrency_limit、不传 shared_concurrency_group 时必须全部拦截并拒绝落库。
func TestAdminService_RejectsOrphanSharedConcurrencyLimitOnAllWritePaths(t *testing.T) {
	ctx := context.Background()

	t.Run("BulkUpdateAccounts 拒绝单独修改 shared_concurrency_limit", func(t *testing.T) {
		for _, limit := range []any{99999, 20, 0, "abc", nil} {
			repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
				"pool-a": {{ID: 2, Name: "peer", Limit: 5}},
			}}
			svc := &adminServiceImpl{accountRepo: repo}

			_, err := svc.BulkUpdateAccounts(ctx, &BulkUpdateAccountsInput{
				AccountIDs: []int64{1},
				Extra:      map[string]any{"shared_concurrency_limit": limit},
			})
			require.Error(t, err, "limit=%v 应返回 400", limit)
			require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
			require.Equal(t, "INVALID_SHARED_CONCURRENCY_LIMIT", infraerrors.Reason(err))
			require.Equal(t, 0, repo.bulkUpdateCalls, "校验失败不能调用 BulkUpdate")
		}
	})

	t.Run("UpdateAccountExtra 拒绝单独修改 shared_concurrency_limit", func(t *testing.T) {
		for _, limit := range []any{20, 99999, 0, "abc", nil} {
			repo := &sharedCCGroupLookupStub{members: map[string][]SharedConcurrencyGroupMember{
				"pool-a": {{ID: 2, Name: "peer", Limit: 5}},
			}}
			repo.account = sharedCCRepoWithGroup("pool-a", 5)
			svc := &adminServiceImpl{accountRepo: repo}

			err := svc.UpdateAccountExtra(ctx, 1, map[string]any{"shared_concurrency_limit": limit})
			require.Error(t, err, "limit=%v 应返回 400", limit)
			require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
			require.Equal(t, "INVALID_SHARED_CONCURRENCY_LIMIT", infraerrors.Reason(err))
			require.Equal(t, 0, repo.updateExtraCalls, "校验失败不能调用 UpdateExtra")
		}
	})

	t.Run("CreateAccount 拒绝无组单传 shared_concurrency_limit", func(t *testing.T) {
		repo := &sharedCCGroupLookupStub{}
		svc := &adminServiceImpl{accountRepo: repo}

		_, err := svc.CreateAccount(ctx, &CreateAccountInput{
			Platform:             PlatformOpenAI,
			Type:                 AccountTypeAPIKey,
			Credentials:          map[string]any{"api_key": "k"},
			Extra:                map[string]any{"shared_concurrency_limit": 5},
			SkipDefaultGroupBind: true,
		})
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
		require.Equal(t, "INVALID_SHARED_CONCURRENCY_LIMIT", infraerrors.Reason(err))
		require.Nil(t, repo.createdAccount)
	})

	t.Run("UpdateAccount 拒绝无组单传 shared_concurrency_limit", func(t *testing.T) {
		repo := &sharedCCGroupLookupStub{}
		repo.account = sharedCCRepoWithGroup("pool-a", 5)
		svc := &adminServiceImpl{accountRepo: repo}

		_, err := svc.UpdateAccount(ctx, 1, &UpdateAccountInput{
			Extra: map[string]any{"shared_concurrency_limit": 20},
		})
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
		require.Equal(t, "INVALID_SHARED_CONCURRENCY_LIMIT", infraerrors.Reason(err))
		require.Equal(t, 5, repo.account.Extra["shared_concurrency_limit"], "原账号 extra 不应被修改")
	})
}
