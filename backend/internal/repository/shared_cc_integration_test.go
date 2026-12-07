//go:build integration

package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 共享并发的写入路径依赖 JSONB 表达式（按键合并之后再用 `-` 删除两个共享键）
// 以及一条按组反查账号的原生 SQL。这两处的语义只有真实数据库能证明：
// 单测里的替身只能证明「调用到了」，证不了运算符优先级、类型转换和边界值。

func newSharedCCAccount(t *testing.T, ctx context.Context, repo *accountRepository, name string, extra map[string]any) *service.Account {
	t.Helper()
	account := &service.Account{
		Name:        name,
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: false,
		Credentials: map[string]any{"api_key": "secret"},
		Extra:       extra,
	}
	require.NoError(t, repo.Create(ctx, account))
	require.Positive(t, account.ID)
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		// BulkUpdate 写入的批量事件不带 account_id，账号 id 在 payload 里；
		// 其它集成测试会统计整表的 account_bulk_changed 行，这里必须一并清掉。
		_, _ = integrationDB.ExecContext(cleanupCtx, `
			DELETE FROM scheduler_outbox
			WHERE event_type = $2 AND payload->'account_ids' @> to_jsonb(ARRAY[$1]::bigint[])`,
			account.ID, service.SchedulerOutboxEventAccountBulkChanged)
		_, _ = integrationDB.ExecContext(cleanupCtx, "DELETE FROM scheduler_outbox WHERE account_id = $1", account.ID)
		_, _ = integrationDB.ExecContext(cleanupCtx, "DELETE FROM accounts WHERE id = $1", account.ID)
	})
	return account
}

func loadSharedCCExtra(t *testing.T, ctx context.Context, id int64) map[string]any {
	t.Helper()
	var raw []byte
	require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT extra::text FROM accounts WHERE id = $1", id).Scan(&raw))
	var extra map[string]any
	require.NoError(t, json.Unmarshal(raw, &extra), "extra 必须是合法 JSON 对象: %s", raw)
	return extra
}

func countSharedCCOutbox(t *testing.T, ctx context.Context, id int64, eventType string) int {
	t.Helper()
	var count int
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM scheduler_outbox WHERE account_id = $1 AND event_type = $2", id, eventType).Scan(&count))
	return count
}

// 同组反查不能因为某个成员的上限是绕过校验写进去的脏值就让整条查询失败：
// 查询报错会让之后所有往这个组里加账号的写操作全部 500。
func TestSharedCCLookupGroupToleratesMalformedStoredLimits(t *testing.T) {
	ctx := context.Background()
	client := testEntClient(t)
	repo := newAccountRepositoryWithSQL(client, integrationDB, nil)

	group := fmt.Sprintf("cc-lookup-%d", time.Now().UnixNano())
	other := group + "-other"
	enabled := newSharedCCAccount(t, ctx, repo, group+"-int", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": 5,
	})
	padded := newSharedCCAccount(t, ctx, repo, group+"-padded", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": " 7 ",
	})
	malformed := newSharedCCAccount(t, ctx, repo, group+"-malformed", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": "abc",
	})
	// 超出 int4 的数字串：正则允许任意长度，::int 必须不出错。
	overflowing := newSharedCCAccount(t, ctx, repo, group+"-overflow", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": "99999999999",
	})
	decimal := newSharedCCAccount(t, ctx, repo, group+"-decimal", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": 12.5,
	})
	foreign := newSharedCCAccount(t, ctx, repo, group+"-foreign", map[string]any{
		"shared_concurrency_group": other, "shared_concurrency_limit": 5,
	})
	deleted := newSharedCCAccount(t, ctx, repo, group+"-deleted", map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": 5,
	})
	_, err := integrationDB.ExecContext(ctx, "UPDATE accounts SET deleted_at = NOW() WHERE id = $1", deleted.ID)
	require.NoError(t, err)

	var lookup service.SharedConcurrencyGroupLookup = repo
	members, err := lookup.LookupSharedConcurrencyGroup(ctx, group, nil)
	require.NoError(t, err, "存在脏数据成员时查询也必须成功")
	require.Equal(t, []service.SharedConcurrencyGroupMember{
		{ID: enabled.ID, Name: enabled.Name, Limit: 5},
		{ID: padded.ID, Name: padded.Name, Limit: 7},
		{ID: malformed.ID, Name: malformed.Name, Limit: 0},
		{ID: overflowing.ID, Name: overflowing.Name, Limit: 0},
		{ID: decimal.ID, Name: decimal.Name, Limit: 0},
	}, members, "软删除的和其它组的账号不返回；非法上限按 0（未启用）处理")

	excluding, err := lookup.LookupSharedConcurrencyGroup(ctx, group, []int64{enabled.ID, decimal.ID})
	require.NoError(t, err)
	require.Equal(t, []service.SharedConcurrencyGroupMember{
		{ID: padded.ID, Name: padded.Name, Limit: 7},
		{ID: malformed.ID, Name: malformed.Name, Limit: 0},
		{ID: overflowing.ID, Name: overflowing.Name, Limit: 0},
	}, excluding, "排除在 Go 侧完成")

	require.NotContains(t, fmt.Sprint(members), foreign.Name)

	empty, err := lookup.LookupSharedConcurrencyGroup(ctx, group+"-nobody", nil)
	require.NoError(t, err)
	require.Empty(t, empty)

	blank, err := lookup.LookupSharedConcurrencyGroup(ctx, "   ", nil)
	require.NoError(t, err)
	require.Nil(t, blank)
}

// UpdateExtra 是按键合并的路径：关闭共享并发只能通过「合并后删除两个键」落到库里。
func TestSharedCCUpdateExtraClearRemovesBothKeysFromJSONB(t *testing.T) {
	ctx := context.Background()
	client := testEntClient(t)
	repo := newAccountRepositoryWithSQL(client, integrationDB, nil)
	group := fmt.Sprintf("cc-extra-%d", time.Now().UnixNano())

	account := newSharedCCAccount(t, ctx, repo, group+"-a", map[string]any{
		"shared_concurrency_group": group,
		"shared_concurrency_limit": 5,
		"keep_me":                  "x",
		"nested":                   map[string]any{"a": 1},
	})

	// 只带清除标记：载荷为空，仍然要删除库里的两个键并保留其它运行态键。
	_, err := integrationDB.ExecContext(ctx, "DELETE FROM scheduler_outbox WHERE account_id = $1", account.ID)
	require.NoError(t, err)
	require.NoError(t, repo.UpdateExtra(ctx, account.ID, map[string]any{"shared_concurrency_group": ""}))
	require.Equal(t, map[string]any{"keep_me": "x", "nested": map[string]any{"a": float64(1)}},
		loadSharedCCExtra(t, ctx, account.ID))
	require.Equal(t, 1, countSharedCCOutbox(t, ctx, account.ID, service.SchedulerOutboxEventAccountChanged),
		"关闭共享并发必须让调度器重新加载账号快照")

	// 不带标记的普通合并不会碰共享键（此时已关闭，保持关闭）。
	require.NoError(t, repo.UpdateExtra(ctx, account.ID, map[string]any{"base_rpm": 3}))
	require.Equal(t, map[string]any{"keep_me": "x", "nested": map[string]any{"a": float64(1)}, "base_rpm": float64(3)},
		loadSharedCCExtra(t, ctx, account.ID))

	// 重新开启：两个键都写入。
	require.NoError(t, repo.UpdateExtra(ctx, account.ID, map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": 4, "base_rpm": 9,
	}))
	require.Equal(t, map[string]any{
		"keep_me": "x", "nested": map[string]any{"a": float64(1)}, "base_rpm": float64(9),
		"shared_concurrency_group": group, "shared_concurrency_limit": float64(4),
	}, loadSharedCCExtra(t, ctx, account.ID))

	// 清除标记与其它键同时出现：其它键合并，两个共享键删除，载荷里残留的上限也不能落库。
	require.NoError(t, repo.UpdateExtra(ctx, account.ID, map[string]any{
		"shared_concurrency_group": "  ", "shared_concurrency_limit": 9, "keep_me": "y",
	}))
	require.Equal(t, map[string]any{
		"keep_me": "y", "nested": map[string]any{"a": float64(1)}, "base_rpm": float64(9),
	}, loadSharedCCExtra(t, ctx, account.ID))

	// 清除不存在的键不是错误（账号本来就没开共享并发）。
	plain := newSharedCCAccount(t, ctx, repo, group+"-plain", map[string]any{"keep_me": "z"})
	require.NoError(t, repo.UpdateExtra(ctx, plain.ID, map[string]any{"shared_concurrency_group": ""}))
	require.Equal(t, map[string]any{"keep_me": "z"}, loadSharedCCExtra(t, ctx, plain.ID))
}

// BulkUpdate 同样是按键合并：批量关闭共享并发必须对每个目标账号删键，且不影响未选中的账号。
func TestSharedCCBulkUpdateClearRemovesBothKeysFromJSONB(t *testing.T) {
	ctx := context.Background()
	client := testEntClient(t)
	repo := newAccountRepositoryWithSQL(client, integrationDB, nil)
	group := fmt.Sprintf("cc-bulk-%d", time.Now().UnixNano())

	shared := map[string]any{
		"shared_concurrency_group": group,
		"shared_concurrency_limit": 6,
		"keep_me":                  "bulk",
	}
	first := newSharedCCAccount(t, ctx, repo, group+"-1", map[string]any(shared))
	second := newSharedCCAccount(t, ctx, repo, group+"-2", map[string]any(shared))
	bystander := newSharedCCAccount(t, ctx, repo, group+"-3", map[string]any(shared))

	rows, err := repo.BulkUpdate(ctx, []int64{first.ID, second.ID}, service.AccountBulkUpdate{
		Extra: map[string]any{"shared_concurrency_group": ""},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), rows)
	require.Equal(t, map[string]any{"keep_me": "bulk"}, loadSharedCCExtra(t, ctx, first.ID))
	require.Equal(t, map[string]any{"keep_me": "bulk"}, loadSharedCCExtra(t, ctx, second.ID))
	require.Equal(t, map[string]any{
		"shared_concurrency_group": group, "shared_concurrency_limit": float64(6), "keep_me": "bulk",
	}, loadSharedCCExtra(t, ctx, bystander.ID), "未选中的账号不受影响")

	// 清除标记与其它键同时出现：其它键合并，两个共享键删除。
	rows, err = repo.BulkUpdate(ctx, []int64{bystander.ID}, service.AccountBulkUpdate{
		Extra: map[string]any{"shared_concurrency_group": "", "base_rpm": 11},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), rows)
	require.Equal(t, map[string]any{"keep_me": "bulk", "base_rpm": float64(11)}, loadSharedCCExtra(t, ctx, bystander.ID))
}
