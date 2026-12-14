//go:build integration

package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 运维后台的实时并发统计走专门的列投影。投影必须带上 extra：共享并发组的配置就存在
// extra 里，缺了它成员就被当成独立账号——容量显示成各自的并发数，分组汇总也不再按组去重。
// 单测把带配置的账号直接喂给聚合函数，抓不到这种「加载路径把配置弄丢」的问题。
func TestOpsAccountsForStatsKeepsSharedConcurrencyConfig(t *testing.T) {
	ctx := context.Background()
	client := testEntClient(t)
	repo := newAccountRepositoryWithSQL(client, integrationDB, nil)
	group := fmt.Sprintf("ops-cc-%d", time.Now().UnixNano())

	shared := map[string]any{
		"shared_concurrency_group": group,
		"shared_concurrency_limit": 10,
	}
	// 自身并发刻意与组上限不同：50 能区分「组上限」和「账号自身并发」，
	// 与组上限相同的 10 则不能。
	wideOwn := &service.Account{
		Name: group + "-wide", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 50,
		Credentials: map[string]any{"api_key": "secret"}, Extra: map[string]any{
			"shared_concurrency_group": group, "shared_concurrency_limit": 10,
		},
	}
	require.NoError(t, repo.Create(ctx, wideOwn))
	sameOwn := &service.Account{
		Name: group + "-same", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 10,
		Credentials: map[string]any{"api_key": "secret"}, Extra: shared,
	}
	require.NoError(t, repo.Create(ctx, sameOwn))
	plain := &service.Account{
		Name: group + "-plain", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 7,
		Credentials: map[string]any{"api_key": "secret"}, Extra: map[string]any{"base_rpm": 3},
	}
	require.NoError(t, repo.Create(ctx, plain))
	for _, id := range []int64{wideOwn.ID, sameOwn.ID, plain.ID} {
		accountID := id
		t.Cleanup(func() {
			_, _ = integrationDB.ExecContext(context.Background(), "DELETE FROM scheduler_outbox WHERE account_id = $1", accountID)
			_, _ = integrationDB.ExecContext(context.Background(), "DELETE FROM accounts WHERE id = $1", accountID)
		})
	}

	accounts, err := repo.ListOpsAccountsForStats(ctx, "", nil)
	require.NoError(t, err)

	byID := make(map[int64]service.Account, len(accounts))
	for _, account := range accounts {
		byID[account.ID] = account
	}

	wide, ok := byID[wideOwn.ID]
	require.True(t, ok, "统计投影必须包含新建的账号")
	require.Equal(t, "shared:"+group, wide.SlotScope(), "自身并发 50 的共享账号必须按组作用域统计")
	require.Equal(t, 10, wide.SlotMaxConcurrency(), "容量取组上限，而不是账号自身的并发数")

	same := byID[sameOwn.ID]
	require.Equal(t, "shared:"+group, same.SlotScope())
	require.Equal(t, 10, same.SlotMaxConcurrency())

	// 不使用共享并发的账号保持原样。
	independent := byID[plain.ID]
	require.Equal(t, fmt.Sprintf("account:%d", plain.ID), independent.SlotScope())
	require.Equal(t, 7, independent.SlotMaxConcurrency())
}
