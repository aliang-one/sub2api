//go:build integration

package repository

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 调度器只读快照投影：共享并发配置必须经过投影与序列化后仍然可用，
// 否则调度侧会把共享账号当成独立账号（按自身并发抢槽、按自身 load_factor 排序）。
func TestSchedulerCacheSharedConcurrencyConfigSurvivesSnapshotRoundTrip(t *testing.T) {
	ctx := context.Background()
	rdb := testRedis(t)
	cache := NewSchedulerCache(rdb)
	bucket := service.SchedulerBucket{GroupID: 79, Platform: service.PlatformAnthropic, Mode: service.SchedulerModeSingle}

	loadFactor := 9
	shared := service.Account{
		ID: 7901, Name: "shared-pool", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 7, LoadFactor: &loadFactor,
		Extra: map[string]any{
			"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3, "unused_field": "dropped",
		},
	}
	numericStringLimit := service.Account{
		ID: 7902, Name: "shared-pool-string-limit", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true,
		Extra: map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": "4"},
	}
	// 清除标记状态：组名为空即未启用，残留的上限不生效。
	cleared := service.Account{
		ID: 7903, Name: "cleared", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 5, LoadFactor: &loadFactor,
		Extra: map[string]any{"shared_concurrency_group": "", "shared_concurrency_limit": 3},
	}
	// 只有上限没有组：未启用；自身并发为 0 时负载分母至少为 1，避免成为调度黑洞。
	limitWithoutGroup := service.Account{
		ID: 7904, Name: "limit-only", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true,
		Extra: map[string]any{"shared_concurrency_limit": 5},
	}

	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, []service.Account{shared, numericStringLimit, cleared, limitWithoutGroup}))

	snapshot, hit, err := cache.GetSnapshot(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit)
	require.Len(t, snapshot, 4)

	byID := map[int64]*service.Account{}
	for _, got := range snapshot {
		byID[got.ID] = got
	}

	got := byID[7901]
	require.NotNil(t, got)
	require.Equal(t, "shared:pool-a", got.SlotScope())
	require.Equal(t, 3, got.SlotMaxConcurrency())
	require.Equal(t, 3, got.EffectiveLoadFactor(), "共享账号以组上限为负载分母，自身 load_factor / 并发不参与")
	require.Equal(t, 3, got.TransportConcurrency(), "连接池与槽位上限同界")
	require.Nil(t, got.Extra["unused_field"], "白名单之外的 extra 不进入快照")

	got = byID[7902]
	require.NotNil(t, got)
	require.Equal(t, "shared:pool-a", got.SlotScope())
	require.Equal(t, 4, got.SlotMaxConcurrency(), "数字字符串上限经序列化后仍可解析")

	got = byID[7903]
	require.NotNil(t, got)
	require.Equal(t, "account:7903", got.SlotScope())
	require.Equal(t, 5, got.SlotMaxConcurrency())
	require.Equal(t, 9, got.EffectiveLoadFactor(), "独立账号保持 load_factor 优先")

	got = byID[7904]
	require.NotNil(t, got)
	require.Equal(t, "account:7904", got.SlotScope())
	require.Equal(t, 0, got.SlotMaxConcurrency())
	require.Equal(t, 1, got.EffectiveLoadFactor(), "无上限账号的负载分母至少为 1")

	// 单账号读取（sticky session / 重新校验）同样保留共享配置。
	full, err := cache.GetAccount(ctx, shared.ID)
	require.NoError(t, err)
	require.NotNil(t, full)
	require.Equal(t, "shared:pool-a", full.SlotScope())
	require.Equal(t, 3, full.SlotMaxConcurrency())
}
