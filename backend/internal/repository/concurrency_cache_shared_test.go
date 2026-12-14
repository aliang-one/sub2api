//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func newSharedConcurrencyTestCache(t *testing.T) (*concurrencyCache, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewConcurrencyCache(rdb, 15, 900).(*concurrencyCache), mr
}

func futureUnix() float64 { return float64(time.Now().Unix() + 600) }

// 共享组的抢槽跑的是真实 acquireScript：同组成员共用一个上限，释放回到同一个键。
// 该脚本需要第二个 live 键（KEYS[2]），只传一个键在真实 Redis 上会直接报错。
func TestConcurrencyCache_SharedScope_AcquireAndRelease(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	ok, err := cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-2")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-3")
	require.NoError(t, err)
	require.False(t, ok, "组内第三个请求必须被共享上限挡住")

	// 另一个组互不影响。
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-b", 2, "req-1")
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, "shared:pool-a", "req-1"))
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-3")
	require.NoError(t, err)
	require.True(t, ok, "释放后同组其它请求可以补位")
}

// 共享组在活跃索引里以组名为 member：有槽位或等待者时保留，全部释放后移除。
func TestConcurrencyCache_SharedScope_ActiveIndexLifecycle(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	ok, err := cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 3, "req-1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 3, "req-2")
	require.NoError(t, err)
	require.True(t, ok)
	require.Greater(t, cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), float64(0), "抢槽成功后索引应记录该组")

	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, "shared:pool-a", "req-1"))
	require.Greater(t, cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), float64(0), "仍有槽位时索引保留")

	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, "shared:pool-a", "req-2"))
	require.Equal(t, float64(0), cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), "槽位全部释放后索引 member 应被移除")
}

// 进程前缀清理要覆盖共享组：死进程留下的共享槽位被清掉，索引随之收敛；
// 当前进程的槽位保留。
func TestConcurrencyCache_CleanupStaleProcessSlots_CoversSharedGroups(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	require.NoError(t, cache.rdb.ZAdd(ctx, sharedSlotKeyPrefix+"pool-a", redis.Z{Score: futureUnix(), Member: "dead-process:req-1"}).Err())
	require.NoError(t, cache.rdb.ZAdd(ctx, sharedSlotKeyPrefix+"pool-a", redis.Z{Score: futureUnix(), Member: "live-process:req-2"}).Err())
	cache.touchSharedActiveIndexAt(ctx, "pool-a", time.Now().Unix()+600)
	require.NoError(t, cache.rdb.Set(ctx, sharedWaitKeyPrefix+"pool-a", "2", 0).Err())

	require.NoError(t, cache.CleanupStaleProcessSlots(ctx, "live-process:"))

	members, err := cache.rdb.ZRange(ctx, sharedSlotKeyPrefix+"pool-a", 0, -1).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"live-process:req-2"}, members, "只清理非当前进程前缀的成员")
	require.Equal(t, int64(0), cache.rdb.Exists(ctx, sharedWaitKeyPrefix+"pool-a").Val(), "死进程的等待计数直接删除")
	require.Greater(t, cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), float64(0), "仍有当前进程槽位，索引保留")

	require.NoError(t, cache.rdb.ZRem(ctx, sharedSlotKeyPrefix+"pool-a", "live-process:req-2").Err())
	cache.touchSharedActiveIndexAt(ctx, "pool-a", time.Now().Unix()+600)
	require.NoError(t, cache.CleanupStaleProcessSlots(ctx, "live-process:"))
	require.Equal(t, float64(0), cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), "组内没有槽位后索引 member 应被移除")
}

// 周期清理：共享索引里已无槽位与等待者的 member 会被移除，仍有负载的会续期。
func TestConcurrencyCache_CleanupExpiredAccountSlotKeys_ReconcilesSharedIndex(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	// 已过期的空 member：应被移除。
	cache.touchSharedActiveIndexAt(ctx, "pool-empty", time.Now().Unix()-10)
	// 已过期但仍有槽位的 member：应被续期保留。
	require.NoError(t, cache.rdb.ZAdd(ctx, sharedSlotKeyPrefix+"pool-busy", redis.Z{Score: futureUnix(), Member: "req-1"}).Err())
	cache.touchSharedActiveIndexAt(ctx, "pool-busy", time.Now().Unix()-10)

	require.NoError(t, cache.CleanupExpiredAccountSlotKeys(ctx))

	require.Equal(t, float64(0), cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-empty").Val())
	require.Greater(t, cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-busy").Val(), float64(time.Now().Unix()), "仍有槽位的 member 续期")
}

// 独立账号经作用域路径抢槽/释放时，账号活跃索引的维护与 AcquireAccountSlot / ReleaseAccountSlot 一致。
func TestConcurrencyCache_AccountScope_MaintainsAccountActiveIndex(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	ok, err := cache.AcquireAccountSlotScoped(ctx, "account:7", 2, "req-1")
	require.NoError(t, err)
	require.True(t, ok)
	require.Greater(t, cache.rdb.ZScore(ctx, accountActiveIndexKey, "7").Val(), float64(0), "作用域路径抢槽后应写入账号活跃索引")

	require.NoError(t, cache.ReleaseAccountSlotScoped(ctx, "account:7", "req-1"))
	require.Equal(t, float64(0), cache.rdb.ZScore(ctx, accountActiveIndexKey, "7").Val(), "释放后无槽位无等待者，应移除索引 member")
}

// zcardFailHook 只让流水线里的 ZCARD 失败，其余命令（TIME、GET 等）正常执行，
// 用来验证「早先的 redis.Nil 不能掩盖后面的命令错误」。
type zcardFailHook struct{}

func (zcardFailHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (zcardFailHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (zcardFailHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		for _, cmd := range cmds {
			if cmd.Name() == "zcard" {
				cmd.SetErr(errors.New("boom"))
			}
		}
		return err
	}
}

// 读取端必须暴露命令错误：ZCARD 失败不能被当成 0 并发（调度器会据此把流量打到读不出来的键上）。
func TestConcurrencyCache_ScopedReads_SurfaceCommandErrors(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	// 没有等待键不是错误（redis.Nil），等待数按 0 处理。
	loads, err := cache.GetScopedLoadBatch(ctx, []service.ScopedConcurrencyRequest{{Scope: "account:7", MaxConcurrency: 5}})
	require.NoError(t, err)
	require.Equal(t, 0, loads["account:7"].WaitingCount)

	failing, _ := newSharedConcurrencyTestCache(t)
	failing.rdb.AddHook(zcardFailHook{})
	_, err = failing.GetScopedLoadBatch(ctx, []service.ScopedConcurrencyRequest{{Scope: "account:7", MaxConcurrency: 5}})
	require.Error(t, err, "ZCARD 失败必须返回错误，而不是被 GET 的 redis.Nil 掩盖成 0 并发")
	_, err = failing.GetScopedConcurrencyBatch(ctx, map[int64]string{7: "account:7"})
	require.Error(t, err, "ZCARD 失败必须返回错误")
}

// 共享等待计数落在 wait:shared:{group}，受 maxWait 约束，并出现在共享作用域的负载里。
func TestConcurrencyCache_SharedWaitCount_TrackedInScopedLoad(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	counted, err := cache.IncrementSharedWaitCount(ctx, "shared:pool-a", 2)
	require.NoError(t, err)
	require.True(t, counted)
	counted, err = cache.IncrementSharedWaitCount(ctx, "shared:pool-a", 2)
	require.NoError(t, err)
	require.True(t, counted)
	counted, err = cache.IncrementSharedWaitCount(ctx, "shared:pool-a", 2)
	require.NoError(t, err)
	require.False(t, counted, "组级排队达到 maxWait 后拒绝")

	loads, err := cache.GetScopedLoadBatch(ctx, []service.ScopedConcurrencyRequest{{Scope: "shared:pool-a", MaxConcurrency: 3}})
	require.NoError(t, err)
	require.Equal(t, 2, loads["shared:pool-a"].WaitingCount)
	require.Equal(t, 66, loads["shared:pool-a"].LoadRate)
	require.Greater(t, cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), float64(0), "有等待者时索引保留")

	require.NoError(t, cache.DecrementSharedWaitCount(ctx, "shared:pool-a"))
	require.NoError(t, cache.DecrementSharedWaitCount(ctx, "shared:pool-a"))
	require.Equal(t, float64(0), cache.rdb.ZScore(ctx, sharedActiveIndexKey, "pool-a").Val(), "等待者清零后索引 member 移除")
}

// 读取对齐 legacy 语义：独立账号的 live 租约、共享组的 live 租约都计入当前并发并参与上限判定。
func TestConcurrencyCache_ScopedReads_IncludeLiveLeases(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	require.NoError(t, cache.rdb.ZAdd(ctx, liveAccountSlotKeyPrefix+"7", redis.Z{Score: futureUnix(), Member: "lease-7"}).Err())
	require.NoError(t, cache.rdb.ZAdd(ctx, liveSharedSlotKeyPrefix+"pool-a", redis.Z{Score: futureUnix(), Member: "lease-a"}).Err())

	loads, err := cache.GetScopedLoadBatch(ctx, []service.ScopedConcurrencyRequest{
		{Scope: "account:7", MaxConcurrency: 2},
		{Scope: "shared:pool-a", MaxConcurrency: 2},
	})
	require.NoError(t, err)
	require.Equal(t, 1, loads["account:7"].CurrentConcurrency, "独立账号的 live 租约计入并发")
	require.Equal(t, 50, loads["account:7"].LoadRate)
	require.Equal(t, 1, loads["shared:pool-a"].CurrentConcurrency, "共享组的 live 租约计入组并发")

	counts, err := cache.GetScopedConcurrencyBatch(ctx, map[int64]string{7: "account:7", 8: "shared:pool-a"})
	require.NoError(t, err)
	require.Equal(t, 1, counts[7])
	require.Equal(t, 1, counts[8])

	// live 租约占用的容量同样参与上限判定。
	ok, err := cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 1, "req-1")
	require.NoError(t, err)
	require.False(t, ok, "组上限已被 live 租约占用")
}

// Live 租约 × 共享并发组：实时会话的租约落在组级 Live 键并计入组上限，
// 刷新与释放也作用于同一个键；独立账号的租约仍在账号级 Live 键上。
func TestConcurrencyCache_LiveLease_SharedScopeCountsTowardGroupLimit(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	acquired, err := cache.AcquireLiveLease(ctx, 7, 2, 100, 0, 200, "lease-1", false, "shared:pool-a")
	require.NoError(t, err)
	require.True(t, acquired)
	require.Equal(t, int64(1), cache.rdb.ZCard(ctx, liveSharedSlotKeyPrefix+"pool-a").Val(), "租约应落在组级 Live 键")
	require.Equal(t, int64(0), cache.rdb.Exists(ctx, liveAccountSlotKeyPrefix+"7").Val(), "不再写账号级 Live 键")

	// 组上限 2：租约占 1 个，槽位只能再拿 1 个。
	ok, err := cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-1")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-2")
	require.NoError(t, err)
	require.False(t, ok, "Live 租约占用的容量计入组上限")

	acquired, err = cache.AcquireLiveLease(ctx, 7, 2, 100, 0, 200, "lease-2", false, "shared:pool-a")
	require.NoError(t, err)
	require.False(t, acquired, "组已满时拒绝新的实时会话")

	refreshed, err := cache.RefreshLiveLease(ctx, 7, 100, 200, "lease-1", "shared:pool-a")
	require.NoError(t, err)
	require.True(t, refreshed)
	require.NoError(t, cache.ReleaseLiveLease(ctx, 7, 100, 200, "lease-1", "shared:pool-a"))
	require.Equal(t, int64(0), cache.rdb.ZCard(ctx, liveSharedSlotKeyPrefix+"pool-a").Val())
	require.Equal(t, int64(0), cache.rdb.ZCard(ctx, liveUserSlotKeyPrefix+"100").Val(), "用户维度的租约同步释放")

	ok, err = cache.AcquireAccountSlotScoped(ctx, "shared:pool-a", 2, "req-2")
	require.NoError(t, err)
	require.True(t, ok, "租约释放后组容量恢复")
}

// 作用域为空（部署前保存的 live 记录）或独立账号作用域：租约仍按账号维护，
// 持租期间必须落在账号级 Live 键、计入账号级并发上限，且不写任何共享组 Live 键。
func TestConcurrencyCache_LiveLease_LegacyScopeStaysPerAccount(t *testing.T) {
	cache, _ := newSharedConcurrencyTestCache(t)
	ctx := context.Background()

	for _, scope := range []string{"", "account:7"} {
		leaseID := "lease-" + scope
		acquired, err := cache.AcquireLiveLease(ctx, 7, 1, 100, 0, 200, leaseID, false, scope)
		require.NoError(t, err)
		require.True(t, acquired, scope)

		require.Equal(t, int64(1), cache.rdb.ZCard(ctx, liveAccountSlotKeyPrefix+"7").Val(), "租约应落在账号级 Live 键: %q", scope)
		ok, err := cache.AcquireAccountSlot(ctx, 7, 1, "check-"+scope)
		require.NoError(t, err)
		require.False(t, ok, "Live 租约应计入账号级并发上限: %q", scope)
		require.Empty(t, cache.rdb.Keys(ctx, liveSharedSlotKeyPrefix+"*").Val(), "不应写入任何共享组 Live 键: %q", scope)

		refreshed, err := cache.RefreshLiveLease(ctx, 7, 100, 200, leaseID, scope)
		require.NoError(t, err)
		require.True(t, refreshed, scope)
		require.Equal(t, int64(1), cache.rdb.ZCard(ctx, liveAccountSlotKeyPrefix+"7").Val(), scope)

		require.NoError(t, cache.ReleaseLiveLease(ctx, 7, 100, 200, leaseID, scope))
		require.Equal(t, int64(0), cache.rdb.ZCard(ctx, liveAccountSlotKeyPrefix+"7").Val(), "释放后账号级 Live 键应清空: %q", scope)
		require.Empty(t, cache.rdb.Keys(ctx, liveSharedSlotKeyPrefix+"*").Val(), scope)
	}
}

// Live 记录持久化槽位作用域：刷新与释放租约时要落回同一个键。
// 部署前保存的记录没有该字段，读取为空即按独立账号处理。
func TestGatewayCache_LiveCallRecordRoundTripsSlotScope(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	store, ok := NewGatewayCache(rdb).(service.LiveCallStore)
	require.True(t, ok)
	ctx := context.Background()

	record := &service.LiveCallRecord{
		CallID:           "call-1",
		CallHash:         HashLiveCallID("call-1"),
		AccountID:        7,
		LeaseID:          "lease",
		AccountSlotScope: "shared:pool-a",
		CreatedAt:        time.Now(),
		ExpiresAt:        time.Now().Add(time.Hour),
	}
	require.NoError(t, store.SaveLiveCall(ctx, record, time.Hour))
	loaded, err := store.GetLiveCall(ctx, record.CallHash)
	require.NoError(t, err)
	require.Equal(t, "shared:pool-a", loaded.AccountSlotScope)

	require.NoError(t, rdb.HDel(ctx, liveCallKey(record.CallHash), "account_slot_scope").Err())
	legacy, err := store.GetLiveCall(ctx, record.CallHash)
	require.NoError(t, err)
	require.Equal(t, "", legacy.AccountSlotScope, "旧记录没有该字段时按独立账号处理")
}
