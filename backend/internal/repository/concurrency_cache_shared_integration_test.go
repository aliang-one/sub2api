//go:build integration

package repository

import (
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

// 共享并发组在真实 Redis 上的行为：抢槽脚本的 KEYS[1]/KEYS[2]、活跃索引、
// Live 租约、等待计数与清理逻辑。单测用 miniredis 跑同一批 Lua，
// 这里补的是生产同款引擎上的证据。

type SharedConcurrencyCacheSuite struct {
	IntegrationRedisSuite
	cache    service.ConcurrencyCache
	rawCache *concurrencyCache
}

func TestSharedConcurrencyCacheSuite(t *testing.T) {
	suite.Run(t, new(SharedConcurrencyCacheSuite))
}

func (s *SharedConcurrencyCacheSuite) SetupTest() {
	s.IntegrationRedisSuite.SetupTest()
	s.rawCache = NewConcurrencyCache(s.rdb, testSlotTTLMinutes, int(testSlotTTL.Seconds())).(*concurrencyCache)
	s.cache = s.rawCache
}

func sharedCCFutureUnix() int64 {
	return time.Now().Add(10 * time.Minute).Unix()
}

func (s *SharedConcurrencyCacheSuite) acquire(scope string, limit int, requestID string) bool {
	s.T().Helper()
	ok, err := s.cache.AcquireAccountSlotScoped(s.ctx, scope, limit, requestID)
	require.NoError(s.T(), err)
	return ok
}

func (s *SharedConcurrencyCacheSuite) release(scope string, requestID string) {
	s.T().Helper()
	require.NoError(s.T(), s.cache.ReleaseAccountSlotScoped(s.ctx, scope, requestID))
}

// 索引 member 被移除后 ZScore 返回 redis.Nil，这才是「已移除」的证据。
func (s *SharedConcurrencyCacheSuite) requireIndexMemberRemoved(key, member string) {
	s.T().Helper()
	score, err := s.rdb.ZScore(s.ctx, key, member).Result()
	require.ErrorIs(s.T(), err, redis.Nil, "member %s 应已从 %s 移除，实际 score=%v", member, key, score)
}

// 组上限跨成员生效、组间互不影响，槽位键带 TTL。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_LimitEnforcedAcrossGroupAndIsolatedPerGroup() {
	require.True(s.T(), s.acquire("shared:pool-a", 2, "req-1"))
	require.True(s.T(), s.acquire("shared:pool-a", 2, "req-2"))
	require.False(s.T(), s.acquire("shared:pool-a", 2, "req-3"), "组内第三个请求必须被共享上限挡住")

	require.True(s.T(), s.acquire("shared:pool-b", 2, "req-1"), "另一个组互不影响")

	card, err := s.rdb.ZCard(s.ctx, sharedSlotKeyPrefix+"pool-a").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(2), card)
	s.AssertTTLWithin(s.rdb.TTL(s.ctx, sharedSlotKeyPrefix+"pool-a").Val(), testSlotTTL-5*time.Second, testSlotTTL)

	s.release("shared:pool-a", "req-1")
	require.True(s.T(), s.acquire("shared:pool-a", 2, "req-3"), "释放后同组其它请求可以补位")

	// 重复释放不是错误，也不会多出容量。
	s.release("shared:pool-a", "req-1")
	require.False(s.T(), s.acquire("shared:pool-a", 2, "req-4"))
}

// 共享组在活跃索引里以组名为 member：有槽位时保留，全部释放后移除。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_ActiveIndexLifecycle() {
	require.True(s.T(), s.acquire("shared:pool-a", 3, "req-1"))
	require.True(s.T(), s.acquire("shared:pool-a", 3, "req-2"))
	score, err := s.rdb.ZScore(s.ctx, sharedActiveIndexKey, "pool-a").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(time.Now().Unix()), "抢槽成功后索引记录过期时间")

	s.release("shared:pool-a", "req-1")
	score, err = s.rdb.ZScore(s.ctx, sharedActiveIndexKey, "pool-a").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(0), "仍有槽位时索引保留")

	s.release("shared:pool-a", "req-2")
	s.requireIndexMemberRemoved(sharedActiveIndexKey, "pool-a")
}

// 独立账号走作用域路径时与部署前的 AcquireAccountSlot 共用同一个键，账号索引的维护也一致。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_IndependentAccountScopeMatchesLegacyBehavior() {
	accountID := int64(9301)
	require.True(s.T(), s.acquire("account:9301", 2, "scoped-req"))

	legacy, err := s.cache.AcquireAccountSlot(s.ctx, accountID, 2, "legacy-req")
	require.NoError(s.T(), err)
	require.True(s.T(), legacy, "作用域路径与旧路径共用同一个槽位键，合计未超上限")

	score, err := s.rdb.ZScore(s.ctx, accountActiveIndexKey, "9301").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(0), "独立账号的作用域抢槽维护账号活跃索引")

	legacy, err = s.cache.AcquireAccountSlot(s.ctx, accountID, 2, "third-req")
	require.NoError(s.T(), err)
	require.False(s.T(), legacy, "两条路径的占用合并计算")

	s.release("account:9301", "scoped-req")
	score, err = s.rdb.ZScore(s.ctx, accountActiveIndexKey, "9301").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(0), "旧路径仍持有槽位，索引保留")

	require.NoError(s.T(), s.cache.ReleaseAccountSlot(s.ctx, accountID, "legacy-req"))
	s.requireIndexMemberRemoved(accountActiveIndexKey, "9301")
}

// Live 租约 × 共享并发组：租约落在组级 Live 键并计入组上限，刷新与释放作用于同一个键。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_LiveLeaseCountsTowardGroupLimit() {
	liveCache, ok := s.cache.(service.LiveConcurrencyCache)
	require.True(s.T(), ok)

	acquired, err := liveCache.AcquireLiveLease(s.ctx, 7, 2, 100, 0, 200, "lease-1", false, "shared:pool-a")
	require.NoError(s.T(), err)
	require.True(s.T(), acquired)
	card, err := s.rdb.ZCard(s.ctx, liveSharedSlotKeyPrefix+"pool-a").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(1), card, "租约应落在组级 Live 键")
	exists, err := s.rdb.Exists(s.ctx, liveAccountSlotKeyPrefix+"7").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(0), exists, "不再写账号级 Live 键")

	require.True(s.T(), s.acquire("shared:pool-a", 2, "req-1"))
	require.False(s.T(), s.acquire("shared:pool-a", 2, "req-2"), "Live 租约占用的容量计入组上限")

	acquired, err = liveCache.AcquireLiveLease(s.ctx, 7, 2, 100, 0, 200, "lease-2", false, "shared:pool-a")
	require.NoError(s.T(), err)
	require.False(s.T(), acquired, "组已满时拒绝新的实时会话")

	refreshed, err := liveCache.RefreshLiveLease(s.ctx, 7, 100, 200, "lease-1", "shared:pool-a")
	require.NoError(s.T(), err)
	require.True(s.T(), refreshed)
	require.NoError(s.T(), liveCache.ReleaseLiveLease(s.ctx, 7, 100, 200, "lease-1", "shared:pool-a"))
	card, err = s.rdb.ZCard(s.ctx, liveSharedSlotKeyPrefix+"pool-a").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(0), card)
	card, err = s.rdb.ZCard(s.ctx, liveUserSlotKeyPrefix+"100").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(0), card, "用户维度的租约同步释放")

	require.True(s.T(), s.acquire("shared:pool-a", 2, "req-2"), "租约释放后组容量恢复")
}

// 作用域批量读取：槽位、Live 租约、等待数都计入，并换算成负载率。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_ScopedLoadBatchCountsSlotsLeasesAndWaiters() {
	require.NoError(s.T(), s.rdb.ZAdd(s.ctx, liveAccountSlotKeyPrefix+"7",
		redis.Z{Score: float64(sharedCCFutureUnix()), Member: "lease-7"}).Err())
	require.NoError(s.T(), s.rdb.ZAdd(s.ctx, liveSharedSlotKeyPrefix+"pool-a",
		redis.Z{Score: float64(sharedCCFutureUnix()), Member: "lease-a"}).Err())
	require.True(s.T(), s.acquire("shared:pool-a", 4, "req-1"))

	counted, err := s.cache.IncrementSharedWaitCount(s.ctx, "shared:pool-a", 5)
	require.NoError(s.T(), err)
	require.True(s.T(), counted)

	loads, err := s.cache.GetScopedLoadBatch(s.ctx, []service.ScopedConcurrencyRequest{
		{Scope: "account:7", MaxConcurrency: 2},
		{Scope: "shared:pool-a", MaxConcurrency: 4},
		{Scope: "account:8", MaxConcurrency: 2},
	})
	require.NoError(s.T(), err)
	require.Equal(s.T(), 1, loads["account:7"].CurrentConcurrency, "独立账号的 live 租约计入并发")
	require.Equal(s.T(), 50, loads["account:7"].LoadRate)
	require.Equal(s.T(), 2, loads["shared:pool-a"].CurrentConcurrency, "共享组：槽位 + live 租约")
	require.Equal(s.T(), 75, loads["shared:pool-a"].LoadRate, "与独立账号同一公式：(槽位 + live 租约 + 等待数) × 100 / 上限")
	require.Equal(s.T(), 1, loads["shared:pool-a"].WaitingCount)
	require.Equal(s.T(), 0, loads["account:8"].CurrentConcurrency, "没有键的账号按 0 处理，redis.Nil 不是错误")
	require.Equal(s.T(), 0, loads["account:8"].LoadRate)

	counts, err := s.cache.GetScopedConcurrencyBatch(s.ctx, map[int64]string{7: "account:7", 8: "shared:pool-a"})
	require.NoError(s.T(), err)
	require.Equal(s.T(), 1, counts[7])
	require.Equal(s.T(), 2, counts[8])
}

// 组级等待计数受 maxWait 约束，有等待者时保留索引，清零后移除。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_WaitCountRespectsMaxWaiting() {
	for i := 0; i < 2; i++ {
		counted, err := s.cache.IncrementSharedWaitCount(s.ctx, "shared:pool-a", 2)
		require.NoError(s.T(), err)
		require.True(s.T(), counted)
	}
	counted, err := s.cache.IncrementSharedWaitCount(s.ctx, "shared:pool-a", 2)
	require.NoError(s.T(), err)
	require.False(s.T(), counted, "组级排队达到 maxWait 后拒绝")
	waiting, err := s.cache.GetSharedWaitingCount(s.ctx, "shared:pool-a")
	require.NoError(s.T(), err)
	require.Equal(s.T(), 2, waiting)

	score, err := s.rdb.ZScore(s.ctx, sharedActiveIndexKey, "pool-a").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(0), "有等待者时索引保留")

	require.NoError(s.T(), s.cache.DecrementSharedWaitCount(s.ctx, "shared:pool-a"))
	require.NoError(s.T(), s.cache.DecrementSharedWaitCount(s.ctx, "shared:pool-a"))
	s.requireIndexMemberRemoved(sharedActiveIndexKey, "pool-a")

	// 两个组各有独立的等待计数。
	counted, err = s.cache.IncrementSharedWaitCount(s.ctx, "shared:pool-b", 2)
	require.NoError(s.T(), err)
	require.True(s.T(), counted)
	waiting, err = s.cache.GetSharedWaitingCount(s.ctx, "shared:pool-a")
	require.NoError(s.T(), err)
	require.Equal(s.T(), 0, waiting)
}

// 进程前缀清理覆盖共享组：死进程留下的共享槽位被清掉，当前进程的保留。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_CleanupStaleProcessSlotsCoversSharedGroups() {
	require.NoError(s.T(), s.rdb.ZAdd(s.ctx, sharedSlotKeyPrefix+"pool-a",
		redis.Z{Score: float64(sharedCCFutureUnix()), Member: "dead-process:req-1"},
		redis.Z{Score: float64(sharedCCFutureUnix()), Member: "live-process:req-2"}).Err())
	s.rawCache.touchSharedActiveIndexAt(s.ctx, "pool-a", time.Now().Unix()+600)
	require.NoError(s.T(), s.rdb.Set(s.ctx, sharedWaitKeyPrefix+"pool-a", "2", 0).Err())

	require.NoError(s.T(), s.cache.CleanupStaleProcessSlots(s.ctx, "live-process:"))

	members, err := s.rdb.ZRange(s.ctx, sharedSlotKeyPrefix+"pool-a", 0, -1).Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), []string{"live-process:req-2"}, members, "只清理非当前进程前缀的成员")
	exists, err := s.rdb.Exists(s.ctx, sharedWaitKeyPrefix+"pool-a").Result()
	require.NoError(s.T(), err)
	require.Equal(s.T(), int64(0), exists, "死进程的等待计数直接删除")
	score, err := s.rdb.ZScore(s.ctx, sharedActiveIndexKey, "pool-a").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(0), "仍有当前进程槽位，索引保留")

	require.NoError(s.T(), s.rdb.ZRem(s.ctx, sharedSlotKeyPrefix+"pool-a", "live-process:req-2").Err())
	s.rawCache.touchSharedActiveIndexAt(s.ctx, "pool-a", time.Now().Unix()+600)
	require.NoError(s.T(), s.cache.CleanupStaleProcessSlots(s.ctx, "live-process:"))
	s.requireIndexMemberRemoved(sharedActiveIndexKey, "pool-a")
}

// 周期清理：共享索引里已无槽位与等待者的 member 被移除，仍有负载的续期。
func (s *SharedConcurrencyCacheSuite) TestSharedScope_CleanupExpiredReconcilesSharedIndex() {
	s.rawCache.touchSharedActiveIndexAt(s.ctx, "pool-empty", time.Now().Unix()-10)
	require.NoError(s.T(), s.rdb.ZAdd(s.ctx, sharedSlotKeyPrefix+"pool-busy",
		redis.Z{Score: float64(sharedCCFutureUnix()), Member: "req-1"}).Err())
	s.rawCache.touchSharedActiveIndexAt(s.ctx, "pool-busy", time.Now().Unix()-10)

	require.NoError(s.T(), s.cache.CleanupExpiredAccountSlotKeys(s.ctx))

	s.requireIndexMemberRemoved(sharedActiveIndexKey, "pool-empty")
	score, err := s.rdb.ZScore(s.ctx, sharedActiveIndexKey, "pool-busy").Result()
	require.NoError(s.T(), err)
	require.Greater(s.T(), score, float64(time.Now().Unix()), "仍有槽位的 member 续期")
}
