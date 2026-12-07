package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// ConcurrencyCache 定义并发控制的缓存接口
// 使用有序集合存储槽位，按时间戳清理过期条目
type ConcurrencyCache interface {
	// 账号槽位管理
	// 键格式: concurrency:account:{accountID}（有序集合，成员为 requestID）
	AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error)
	ReleaseAccountSlot(ctx context.Context, accountID int64, requestID string) error
	GetAccountConcurrency(ctx context.Context, accountID int64) (int, error)
	GetAccountConcurrencyBatch(ctx context.Context, accountIDs []int64) (map[int64]int, error)

	// 作用域槽位管理（共享并发）
	// scope 形如 "account:{id}" 或 "shared:{group}"，决定槽位键。
	AcquireAccountSlotScoped(ctx context.Context, scope string, maxConcurrency int, requestID string) (bool, error)
	ReleaseAccountSlotScoped(ctx context.Context, scope string, requestID string) error

	// 作用域批量负载查询：每个 scope 一次 Redis 读取，共享组账号共享同一份计数。
	GetScopedLoadBatch(ctx context.Context, reqs []ScopedConcurrencyRequest) (map[string]*AccountLoadInfo, error)

	// 作用域批量槽位计数（共享并发展示用）：scopes[accountID]=scope，返回 accountID→计数。
	GetScopedConcurrencyBatch(ctx context.Context, scopes map[int64]string) (map[int64]int, error)

	// 账号等待队列（账号级）
	IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error)
	DecrementAccountWaitCount(ctx context.Context, accountID int64) error
	GetAccountWaitingCount(ctx context.Context, accountID int64) (int, error)

	// 共享并发组的等待队列计数（与账号级计数并行维护，scope 形如 "shared:{group}"）。
	IncrementSharedWaitCount(ctx context.Context, scope string, maxWait int) (bool, error)
	DecrementSharedWaitCount(ctx context.Context, scope string) error
	GetSharedWaitingCount(ctx context.Context, scope string) (int, error)

	// 用户槽位管理
	// 键格式: concurrency:user:{userID}（有序集合，成员为 requestID）
	AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error)
	ReleaseUserSlot(ctx context.Context, userID int64, requestID string) error
	GetUserConcurrency(ctx context.Context, userID int64) (int, error)

	// 等待队列计数（每次入队都会刷新 TTL，避免长时间排队时计数提前过期）
	IncrementWaitCount(ctx context.Context, userID int64, maxWait int) (bool, error)
	DecrementWaitCount(ctx context.Context, userID int64) error

	// 批量负载查询（只读）
	GetAccountsLoadBatch(ctx context.Context, accounts []AccountWithConcurrency) (map[int64]*AccountLoadInfo, error)
	GetUsersLoadBatch(ctx context.Context, users []UserWithConcurrency) (map[int64]*UserLoadInfo, error)

	// 清理过期槽位（后台任务）
	CleanupExpiredAccountSlots(ctx context.Context, accountID int64) error
	CleanupExpiredAccountSlotKeys(ctx context.Context) error

	// 启动时清理旧进程遗留槽位与等待计数
	CleanupStaleProcessSlots(ctx context.Context, activeRequestPrefix string) error
}

type APIKeyConcurrencyCache interface {
	TrackAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error
	ReleaseAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error
	GetAPIKeyConcurrencyBatch(ctx context.Context, apiKeyIDs []int64) (map[int64]int, error)
}

// OpenAIWSIngressLeaseCache owns the short-lived distributed lease used to
// bound live client WebSocket sessions. It is deliberately independent of the
// request-slot namespace: idle ingress connections do not occupy turn slots.
type OpenAIWSIngressLeaseCache interface {
	AcquireOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, maxConnections int, leaseID string) (bool, error)
	RefreshOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, leaseID string) (bool, error)
	ReleaseOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, leaseID string) error
}

const (
	openAIWSIngressLeaseTTL             = 60 * time.Second
	openAIWSIngressLeaseRefreshInterval = 20 * time.Second
	openAIWSIngressLeaseOperationTO     = 2 * time.Second
)

var ErrOpenAIWSIngressLeaseLost = errors.New("openai websocket ingress lease lost")

// OpenAIWSIngressLease keeps a Redis-backed ingress lease alive and cancels
// its context if Redis cannot confirm ownership for a full lease lifetime.
// Call Release on every handler exit to reclaim capacity immediately.
type OpenAIWSIngressLease struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	cache    OpenAIWSIngressLeaseCache
	apiKeyID int64
	leaseID  string

	stopOnce    sync.Once
	stopCh      chan struct{}
	refreshDone chan struct{}
}

func (l *OpenAIWSIngressLease) Context() context.Context {
	if l == nil || l.ctx == nil {
		return context.Background()
	}
	return l.ctx
}

func (l *OpenAIWSIngressLease) Release() {
	if l == nil {
		return
	}
	l.stopOnce.Do(func() {
		if l.stopCh != nil {
			close(l.stopCh)
		}
		if l.cancel != nil {
			l.cancel(nil)
		}
		if l.refreshDone != nil {
			<-l.refreshDone
		}
		if l.cache == nil || l.apiKeyID <= 0 || l.leaseID == "" {
			return
		}
		releaseCtx, releaseCancel := context.WithTimeout(context.Background(), openAIWSIngressLeaseOperationTO)
		defer releaseCancel()
		if err := l.cache.ReleaseOpenAIWSIngressLease(releaseCtx, l.apiKeyID, l.leaseID); err != nil {
			logger.L().Warn("openai_ws_ingress_lease_release_failed",
				zap.Int64("api_key_id", l.apiKeyID),
				zap.Error(err),
			)
		}
	})
}

func (l *OpenAIWSIngressLease) refreshLoop() {
	defer func() {
		if l != nil && l.refreshDone != nil {
			close(l.refreshDone)
		}
	}()
	if l == nil || l.cache == nil {
		return
	}
	ticker := time.NewTicker(openAIWSIngressLeaseRefreshInterval)
	defer ticker.Stop()
	lastConfirmedAt := time.Now()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-l.stopCh:
			return
		case <-ticker.C:
			var lost bool
			lastConfirmedAt, lost = l.refresh(lastConfirmedAt)
			if lost {
				l.cancel(ErrOpenAIWSIngressLeaseLost)
				return
			}
		}
	}
}

// refresh confirms the lease is still owned. A missing member is an immediate
// lease loss; transient Redis errors are tolerated only for one full lease TTL.
func (l *OpenAIWSIngressLease) refresh(lastConfirmedAt time.Time) (time.Time, bool) {
	refreshCtx, refreshCancel := context.WithTimeout(context.Background(), openAIWSIngressLeaseOperationTO)
	owned, err := l.cache.RefreshOpenAIWSIngressLease(refreshCtx, l.apiKeyID, l.leaseID)
	refreshCancel()
	if err == nil && owned {
		return time.Now(), false
	}
	if err == nil {
		err = ErrOpenAIWSIngressLeaseLost
	}
	elapsed := time.Since(lastConfirmedAt)
	logger.L().Warn("openai_ws_ingress_lease_refresh_failed",
		zap.Int64("api_key_id", l.apiKeyID),
		zap.Duration("unconfirmed_for", elapsed),
		zap.Error(err),
	)
	if errors.Is(err, ErrOpenAIWSIngressLeaseLost) || elapsed >= openAIWSIngressLeaseTTL {
		logger.L().Error("openai_ws_ingress_lease_lost",
			zap.Int64("api_key_id", l.apiKeyID),
			zap.Duration("unconfirmed_for", elapsed),
			zap.Error(err),
		)
		return lastConfirmedAt, true
	}
	return lastConfirmedAt, false
}

var (
	requestIDPrefix  = initRequestIDPrefix()
	requestIDCounter atomic.Uint64
)

func initRequestIDPrefix() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err == nil {
		return "r" + strconv.FormatUint(binary.BigEndian.Uint64(b), 36)
	}
	fallback := uint64(time.Now().UnixNano()) ^ (uint64(os.Getpid()) << 16)
	return "r" + strconv.FormatUint(fallback, 36)
}

func RequestIDPrefix() string {
	return requestIDPrefix
}

func generateRequestID() string {
	seq := requestIDCounter.Add(1)
	return requestIDPrefix + "-" + strconv.FormatUint(seq, 36)
}

func (s *ConcurrencyService) CleanupStaleProcessSlots(ctx context.Context) error {
	if s == nil || s.cache == nil {
		return nil
	}
	return s.cache.CleanupStaleProcessSlots(ctx, RequestIDPrefix())
}

const (
	// 默认等待队列额外槽位
	defaultExtraWaitSlots = 20

	defaultAccountLoadBatchCacheTTL = 200 * time.Millisecond
	accountLoadBatchFetchTimeout    = 3 * time.Second
	maxAccountLoadBatchCacheEntries = 256
	apiKeyConcurrencyFetchTimeout   = 3 * time.Second
	apiKeySlotTrackTimeout          = 2 * time.Second
)

// ConcurrencyService 管理账号和用户的并发限制。
type ConcurrencyService struct {
	cache ConcurrencyCache

	accountLoadCacheTTL atomic.Int64
	accountLoadCacheMu  sync.RWMutex
	accountLoadCache    map[string]cachedAccountLoadBatch
	accountLoadGroup    singleflight.Group
}

// cachedAccountLoadBatch 是负载批量读取的缓存条目，两种键互斥（作用域路径的键带
// "scoped:" 前缀）：legacy 路径按账号存 loadMap；作用域路径只存 scope 维度的原始结果
// scopedMap，按账号展开在缓存外完成——同组的请求候选子集可以不同，缓存值不能绑定
// 某个调用方的账号。
type cachedAccountLoadBatch struct {
	loadMap   map[int64]*AccountLoadInfo
	scopedMap map[string]*AccountLoadInfo
	expiresAt time.Time
}

// NewConcurrencyService 创建并发控制服务。
func NewConcurrencyService(cache ConcurrencyCache) *ConcurrencyService {
	svc := &ConcurrencyService{
		cache:            cache,
		accountLoadCache: make(map[string]cachedAccountLoadBatch),
	}
	svc.SetAccountLoadBatchCacheTTL(defaultAccountLoadBatchCacheTTL)
	return svc
}

// AcquireOpenAIWSIngressLease atomically reserves one live ingress connection
// for an API key. A non-positive limit explicitly disables this protection.
func (s *ConcurrencyService) AcquireOpenAIWSIngressLease(ctx context.Context, apiKeyID int64, maxConnections int) (*OpenAIWSIngressLease, bool, error) {
	if maxConnections <= 0 {
		return nil, true, nil
	}
	if s == nil || s.cache == nil || apiKeyID <= 0 {
		return nil, false, errors.New("openai websocket ingress lease cache is unavailable")
	}
	cache, ok := s.cache.(OpenAIWSIngressLeaseCache)
	if !ok {
		return nil, false, errors.New("openai websocket ingress lease cache is unsupported")
	}
	leaseID := generateRequestID()
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	acquireCtx, acquireCancel := context.WithTimeout(baseCtx, openAIWSIngressLeaseOperationTO)
	acquired, err := cache.AcquireOpenAIWSIngressLease(acquireCtx, apiKeyID, maxConnections, leaseID)
	acquireCancel()
	if err != nil || !acquired {
		return nil, acquired, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	leaseCtx, leaseCancel := context.WithCancelCause(ctx)
	lease := &OpenAIWSIngressLease{
		ctx:         leaseCtx,
		cancel:      leaseCancel,
		cache:       cache,
		apiKeyID:    apiKeyID,
		leaseID:     leaseID,
		stopCh:      make(chan struct{}),
		refreshDone: make(chan struct{}),
	}
	go lease.refreshLoop()
	return lease, true, nil
}

// SetAccountLoadBatchCacheTTL 设置账号负载批量读取的极短 TTL 缓存；非正数表示禁用缓存。
func (s *ConcurrencyService) SetAccountLoadBatchCacheTTL(ttl time.Duration) {
	if s == nil {
		return
	}
	s.accountLoadCacheTTL.Store(int64(ttl))
	if ttl <= 0 {
		s.accountLoadCacheMu.Lock()
		s.accountLoadCache = make(map[string]cachedAccountLoadBatch)
		s.accountLoadCacheMu.Unlock()
	}
}

// AcquireResult represents the result of acquiring a concurrency slot
type AcquireResult struct {
	Acquired    bool
	ReleaseFunc func() // Must be called when done (typically via defer)
}

type AccountWithConcurrency struct {
	ID             int64
	MaxConcurrency int
}

type UserWithConcurrency struct {
	ID             int64
	MaxConcurrency int
}

type AccountLoadInfo struct {
	AccountID          int64
	CurrentConcurrency int
	WaitingCount       int
	LoadRate           int // 0-100+ (percent)
}

type UserLoadInfo struct {
	UserID             int64
	CurrentConcurrency int
	WaitingCount       int
	LoadRate           int // 0-100+ (percent)
}

// ScopedConcurrencyRequest 描述一次作用域负载查询：scope 决定 Redis 键，
// MaxConcurrency 是负载率分母。
type ScopedConcurrencyRequest struct {
	Scope          string
	MaxConcurrency int
}

// AcquireAccountSlot attempts to acquire a concurrency slot for an account.
// If the account is at max concurrency, it waits until a slot is available or timeout.
// Returns a release function that MUST be called when the request completes.
func (s *ConcurrencyService) AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int) (*AcquireResult, error) {
	// If maxConcurrency is 0 or negative, no limit
	if maxConcurrency <= 0 {
		return &AcquireResult{
			Acquired:    true,
			ReleaseFunc: func() {}, // no-op
		}, nil
	}

	// Generate unique request ID for this slot
	requestID := generateRequestID()

	acquired, err := s.cache.AcquireAccountSlot(ctx, accountID, maxConcurrency, requestID)
	if err != nil {
		return nil, err
	}

	if acquired {
		return &AcquireResult{
			Acquired: true,
			ReleaseFunc: func() {
				bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := s.cache.ReleaseAccountSlot(bgCtx, accountID, requestID); err != nil {
					logger.LegacyPrintf("service.concurrency", "Warning: failed to release account slot for %d (req=%s): %v", accountID, requestID, err)
				}
			},
		}, nil
	}

	return &AcquireResult{
		Acquired:    false,
		ReleaseFunc: nil,
	}, nil
}

// AcquireAccountSlotScoped 是共享并发的核心入口。
// scope 形如 "account:{id}"（独立并发）或 "shared:{group}"（共享并发），
// 决定槽位落在哪个 Redis 键上；maxConcurrency 是该键的上限。
// 独立并发路径等价于 AcquireAccountSlot(accountID, maxConcurrency)。
func (s *ConcurrencyService) AcquireAccountSlotScoped(ctx context.Context, scope string, maxConcurrency int) (*AcquireResult, error) {
	// If maxConcurrency is 0 or negative, no limit
	if maxConcurrency <= 0 {
		return &AcquireResult{
			Acquired:    true,
			ReleaseFunc: func() {}, // no-op
		}, nil
	}

	requestID := generateRequestID()

	acquired, err := s.cache.AcquireAccountSlotScoped(ctx, scope, maxConcurrency, requestID)
	if err != nil {
		return nil, err
	}

	if acquired {
		return &AcquireResult{
			Acquired: true,
			ReleaseFunc: func() {
				bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := s.cache.ReleaseAccountSlotScoped(bgCtx, scope, requestID); err != nil {
					logger.LegacyPrintf("service.concurrency", "Warning: failed to release account slot for %s (req=%s): %v", scope, requestID, err)
				}
			},
		}, nil
	}

	return &AcquireResult{
		Acquired:    false,
		ReleaseFunc: nil,
	}, nil
}

// AcquireUserSlot attempts to acquire a concurrency slot for a user.
// If the user is at max concurrency, it waits until a slot is available or timeout.
// Returns a release function that MUST be called when the request completes.
func (s *ConcurrencyService) AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int) (*AcquireResult, error) {
	// If maxConcurrency is 0 or negative, no limit
	if maxConcurrency <= 0 {
		return &AcquireResult{
			Acquired:    true,
			ReleaseFunc: func() {}, // no-op
		}, nil
	}

	// Generate unique request ID for this slot
	requestID := generateRequestID()

	acquired, err := s.cache.AcquireUserSlot(ctx, userID, maxConcurrency, requestID)
	if err != nil {
		return nil, err
	}

	if acquired {
		return &AcquireResult{
			Acquired: true,
			ReleaseFunc: func() {
				bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := s.cache.ReleaseUserSlot(bgCtx, userID, requestID); err != nil {
					logger.LegacyPrintf("service.concurrency", "Warning: failed to release user slot for %d (req=%s): %v", userID, requestID, err)
				}
			},
		}, nil
	}

	return &AcquireResult{
		Acquired:    false,
		ReleaseFunc: nil,
	}, nil
}

// TrackAPIKeySlot records one active request slot for an API key without
// applying key-level concurrency limits. It is fail-open: Redis errors are
// logged and return a no-op release function.
func (s *ConcurrencyService) TrackAPIKeySlot(ctx context.Context, apiKeyID int64) func() {
	if s == nil || s.cache == nil || apiKeyID <= 0 {
		return func() {}
	}
	cache, ok := s.cache.(APIKeyConcurrencyCache)
	if !ok {
		return func() {}
	}

	requestID := generateRequestID()
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	trackCtx, cancel := context.WithTimeout(baseCtx, apiKeySlotTrackTimeout)
	err := cache.TrackAPIKeySlot(trackCtx, apiKeyID, requestID)
	cancel()
	if err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: failed to track api key slot for %d (req=%s): %v", apiKeyID, requestID, err)
		return func() {}
	}

	return func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cache.ReleaseAPIKeySlot(bgCtx, apiKeyID, requestID); err != nil {
			logger.LegacyPrintf("service.concurrency", "Warning: failed to release api key slot for %d (req=%s): %v", apiKeyID, requestID, err)
		}
	}
}

// GetAPIKeyConcurrencyBatch gets real-time active request counts for API keys.
// Stats are best-effort: missing Redis support or Redis errors return zeroes.
func (s *ConcurrencyService) GetAPIKeyConcurrencyBatch(ctx context.Context, apiKeyIDs []int64) (map[int64]int, error) {
	result := zeroAPIKeyConcurrencyMap(apiKeyIDs)
	if len(apiKeyIDs) == 0 {
		return result, nil
	}
	if s == nil || s.cache == nil {
		return result, nil
	}
	cache, ok := s.cache.(APIKeyConcurrencyCache)
	if !ok {
		return result, nil
	}

	redisCtx, cancel := context.WithTimeout(context.Background(), apiKeyConcurrencyFetchTimeout)
	defer cancel()

	counts, err := cache.GetAPIKeyConcurrencyBatch(redisCtx, apiKeyIDs)
	if err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: get api key concurrency batch failed: %v", err)
		return result, nil
	}
	for _, apiKeyID := range apiKeyIDs {
		result[apiKeyID] = counts[apiKeyID]
	}
	return result, nil
}

func zeroAPIKeyConcurrencyMap(apiKeyIDs []int64) map[int64]int {
	result := make(map[int64]int, len(apiKeyIDs))
	for _, apiKeyID := range apiKeyIDs {
		result[apiKeyID] = 0
	}
	return result
}

// ============================================
// Wait Queue Count Methods
// ============================================

// IncrementWaitCount attempts to increment the wait queue counter for a user.
// Returns true if successful, false if the wait queue is full.
// maxWait should be user.Concurrency + defaultExtraWaitSlots
func (s *ConcurrencyService) IncrementWaitCount(ctx context.Context, userID int64, maxWait int) (bool, error) {
	if s.cache == nil {
		// Redis not available, allow request
		return true, nil
	}

	result, err := s.cache.IncrementWaitCount(ctx, userID, maxWait)
	if err != nil {
		// On error, allow the request to proceed (fail open)
		logger.LegacyPrintf("service.concurrency", "Warning: increment wait count failed for user %d: %v", userID, err)
		return true, nil
	}
	return result, nil
}

// DecrementWaitCount decrements the wait queue counter for a user.
// Should be called when a request completes or exits the wait queue.
func (s *ConcurrencyService) DecrementWaitCount(ctx context.Context, userID int64) {
	if s.cache == nil {
		return
	}

	// Use background context to ensure decrement even if original context is cancelled
	bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.cache.DecrementWaitCount(bgCtx, userID); err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: decrement wait count failed for user %d: %v", userID, err)
	}
}

// IncrementAccountWaitCount increments the wait queue counter for an account.
//
// Deprecated: 网关排队请改用 AcquireAccountWaitCount。这个旧入口在计数器故障时放行，
// 却不告诉调用方"这次有没有真的计上数"，释放时无从知道该不该递减（见 AcquireAccountWaitCount
// 的说明）；它只为存量调用方与既有测试保留。
func (s *ConcurrencyService) IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error) {
	if s.cache == nil {
		return true, nil
	}

	result, err := s.cache.IncrementAccountWaitCount(ctx, accountID, maxWait)
	if err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: increment wait count failed for account %d: %v", accountID, err)
		return true, nil
	}
	return result, nil
}

// DecrementAccountWaitCount decrements the wait queue counter for an account.
func (s *ConcurrencyService) DecrementAccountWaitCount(ctx context.Context, accountID int64) {
	if s.cache == nil {
		return
	}

	bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.cache.DecrementAccountWaitCount(bgCtx, accountID); err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: decrement wait count failed for account %d: %v", accountID, err)
	}
}

// GetAccountWaitingCount gets current wait queue count for an account.
func (s *ConcurrencyService) GetAccountWaitingCount(ctx context.Context, accountID int64) (int, error) {
	if s.cache == nil {
		return 0, nil
	}
	return s.cache.GetAccountWaitingCount(ctx, accountID)
}

// AccountWaitCountRelease 释放一次排队计数。恒非 nil、可重复调用（只生效一次），
// 并且只递减这次真正递增过的计数器。
type AccountWaitCountRelease func()

// AcquireAccountWaitCount 递增账号级排队计数并返回对应的释放函数。
// 共享并发组的账号同时递增组级计数，并受同一 maxWait 约束：组级排队已满时回滚账号级计数，
// 返回 counted=false。
// 任何一级计数器故障都放行（counted=true），但释放只回滚真正成功的部分：递增失败后仍去
// 递减，会吃掉其它排队者的名额，让 MaxWaiting 多放行一个请求，直到队列排空才恢复。
// scope 为空或非共享作用域时只动账号级计数，与特性引入前一致。
func (s *ConcurrencyService) AcquireAccountWaitCount(ctx context.Context, accountID int64, scope string, maxWait int) (AccountWaitCountRelease, bool, error) {
	if s.cache == nil {
		return func() {}, true, nil
	}

	accountCounted, err := s.cache.IncrementAccountWaitCount(ctx, accountID, maxWait)
	if err != nil {
		logger.LegacyPrintf("service.concurrency", "Warning: increment wait count failed for account %d: %v", accountID, err)
		return func() {}, true, nil
	}
	if !accountCounted {
		return func() {}, false, nil
	}

	groupCounted := false
	if strings.HasPrefix(scope, "shared:") {
		sharedCounted, err := s.cache.IncrementSharedWaitCount(ctx, scope, maxWait)
		switch {
		case err != nil:
			logger.LegacyPrintf("service.concurrency", "Warning: increment shared wait count failed for %s: %v", scope, err)
		case !sharedCounted:
			s.DecrementAccountWaitCount(ctx, accountID)
			return func() {}, false, nil
		default:
			groupCounted = true
		}
	}
	return s.accountWaitCountRelease(accountID, scope, groupCounted), true, nil
}

// accountWaitCountRelease 用不随请求取消的独立上下文递减，客户端断开也不会漏减。
func (s *ConcurrencyService) accountWaitCountRelease(accountID int64, scope string, groupCounted bool) AccountWaitCountRelease {
	var once sync.Once
	return func() {
		once.Do(func() {
			s.DecrementAccountWaitCount(context.Background(), accountID)
			if !groupCounted {
				return
			}
			bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := s.cache.DecrementSharedWaitCount(bgCtx, scope); err != nil {
				logger.LegacyPrintf("service.concurrency", "Warning: decrement shared wait count failed for %s: %v", scope, err)
			}
		})
	}
}

// GetAccountWaitingCountForScope 按作用域返回排队数：共享组返回组级排队数，否则为账号级排队数。
func (s *ConcurrencyService) GetAccountWaitingCountForScope(ctx context.Context, accountID int64, scope string) (int, error) {
	if s.cache == nil {
		return 0, nil
	}
	if strings.HasPrefix(scope, "shared:") {
		return s.cache.GetSharedWaitingCount(ctx, scope)
	}
	return s.cache.GetAccountWaitingCount(ctx, accountID)
}

// CalculateMaxWait calculates the maximum wait queue size for a user
// maxWait = userConcurrency + defaultExtraWaitSlots
func CalculateMaxWait(userConcurrency int) int {
	if userConcurrency <= 0 {
		userConcurrency = 1
	}
	return userConcurrency + defaultExtraWaitSlots
}

// GetAccountsLoadBatch 批量获取账号负载信息。
func (s *ConcurrencyService) GetAccountsLoadBatch(ctx context.Context, accounts []AccountWithConcurrency) (map[int64]*AccountLoadInfo, error) {
	return s.getAccountsLoadBatch(ctx, accounts, true)
}

// GetAccountsLoadBatchScoped 按作用域批量获取账号负载信息。
// scopes[accountID] 形如 "account:{id}" 或 "shared:{group}"；同一共享组的多个账号
// 会映射到同一个 Redis 键，返回相同的共享计数。maxConcurrency 是 LoadRate 的分母，
// 按 scope 命中第一个非零值。与 legacy 路径一样经过短 TTL 缓存、singleflight 与独立的
// 超时上下文：gateway.scheduling.load_batch_cache_ttl_ms 对调度热路径同样生效。
func (s *ConcurrencyService) GetAccountsLoadBatchScoped(ctx context.Context, scopes map[int64]string, maxConcurrency map[int64]int) (map[int64]*AccountLoadInfo, error) {
	return s.getAccountsLoadBatchScoped(ctx, scopes, maxConcurrency, true)
}

// GetAccountsLoadBatchFresh 绕过极短 TTL 缓存，用于抢槽失败后的实时刷新兜底。
func (s *ConcurrencyService) GetAccountsLoadBatchFresh(ctx context.Context, accounts []AccountWithConcurrency) (map[int64]*AccountLoadInfo, error) {
	return s.getAccountsLoadBatch(ctx, accounts, false)
}

// getAccountsLoadBatchFreshScoped 是 GetAccountsLoadBatchScoped 的实时刷新变体：
// 抢槽失败后必须绕过 TTL 缓存读同一作用域键，否则共享计数可能滞后。
func (s *ConcurrencyService) getAccountsLoadBatchFreshScoped(ctx context.Context, scopes map[int64]string, maxConcurrency map[int64]int) (map[int64]*AccountLoadInfo, error) {
	return s.getAccountsLoadBatchScoped(ctx, scopes, maxConcurrency, false)
}

// dedupeScopedLoadRequests 按 scope 去重并按 scope 排序，使相同的请求集合得到稳定的缓存键。
// 同一 scope 带着不同上限只可能来自脏数据（写入口校验同组上限一致）：取最小的正数上限，
// 分母不随 map 遍历顺序抖动，缓存键才稳定；没有正数上限时保持 0。
func dedupeScopedLoadRequests(scopes map[int64]string, maxConcurrency map[int64]int) []ScopedConcurrencyRequest {
	unique := make(map[string]int, len(scopes))
	for accountID, scope := range scopes {
		limit := maxConcurrency[accountID]
		if current, ok := unique[scope]; !ok || (limit > 0 && (current <= 0 || limit < current)) {
			unique[scope] = limit
		}
	}
	reqs := make([]ScopedConcurrencyRequest, 0, len(unique))
	for scope, limit := range unique {
		reqs = append(reqs, ScopedConcurrencyRequest{Scope: scope, MaxConcurrency: limit})
	}
	sort.Slice(reqs, func(i, j int) bool { return reqs[i].Scope < reqs[j].Scope })
	return reqs
}

// scopedLoadBatchCacheKey 由去重排序后的请求集合派生缓存键；带 "scoped:" 前缀，
// 与 legacy 的 accountLoadBatchCacheKey 不会冲突。
func scopedLoadBatchCacheKey(reqs []ScopedConcurrencyRequest) string {
	hash := sha256.New()
	var buf [8]byte
	for _, req := range reqs {
		binary.LittleEndian.PutUint64(buf[:], uint64(req.MaxConcurrency))
		_, _ = hash.Write(buf[:])
		_, _ = hash.Write([]byte(req.Scope))
		_, _ = hash.Write([]byte{0})
	}
	return "scoped:" + strconv.Itoa(len(reqs)) + ":" + hex.EncodeToString(hash.Sum(nil))
}

func (s *ConcurrencyService) getAccountsLoadBatchScoped(ctx context.Context, scopes map[int64]string, maxConcurrency map[int64]int, allowCache bool) (map[int64]*AccountLoadInfo, error) {
	if len(scopes) == 0 || s.cache == nil {
		return map[int64]*AccountLoadInfo{}, nil
	}
	reqs := dedupeScopedLoadRequests(scopes, maxConcurrency)

	ttl := time.Duration(s.accountLoadCacheTTL.Load())
	if !allowCache || ttl <= 0 {
		scopedMap, err := s.fetchScopedLoadBatch(ctx, reqs)
		if err != nil {
			return nil, err
		}
		return expandScopedLoadMap(scopedMap, scopes), nil
	}

	// 缓存里只保存 scope 维度的结果：缓存键由作用域与上限派生，同组的两个请求
	// 候选子集可以不同，按账号回填必须在缓存外、用调用方自己的 scopes 完成。
	key := scopedLoadBatchCacheKey(reqs)
	if scopedMap, ok := s.getCachedScopedLoadBatch(key, time.Now()); ok {
		return expandScopedLoadMap(scopedMap, scopes), nil
	}

	value, err, _ := s.accountLoadGroup.Do(key, func() (any, error) {
		now := time.Now()
		if scopedMap, ok := s.getCachedScopedLoadBatch(key, now); ok {
			return scopedMap, nil
		}
		scopedMap, fetchErr := s.fetchScopedLoadBatch(ctx, reqs)
		if fetchErr != nil {
			return nil, fetchErr
		}
		cached := cloneScopedLoadMap(scopedMap)
		s.storeCachedScopedLoadBatch(key, cached, now.Add(ttl))
		return cached, nil
	})
	if err != nil {
		return nil, err
	}
	scopedMap, _ := value.(map[string]*AccountLoadInfo)
	if scopedMap == nil {
		return map[int64]*AccountLoadInfo{}, nil
	}
	return expandScopedLoadMap(scopedMap, scopes), nil
}

// fetchScopedLoadBatch 回源读取作用域负载：使用不随请求取消的独立上下文并限制超时。
func (s *ConcurrencyService) fetchScopedLoadBatch(ctx context.Context, reqs []ScopedConcurrencyRequest) (map[string]*AccountLoadInfo, error) {
	if len(reqs) == 0 {
		return map[string]*AccountLoadInfo{}, nil
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	redisCtx, cancel := context.WithTimeout(baseCtx, accountLoadBatchFetchTimeout)
	defer cancel()
	return s.cache.GetScopedLoadBatch(redisCtx, reqs)
}

// expandScopedLoadMap 把 scope 维度的负载按调用方的账号展开并回填 AccountID。
// 每个条目都是拷贝：缓存条目在调用方之间共享，不能被调用方修改。作用域读不到结果时按空负载处理。
func expandScopedLoadMap(scopedMap map[string]*AccountLoadInfo, scopes map[int64]string) map[int64]*AccountLoadInfo {
	loadMap := make(map[int64]*AccountLoadInfo, len(scopes))
	for accountID, scope := range scopes {
		if info, ok := scopedMap[scope]; ok && info != nil {
			copied := *info
			copied.AccountID = accountID
			loadMap[accountID] = &copied
		} else {
			loadMap[accountID] = &AccountLoadInfo{AccountID: accountID}
		}
	}
	return loadMap
}

func cloneScopedLoadMap(scopedMap map[string]*AccountLoadInfo) map[string]*AccountLoadInfo {
	clone := make(map[string]*AccountLoadInfo, len(scopedMap))
	for scope, loadInfo := range scopedMap {
		if loadInfo == nil {
			continue
		}
		copied := *loadInfo
		clone[scope] = &copied
	}
	return clone
}

func (s *ConcurrencyService) getAccountsLoadBatch(ctx context.Context, accounts []AccountWithConcurrency, allowCache bool) (map[int64]*AccountLoadInfo, error) {
	if len(accounts) == 0 {
		return map[int64]*AccountLoadInfo{}, nil
	}
	if s.cache == nil {
		return map[int64]*AccountLoadInfo{}, nil
	}

	ttl := time.Duration(s.accountLoadCacheTTL.Load())
	if !allowCache || ttl <= 0 {
		return s.fetchAccountsLoadBatch(ctx, accounts)
	}

	key := accountLoadBatchCacheKey(accounts)
	if cached, ok := s.getCachedAccountLoadBatch(key, time.Now()); ok {
		return cached, nil
	}

	value, err, _ := s.accountLoadGroup.Do(key, func() (any, error) {
		now := time.Now()
		if cached, ok := s.getCachedAccountLoadBatch(key, now); ok {
			return cached, nil
		}
		loadMap, fetchErr := s.fetchAccountsLoadBatch(ctx, accounts)
		if fetchErr != nil {
			return nil, fetchErr
		}
		cached := cloneAccountLoadMap(loadMap)
		s.storeCachedAccountLoadBatch(key, cached, now.Add(ttl))
		return cached, nil
	})
	if err != nil {
		return nil, err
	}
	loadMap, _ := value.(map[int64]*AccountLoadInfo)
	if loadMap == nil {
		return map[int64]*AccountLoadInfo{}, nil
	}
	return loadMap, nil
}

func (s *ConcurrencyService) fetchAccountsLoadBatch(ctx context.Context, accounts []AccountWithConcurrency) (map[int64]*AccountLoadInfo, error) {
	if s.cache == nil {
		return map[int64]*AccountLoadInfo{}, nil
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	redisCtx, cancel := context.WithTimeout(baseCtx, accountLoadBatchFetchTimeout)
	defer cancel()
	return s.cache.GetAccountsLoadBatch(redisCtx, accounts)
}

func (s *ConcurrencyService) getCachedAccountLoadBatch(key string, now time.Time) (map[int64]*AccountLoadInfo, bool) {
	cached, ok := s.peekCachedAccountLoadBatch(key, now)
	if !ok || cached.loadMap == nil {
		return nil, false
	}
	return cached.loadMap, true
}

// getCachedScopedLoadBatch 返回缓存的 scope 维度负载。条目在调用方之间共享，只能读。
func (s *ConcurrencyService) getCachedScopedLoadBatch(key string, now time.Time) (map[string]*AccountLoadInfo, bool) {
	cached, ok := s.peekCachedAccountLoadBatch(key, now)
	if !ok || cached.scopedMap == nil {
		return nil, false
	}
	return cached.scopedMap, true
}

func (s *ConcurrencyService) peekCachedAccountLoadBatch(key string, now time.Time) (cachedAccountLoadBatch, bool) {
	s.accountLoadCacheMu.RLock()
	cached, ok := s.accountLoadCache[key]
	s.accountLoadCacheMu.RUnlock()
	if !ok {
		return cachedAccountLoadBatch{}, false
	}
	if !now.Before(cached.expiresAt) {
		s.accountLoadCacheMu.Lock()
		if current, exists := s.accountLoadCache[key]; exists && !now.Before(current.expiresAt) {
			delete(s.accountLoadCache, key)
		}
		s.accountLoadCacheMu.Unlock()
		return cachedAccountLoadBatch{}, false
	}
	return cached, true
}

func (s *ConcurrencyService) storeCachedAccountLoadBatch(key string, loadMap map[int64]*AccountLoadInfo, expiresAt time.Time) {
	s.storeCachedAccountLoadBatchEntry(key, cachedAccountLoadBatch{loadMap: loadMap, expiresAt: expiresAt})
}

func (s *ConcurrencyService) storeCachedScopedLoadBatch(key string, scopedMap map[string]*AccountLoadInfo, expiresAt time.Time) {
	s.storeCachedAccountLoadBatchEntry(key, cachedAccountLoadBatch{scopedMap: scopedMap, expiresAt: expiresAt})
}

func (s *ConcurrencyService) storeCachedAccountLoadBatchEntry(key string, entry cachedAccountLoadBatch) {
	s.accountLoadCacheMu.Lock()
	if s.accountLoadCache == nil {
		s.accountLoadCache = make(map[string]cachedAccountLoadBatch)
	}
	if len(s.accountLoadCache) >= maxAccountLoadBatchCacheEntries {
		now := time.Now()
		for cacheKey, cached := range s.accountLoadCache {
			if !now.Before(cached.expiresAt) {
				delete(s.accountLoadCache, cacheKey)
			}
		}
		for len(s.accountLoadCache) >= maxAccountLoadBatchCacheEntries {
			for cacheKey := range s.accountLoadCache {
				delete(s.accountLoadCache, cacheKey)
				break
			}
		}
	}
	s.accountLoadCache[key] = entry
	s.accountLoadCacheMu.Unlock()
}

func accountLoadBatchCacheKey(accounts []AccountWithConcurrency) string {
	hash := sha256.New()
	var buf [16]byte
	for _, account := range accounts {
		binary.LittleEndian.PutUint64(buf[:8], uint64(account.ID))
		binary.LittleEndian.PutUint64(buf[8:], uint64(int64(account.MaxConcurrency)))
		_, _ = hash.Write(buf[:])
	}
	sum := hash.Sum(nil)
	return strconv.Itoa(len(accounts)) + ":" + hex.EncodeToString(sum)
}

func cloneAccountLoadMap(loadMap map[int64]*AccountLoadInfo) map[int64]*AccountLoadInfo {
	if len(loadMap) == 0 {
		return map[int64]*AccountLoadInfo{}
	}
	clone := make(map[int64]*AccountLoadInfo, len(loadMap))
	for accountID, loadInfo := range loadMap {
		if loadInfo == nil {
			clone[accountID] = nil
			continue
		}
		copied := *loadInfo
		clone[accountID] = &copied
	}
	return clone
}

// GetUsersLoadBatch returns load info for multiple users.
func (s *ConcurrencyService) GetUsersLoadBatch(ctx context.Context, users []UserWithConcurrency) (map[int64]*UserLoadInfo, error) {
	if s.cache == nil {
		return map[int64]*UserLoadInfo{}, nil
	}
	return s.cache.GetUsersLoadBatch(ctx, users)
}

// CleanupExpiredAccountSlots removes expired slots for one account (background task).
func (s *ConcurrencyService) CleanupExpiredAccountSlots(ctx context.Context, accountID int64) error {
	if s.cache == nil {
		return nil
	}
	return s.cache.CleanupExpiredAccountSlots(ctx, accountID)
}

// StartSlotCleanupWorker starts a background cleanup worker for expired account slots.
func (s *ConcurrencyService) StartSlotCleanupWorker(_ AccountRepository, interval time.Duration) {
	if s == nil || s.cache == nil || interval <= 0 {
		return
	}

	runCleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := s.cache.CleanupExpiredAccountSlotKeys(cleanupCtx)
		cancel()
		if err != nil {
			logger.LegacyPrintf("service.concurrency", "Warning: cleanup expired account slots failed: %v", err)
			return
		}
	}

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		runCleanup()
		for range ticker.C {
			runCleanup()
		}
	}()
}

// GetAccountConcurrencyBatch gets current concurrency counts for multiple accounts.
// Uses a detached context with timeout to prevent HTTP request cancellation from
// causing the entire batch to fail (which would show all concurrency as 0).
func (s *ConcurrencyService) GetAccountConcurrencyBatch(ctx context.Context, accountIDs []int64) (map[int64]int, error) {
	if len(accountIDs) == 0 {
		return map[int64]int{}, nil
	}
	if s.cache == nil {
		result := make(map[int64]int, len(accountIDs))
		for _, accountID := range accountIDs {
			result[accountID] = 0
		}
		return result, nil
	}

	// Use a detached context so that a cancelled HTTP request doesn't cause
	// the Redis pipeline to fail and return all-zero concurrency counts.
	redisCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	return s.cache.GetAccountConcurrencyBatch(redisCtx, accountIDs)
}

// GetScopedConcurrencyBatch 批量获取作用域的当前占用（槽位 + Live 租约），管理端列表展示用。
// scopes[accountID] = "account:{id}" 或 "shared:{group}"；同组账号返回相同的共享计数。
func (s *ConcurrencyService) GetScopedConcurrencyBatch(ctx context.Context, scopes map[int64]string) (map[int64]int, error) {
	if len(scopes) == 0 {
		return map[int64]int{}, nil
	}
	if s.cache == nil {
		result := make(map[int64]int, len(scopes))
		for accountID := range scopes {
			result[accountID] = 0
		}
		return result, nil
	}

	redisCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	return s.cache.GetScopedConcurrencyBatch(redisCtx, scopes)
}
