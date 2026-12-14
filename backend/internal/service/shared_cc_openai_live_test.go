//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

type sharedCCLiveAcquireCall struct {
	accountID             int64
	maxAccountConcurrency int
	userID                int64
	userMaxConcurrency    int
	apiKeyID              int64
	leaseID               string
	replaceRegularSlot    bool
	slotScope             string
}

type sharedCCLiveLeaseCall struct {
	accountID int64
	userID    int64
	apiKeyID  int64
	leaseID   string
	slotScope string
}

type sharedCCRecordingLiveConcurrencyCache struct {
	schedulerTestConcurrencyCache
	mu           sync.Mutex
	acquireCalls []sharedCCLiveAcquireCall
	refreshCalls []sharedCCLiveLeaseCall
	releaseCalls []sharedCCLiveLeaseCall
}

func (c *sharedCCRecordingLiveConcurrencyCache) AcquireLiveLease(
	_ context.Context,
	accountID int64,
	maxAccountConcurrency int,
	userID int64,
	userMaxConcurrency int,
	apiKeyID int64,
	leaseID string,
	replaceRegularSlot bool,
	slotScope string,
) (bool, error) {
	c.mu.Lock()
	c.acquireCalls = append(c.acquireCalls, sharedCCLiveAcquireCall{
		accountID:             accountID,
		maxAccountConcurrency: maxAccountConcurrency,
		userID:                userID,
		userMaxConcurrency:    userMaxConcurrency,
		apiKeyID:              apiKeyID,
		leaseID:               leaseID,
		replaceRegularSlot:    replaceRegularSlot,
		slotScope:             slotScope,
	})
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCRecordingLiveConcurrencyCache) RefreshLiveLease(
	_ context.Context,
	accountID int64,
	userID int64,
	apiKeyID int64,
	leaseID string,
	slotScope string,
) (bool, error) {
	c.mu.Lock()
	c.refreshCalls = append(c.refreshCalls, sharedCCLiveLeaseCall{
		accountID: accountID,
		userID:    userID,
		apiKeyID:  apiKeyID,
		leaseID:   leaseID,
		slotScope: slotScope,
	})
	c.mu.Unlock()
	return true, nil
}

func (c *sharedCCRecordingLiveConcurrencyCache) ReleaseLiveLease(
	_ context.Context,
	accountID int64,
	userID int64,
	apiKeyID int64,
	leaseID string,
	slotScope string,
) error {
	c.mu.Lock()
	c.releaseCalls = append(c.releaseCalls, sharedCCLiveLeaseCall{
		accountID: accountID,
		userID:    userID,
		apiKeyID:  apiKeyID,
		leaseID:   leaseID,
		slotScope: slotScope,
	})
	c.mu.Unlock()
	return nil
}

type sharedCCLiveStore struct {
	schedulerTestGatewayCache
	mu           sync.Mutex
	record       *LiveCallRecord
	saveErr      error
	saveCalls    int
	observerDone chan struct{}
	observerOnce sync.Once
}

func newSharedCCLiveStore(saveErr error) *sharedCCLiveStore {
	return &sharedCCLiveStore{
		saveErr:      saveErr,
		observerDone: make(chan struct{}),
	}
}

func (s *sharedCCLiveStore) SaveLiveCall(_ context.Context, record *LiveCallRecord, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	if s.saveErr != nil {
		return s.saveErr
	}
	copied := *record
	s.record = &copied
	return nil
}

func (s *sharedCCLiveStore) GetLiveCall(_ context.Context, callHash string) (*LiveCallRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.record == nil || s.record.CallHash != callHash {
		return nil, ErrLiveCallNotFound
	}
	copied := *s.record
	return &copied, nil
}

func (s *sharedCCLiveStore) ClaimLiveController(_ context.Context, _, _, _ string) (bool, error) {
	// 返回 false 让 CreateLiveCall 异步拉起的 observeLiveCall 立刻退出，
	// 避免后台协程与测试显式触发的 refreshLiveLease / finalizeLiveCall 竞争。
	s.observerOnce.Do(func() { close(s.observerDone) })
	return false, nil
}

func (s *sharedCCLiveStore) ReleaseLiveController(_ context.Context, _, _ string) (bool, error) {
	return true, nil
}

func (s *sharedCCLiveStore) GetLiveController(_ context.Context, callHash string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.record == nil || s.record.CallHash != callHash {
		return "", ErrLiveCallNotFound
	}
	return s.record.Controller, nil
}

func (s *sharedCCLiveStore) MarkLiveCallClosed(_ context.Context, callHash string, _ time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.record == nil || s.record.CallHash != callHash || s.record.Controller == LiveControllerClosed {
		return false, nil
	}
	s.record.Controller = LiveControllerClosed
	return true, nil
}

type sharedCCLiveHTTPUpstreamStub struct {
	statusCode int
	location   string
	body       string
}

func (s *sharedCCLiveHTTPUpstreamStub) Do(
	request *http.Request,
	_ string,
	_ int64,
	_ int,
) (*http.Response, error) {
	_, _ = io.ReadAll(request.Body)
	header := http.Header{}
	if s.location != "" {
		header.Set("Location", s.location)
	}
	return &http.Response{
		StatusCode: s.statusCode,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(s.body)),
	}, nil
}

func (s *sharedCCLiveHTTPUpstreamStub) DoWithTLS(
	request *http.Request,
	proxyURL string,
	accountID int64,
	accountConcurrency int,
	_ *tlsfingerprint.Profile,
) (*http.Response, error) {
	return s.Do(request, proxyURL, accountID, accountConcurrency)
}

func newSharedCCLiveTestService(
	t *testing.T,
	upstream *sharedCCLiveHTTPUpstreamStub,
	store *sharedCCLiveStore,
) (*OpenAIGatewayService, *sharedCCRecordingLiveConcurrencyCache) {
	t.Helper()
	account := Account{
		ID:          7,
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 10,
		Credentials: map[string]any{
			"access_token":       "test-access-token",
			"chatgpt_account_id": "acct_shared_live",
		},
		Extra: map[string]any{
			"shared_concurrency_group": "pool-a",
			"shared_concurrency_limit": 2,
		},
	}
	liveCache := &sharedCCRecordingLiveConcurrencyCache{}
	cfg := &config.Config{}
	svc := &OpenAIGatewayService{
		accountRepo:           schedulerTestOpenAIAccountRepo{accounts: []Account{account}},
		cache:                 store,
		cfg:                   cfg,
		concurrencyService:    NewConcurrencyService(liveCache),
		httpUpstream:          upstream,
		liveAttestation:       liveAttestationStub{header: `{"v":1,"s":0,"t":"v1.shared"}`},
		liveAttestationCipher: newLiveAttestationCipher(&config.Config{JWT: config.JWTConfig{Secret: "shared-cc-live-secret"}}),
	}
	return svc, liveCache
}

// 共享并发账号的 Live 完整生命周期：
//   - CreateLiveCall 以组上限（SlotMaxConcurrency=2，而非账号 Concurrency=10）和组作用域
//     （shared:pool-a）申请 Live 租约，并把 AccountSlotScope 持久化到 LiveCallRecord；
//   - refreshLiveLease 与 finalizeLiveCall 均沿用记录里的 AccountSlotScope 续租和释放。
func TestOpenAILive_SharedConcurrencyLifecycleUsesGroupScopeAndLimit(t *testing.T) {
	groupID := int64(44)
	store := newSharedCCLiveStore(nil)
	upstream := &sharedCCLiveHTTPUpstreamStub{
		statusCode: http.StatusOK,
		location:   "/backend-api/codex/call_shared_ok",
		body:       "v=0\r\n",
	}
	svc, liveCache := newSharedCCLiveTestService(t, upstream, store)

	created, err := svc.CreateLiveCall(context.Background(), &LiveCallRequest{
		SDP:     "v=offer\r\n",
		Session: json.RawMessage(`{"model":"gpt-live"}`),
	}, LiveCallIdentity{
		APIKeyID: 200,
		UserID:   100,
		GroupID:  &groupID,
	}, 5)
	require.NoError(t, err)
	require.Equal(t, "call_shared_ok", created.CallID)

	select {
	case <-store.observerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("observeLiveCall 未在超时内退出")
	}

	liveCache.mu.Lock()
	require.Len(t, liveCache.acquireCalls, 1)
	acq := liveCache.acquireCalls[0]
	liveCache.mu.Unlock()
	require.Equal(t, int64(7), acq.accountID)
	require.Equal(t, 2, acq.maxAccountConcurrency, "应传共享组上限 SlotMaxConcurrency 而非账号自身 Concurrency")
	require.Equal(t, "shared:pool-a", acq.slotScope, "应传共享组作用域 shared:pool-a")
	require.True(t, acq.replaceRegularSlot)

	store.mu.Lock()
	saved := store.record
	store.mu.Unlock()
	require.NotNil(t, saved)
	require.Equal(t, "shared:pool-a", saved.AccountSlotScope, "LiveCallRecord 必须持久化 AccountSlotScope")
	require.Equal(t, acq.leaseID, saved.LeaseID)

	require.True(t, svc.refreshLiveLease(saved))
	liveCache.mu.Lock()
	require.Len(t, liveCache.refreshCalls, 1)
	ref := liveCache.refreshCalls[0]
	liveCache.mu.Unlock()
	require.Equal(t, "shared:pool-a", ref.slotScope, "续租必须携带共享组作用域")
	require.Equal(t, acq.leaseID, ref.leaseID)

	svc.finalizeLiveCall(saved)
	liveCache.mu.Lock()
	require.Len(t, liveCache.releaseCalls, 1)
	rel := liveCache.releaseCalls[0]
	liveCache.mu.Unlock()
	require.Equal(t, "shared:pool-a", rel.slotScope, "结单释放必须携带共享组作用域")
	require.Equal(t, acq.leaseID, rel.leaseID)
}

// 上游创建失败与持久化映射失败两条回滚路径：都必须用同一个 shared:pool-a 作用域释放已申请的 Live 租约。
func TestOpenAILive_SharedConcurrencyRollbackReleasesWithGroupScope(t *testing.T) {
	groupID := int64(44)
	identity := LiveCallIdentity{APIKeyID: 200, UserID: 100, GroupID: &groupID}
	req := &LiveCallRequest{
		SDP:     "v=offer\r\n",
		Session: json.RawMessage(`{"model":"gpt-live"}`),
	}

	t.Run("上游创建返回非 failover 错误时按共享组作用域回滚", func(t *testing.T) {
		store := newSharedCCLiveStore(nil)
		upstream := &sharedCCLiveHTTPUpstreamStub{
			statusCode: http.StatusBadRequest,
			body:       `{"error":{"message":"invalid session"}}`,
		}
		svc, liveCache := newSharedCCLiveTestService(t, upstream, store)

		_, err := svc.CreateLiveCall(context.Background(), req, identity, 5)
		require.Error(t, err)

		liveCache.mu.Lock()
		require.Len(t, liveCache.acquireCalls, 1)
		require.Len(t, liveCache.releaseCalls, 1)
		acq := liveCache.acquireCalls[0]
		rel := liveCache.releaseCalls[0]
		liveCache.mu.Unlock()

		require.Equal(t, 2, acq.maxAccountConcurrency)
		require.Equal(t, "shared:pool-a", acq.slotScope)
		require.Equal(t, "shared:pool-a", rel.slotScope, "上游建连失败回滚必须传共享组作用域")
		require.Equal(t, acq.leaseID, rel.leaseID)
		require.Equal(t, 0, store.saveCalls)
	})

	t.Run("SaveLiveCall 失败时按共享组作用域回滚", func(t *testing.T) {
		store := newSharedCCLiveStore(errors.New("redis down"))
		upstream := &sharedCCLiveHTTPUpstreamStub{
			statusCode: http.StatusOK,
			location:   "/backend-api/codex/call_save_fail",
			body:       "v=0\r\n",
		}
		svc, liveCache := newSharedCCLiveTestService(t, upstream, store)

		_, err := svc.CreateLiveCall(context.Background(), req, identity, 5)
		require.Error(t, err)
		require.Contains(t, err.Error(), "save live call mapping")

		liveCache.mu.Lock()
		require.Len(t, liveCache.acquireCalls, 1)
		require.Len(t, liveCache.releaseCalls, 1)
		acq := liveCache.acquireCalls[0]
		rel := liveCache.releaseCalls[0]
		liveCache.mu.Unlock()

		require.Equal(t, 2, acq.maxAccountConcurrency)
		require.Equal(t, "shared:pool-a", acq.slotScope)
		require.Equal(t, "shared:pool-a", rel.slotScope, "保存记录失败回滚必须传共享组作用域")
		require.Equal(t, acq.leaseID, rel.leaseID)
		require.Equal(t, 1, store.saveCalls)
	})
}
