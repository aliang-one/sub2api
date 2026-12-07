//go:build unit

package admin

import (
	"context"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/stretchr/testify/require"
)

type sharedCCScopedLoadRecorder struct {
	testutil.StubConcurrencyCache
	mu   sync.Mutex
	reqs []service.ScopedConcurrencyRequest
}

func (c *sharedCCScopedLoadRecorder) GetScopedLoadBatch(_ context.Context, reqs []service.ScopedConcurrencyRequest) (map[string]*service.AccountLoadInfo, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, reqs...)
	c.mu.Unlock()
	out := make(map[string]*service.AccountLoadInfo, len(reqs))
	for _, req := range reqs {
		out[req.Scope] = &service.AccountLoadInfo{}
	}
	return out, nil
}

// 调度分数预览的负载读取必须按槽位作用域进行：共享组账号读组键（同组只发一次请求），
// 分母用 EffectiveLoadFactor（共享账号即组上限），否则共享账号在预览里恒为 0 负载。
func TestFetchOpenAIAccountLoadMap_ReadsThroughSlotScopes(t *testing.T) {
	cache := &sharedCCScopedLoadRecorder{}
	h := &AccountHandler{concurrencyService: service.NewConcurrencyService(cache)}
	shared := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3}
	accounts := []*service.Account{
		{ID: 1, Concurrency: 10},
		{ID: 2, Concurrency: 1, Extra: shared},
		{ID: 3, Concurrency: 1, Extra: shared},
		{ID: 2, Concurrency: 1, Extra: shared}, // 重复账号只查一次
	}

	loadMap := h.fetchOpenAIAccountLoadMap(context.Background(), accounts)

	require.ElementsMatch(t, []service.ScopedConcurrencyRequest{
		{Scope: "account:1", MaxConcurrency: 10},
		{Scope: "shared:pool-a", MaxConcurrency: 3},
	}, cache.reqs)
	require.Len(t, loadMap, 3)
	require.Contains(t, loadMap, int64(3))
}
