//go:build unit

package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// 上游连接池（http.Transport 的 MaxConnsPerHost 等）按账号维度构建。共享并发模式下请求
// 持有的是组槽位，连接池必须以组上限为界；否则组的实际在途请求被卡在
// min(组上限, Σ账号并发)，而阻塞在连接池里的请求还会白占组槽位。
func TestAccount_TransportConcurrency_FollowsSlotCap(t *testing.T) {
	t.Run("共享账号-以组上限构建连接池，而非自身并发", func(t *testing.T) {
		account := &Account{ID: 1, Concurrency: 1, Extra: map[string]any{
			"shared_concurrency_group": "pool-a",
			"shared_concurrency_limit": 5,
		}}
		require.Equal(t, 5, account.TransportConcurrency())
	})

	t.Run("共享配置不完整-退回自身并发", func(t *testing.T) {
		account := &Account{ID: 2, Concurrency: 2, Extra: map[string]any{"shared_concurrency_group": "pool-a"}}
		require.Equal(t, 2, account.TransportConcurrency())
	})

	t.Run("独立账号-保持自身并发", func(t *testing.T) {
		require.Equal(t, 7, (&Account{ID: 3, Concurrency: 7}).TransportConcurrency())
	})

	t.Run("独立账号-无上限保持 0", func(t *testing.T) {
		require.Equal(t, 0, (&Account{ID: 4, Concurrency: 0}).TransportConcurrency())
	})

	t.Run("nil 账号安全", func(t *testing.T) {
		var account *Account
		require.Equal(t, 0, account.TransportConcurrency())
	})
}
