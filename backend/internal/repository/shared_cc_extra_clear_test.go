//go:build unit

package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// 账号仓库可选提供「按共享并发组反查账号」，服务层据此校验同组上限一致。
var _ service.SharedConcurrencyGroupLookup = (*accountRepository)(nil)

// JSONB key 级合并的写入路径（UpdateExtra / BulkUpdate）无法靠「删掉键」来表达关闭：
// 清除标记本身不能进入合并载荷，而要在合并之后用 `-` 把两个键从库里删掉。
func TestStripSharedConcurrencyClearMarker(t *testing.T) {
	updates := map[string]any{"shared_concurrency_group": "", "base_rpm": 3}
	require.True(t, stripSharedConcurrencyClearMarker(updates), "空字符串是清除标记")
	require.Equal(t, map[string]any{"base_rpm": 3}, updates, "标记不能进入合并载荷")

	enabled := map[string]any{"shared_concurrency_group": "pool-a", "shared_concurrency_limit": 3}
	require.False(t, stripSharedConcurrencyClearMarker(enabled))
	require.Len(t, enabled, 2, "启用共享并发的更新保持不变")

	untouched := map[string]any{"base_rpm": 1}
	require.False(t, stripSharedConcurrencyClearMarker(untouched))
	require.Equal(t, map[string]any{"base_rpm": 1}, untouched)
}

func TestWithSharedConcurrencyClear(t *testing.T) {
	base := "COALESCE(extra, '{}'::jsonb) || $1::jsonb"
	require.Equal(t, base, withSharedConcurrencyClear(base, false))
	require.Equal(t,
		"("+base+") - 'shared_concurrency_group' - 'shared_concurrency_limit'",
		withSharedConcurrencyClear(base, true),
		"清除要作用在合并之后的表达式上，才能删掉库里已有的两个键")
}
