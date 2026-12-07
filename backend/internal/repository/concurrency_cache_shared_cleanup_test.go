//go:build unit

package repository

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// pipelineCountHook 统计一次清理里 Pipeline 的执行次数。
type pipelineCountHook struct {
	pipelines atomic.Int64
}

func (h *pipelineCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *pipelineCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }

func (h *pipelineCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.pipelines.Add(1)
		return next(ctx, cmds)
	}
}

// 共享组索引的周期清理与账号/用户索引一样分块 Pipeline 读取：每个过期组一次往返的话，
// 组多的时候会耗尽清理任务的时间预算，同一批最老的 member 每轮被重试却永远处理不完。
func TestConcurrencyCache_SharedIndexReconcileUsesChunkedPipeline(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	hook := &pipelineCountHook{}
	rdb.AddHook(hook)
	cache := NewConcurrencyCache(rdb, 15, 900).(*concurrencyCache)
	ctx := context.Background()

	const groups = activeIndexCleanupBatchSize
	for i := 0; i < groups; i++ {
		cache.touchSharedActiveIndexAt(ctx, fmt.Sprintf("pool-%04d", i), time.Now().Unix()-10)
	}
	// 预热阶段（含 go-redis 客户端自身的一次性维护）不计入，只统计这一次清理。
	hook.pipelines.Store(0)
	require.NoError(t, cache.CleanupExpiredAccountSlotKeys(ctx))

	wantPipelines := (groups + activeIndexPipelineChunkSize - 1) / activeIndexPipelineChunkSize
	require.Equal(t, int64(wantPipelines), hook.pipelines.Load(),
		"按 500 一组分块读取，而不是每个组一次往返")

	require.Equal(t, int64(0), rdb.ZCard(ctx, sharedActiveIndexKey).Val(), "没有负载的过期 member 全部移除")
}
