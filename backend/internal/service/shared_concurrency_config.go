package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// sharedConcurrencyMaxLimit 是共享并发上限的取值上限（与账号并发一致）。
const sharedConcurrencyMaxLimit = 10000

// sharedConcurrencyGroupNamePattern 限定共享并发组名：它会成为 Redis 槽位键
// concurrency:shared:{group} 的后缀和日志字段，只允许字母、数字、下划线、点、短横线，
// 且以字母或数字开头，最长 64 个字符。
var sharedConcurrencyGroupNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

// SanitizeSharedConcurrencyExtra 规范化并校验 extra 中的共享并发字段（原地修改）：
//
//   - 未携带 shared_concurrency_group：未同时携带 shared_concurrency_limit 时不改动；
//     若单独携带 shared_concurrency_limit 则返回 400（防止 JSONB 合并写入绕过范围与同组一致性校验）；
//   - 组名为空白字符串：视为显式关闭，保留 "" 作为清除标记，由存储层删除两个键
//     （合并写入的路径若在这里把键删掉，关闭意图就永远到不了数据库）；
//   - 组名非空：必须满足字符集要求，并携带 1..10000 的整数上限，否则返回 400。
//
// 所有接收 extra 的写入入口（创建、更新、批量更新、重新授权的增量合并）都应先调用它。
func SanitizeSharedConcurrencyExtra(extra map[string]any) error {
	if extra == nil {
		return nil
	}
	raw, ok := extra[sharedConcurrencyExtraGroup]
	if !ok {
		if _, hasLimit := extra[sharedConcurrencyExtraLimit]; hasLimit {
			return infraerrors.BadRequest("INVALID_SHARED_CONCURRENCY_LIMIT",
				"shared_concurrency_limit cannot be set without shared_concurrency_group")
		}
		return nil
	}
	group, isString := raw.(string)
	if !isString {
		return infraerrors.BadRequest("INVALID_SHARED_CONCURRENCY_GROUP", "shared_concurrency_group must be a string")
	}
	group = strings.TrimSpace(group)
	if group == "" {
		extra[sharedConcurrencyExtraGroup] = ""
		delete(extra, sharedConcurrencyExtraLimit)
		return nil
	}
	if !sharedConcurrencyGroupNamePattern.MatchString(group) {
		return infraerrors.BadRequest("INVALID_SHARED_CONCURRENCY_GROUP",
			"shared_concurrency_group must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
	}
	limitRaw, hasLimit := extra[sharedConcurrencyExtraLimit]
	if !hasLimit {
		return infraerrors.BadRequest("INVALID_SHARED_CONCURRENCY_LIMIT",
			"shared_concurrency_limit is required when shared_concurrency_group is set")
	}
	limit, ok := parseSharedConcurrencyLimit(limitRaw)
	if !ok {
		return infraerrors.BadRequest("INVALID_SHARED_CONCURRENCY_LIMIT",
			"shared_concurrency_limit must be an integer between 1 and 10000")
	}
	extra[sharedConcurrencyExtraGroup] = group
	extra[sharedConcurrencyExtraLimit] = limit
	return nil
}

// SharedConcurrencyClearRequested 表示这次 extra 更新要求关闭共享并发：
// shared_concurrency_group 显式为空字符串。
func SharedConcurrencyClearRequested(extra map[string]any) bool {
	group, ok := extra[sharedConcurrencyExtraGroup].(string)
	return ok && strings.TrimSpace(group) == ""
}

// IsSharedConcurrencyConfigEnabled 表示 extra 启用了共享并发（组名非空且上限为正数）。
func IsSharedConcurrencyConfigEnabled(extra map[string]any) bool {
	group, _ := extra[sharedConcurrencyExtraGroup].(string)
	return strings.TrimSpace(group) != "" && parseExtraInt(extra[sharedConcurrencyExtraLimit]) > 0
}

// parseSharedConcurrencyLimit 解析共享并发上限，只接受 1..10000 的整数。
func parseSharedConcurrencyLimit(value any) (int, bool) {
	var limit int
	switch v := value.(type) {
	case int:
		limit = v
	case int64:
		limit = int(v)
	case float64:
		// JSON 解码出的整数是 float64；带小数的上限是调用方错误，不做截断。
		if v != math.Trunc(v) {
			return 0, false
		}
		limit = int(v)
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return 0, false
		}
		limit = int(n)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return 0, false
		}
		limit = n
	default:
		return 0, false
	}
	if limit < 1 || limit > sharedConcurrencyMaxLimit {
		return 0, false
	}
	return limit, true
}

// SharedConcurrencyGroupMember 是同组账号的摘要；Limit 为 0 表示该账号尚未启用共享并发。
type SharedConcurrencyGroupMember struct {
	ID    int64
	Name  string
	Limit int
}

// SharedConcurrencyGroupLookup 由账号仓库可选提供：按共享并发组反查账号，
// 用于校验同组上限一致。以可选接口的形式提供，避免扩大 AccountRepository。
type SharedConcurrencyGroupLookup interface {
	LookupSharedConcurrencyGroup(ctx context.Context, group string, excludeAccountIDs []int64) ([]SharedConcurrencyGroupMember, error)
}

// validateSharedConcurrencyGroupLimit 校验启用共享并发的账号与同组其它账号使用同一个上限：
// 抢槽脚本用的是发起请求的那个账号的 limit，上限不一致时组上限会变成成员中的最大值。
// excludeAccountIDs 内的账号不参与比较（单账号更新排除自身，批量更新排除全部目标）。
// 仓库不支持反查时跳过校验。
func validateSharedConcurrencyGroupLimit(ctx context.Context, repo AccountRepository, excludeAccountIDs []int64, extra map[string]any) error {
	lookup, ok := repo.(SharedConcurrencyGroupLookup)
	if !ok || !IsSharedConcurrencyConfigEnabled(extra) {
		return nil
	}
	group, _ := extra[sharedConcurrencyExtraGroup].(string)
	limit, ok := parseSharedConcurrencyLimit(extra[sharedConcurrencyExtraLimit])
	if !ok {
		return nil
	}
	members, err := lookup.LookupSharedConcurrencyGroup(ctx, group, excludeAccountIDs)
	if err != nil {
		return err
	}
	excluded := make(map[int64]struct{}, len(excludeAccountIDs))
	for _, id := range excludeAccountIDs {
		excluded[id] = struct{}{}
	}
	for _, member := range members {
		if _, skip := excluded[member.ID]; skip {
			continue
		}
		if member.Limit > 0 && member.Limit != limit {
			return infraerrors.BadRequest("INCONSISTENT_SHARED_CONCURRENCY_LIMIT", fmt.Sprintf(
				"shared concurrency group %q already uses limit %d on account %q (id %d); all accounts in a group must share the same limit",
				group, member.Limit, member.Name, member.ID))
		}
	}
	return nil
}
