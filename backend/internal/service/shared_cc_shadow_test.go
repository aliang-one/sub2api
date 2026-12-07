//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// 影子账号沿用「省略即继承母账号」的语义（代理、分组、并发都继承）。母账号启用共享并发时，
// 影子也必须进入同一个共享组：两者打的是同一份上游额度，影子若落在组外就会用母账号那个
// 在共享模式下已经不生效的按账号并发，凭空多出一份容量。
func TestCreateShadow_InheritsParentSharedConcurrency(t *testing.T) {
	repo := newSparkShadowRepoStub()
	svc := &adminServiceImpl{accountRepo: repo}
	parent := &Account{
		Name:        "parent",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Concurrency: 4,
		Credentials: map[string]any{"access_token": "token"},
		Extra: map[string]any{
			"shared_concurrency_group": "pool-a",
			"shared_concurrency_limit": 6,
		},
	}
	require.NoError(t, repo.Create(context.Background(), parent))

	shadow, err := svc.CreateShadow(context.Background(), parent.ID, ShadowOptions{Name: "shadow"})
	require.NoError(t, err)
	require.Equal(t, "pool-a", shadow.SharedConcurrencyGroup())
	require.Equal(t, 6, shadow.SharedConcurrencyLimit())
	require.Equal(t, "shared:pool-a", shadow.SlotScope(), "影子与母账号抢同一个共享键")
	require.Equal(t, 6, shadow.SlotMaxConcurrency())
}

func TestCreateShadow_ParentWithoutSharedConcurrencyStaysIndependent(t *testing.T) {
	repo := newSparkShadowRepoStub()
	svc := &adminServiceImpl{accountRepo: repo}
	parent := &Account{
		Name:        "parent",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Concurrency: 4,
		Credentials: map[string]any{"access_token": "token"},
	}
	require.NoError(t, repo.Create(context.Background(), parent))

	shadow, err := svc.CreateShadow(context.Background(), parent.ID, ShadowOptions{Name: "shadow"})
	require.NoError(t, err)
	require.False(t, shadow.IsSharedConcurrencyEnabled())
	require.NotContains(t, shadow.Extra, "shared_concurrency_group")
}
