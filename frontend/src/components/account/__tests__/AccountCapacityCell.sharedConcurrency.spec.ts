import { describe, expect, it, vi } from 'vitest'
import { mount } from '@vue/test-utils'
import AccountCapacityCell from '../AccountCapacityCell.vue'

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string, params?: Record<string, unknown>) =>
        params ? `${key}|${JSON.stringify(params)}` : key
    })
  }
})

function buildAccount(extra: Record<string, unknown>) {
  return {
    id: 1,
    platform: 'anthropic',
    type: 'oauth',
    concurrency: 7,
    current_concurrency: 3,
    extra,
    credentials: {},
    proxy_id: null,
    priority: 1,
    status: 'active',
    schedulable: true,
    auto_pause_on_expired: false,
    created_at: '',
    updated_at: '',
    expires_at: null,
    rate_limited_at: null,
    rate_limit_reset_at: null,
    overload_until: null,
    temp_unschedulable_until: null,
    temp_unschedulable_reason: null,
    error_message: null,
    last_used_at: null,
    session_window_start: null,
    session_window_end: null,
    session_window_status: null,
  } as any
}

function mountCell(extra: Record<string, unknown>) {
  return mount(AccountCapacityCell, {
    props: { account: buildAccount(extra) },
    global: {
      stubs: {
        QuotaBadge: true
      }
    }
  })
}

describe('AccountCapacityCell shared concurrency badge', () => {
  it.each([
    ['a number', 5],
    ['a numeric string', '5'],
  ])('shows the shared limit and group tooltip when extra stores the limit as %s', (_label, limit) => {
    const wrapper = mountCell({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: limit })

    const badge = wrapper.get('span[title]')
    expect(badge.attributes('title')).toBe(
      'admin.accounts.sharedConcurrency.badgeTooltip|{"group":"pool-a"}'
    )
    expect(badge.text()).toContain('3')
    expect(badge.text()).toContain('/5')
    wrapper.unmount()
  })

  it('falls back to the per-account limit without a tooltip when shared concurrency is off', () => {
    const wrapper = mountCell({ shared_concurrency_group: 'pool-a' })

    const badge = wrapper.get('span')
    expect(badge.attributes('title')).toBeUndefined()
    expect(badge.text()).toContain('/7')
    wrapper.unmount()
  })

  it('ignores a malformed shared limit', () => {
    const wrapper = mountCell({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: 'abc' })

    expect(wrapper.get('span').text()).toContain('/7')
    wrapper.unmount()
  })
})
