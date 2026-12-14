import { defineComponent } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'

const { updateAccountMock, checkMixedChannelRiskMock, showErrorMock, authIsSimpleMode } = vi.hoisted(() => ({
  updateAccountMock: vi.fn(),
  checkMixedChannelRiskMock: vi.fn(),
  showErrorMock: vi.fn(),
  authIsSimpleMode: { value: true },
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showError: showErrorMock,
    showSuccess: vi.fn(),
    showInfo: vi.fn(),
  }),
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({
    get isSimpleMode() {
      return authIsSimpleMode.value
    },
  }),
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      update: updateAccountMock,
      checkMixedChannelRisk: checkMixedChannelRiskMock,
    },
    settings: {
      getWebSearchEmulationConfig: vi.fn().mockResolvedValue({ enabled: false, providers: [] }),
      getSettings: vi.fn().mockResolvedValue({}),
    },
    tlsFingerprintProfiles: {
      list: vi.fn().mockResolvedValue([]),
    },
  },
}))

vi.mock('@/api/admin/accounts', () => ({
  getAntigravityDefaultModelMapping: vi.fn(),
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({ t: (key: string) => key }),
  }
})

import EditAccountModal from '../EditAccountModal.vue'

const BaseDialogStub = defineComponent({
  name: 'BaseDialog',
  props: { show: { type: Boolean, default: false } },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>',
})

function buildAccount(extra: Record<string, unknown> = {}) {
  return {
    id: 1,
    name: 'Anthropic OAuth',
    notes: '',
    platform: 'anthropic',
    type: 'oauth',
    credentials: { access_token: 'at', refresh_token: 'rt' },
    extra,
    proxy_id: null,
    concurrency: 5,
    priority: 1,
    rate_multiplier: 1,
    status: 'active',
    group_ids: [],
    expires_at: null,
    auto_pause_on_expired: false,
  } as any
}

function mountModal(account = buildAccount()) {
  return mount(EditAccountModal, {
    props: { show: true, account, proxies: [], groups: [] },
    global: {
      stubs: {
        BaseDialog: BaseDialogStub,
        Select: true,
        Icon: true,
        ProxySelector: true,
        GroupSelector: true,
        ModelWhitelistSelector: true,
      },
    },
  })
}

async function submit(wrapper: ReturnType<typeof mountModal>) {
  await wrapper.get('form#edit-account-form').trigger('submit.prevent')
  await flushPromises()
}

describe('EditAccountModal shared concurrency validation', () => {
  beforeEach(() => {
    authIsSimpleMode.value = true
    updateAccountMock.mockReset().mockResolvedValue(buildAccount())
    checkMixedChannelRiskMock.mockReset().mockResolvedValue({ has_risk: false })
    showErrorMock.mockReset()
  })

  it('blocks saving when the checkbox is on but the group is empty', async () => {
    const wrapper = mountModal()
    await wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').setValue(true)
    await submit(wrapper)

    expect(updateAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupRequired')
    wrapper.unmount()
  })

  it('blocks saving when the limit is cleared through the input instead of silently dropping shared concurrency', async () => {
    const wrapper = mountModal(buildAccount({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: '4' }))
    const limit = wrapper.get('[data-testid="edit-shared-concurrency-limit"]')
    await limit.setValue('')
    // 清空后输入框保持为空：是否合法交给提交时的校验，而不是在输入阶段悄悄钳成 1。
    expect((limit.element as HTMLInputElement).value).toBe('')
    await submit(wrapper)

    expect(updateAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.limitRequired')
    wrapper.unmount()
  })

  it('blocks saving when shared concurrency is enabled on an unconfigured account without a limit', async () => {
    const wrapper = mountModal()
    await wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').setValue(true)
    await wrapper.get('[data-testid="edit-shared-concurrency-group"]').setValue('pool-a')
    await submit(wrapper)

    expect(updateAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.limitRequired')
    wrapper.unmount()
  })

  it('blocks saving when the group name cannot pass the backend rule', async () => {
    const wrapper = mountModal()
    await wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').setValue(true)
    await wrapper.get('[data-testid="edit-shared-concurrency-group"]').setValue('-pool')
    await wrapper.get('[data-testid="edit-shared-concurrency-limit"]').setValue('4')
    await submit(wrapper)

    expect(updateAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupInvalid')
    wrapper.unmount()
  })

  it('saves both keys when the enabled fields are valid', async () => {
    const wrapper = mountModal()
    await wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').setValue(true)
    await wrapper.get('[data-testid="edit-shared-concurrency-group"]').setValue(' pool-a ')
    await wrapper.get('[data-testid="edit-shared-concurrency-limit"]').setValue('4')
    await submit(wrapper)

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).toMatchObject({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: 4 })
    wrapper.unmount()
  })

  it('loads a string limit from extra as enabled', async () => {
    const wrapper = mountModal(buildAccount({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: '4' }))
    expect((wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').element as HTMLInputElement).checked).toBe(true)
    expect((wrapper.get('[data-testid="edit-shared-concurrency-group"]').element as HTMLInputElement).value).toBe('pool-a')
    expect((wrapper.get('[data-testid="edit-shared-concurrency-limit"]').element as HTMLInputElement).value).toBe('4')

    await submit(wrapper)
    expect(updateAccountMock.mock.calls[0]?.[1]?.extra).toMatchObject({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 4,
    })
    wrapper.unmount()
  })

  it('turns shared concurrency off when the checkbox is unchecked', async () => {
    const wrapper = mountModal(buildAccount({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: 4 }))
    await wrapper.get('[data-testid="edit-shared-concurrency-enabled"]').setValue(false)
    await submit(wrapper)

    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const extra = updateAccountMock.mock.calls[0]?.[1]?.extra
    expect(extra).not.toHaveProperty('shared_concurrency_group')
    expect(extra).not.toHaveProperty('shared_concurrency_limit')
    wrapper.unmount()
  })
})
