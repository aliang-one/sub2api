import { describe, expect, it, vi, beforeEach } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import BulkEditAccountModal from '../BulkEditAccountModal.vue'
import { adminAPI } from '@/api/admin'

const { showError, showSuccess, translate } = vi.hoisted(() => ({
  showError: vi.fn(),
  showSuccess: vi.fn(),
  translate: vi.fn((key: string) => key)
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showError,
    showSuccess,
    showInfo: vi.fn()
  })
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      bulkUpdate: vi.fn(),
      checkMixedChannelRisk: vi.fn()
    }
  }
}))

vi.mock('@/api/admin/accounts', () => ({
  getAntigravityDefaultModelMapping: vi.fn()
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({ t: translate })
  }
})

function mountModal() {
  return mount(BulkEditAccountModal, {
    props: {
      show: true,
      accountIds: [1, 2],
      selectedPlatforms: ['anthropic'],
      selectedTypes: ['oauth'],
      proxies: [],
      groups: []
    } as any,
    global: {
      stubs: {
        BaseDialog: { template: '<div><slot /><slot name="footer" /></div>' },
        ConfirmDialog: true,
        Select: true,
        ProxySelector: true,
        GroupSelector: true,
        Icon: true
      }
    }
  })
}

async function submit(wrapper: ReturnType<typeof mountModal>) {
  await wrapper.get('#bulk-edit-account-form').trigger('submit.prevent')
  await flushPromises()
}

describe('BulkEditAccountModal shared concurrency', () => {
  beforeEach(() => {
    vi.mocked(adminAPI.accounts.bulkUpdate).mockReset()
    vi.mocked(adminAPI.accounts.checkMixedChannelRisk).mockReset()
    showError.mockReset()
    showSuccess.mockReset()
    translate.mockClear()

    vi.mocked(adminAPI.accounts.bulkUpdate).mockResolvedValue({
      success: 2,
      failed: 0,
      results: []
    } as any)
    vi.mocked(adminAPI.accounts.checkMixedChannelRisk).mockResolvedValue({
      has_risk: false
    } as any)
  })

  it('勾选 + 组名 + 上限：提交两个共享并发键，且单独勾选该项也能提交', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-shared-concurrency-enabled').setValue(true)
    await wrapper.get('#bulk-edit-shared-concurrency-group').setValue(' pool-a ')
    await wrapper.get('#bulk-edit-shared-concurrency-limit').setValue('4')
    await submit(wrapper)

    expect(adminAPI.accounts.bulkUpdate).toHaveBeenCalledTimes(1)
    expect(adminAPI.accounts.bulkUpdate).toHaveBeenCalledWith([1, 2], {
      extra: {
        shared_concurrency_group: 'pool-a',
        shared_concurrency_limit: 4
      }
    })
  })

  it('上限输入框：上限为 10000，清空后保持为空并交给提交校验', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-shared-concurrency-enabled').setValue(true)
    await wrapper.get('#bulk-edit-shared-concurrency-group').setValue('pool-a')
    const limit = wrapper.get('#bulk-edit-shared-concurrency-limit')
    expect(limit.attributes('max')).toBe('10000')
    await limit.setValue('20000')
    expect((limit.element as HTMLInputElement).value).toBe('10000')
    await limit.setValue('')
    expect((limit.element as HTMLInputElement).value).toBe('')
    await submit(wrapper)

    expect(adminAPI.accounts.bulkUpdate).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.limitRequired')
  })

  it('勾选但组名留空：显式发送空组名，批量关闭所选账号的共享并发', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-shared-concurrency-enabled').setValue(true)
    await submit(wrapper)

    // 旧实现依赖"删键 = 关闭"这个后端从未支持的约定；批量路径是按键合并，必须显式清除。
    expect(adminAPI.accounts.bulkUpdate).toHaveBeenCalledTimes(1)
    expect(adminAPI.accounts.bulkUpdate).toHaveBeenCalledWith([1, 2], {
      extra: {
        shared_concurrency_group: ''
      }
    })
  })

  it('未勾选：不发送任何共享并发键', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-concurrency-enabled').setValue(true)
    await submit(wrapper)

    expect(adminAPI.accounts.bulkUpdate).toHaveBeenCalledTimes(1)
    const payload = vi.mocked(adminAPI.accounts.bulkUpdate).mock.calls[0][1] as Record<string, unknown>
    expect(payload).not.toHaveProperty('extra')
  })

  it('勾选 + 组名 + 上限为空：阻止提交，而不是把配置悄悄清掉', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-shared-concurrency-enabled').setValue(true)
    await wrapper.get('#bulk-edit-shared-concurrency-group').setValue('pool-a')
    await submit(wrapper)

    expect(adminAPI.accounts.bulkUpdate).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.limitRequired')
  })

  it('勾选 + 非法组名：阻止提交', async () => {
    const wrapper = mountModal()

    await wrapper.get('#bulk-edit-shared-concurrency-enabled').setValue(true)
    await wrapper.get('#bulk-edit-shared-concurrency-group').setValue('-pool')
    await wrapper.get('#bulk-edit-shared-concurrency-limit').setValue('4')
    await submit(wrapper)

    expect(adminAPI.accounts.bulkUpdate).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupInvalid')
  })
})
