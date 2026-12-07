import { defineComponent } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'

const {
  createAccountMock,
  importCodexSessionMock,
  createOpenAICodexPATMock,
  grokSSOMock,
  exchangeCodeMock,
  generateAuthUrlMock,
  showErrorMock,
  authIsSimpleMode,
} = vi.hoisted(() => ({
  createAccountMock: vi.fn(),
  importCodexSessionMock: vi.fn(),
  createOpenAICodexPATMock: vi.fn(),
  grokSSOMock: vi.fn(),
  exchangeCodeMock: vi.fn(),
  generateAuthUrlMock: vi.fn(),
  showErrorMock: vi.fn(),
  authIsSimpleMode: { value: true },
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showError: showErrorMock,
    showSuccess: vi.fn(),
    showWarning: vi.fn(),
  }),
}))
vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({ get isSimpleMode() { return authIsSimpleMode.value } }),
}))
vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      create: createAccountMock,
      exchangeCode: exchangeCodeMock,
      generateAuthUrl: generateAuthUrlMock,
      probeUpstreamBilling: vi.fn().mockResolvedValue({}),
      syncUpstreamModels: vi.fn().mockResolvedValue({ models: [], metadata: {} }),
      checkMixedChannelRisk: vi.fn().mockResolvedValue({ has_risk: false }),
      importCodexSession: importCodexSessionMock,
      createOpenAICodexPAT: createOpenAICodexPATMock,
    },
    grok: {
      createFromSSO: grokSSOMock,
      exchangeCode: vi.fn(),
      validateSSOToken: vi.fn(),
    },
    settings: {
      getWebSearchEmulationConfig: vi.fn().mockResolvedValue({ enabled: false, providers: [] }),
      getSettings: vi.fn().mockResolvedValue({}),
    },
    tlsFingerprintProfiles: { list: vi.fn().mockResolvedValue([]) },
  },
}))
vi.mock('@/api/admin/accounts', () => ({ getAntigravityDefaultModelMapping: vi.fn().mockResolvedValue([]) }))
vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return { ...actual, useI18n: () => ({ t: (key: string) => key }) }
})

import CreateAccountModal from '../CreateAccountModal.vue'

const BaseDialogStub = defineComponent({
  name: 'BaseDialog',
  props: { show: { type: Boolean, default: false } },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>',
})
const OAuthAuthorizationFlowStub = defineComponent({
  name: 'OAuthAuthorizationFlow',
  props: { showManualOption: Boolean, showCodexSessionImportOption: Boolean, showAgentIdentityOption: Boolean, showCodexPatOption: Boolean, initialInputMethod: String },
  emits: ['import-sso'],
  template: `<div><button data-testid="import-sso" @click="$emit('import-sso', 'sso-token-1')">sso</button></div>`,
})
const ModelWhitelistSelectorStub = defineComponent({
  name: 'ModelWhitelistSelector',
  props: { modelValue: { type: Array, default: () => [] }, platform: String, syncCredentials: Object },
  emits: ['update:modelValue', 'upstream-synced'],
  template: '<div />',
})

function mountModal() {
  return mount(CreateAccountModal, {
    props: { show: true, proxies: [], groups: [] },
    global: {
      stubs: {
        BaseDialog: BaseDialogStub,
        OAuthAuthorizationFlow: OAuthAuthorizationFlowStub,
        ConfirmDialog: true, Select: true, Icon: true, PlatformIcon: true,
        ProxySelector: true, ProxyAdBanner: true, GroupSelector: true,
        ModelWhitelistSelector: ModelWhitelistSelectorStub, QuotaLimitCard: true,
      },
    },
  })
}

// Grok SSO 导入走的是 adminAPI.grok.createFromSSO，而不是 adminAPI.accounts.create：
// 它不经过「统一出口」，必须单独带上勾选的共享并发，否则会被静默丢弃。
describe('CreateAccountModal Grok SSO import × shared concurrency', () => {
  beforeEach(() => {
    authIsSimpleMode.value = true
    createAccountMock.mockReset().mockResolvedValue({ id: 42 })
    importCodexSessionMock.mockReset()
    createOpenAICodexPATMock.mockReset()
    exchangeCodeMock.mockReset()
    generateAuthUrlMock.mockReset()
    showErrorMock.mockReset()
    grokSSOMock.mockReset().mockResolvedValue({ created: [{ index: 1, email: 'a@b.c' }], failed: [] })
  })

  it('carries the ticked shared concurrency into the SSO import payload', async () => {
    const wrapper = mountModal()
    const grokBtn = wrapper.findAll('button').find((b) => b.text().trim() === 'Grok')
    expect(grokBtn).toBeDefined()
    await grokBtn!.trigger('click')
    await flushPromises()

    await wrapper.get('form#create-account-form input[type="text"]').setValue('grok sso batch')
    await wrapper.get('[data-testid="create-shared-concurrency-enabled"]').setValue(true)
    await wrapper.get('[data-testid="create-shared-concurrency-group"]').setValue('pool-a')
    await wrapper.get('[data-testid="create-shared-concurrency-limit"]').setValue('4')
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    const ssoBtn = wrapper.find('[data-testid="import-sso"]')
    expect(ssoBtn.exists()).toBe(true)
    await ssoBtn.trigger('click')
    await flushPromises()

    expect(showErrorMock).not.toHaveBeenCalled()
    expect(grokSSOMock).toHaveBeenCalledTimes(1)
    const payload = grokSSOMock.mock.calls[0]?.[0]
    expect(payload?.extra).toMatchObject({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: 4 })
    wrapper.unmount()
  })

  it('leaves the payload untouched when the checkbox is off', async () => {
    const wrapper = mountModal()
    const grokBtn = wrapper.findAll('button').find((b) => b.text().trim() === 'Grok')
    await grokBtn!.trigger('click')
    await flushPromises()

    await wrapper.get('form#create-account-form input[type="text"]').setValue('grok sso batch')
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    await wrapper.get('[data-testid="import-sso"]').trigger('click')
    await flushPromises()

    expect(grokSSOMock).toHaveBeenCalledTimes(1)
    const payload = grokSSOMock.mock.calls[0]?.[0]
    expect(payload?.extra ?? {}).not.toHaveProperty('shared_concurrency_group')
    wrapper.unmount()
  })

  it('blocks the submit before any request when the ticked input is invalid', async () => {
    const wrapper = mountModal()
    const grokBtn = wrapper.findAll('button').find((b) => b.text().trim() === 'Grok')
    await grokBtn!.trigger('click')
    await flushPromises()

    await wrapper.get('form#create-account-form input[type="text"]').setValue('grok sso batch')
    await wrapper.get('[data-testid="create-shared-concurrency-enabled"]').setValue(true)
    await wrapper.get('[data-testid="create-shared-concurrency-group"]').setValue('pool a')
    await wrapper.get('[data-testid="create-shared-concurrency-limit"]').setValue('4')
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupInvalid')
    expect(grokSSOMock).not.toHaveBeenCalled()
    expect(createAccountMock).not.toHaveBeenCalled()
    wrapper.unmount()
  })
})
