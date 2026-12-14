import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { defineComponent } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const {
  createAccountMock,
  importCodexSessionMock,
  createOpenAICodexPATMock,
  exchangeCodeMock,
  generateAuthUrlMock,
  showErrorMock,
  authIsSimpleMode,
} = vi.hoisted(() => ({
  createAccountMock: vi.fn(),
  importCodexSessionMock: vi.fn(),
  createOpenAICodexPATMock: vi.fn(),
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
  useAuthStore: () => ({
    get isSimpleMode() {
      return authIsSimpleMode.value
    },
  }),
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
  getAntigravityDefaultModelMapping: vi.fn().mockResolvedValue([]),
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({ t: (key: string) => key }),
  }
})

import CreateAccountModal from '../CreateAccountModal.vue'

const BaseDialogStub = defineComponent({
  name: 'BaseDialog',
  props: { show: { type: Boolean, default: false } },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>',
})

const OAuthAuthorizationFlowStub = defineComponent({
  name: 'OAuthAuthorizationFlow',
  props: {
    showManualOption: Boolean,
    showCodexSessionImportOption: Boolean,
    showAgentIdentityOption: Boolean,
    showCodexPatOption: Boolean,
    initialInputMethod: String,
  },
  data: () => ({ inputMethod: 'manual' }),
  emits: ['import-codex-session', 'import-codex-pat', 'cookie-auth'],
  template: `
    <div>
      <button data-testid="import-codex-session" @click="$emit('import-codex-session', 'session-json')">session</button>
      <button data-testid="import-codex-pat" @click="$emit('import-codex-pat', 'pat-token')">pat</button>
      <button data-testid="cookie-auth" @click="$emit('cookie-auth', 'sk-ant-sid01-abc')">cookie</button>
    </div>
  `,
})

const ModelWhitelistSelectorStub = defineComponent({
  name: 'ModelWhitelistSelector',
  props: {
    modelValue: { type: Array, default: () => [] },
    platform: String,
    syncCredentials: Object,
  },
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
        ConfirmDialog: true,
        Select: true,
        Icon: true,
        PlatformIcon: true,
        ProxySelector: true,
        ProxyAdBanner: true,
        GroupSelector: true,
        ModelWhitelistSelector: ModelWhitelistSelectorStub,
        QuotaLimitCard: true,
      },
    },
  })
}

async function selectButtonByText(wrapper: ReturnType<typeof mountModal>, text: string) {
  const button = wrapper.findAll('button').find((candidate) => candidate.text().includes(text))
  expect(button).toBeDefined()
  await button?.trigger('click')
}

async function fillSharedConcurrency(
  wrapper: ReturnType<typeof mountModal>,
  options: { group?: string; limit?: string } = {}
) {
  await wrapper.get('[data-testid="create-shared-concurrency-enabled"]').setValue(true)
  if (options.group !== undefined) {
    await wrapper.get('[data-testid="create-shared-concurrency-group"]').setValue(options.group)
  }
  if (options.limit !== undefined) {
    await wrapper.get('[data-testid="create-shared-concurrency-limit"]').setValue(options.limit)
  }
}

async function openAnthropicApiKeyForm(name: string) {
  const wrapper = mountModal()
  await selectButtonByText(wrapper, 'admin.accounts.claudeConsole')
  await wrapper.get('form#create-account-form input[type="text"]').setValue(name)
  await wrapper.get('form#create-account-form input[type="password"]').setValue('test-api-key')
  return wrapper
}

async function openCodexImportStep(name: string) {
  const wrapper = mountModal()
  await selectButtonByText(wrapper, 'OpenAI')
  await wrapper.get('form#create-account-form input[type="text"]').setValue(name)
  return wrapper
}

describe('CreateAccountModal shared concurrency', () => {
  beforeEach(() => {
    authIsSimpleMode.value = true
    createAccountMock.mockReset().mockResolvedValue({ id: 42, platform: 'anthropic', type: 'apikey' })
    importCodexSessionMock.mockReset().mockResolvedValue({
      created: 1,
      updated: 0,
      skipped: 0,
      failed: 0,
      errors: [],
      warnings: [],
    })
    createOpenAICodexPATMock.mockReset().mockResolvedValue({})
    exchangeCodeMock.mockReset().mockResolvedValue({
      access_token: 'at',
      refresh_token: 'rt',
      org_uuid: 'org-1',
      account_uuid: 'acc-1',
      email_address: 'user@example.com',
    })
    generateAuthUrlMock.mockReset()
    showErrorMock.mockReset()
  })

  afterEach(() => vi.useRealTimers())

  it('carries the ticked shared concurrency settings on the generic API-key path', async () => {
    const wrapper = await openAnthropicApiKeyForm('shared api key')
    await fillSharedConcurrency(wrapper, { group: ' pool-a ', limit: '4' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(createAccountMock).toHaveBeenCalledTimes(1)
    const payload = createAccountMock.mock.calls[0]?.[0]
    expect(payload?.platform).toBe('anthropic')
    expect(payload?.type).toBe('apikey')
    expect(payload?.extra).toEqual({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 4,
    })
    wrapper.unmount()
  })

  it('lets the admin clear the limit and type a new one without the field snapping back to 1', async () => {
    const wrapper = await openAnthropicApiKeyForm('retype limit')
    await fillSharedConcurrency(wrapper, { group: 'pool-a', limit: '5' })
    const limit = wrapper.get('[data-testid="create-shared-concurrency-limit"]')
    expect(limit.attributes('max')).toBe('10000')

    await limit.setValue('')
    expect((limit.element as HTMLInputElement).value).toBe('')
    // 模拟在清空后的输入框里继续敲 "20"
    await limit.setValue(`${(limit.element as HTMLInputElement).value}2`)
    await limit.setValue(`${(limit.element as HTMLInputElement).value}0`)
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(createAccountMock.mock.calls[0]?.[0]?.extra).toMatchObject({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 20,
    })
    wrapper.unmount()
  })

  it('does not write shared keys when the checkbox is left unchecked', async () => {
    const wrapper = await openAnthropicApiKeyForm('plain api key')
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(createAccountMock).toHaveBeenCalledTimes(1)
    const extra = createAccountMock.mock.calls[0]?.[0]?.extra
    expect(extra ?? {}).not.toHaveProperty('shared_concurrency_group')
    expect(extra ?? {}).not.toHaveProperty('shared_concurrency_limit')
    wrapper.unmount()
  })

  it('keeps OAuth-owned extra keys when adding shared concurrency on the session-key batch path', async () => {
    const wrapper = mountModal()
    await wrapper.get('form#create-account-form input[type="text"]').setValue('session key batch')
    await fillSharedConcurrency(wrapper, { group: 'pool-a', limit: '2' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    await wrapper.get('[data-testid="cookie-auth"]').trigger('click')
    await flushPromises()

    expect(exchangeCodeMock).toHaveBeenCalledTimes(1)
    expect(createAccountMock).toHaveBeenCalledTimes(1)
    const payload = createAccountMock.mock.calls[0]?.[0]
    expect(payload?.type).toBe('oauth')
    // OAuth 流程自带的 extra 必须保留，共享并发键只是合并进去。
    expect(payload?.extra).toMatchObject({
      org_uuid: 'org-1',
      account_uuid: 'acc-1',
      email_address: 'user@example.com',
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 2,
    })
    wrapper.unmount()
  })

  it('carries shared concurrency into the Codex session import payload', async () => {
    const wrapper = await openCodexImportStep('codex import')
    await fillSharedConcurrency(wrapper, { group: 'pool-a', limit: '3' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await wrapper.get('[data-testid="import-codex-session"]').trigger('click')
    await flushPromises()

    expect(importCodexSessionMock).toHaveBeenCalledTimes(1)
    expect(importCodexSessionMock.mock.calls[0]?.[0]?.extra).toMatchObject({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 3,
    })
    wrapper.unmount()
  })

  it('carries shared concurrency into the Codex PAT import payload', async () => {
    const wrapper = await openCodexImportStep('codex pat')
    await fillSharedConcurrency(wrapper, { group: 'pool-a', limit: '3' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await wrapper.get('[data-testid="import-codex-pat"]').trigger('click')
    await flushPromises()

    expect(createOpenAICodexPATMock).toHaveBeenCalledTimes(1)
    expect(createOpenAICodexPATMock.mock.calls[0]?.[0]?.extra).toMatchObject({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 3,
    })
    wrapper.unmount()
  })

  it('blocks submission when the checkbox is ticked but the group is empty', async () => {
    const wrapper = await openAnthropicApiKeyForm('missing group')
    await fillSharedConcurrency(wrapper, { limit: '4' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(createAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupRequired')
    wrapper.unmount()
  })

  it('blocks submission when the group name is rejected by the backend rule', async () => {
    const wrapper = await openAnthropicApiKeyForm('bad group')
    await fillSharedConcurrency(wrapper, { group: '-pool', limit: '4' })
    await wrapper.get('form#create-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(createAccountMock).not.toHaveBeenCalled()
    expect(showErrorMock).toHaveBeenCalledWith('admin.accounts.sharedConcurrency.validation.groupInvalid')
    wrapper.unmount()
  })

  it('routes every account creation through the single shared-concurrency funnel', () => {
    const source = readFileSync(
      resolve(process.cwd(), 'src/components/account/CreateAccountModal.vue'),
      'utf8'
    )

    // 只有统一出口可以直接调用 adminAPI.accounts.create，其它路径（OAuth 兑换、
    // RT 批量、cookie 批量……）都必须经过它，否则勾选的共享并发会被静默丢弃。
    const createCalls = source.match(/adminAPI\.accounts\.create\(/g) ?? []
    expect(createCalls).toHaveLength(1)

    // Codex 导入两条路径自带 extra，也要经过同一 helper 合并共享并发键。
    const [importCall, patCall] = ['importCodexSession(', 'createOpenAICodexPAT('].map((name) => {
      const index = source.indexOf(`adminAPI.accounts.${name}`)
      expect(index).toBeGreaterThan(-1)
      return source.slice(index, index + 600)
    })
    expect(importCall).toContain('withSharedConcurrencyPayload(')
    expect(patCall).toContain('withSharedConcurrencyPayload(')

    // Grok SSO 导入走的是另一个端点 adminAPI.grok.createFromSSO，同样不经过统一出口。
    expect(source.match(/adminAPI\.grok\.createFromSSO\(/g) ?? []).toHaveLength(1)
    const ssoIndex = source.indexOf('adminAPI.grok.createFromSSO(')
    expect(ssoIndex).toBeGreaterThan(-1)
    expect(source.slice(ssoIndex, ssoIndex + 600)).toContain('withSharedConcurrencyPayload(')
  })
})
