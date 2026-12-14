/**
 * 账号共享并发（extra.shared_concurrency_group / extra.shared_concurrency_limit）纯函数工具。
 *
 * 后端契约：
 *  - group 为非空字符串 → 开启共享并发，limit 必须是 >= 1 的整数（否则 HTTP 400）
 *  - group 为 ""       → 显式清除（两个键一起删），对所有写路径生效（含按键合并的批量路径）
 *  - 键缺失            → 不改动
 *  - 组名需匹配 ^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$
 *
 * 这里只做无状态的解析 / 校验 / 组装，供创建、编辑、批量编辑三个弹窗共用，
 * 不依赖组件实例，方便单独单测。
 */

export const SHARED_CONCURRENCY_GROUP_KEY = 'shared_concurrency_group'
export const SHARED_CONCURRENCY_LIMIT_KEY = 'shared_concurrency_limit'
export const SHARED_CONCURRENCY_GROUP_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/
/** 与后端一致的上限取值上限；超出会被后端以 400 拒绝，这里提前拦下。 */
export const SHARED_CONCURRENCY_MAX_LIMIT = 10000

export interface SharedConcurrencyInput {
  enabled: boolean
  group: string
  limit: number | string | null | undefined
}

/** 解析后的状态：上限已归一成 >= 1 的整数（或 null 表示没有）。 */
export interface ResolvedSharedConcurrencyInput {
  enabled: boolean
  group: string
  limit: number | null
}

export type SharedConcurrencyErrorCode =
  | 'groupRequired'
  | 'groupInvalid'
  | 'limitRequired'
  | 'limitInvalid'

/** 把 extra 里的 limit（数字或数字字符串）解析成 1..10000 的整数；不合法返回 null。 */
export function parseSharedConcurrencyLimit(raw: unknown): number | null {
  if (typeof raw !== 'number' && typeof raw !== 'string') return null
  if (typeof raw === 'string' && raw.trim() === '') return null
  const value = Number(raw)
  if (!Number.isFinite(value) || !Number.isInteger(value) || value < 1) return null
  if (value > SHARED_CONCURRENCY_MAX_LIMIT) return null
  return value
}

/**
 * 上限输入框每次输入后的归一：留空就保持留空（否则清空后想输 20 会变成 120），
 * 是否合法交给提交时的校验；非空则向下取整并限制在后端接受的 1..10000。
 */
export function normalizeSharedConcurrencyLimitInput(raw: unknown): number | null {
  if (raw == null || (typeof raw === 'string' && raw.trim() === '')) return null
  const value = Number(raw)
  if (!Number.isFinite(value)) return null
  return Math.min(Math.max(1, Math.floor(value)), SHARED_CONCURRENCY_MAX_LIMIT)
}

/** 从账号 extra 读出共享并发状态；只有组名与上限都合法时才算开启。 */
export function readSharedConcurrencyInput(extra: unknown): ResolvedSharedConcurrencyInput {
  const record = (extra && typeof extra === 'object' ? extra : {}) as Record<string, unknown>
  const rawGroup = record[SHARED_CONCURRENCY_GROUP_KEY]
  const group = typeof rawGroup === 'string' ? rawGroup.trim() : ''
  const limit = parseSharedConcurrencyLimit(record[SHARED_CONCURRENCY_LIMIT_KEY])
  if (group === '' || limit == null) {
    return { enabled: false, group: '', limit: null }
  }
  return { enabled: true, group, limit }
}

/** 勾选共享并发时，组名与上限必须都能被后端接受；返回错误码，null 表示通过。 */
export function validateSharedConcurrencyInput(input: SharedConcurrencyInput): SharedConcurrencyErrorCode | null {
  if (!input.enabled) return null
  const group = typeof input.group === 'string' ? input.group.trim() : ''
  if (group === '') return 'groupRequired'
  if (!SHARED_CONCURRENCY_GROUP_PATTERN.test(group)) return 'groupInvalid'
  if (input.limit == null || (typeof input.limit === 'string' && input.limit.trim() === '')) {
    return 'limitRequired'
  }
  if (parseSharedConcurrencyLimit(input.limit) == null) return 'limitInvalid'
  return null
}

/**
 * 开启且合法时，把两个共享并发键合并进 extra（返回新对象，不改动入参）；
 * 其它情况原样返回 extra，调用方可以放心地把它当成"默认不写"。
 */
export function withSharedConcurrencyExtra<T extends Record<string, unknown> | undefined>(
  extra: T,
  input: SharedConcurrencyInput
): T | Record<string, unknown> {
  if (!input.enabled || validateSharedConcurrencyInput(input) !== null) return extra
  return {
    ...(extra || {}),
    [SHARED_CONCURRENCY_GROUP_KEY]: input.group.trim(),
    [SHARED_CONCURRENCY_LIMIT_KEY]: parseSharedConcurrencyLimit(input.limit)
  }
}

/**
 * 请求体级别的包装：所有创建路径都经过同一个出口调用它，
 * 这样 OAuth / 导入流程自带的 extra 也会带上勾选的共享并发配置。
 *
 * 约束用 object 而不是 `{ extra?: … }`：后者是弱类型，不带 extra 的请求体
 * （如 Grok SSO 导入）会因为「没有公共属性」而无法满足约束。
 */
export function withSharedConcurrencyPayload<T extends object>(
  payload: T,
  input: SharedConcurrencyInput
): T {
  if (!input.enabled || validateSharedConcurrencyInput(input) !== null) return payload
  const current = (payload as { extra?: Record<string, unknown> | null }).extra
  return { ...payload, extra: withSharedConcurrencyExtra(current || {}, input) }
}

export interface BulkSharedConcurrencyExtra {
  /** 需要合并进批量更新 extra 的键；空对象表示不改动所选账号。 */
  extra: Record<string, unknown>
  /** 非空表示当前输入无法提交，应阻止保存并提示。 */
  error: SharedConcurrencyErrorCode | null
}

/**
 * 批量编辑的 extra 补丁：
 *  - 未勾选 → 不发任何键
 *  - 勾选 + 组名留空 → 发 shared_concurrency_group: ""（显式清除，用来批量关闭共享并发）
 *  - 勾选 + 组名 + 合法上限 → 两个键都发
 *  - 勾选 + 组名 + 上限不可用 → 不发，返回 error（不能借机把配置悄悄清掉）
 */
export function buildSharedConcurrencyBulkExtra(input: SharedConcurrencyInput): BulkSharedConcurrencyExtra {
  if (!input.enabled) return { extra: {}, error: null }
  const group = typeof input.group === 'string' ? input.group.trim() : ''
  if (group === '') return { extra: { [SHARED_CONCURRENCY_GROUP_KEY]: '' }, error: null }
  const error = validateSharedConcurrencyInput({ ...input, group })
  if (error) return { extra: {}, error }
  return {
    extra: {
      [SHARED_CONCURRENCY_GROUP_KEY]: group,
      [SHARED_CONCURRENCY_LIMIT_KEY]: parseSharedConcurrencyLimit(input.limit)
    },
    error: null
  }
}
