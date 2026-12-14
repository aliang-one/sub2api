import { describe, expect, it } from 'vitest'

import {
  SHARED_CONCURRENCY_GROUP_PATTERN,
  buildSharedConcurrencyBulkExtra,
  normalizeSharedConcurrencyLimitInput,
  parseSharedConcurrencyLimit,
  readSharedConcurrencyInput,
  validateSharedConcurrencyInput,
  withSharedConcurrencyExtra,
  withSharedConcurrencyPayload,
  type SharedConcurrencyInput
} from '../sharedConcurrency'

const enabled = (
  group: string,
  limit: SharedConcurrencyInput['limit']
) => ({ enabled: true, group, limit })

describe('parseSharedConcurrencyLimit', () => {
  it('accepts positive integers stored as numbers or numeric strings', () => {
    expect(parseSharedConcurrencyLimit(5)).toBe(5)
    expect(parseSharedConcurrencyLimit('5')).toBe(5)
    expect(parseSharedConcurrencyLimit(' 7 ')).toBe(7)
  })

  it('rejects anything that is not an integer >= 1', () => {
    for (const raw of [null, undefined, '', '   ', 0, -1, 1.5, 'abc', true, {}]) {
      expect(parseSharedConcurrencyLimit(raw)).toBeNull()
    }
  })

  it('caps the limit at the backend maximum (10000)', () => {
    expect(parseSharedConcurrencyLimit(10000)).toBe(10000)
    expect(parseSharedConcurrencyLimit(10001)).toBeNull()
    expect(parseSharedConcurrencyLimit('99999')).toBeNull()
  })
})

describe('SHARED_CONCURRENCY_GROUP_PATTERN', () => {
  it('matches the backend group name rule', () => {
    for (const name of ['a', 'pool-a', 'pool_a.1', 'A0', 'x'.repeat(64)]) {
      expect(SHARED_CONCURRENCY_GROUP_PATTERN.test(name)).toBe(true)
    }
    for (const name of ['', '-pool', '.pool', '_pool', 'pool a', '池', 'x'.repeat(65), 'a/b']) {
      expect(SHARED_CONCURRENCY_GROUP_PATTERN.test(name)).toBe(false)
    }
  })
})

describe('readSharedConcurrencyInput', () => {
  it('turns on only when both extra keys are valid', () => {
    expect(readSharedConcurrencyInput({ shared_concurrency_group: ' pool-a ', shared_concurrency_limit: 3 }))
      .toEqual({ enabled: true, group: 'pool-a', limit: 3 })
    expect(readSharedConcurrencyInput({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: '3' }))
      .toEqual({ enabled: true, group: 'pool-a', limit: 3 })
  })

  it('turns off when the group or the limit is missing or malformed', () => {
    expect(readSharedConcurrencyInput(undefined)).toEqual({ enabled: false, group: '', limit: null })
    expect(readSharedConcurrencyInput({})).toEqual({ enabled: false, group: '', limit: null })
    expect(readSharedConcurrencyInput({ shared_concurrency_group: '', shared_concurrency_limit: 3 }))
      .toEqual({ enabled: false, group: '', limit: null })
    expect(readSharedConcurrencyInput({ shared_concurrency_group: 'pool-a' }))
      .toEqual({ enabled: false, group: '', limit: null })
    expect(readSharedConcurrencyInput({ shared_concurrency_group: 'pool-a', shared_concurrency_limit: 0 }))
      .toEqual({ enabled: false, group: '', limit: null })
  })
})

describe('validateSharedConcurrencyInput', () => {
  it('passes when the checkbox is off regardless of the fields', () => {
    expect(validateSharedConcurrencyInput({ enabled: false, group: '', limit: null })).toBeNull()
    expect(validateSharedConcurrencyInput({ enabled: false, group: '-bad', limit: 0 })).toBeNull()
  })

  it('passes when enabled with a valid group and limit', () => {
    expect(validateSharedConcurrencyInput(enabled(' pool-a ', '4'))).toBeNull()
  })

  it('requires a group name when enabled', () => {
    expect(validateSharedConcurrencyInput(enabled('   ', 4))).toBe('groupRequired')
  })

  it('rejects group names the backend would refuse', () => {
    expect(validateSharedConcurrencyInput(enabled('-pool', 4))).toBe('groupInvalid')
    expect(validateSharedConcurrencyInput(enabled('pool a', 4))).toBe('groupInvalid')
  })

  it('requires a positive integer limit when enabled', () => {
    expect(validateSharedConcurrencyInput(enabled('pool-a', null))).toBe('limitRequired')
    expect(validateSharedConcurrencyInput(enabled('pool-a', ''))).toBe('limitRequired')
    expect(validateSharedConcurrencyInput(enabled('pool-a', 0))).toBe('limitInvalid')
    expect(validateSharedConcurrencyInput(enabled('pool-a', 1.5))).toBe('limitInvalid')
    expect(validateSharedConcurrencyInput(enabled('pool-a', 'abc'))).toBe('limitInvalid')
  })

  it('rejects limits above the backend maximum before sending them', () => {
    expect(validateSharedConcurrencyInput(enabled('pool-a', 10000))).toBeNull()
    expect(validateSharedConcurrencyInput(enabled('pool-a', 10001))).toBe('limitInvalid')
  })
})

describe('withSharedConcurrencyExtra', () => {
  it('merges both keys into the existing extra without mutating it', () => {
    const oauthExtra = { email: 'a@b.c' }
    const result = withSharedConcurrencyExtra(oauthExtra, enabled(' pool-a ', '4'))

    expect(result).toEqual({
      email: 'a@b.c',
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 4
    })
    expect(oauthExtra).toEqual({ email: 'a@b.c' })
  })

  it('builds the extra from scratch when the path carries none', () => {
    expect(withSharedConcurrencyExtra(undefined, enabled('pool-a', 2))).toEqual({
      shared_concurrency_group: 'pool-a',
      shared_concurrency_limit: 2
    })
  })

  it('leaves the extra untouched when the checkbox is off or the fields are invalid', () => {
    const extra = { email: 'a@b.c' }

    expect(withSharedConcurrencyExtra(extra, { enabled: false, group: 'pool-a', limit: 4 })).toBe(extra)
    expect(withSharedConcurrencyExtra(extra, enabled('', 4))).toBe(extra)
    expect(withSharedConcurrencyExtra(extra, enabled('pool-a', null))).toBe(extra)
    expect(withSharedConcurrencyExtra(extra, enabled('-pool', 4))).toBe(extra)
    expect(withSharedConcurrencyExtra(undefined, { enabled: false, group: '', limit: null })).toBeUndefined()
  })
})

describe('withSharedConcurrencyPayload', () => {
  it('adds the shared keys to the payload extra and keeps everything else', () => {
    const payload = { name: 'n', platform: 'anthropic', type: 'apikey', credentials: {}, extra: { a: 1 } }
    const result = withSharedConcurrencyPayload(payload, enabled('pool-a', 3))

    expect(result).toEqual({
      ...payload,
      extra: { a: 1, shared_concurrency_group: 'pool-a', shared_concurrency_limit: 3 }
    })
    expect(payload.extra).toEqual({ a: 1 })
  })

  it('returns the very same payload when nothing should be written', () => {
    const payload = { name: 'n', extra: undefined }
    expect(withSharedConcurrencyPayload(payload, { enabled: false, group: '', limit: null })).toBe(payload)
    expect(withSharedConcurrencyPayload(payload, enabled('', null))).toBe(payload)
    expect(payload.extra).toBeUndefined()
  })
})

describe('buildSharedConcurrencyBulkExtra', () => {
  it('sends nothing when the checkbox is off', () => {
    expect(buildSharedConcurrencyBulkExtra({ enabled: false, group: 'pool-a', limit: 4 }))
      .toEqual({ extra: {}, error: null })
  })

  it('sets both keys when enabled with a group and a valid limit', () => {
    expect(buildSharedConcurrencyBulkExtra(enabled(' pool-a ', '4')))
      .toEqual({ extra: { shared_concurrency_group: 'pool-a', shared_concurrency_limit: 4 }, error: null })
  })

  it('asks the backend for an explicit clear when the group is left empty', () => {
    expect(buildSharedConcurrencyBulkExtra(enabled('   ', null)))
      .toEqual({ extra: { shared_concurrency_group: '' }, error: null })
  })

  it('refuses a filled group without a usable limit instead of silently clearing', () => {
    expect(buildSharedConcurrencyBulkExtra(enabled('pool-a', null))).toEqual({ extra: {}, error: 'limitRequired' })
    expect(buildSharedConcurrencyBulkExtra(enabled('pool-a', 0))).toEqual({ extra: {}, error: 'limitInvalid' })
    expect(buildSharedConcurrencyBulkExtra(enabled('-pool', 4))).toEqual({ extra: {}, error: 'groupInvalid' })
  })
})

describe('normalizeSharedConcurrencyLimitInput', () => {
  it('keeps an emptied field empty so the admin can clear it and type a new value', () => {
    expect(normalizeSharedConcurrencyLimitInput('')).toBeNull()
    expect(normalizeSharedConcurrencyLimitInput('   ')).toBeNull()
    expect(normalizeSharedConcurrencyLimitInput(null)).toBeNull()
    expect(normalizeSharedConcurrencyLimitInput(undefined)).toBeNull()
  })

  it('floors decimals and clamps to the range the backend accepts (1..10000)', () => {
    expect(normalizeSharedConcurrencyLimitInput('7')).toBe(7)
    expect(normalizeSharedConcurrencyLimitInput(2.9)).toBe(2)
    expect(normalizeSharedConcurrencyLimitInput(0)).toBe(1)
    expect(normalizeSharedConcurrencyLimitInput(-5)).toBe(1)
    expect(normalizeSharedConcurrencyLimitInput(10000)).toBe(10000)
    expect(normalizeSharedConcurrencyLimitInput(20000)).toBe(10000)
  })
})
