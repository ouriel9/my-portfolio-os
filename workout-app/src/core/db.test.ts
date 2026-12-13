import { describe, expect, it } from 'vitest'
import { dbOpenFailure, FormaDB, openDatabase } from './db'

describe('openDatabase', () => {
  it('opens a working database', async () => {
    const { first, whenOpen } = openDatabase(new FormaDB('open-test'))
    expect(await first).toEqual({ ok: true })
    expect(await whenOpen).toEqual({ ok: true })
  })

  it('reports blocked storage instead of throwing', async () => {
    const d = new FormaDB('open-blocked')
    d.open = (() =>
      Promise.reject(Object.assign(new Error('open failed'), { name: 'OpenFailedError', inner: new DOMException('', 'SecurityError') }))) as unknown as typeof d.open
    const { first } = openDatabase(d)
    expect(await first).toMatchObject({ ok: false, reason: 'blocked' })
  })

  it('times out when the open never answers, and still reports a late open', async () => {
    const d = new FormaDB('open-slow')
    let finish = () => {}
    d.open = (() => new Promise((resolve) => (finish = () => resolve(d)))) as unknown as typeof d.open
    const { first, whenOpen } = openDatabase(d, 10)
    expect(await first).toEqual({ ok: false, reason: 'timeout' })
    finish()
    expect(await whenOpen).toEqual({ ok: true })
  })
})

describe('dbOpenFailure', () => {
  it('classifies private-mode / blocked-storage errors', () => {
    expect(dbOpenFailure(new DOMException('', 'SecurityError'))).toBe('blocked')
    expect(dbOpenFailure({ name: 'OpenFailedError', inner: { name: 'InvalidStateError' } })).toBe('blocked')
    expect(dbOpenFailure({ name: 'MissingAPIError' })).toBe('blocked')
    expect(dbOpenFailure({ name: 'OpenFailedError', inner: { name: 'QuotaExceededError' } })).toBe('failed')
    expect(dbOpenFailure(new Error('x'))).toBe('failed')
  })
})
