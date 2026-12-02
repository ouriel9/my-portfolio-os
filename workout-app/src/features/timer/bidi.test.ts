import { describe, expect, it } from 'vitest'
import { bidiSafe, ltrRun } from './bidi'

const LRI = '⁦'
const PDI = '⁩'
const LRM = '‎'

describe('bidi guard for mixed Hebrew / number strings', () => {
  it('isolates each number run and pins Hebrew units with an LRM', () => {
    expect(bidiSafe('הבא: סט 3 · 80 ק״ג × 8')).toBe(`הבא: סט ${LRI}3${PDI} · ${LRI}80 ק״ג${LRM} × 8${PDI}`)
  })
  it('keeps English runs whole and never splits words', () => {
    expect(bidiSafe('Next: set 3 · 80 kg × 8')).toBe(`Next: set ${LRI}3${PDI} · ${LRI}80 kg × 8${PDI}`)
    expect(bidiSafe('3 sets')).toBe(`${LRI}3${PDI} sets`)
  })
  it('leaves strings that already carry isolates alone', () => {
    const s = `סט 3 · ${ltrRun('80 ק״ג × 8')}`
    expect(bidiSafe(s)).toBe(s)
  })
})
