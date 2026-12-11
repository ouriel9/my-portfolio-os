import { describe, expect, it } from 'vitest'
import { isolateNumberRuns } from './bidi'

describe('isolateNumberRuns', () => {
  it('wraps degree / percent runs in LRI…PDI so they keep their order in Hebrew', () => {
    expect(isolateNumberRuns('לחיצת רגליים 45°')).toBe('לחיצת רגליים ⁦45°⁩')
    expect(isolateNumberRuns('פשיטת גב 45° בספסל')).toBe('פשיטת גב ⁦45°⁩ בספסל')
  })
  it('leaves text without number runs untouched', () => {
    const s = 'לחיצת חזה במוט'
    expect(isolateNumberRuns(s)).toBe(s)
  })
})
