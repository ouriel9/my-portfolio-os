import { describe, expect, it } from 'vitest'
import { ANATOMY_MODE_KEY, DEFAULT_ANATOMY_MODE, readAnatomyMode, writeAnatomyMode } from './anatomyMode'

const memory = () => {
  const m = new Map<string, string>()
  return { getItem: (k: string) => m.get(k) ?? null, setItem: (k: string, v: string) => void m.set(k, v), m }
}
const throwing = {
  getItem: () => {
    throw new Error('SecurityError')
  },
  setItem: () => {
    throw new Error('QuotaExceededError')
  },
}

describe('viewer mode persistence', () => {
  it('defaults to clay', () => {
    expect(DEFAULT_ANATOMY_MODE).toBe('clay')
    expect(readAnatomyMode(memory())).toBe('clay')
    expect(readAnatomyMode(null)).toBe('clay')
  })

  it('remembers the choice per device under forma.demo3d.mode', () => {
    const s = memory()
    writeAnatomyMode('work', s)
    expect(s.m.get(ANATOMY_MODE_KEY)).toBe('work')
    expect(ANATOMY_MODE_KEY).toBe('forma.demo3d.mode')
    expect(readAnatomyMode(s)).toBe('work')
    writeAnatomyMode('muscles', s)
    expect(readAnatomyMode(s)).toBe('muscles')
  })

  it('ignores unknown values and storage that throws', () => {
    const s = memory()
    s.setItem(ANATOMY_MODE_KEY, 'rainbow')
    expect(readAnatomyMode(s)).toBe('clay')
    expect(readAnatomyMode(throwing)).toBe('clay')
    expect(() => writeAnatomyMode('work', throwing)).not.toThrow()
  })
})
