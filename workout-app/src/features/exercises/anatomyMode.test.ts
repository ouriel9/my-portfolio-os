import { describe, expect, it } from 'vitest'
import { ANATOMY_MODE_KEY, ANATOMY_MODES, DEFAULT_ANATOMY_MODE, readAnatomyMode, resolveViewerMode, writeAnatomyMode } from './anatomyMode'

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
  it('defaults to the work map (phase 5: every muscle drawn)', () => {
    expect(DEFAULT_ANATOMY_MODE).toBe('work')
    expect(readAnatomyMode(memory())).toBe('work')
    expect(readAnatomyMode(null)).toBe('work')
  })

  it('an explicit choice wins over the default, clay included', () => {
    const s = memory()
    writeAnatomyMode('clay', s)
    expect(readAnatomyMode(s)).toBe('clay')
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
    expect(readAnatomyMode(s)).toBe('work')
    expect(readAnatomyMode(throwing)).toBe('work')
    expect(() => writeAnatomyMode('work', throwing)).not.toThrow()
  })
})

describe('a viewer told how to open (the focus demo sheet and the details viewer)', () => {
  it('opens on the given mode whatever the device remembers', () => {
    for (const saved of ANATOMY_MODES) expect(resolveViewerMode('clay', saved, null), saved).toBe('clay')
  })

  it('shows the mode picked in it, for that viewer only', () => {
    expect(resolveViewerMode('clay', 'work', 'muscles')).toBe('muscles')
  })

  it('without an opening mode the saved one decides, as on the exercise page', () => {
    for (const saved of ANATOMY_MODES) expect(resolveViewerMode(undefined, saved, null), saved).toBe(saved)
  })
})
