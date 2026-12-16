import { describe, expect, it } from 'vitest'
import { LIBRARY } from '@/data/library'
import { NAMES_FR } from '@/data/namesFr'
import { STRETCH_ITEMS } from '@/data/stretches'

describe('French names (D66)', () => {
  it('names every library exercise and stretch item, and nothing else', () => {
    const ids = [...LIBRARY, ...STRETCH_ITEMS].map((e) => e.id).sort()
    expect(Object.keys(NAMES_FR).sort()).toEqual(ids)
  })

  it('reads as a French name: capital first, no Hebrew, no stray spaces', () => {
    const bad = Object.entries(NAMES_FR).filter(
      ([, n]) => !/^[A-ZÀ-ÖØ-Þ0-9]/.test(n) || /[֐-׿]/.test(n) || n !== n.trim() || /\s{2}/.test(n),
    )
    expect(bad).toEqual([])
  })

  it('differs from the English name (a translation, not a copy), except the loan names', () => {
    const LOANS = new Set(['worlds-greatest', 'leg-extension'])
    const same = [...LIBRARY, ...STRETCH_ITEMS]
      .filter((e) => !LOANS.has(e.id) && NAMES_FR[e.id]?.toLowerCase() === e.name.en.toLowerCase())
      .map((e) => e.id)
    expect(same).toEqual([])
  })
})
