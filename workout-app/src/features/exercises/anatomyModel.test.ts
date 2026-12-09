import { describe, expect, it } from 'vitest'
import { LIBRARY } from '@/data/library'
import { SOURCES, type SourceDef } from '@/data/anatomy'
import { evidenceStrength, exerciseAnatomy, sourceUrl, targetForTap } from './anatomyModel'

const bench = LIBRARY.find((e) => e.id === 'barbell-bench-press')!

describe('exercise anatomy model', () => {
  it('lists the bench press regions from its cited map, highest level first', () => {
    const a = exerciseAnatomy(bench, { showReasoningSplits: false })
    expect(a.map?.exerciseId).toBe('barbell-bench-press')
    expect(a.rows.length).toBe(a.display.length)
    const levels = a.rows.map((r) => r.level)
    expect([...levels].sort((x, y) => y - x)).toEqual(levels)
    const pec = a.rows.find((r) => r.region === 'pec-major.sternocostal')!
    expect(pec.evidence).not.toBeNull()
    expect(pec.sources.length).toBeGreaterThan(0)
    expect(pec.name.he).toContain('החזה הגדול')
  })

  it('a custom exercise (even one that moves like the bench press) falls back to its own lists', () => {
    const custom = { ...bench, id: 'custom-1', custom: true, primary: ['chest' as const], secondary: ['triceps' as const] }
    const a = exerciseAnatomy(custom, { showReasoningSplits: false })
    expect(a.map).toBeNull()
    expect(a.rows.every((r) => r.evidence === null)).toBe(true)
    expect(a.rows.find((r) => r.rollUp === 'chest')?.level).toBe(3)
    expect(a.rows.find((r) => r.rollUp === 'triceps')?.level).toBe(2)
  })

  it('a tap opens the tapped region on its side, the strongest row of a tapped v2 group, or the unworked region', () => {
    const { rows } = exerciseAnatomy(bench, { showReasoningSplits: false })
    const t1 = targetForTap(rows, { region: 'pec-major.clavicular', side: 'l', group: 'upper-chest' })
    expect(t1).toMatchObject({ kind: 'row', row: { region: 'pec-major.clavicular' } })
    const t2 = targetForTap(rows, { region: null, side: 'r', group: 'triceps' })
    expect(t2?.kind).toBe('row')
    expect(t2?.kind === 'row' && t2.row.rollUp).toBe('triceps')
    const t3 = targetForTap(rows, { region: null, side: 'l', group: 'calves' })
    expect(t3?.kind).toBe('region')
    expect(targetForTap(rows, null)).toBeNull()
    expect(targetForTap(rows, { region: null, side: null, group: null })).toBeNull()
  })

  it('maps grades to the three badges and every source to an external link when it has one', () => {
    expect(['A', 'B', 'C', 'D'].map((e) => evidenceStrength(e as 'A'))).toEqual(['strong', 'moderate', 'limited', 'limited'])
    expect(sourceUrl({ doi: '10.1/x' })).toBe('https://doi.org/10.1/x')
    expect(sourceUrl({ pmid: '123' })).toBe('https://pubmed.ncbi.nlm.nih.gov/123/')
    expect(sourceUrl({})).toBeNull()
    for (const s of Object.values(SOURCES) as SourceDef[]) {
      const url = sourceUrl(s)
      if (url) expect(url).toMatch(/^https:\/\//)
    }
  })
})
