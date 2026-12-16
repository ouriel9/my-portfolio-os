import { describe, expect, it } from 'vitest'
import { LIBRARY } from '@/data/library'
import type { ExerciseDef } from '@/core/types'
import { fold, searchRanked } from './search'

const ids = (list: ExerciseDef[]) => list.map((e) => e.id)
const top = (q: string, locale: 'he' | 'en' = 'en', boost?: (id: string) => number) =>
  ids(searchRanked(LIBRARY, q, locale, { boost }))

describe('fold', () => {
  it('folds case, niqqud, geresh, final letters and construct-state endings', () => {
    expect(fold('Squat')).toBe('squat')
    expect(fold("בנץ' פרס")).toBe('בנצ פרס')
    expect(fold('לחיצת חזה')).toBe(fold('לחיצה חזה'))
    expect(fold('כתפיים')).toBe('כתפיימ')
  })
})

describe('rankExercises', () => {
  it('returns the input order for an empty query', () => {
    expect(top('')).toEqual(ids(LIBRARY))
    expect(top('   ')).toEqual(ids(LIBRARY))
  })

  it('puts an exact name first', () => {
    expect(top('plank')[0]).toBe('plank')
    expect(top('Face Pull')[0]).toBe('face-pull')
    expect(top('מתח', 'he')[0]).toBe('pull-up')
  })

  it('ranks a name that starts with the query above mid-name matches', () => {
    const r = top('leg')
    expect(['leg-extension', 'leg-press-calf-raise']).toContain(r[0])
    expect(r).toContain('seated-leg-curl')
    expect(r.indexOf('leg-extension')).toBeLessThan(r.indexOf('seated-leg-curl'))
  })

  it('prefers word starts over substrings', () => {
    const r = top('curl')
    // every result contains "curl"; "Barbell Curl" (word start) beats nothing that only contains it mid-word
    expect(r.length).toBeGreaterThan(4)
    expect(r.slice(0, 5)).toContain('barbell-curl')
  })

  it('finds Hebrew exercises in Hebrew, including construct-state spelling', () => {
    expect(top('סקוואט', 'he')[0]).toBe('barbell-back-squat')
    expect(top('לחיצה חזה', 'he')).toContain('barbell-bench-press')
    expect(top('לחיצת חזה', 'he')).toContain('decline-barbell-bench-press')
  })

  it('finds English names while the UI is in Hebrew (and vice versa)', () => {
    expect(top('pec deck', 'he')[0]).toBe('pec-deck')
    expect(top('לג פרס', 'en')[0]).toBe('leg-press')
  })

  it('matches aliases', () => {
    expect(top('OHP')[0]).toBe('standing-overhead-press')
    expect(top("בנץ' פרס", 'he')[0]).toBe('barbell-bench-press')
    expect(top('RDL')[0]).toBe('romanian-deadlift')
    expect(top('פק דק', 'he')[0]).toBe('pec-deck')
  })

  it('ranks exercises named with the word above alias-only matches ("bench")', () => {
    for (const locale of ['en', 'he'] as const) {
      const r = top('bench', locale)
      const named = ['barbell-bench-press', 'dumbbell-bench-press', 'decline-barbell-bench-press', 'incline-barbell-bench-press']
      const aliasOnly = ['one-arm-dumbbell-row', 'barbell-hip-thrust', 'incline-dumbbell-press']
      for (const n of named) for (const a of aliasOnly) expect(r.indexOf(n)).toBeLessThan(r.indexOf(a))
      expect(r[0]).toBe('barbell-bench-press')
    }
    // "45° Side Bend" (alias "… 45-Degree Bench") matches late: even in the program + recent, it stays below
    const boosted = top('bench', 'en', (id) => (id === 'side-back-extension' ? 10 : id === 'barbell-bench-press' ? 6 : 0))
    expect(boosted[0]).toBe('barbell-bench-press')
    expect(boosted.indexOf('dumbbell-bench-press')).toBeLessThan(boosted.indexOf('side-back-extension'))
  })

  it('requires every term somewhere in the fields', () => {
    expect(top('bench decline')).toEqual(['decline-barbell-bench-press'])
    expect(top('zzqx')).toEqual([])
  })

  it('uses the boost only to break near-ties', () => {
    const plain = top('bench press')
    const boosted = top('bench press', 'en', (id) => (id === 'dumbbell-bench-press' ? 6 : 0))
    expect(boosted.indexOf('dumbbell-bench-press')).toBeLessThanOrEqual(plain.indexOf('dumbbell-bench-press'))
    // a boost never lifts a weak match over an exact one
    expect(top('plank', 'en', (id) => (id === 'ab-crunch-machine' ? 6 : 0))[0]).toBe('plank')
  })

  it('handles custom exercises with only one language', () => {
    const custom: ExerciseDef = {
      ...LIBRARY[0],
      id: 'custom-1',
      name: { he: 'חתירה במכונת המר', en: 'חתירה במכונת המר', fr: 'חתירה במכונת המר' },
      aliases: undefined,
      custom: true,
    }
    expect(ids(searchRanked([...LIBRARY, custom], 'המר', 'en'))[0]).toBe('custom-1')
  })
})
