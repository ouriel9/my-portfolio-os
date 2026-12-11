// @vitest-environment node
/**
 * Contract tests for the anatomy data (V3-SPEC §12.1 phase 3 "Contract", §8.2-§8.5, X5-X8).
 */
import { describe, expect, it } from 'vitest'
import { MUSCLES } from '@/core/types'
import { LIBRARY } from '@/data/library'
import { EXERCISE_META } from '@/data/exerciseMeta'
import { CLIP_IDS } from '@/demo3d/clip-ids'
import { REGIONS, REGION_IDS, isRegionId, regionDef, regionsOfMuscle } from './regions'
import { SOURCES, SOURCE_KEYS, isSourceKey } from './sources'
import { CLIP_VARIANTS, clipVariantOf } from './clipVariants'
import { DEFAULT_WORK_MAPS, VARIANT_WORK_MAPS, WORK_MAPS, clipWorkMap, workMapFor } from './workMaps'
import { isSourcedGrade, levelCredit, validateWorkMap, type RegionalWorkMap } from './workMap'
import {
  ADDITIONAL_CHANGES,
  ALL_CHANGES,
  SPEC_CHANGES,
  allListChanges,
  derivedLists,
  derivedListsFor,
  muscleWork,
  setCredits,
  withWorkMapLists,
} from './derived'

const levelOf = (m: RegionalWorkMap, region: string) => m.regions.find((w) => w.region === region)
const def = (id: string) => {
  const m = clipWorkMap(id)
  if (!m) throw new Error(`no clip map for ${id}`)
  return m
}

describe('region atlas (X8)', () => {
  it('has unique ids and codes', () => {
    expect(new Set(REGION_IDS).size).toBe(REGIONS.length)
    expect(new Set(REGIONS.map((r) => r.code)).size).toBe(REGIONS.length)
  })

  it('is the [ana §5.1] atlas plus the four X8 regions, with brevis and pectineus folded in', () => {
    for (const id of ['supraspinatus', 'quadratus-lumborum', 'gluteus-minimus', 'tibialis-anterior']) expect(isRegionId(id)).toBe(true)
    for (const id of ['adductor-brevis', 'pectineus']) expect(isRegionId(id)).toBe(false)
    expect(REGIONS.length).toBe(56)
  })

  it('rolls every region up to a valid MuscleId or null', () => {
    for (const r of REGIONS) {
      if (r.rollUp !== null) expect(MUSCLES).toContain(r.rollUp)
    }
    const nulls = REGIONS.filter((r) => r.rollUp === null).map((r) => r.id).sort()
    expect(nulls).toEqual(['serratus-anterior', 'supraspinatus', 'tibialis-anterior'])
  })

  it('covers every MuscleId with at least one region', () => {
    for (const m of MUSCLES) expect(regionsOfMuscle(m).length, m).toBeGreaterThan(0)
  })

  it('names every region in Hebrew and English, without emoji', () => {
    for (const r of REGIONS) {
      expect(r.name.he.trim()).not.toBe('')
      expect(r.name.en.trim()).not.toBe('')
      expect(/[֐-׿]/.test(r.name.he), r.id).toBe(true)
      expect(/\p{Extended_Pictographic}/u.test(r.name.he + r.name.en)).toBe(false)
    }
  })

  it('marks the §8.1 deep muscles deep', () => {
    for (const id of ['brachialis', 'vastus-intermedius', 'biceps-femoris.short', 'soleus', 'rhomboids', 'iliopsoas', 'internal-oblique', 'supraspinatus', 'infraspinatus', 'teres-minor']) {
      expect(regionDef(id).depth, id).toBe('deep')
    }
  })

  it('throws on an unknown region id', () => {
    expect(() => regionDef('pec-minor')).toThrow(/unknown anatomy region/)
  })
})

describe('sources', () => {
  it('every source has a year, a title and a link or a stated reason for none', () => {
    for (const [k, s] of Object.entries(SOURCES)) {
      expect(s.title.length, k).toBeGreaterThan(5)
      expect(s.year, k).toBeGreaterThan(1900)
      if (!('url' in s)) expect(['recalled'], k).toContain(s.verified)
    }
  })

  it('links only over https', () => {
    for (const [k, s] of Object.entries(SOURCES)) if ('url' in s && s.url) expect(s.url.startsWith('https://'), k).toBe(true)
  })

  it('every source key used by a map exists', () => {
    for (const m of WORK_MAPS) for (const w of m.regions) for (const s of w.sources) expect(isSourceKey(s), `${m.exerciseId} ${s}`).toBe(true)
    expect(SOURCE_KEYS.length).toBeGreaterThan(50)
  })
})

describe('work maps: contract (§12.1)', () => {
  it('every map passes validation (ids, levels, grades, along rule, sources)', () => {
    const errors = WORK_MAPS.flatMap(validateWorkMap)
    expect(errors).toEqual([])
  })

  it('rejects unknown region ids and source keys', () => {
    const bad = {
      exerciseId: 'x', variant: 'y', evidence: 'B',
      regions: [
        { region: 'pec-major.lower', work: 3, evidence: 'C', basis: ['moment-arm'], sources: [] },
        { region: 'deltoid.anterior', work: 2, evidence: 'B', basis: ['emg'], sources: ['nobody2099'] },
      ],
    } as unknown as RegionalWorkMap
    const errs = validateWorkMap(bad)
    expect(errs.some((e) => e.includes('pec-major.lower') && e.includes('unknown region id'))).toBe(true)
    expect(errs.some((e) => e.includes('unknown source nobody2099'))).toBe(true)
  })

  it('rejects levels and grades out of range and a broken along split', () => {
    const bad = {
      exerciseId: 'x', variant: 'y', evidence: 'E',
      regions: [
        { region: 'biceps.long', work: 4, evidence: 'B', basis: ['emg'], sources: ['oliveira2009'] },
        { region: 'biceps.short', work: 3, evidence: 'Z', basis: ['emg'], sources: ['oliveira2009'], along: { proximal: 2, distal: 2 } },
        { region: 'brachialis', work: 2, evidence: 'A', basis: ['emg'], sources: [] },
      ],
    } as unknown as RegionalWorkMap
    const errs = validateWorkMap(bad).join('\n')
    expect(errs).toMatch(/row evidence E/)
    expect(errs).toMatch(/work 4 is not 1-3/)
    expect(errs).toMatch(/evidence Z/)
    expect(errs).toMatch(/max\(along\) 2 !== work 3/)
    expect(errs).toMatch(/brachialis: grade A without a source/)
  })

  it('every library exercise has a clip and a variant, and exactly one map whose variant matches its clip', () => {
    const libIds = LIBRARY.map((e) => e.id).sort()
    expect(libIds.length).toBe(44)
    expect(Object.keys(CLIP_VARIANTS).sort()).toEqual(libIds)
    expect(Object.keys(EXERCISE_META).sort()).toEqual(libIds)
    for (const id of libIds) {
      expect(CLIP_IDS, id).toContain(id)
      const matching = WORK_MAPS.filter((m) => m.exerciseId === id && m.variant === clipVariantOf(id))
      expect(matching.length, id).toBe(1)
    }
    expect(DEFAULT_WORK_MAPS.length).toBe(44)
    expect(new Set(DEFAULT_WORK_MAPS.map((m) => m.exerciseId)).size).toBe(44)
  })

  it('variants are separate entries keyed by variant, for library exercises, never the clip\'s own', () => {
    const keys = WORK_MAPS.map((m) => `${m.exerciseId}/${m.variant}`)
    expect(new Set(keys).size).toBe(keys.length)
    for (const m of VARIANT_WORK_MAPS) {
      expect(clipVariantOf(m.exerciseId), m.exerciseId).not.toBeNull()
      expect(m.variant).not.toBe(clipVariantOf(m.exerciseId))
    }
    expect(VARIANT_WORK_MAPS.length).toBeGreaterThanOrEqual(11)
  })

  it('A and B rows and regions have sources', () => {
    for (const m of WORK_MAPS) {
      if (isSourcedGrade(m.evidence)) expect(m.regions.some((w) => w.sources.length > 0), m.exerciseId).toBe(true)
      for (const w of m.regions) if (isSourcedGrade(w.evidence)) expect(w.sources.length, `${m.exerciseId} ${w.region}`).toBeGreaterThan(0)
    }
  })

  it('non-uniform levels inside one anatomical muscle are sourced', () => {
    for (const m of WORK_MAPS) {
      const byMuscle = new Map<string, typeof m.regions>()
      for (const w of m.regions) {
        const k = `${regionDef(w.region).muscle}|${w.side ?? 'both'}`
        byMuscle.set(k, [...(byMuscle.get(k) ?? []), w])
      }
      for (const [k, ws] of byMuscle) {
        if (new Set(ws.map((w) => w.work)).size > 1) {
          expect(ws.some((w) => w.sources.length > 0), `${m.exerciseId}/${m.variant} ${k}`).toBe(true)
        }
      }
      for (const w of m.regions) if (w.along) expect(w.sources.length, `${m.exerciseId} ${w.region} along`).toBeGreaterThan(0)
    }
  })

  it('the derived primary list is non-empty for every map', () => {
    for (const m of WORK_MAPS) expect(derivedLists(m).primary.length, `${m.exerciseId}/${m.variant}`).toBeGreaterThan(0)
  })

  it('stores no percentages and no %MVIC anywhere in the anatomy data', () => {
    // URLs are dropped: percent-encoding in a link is not a stored percentage.
    const blob = JSON.stringify({ REGIONS, SOURCES, WORK_MAPS, ALL_CHANGES, CLIP_VARIANTS }, (k, v) => (k === 'url' ? undefined : v))
    expect(blob).not.toMatch(/%|\u066A|percent|MVIC|אחוז/i)
    for (const m of WORK_MAPS) for (const w of m.regions) {
      expect(Number.isInteger(w.work), `${m.exerciseId} ${w.region}`).toBe(true)
      if (w.along) for (const v of Object.values(w.along)) expect(Number.isInteger(v)).toBe(true)
    }
  })

  it('notes are bilingual and avoid addressing the reader (D14)', () => {
    const notes = WORK_MAPS.flatMap((m) => [m.note, ...m.regions.map((w) => w.note)]).filter((n) => n != null)
    expect(notes.length).toBeGreaterThan(10)
    for (const n of [...notes, ...ALL_CHANGES.map((c) => c.reason)]) {
      expect(n.he.trim()).not.toBe('')
      expect(n.en.trim()).not.toBe('')
      // Second-person forms only; "את" alone is usually the object marker, so it is not checked.
      expect(n.he).not.toMatch(/(^|\s)(אתה|שלך|עליך|תעשה|תבצע|תרגיש)(\s|$|[.,;:])/)
      expect(n.en).not.toMatch(/\byou(r)?\b/i)
    }
  })

  it("a map's own note reaches the viewer: one of its regions carries it", () => {
    // The region sheet shows region notes only, so a row's caveat on the map alone would never be read.
    for (const m of WORK_MAPS) {
      if (!m.note) continue
      const carried = m.regions.some((r) => r.note?.en === m.note!.en)
      expect(carried, `${m.exerciseId}/${m.variant}`).toBe(true)
    }
  })
})

describe('§8.3: what the map shows strongly', () => {
  it('leg extension → rectus femoris (A); squat and leg press barely train it', () => {
    const le = def('leg-extension')
    expect(le.evidence).toBe('A')
    expect(levelOf(le, 'rectus-femoris')).toMatchObject({ work: 3, evidence: 'A' })
    for (const id of ['barbell-back-squat', 'leg-press']) {
      const m = def(id)
      expect(levelOf(m, 'rectus-femoris')?.work, id).toBe(1)
      for (const v of ['vastus-lateralis', 'vastus-medialis', 'vastus-intermedius']) expect(levelOf(m, v)?.work).toBe(3)
    }
    expect(levelOf(def('barbell-back-squat'), 'gluteus-maximus.lower')?.work).toBe(3)
    expect(levelOf(def('barbell-back-squat'), 'adductor-magnus')?.work).toBeGreaterThanOrEqual(2)
    expect(def('barbell-back-squat').evidence).toBe('A')
  })

  it('incline press → clavicular pec, flat press → sternocostal (B, angle contested)', () => {
    for (const id of ['incline-barbell-bench-press', 'incline-dumbbell-press']) {
      const m = def(id)
      expect(levelOf(m, 'pec-major.clavicular')).toMatchObject({ work: 3, evidence: 'B', contested: true })
      expect(levelOf(m, 'pec-major.sternocostal')?.work).toBe(2)
    }
    for (const id of ['barbell-bench-press', 'dumbbell-bench-press']) {
      const m = def(id)
      expect(levelOf(m, 'pec-major.sternocostal')).toMatchObject({ work: 3, evidence: 'B' })
      expect(levelOf(m, 'pec-major.clavicular')?.work).toBe(2)
    }
  })

  it('overhead triceps extension → all heads, B', () => {
    const m = def('overhead-cable-triceps-extension')
    for (const h of ['triceps.long', 'triceps.lateral', 'triceps.medial']) expect(levelOf(m, h)).toMatchObject({ work: 3, evidence: 'B' })
  })

  it('incline curl → proximal, preacher → distal (B); the head split is C', () => {
    const inc = levelOf(def('seated-dumbbell-curl'), 'biceps.long')
    expect(inc?.alongEvidence ?? inc?.evidence).toBe('B')
    expect(inc!.along!.proximal).toBeGreaterThan(inc!.along!.distal)
    const pre = levelOf(def('preacher-curl-machine'), 'biceps.short')
    expect(pre?.alongEvidence ?? pre?.evidence).toBe('B')
    expect(pre!.along!.distal).toBeGreaterThan(pre!.along!.proximal)
    expect(levelOf(def('seated-dumbbell-curl'), 'biceps.short')?.evidence).toBe('C')
    expect(levelOf(def('preacher-curl-machine'), 'biceps.long')?.evidence).toBe('C')
  })

  it('seated leg curl → biarticular hamstrings more than the lying curl (B)', () => {
    expect(levelOf(def('seated-leg-curl'), 'semimembranosus')).toMatchObject({ work: 3, evidence: 'B' })
    expect(levelOf(def('lying-leg-curl'), 'semimembranosus')).toMatchObject({ work: 2, evidence: 'B' })
    expect(levelOf(def('lying-leg-curl'), 'biceps-femoris.long')).toMatchObject({ work: 2, evidence: 'B' })
  })

  it('straight-knee calf raise → gastrocnemius over soleus (B)', () => {
    const m = def('leg-press-calf-raise')
    expect(levelOf(m, 'gastrocnemius.medial')).toMatchObject({ work: 3, evidence: 'B' })
    expect(levelOf(m, 'soleus')).toMatchObject({ work: 2, evidence: 'B' })
  })

  it('hip abduction → gluteus medius / minimus and the upper gluteus maximus (B)', () => {
    const m = def('hip-abduction-machine')
    expect(levelOf(m, 'gluteus-medius')?.work).toBe(3)
    expect(levelOf(m, 'gluteus-minimus')?.work).toBe(2)
    expect(levelOf(m, 'gluteus-maximus.upper')).toMatchObject({ work: 3, evidence: 'B' })
    expect(levelOf(m, 'gluteus-maximus.lower')).toMatchObject({ work: 1, evidence: 'B' })
  })

  it('only these claims carry A/B splits inside a P1 muscle; reasoning-only splits are C', () => {
    // §17 decision 26: lats thirds, upper / lower abs, "lower chest" are reasoning only. Within such a
    // muscle every A/B-graded region must share one level, so the default render is uniform.
    for (const m of WORK_MAPS) {
      for (const muscle of ['latissimus-dorsi', 'rectus-abdominis']) {
        const ab = m.regions.filter((w) => regionDef(w.region).muscle === muscle && isSourcedGrade(w.evidence))
        expect(new Set(ab.map((w) => w.work)).size, `${m.exerciseId}/${m.variant} ${muscle}`).toBeLessThanOrEqual(1)
      }
    }
    for (const id of ['decline-barbell-bench-press', 'cable-crossover', 'parallel-bar-dip']) {
      for (const w of def(id).regions.filter((x) => x.region.startsWith('pec-major.'))) expect(w.evidence, id).toBe('C')
    }
  })
})

describe('derived lists and volume (§8.4, X5, X7)', () => {
  it('level 3 → primary (1 set), level 2 → secondary (0.5), level 1 → nothing', () => {
    expect([levelCredit(3), levelCredit(2), levelCredit(1), levelCredit(0)]).toEqual([1, 0.5, 0, 0])
    const m = def('barbell-back-squat')
    expect(muscleWork(m, 'quads')).toBe(3)
    expect(muscleWork(m, 'hamstrings')).toBe(1)
    expect(setCredits(m)).toEqual({ 'lower-back': 0.5, glutes: 1, adductors: 0.5, quads: 1 })
  })

  it('the derived lists differ from today exactly by the pinned change list (§8.4 + the additional changes)', () => {
    const actual = allListChanges(LIBRARY).map((c) => `${c.exerciseId} ${c.muscle} ${c.from}→${c.to}`).sort()
    const pinned = ALL_CHANGES.map((c) => `${c.exerciseId} ${c.muscle} ${c.from}→${c.to}`).sort()
    expect(actual).toEqual(pinned)
  })

  it('reproduces every change V3-SPEC §8.4 lists', () => {
    expect(SPEC_CHANGES.length).toBe(21)
    const ids = new Set(SPEC_CHANGES.map((c) => c.exerciseId))
    expect(ids.size).toBe(19)
    for (const c of SPEC_CHANGES) {
      const ex = LIBRARY.find((e) => e.id === c.exerciseId)!
      const d = derivedListsFor(c.exerciseId)!
      const role = (l: { primary: string[]; secondary: string[] }) =>
        l.primary.includes(c.muscle) ? 'primary' : l.secondary.includes(c.muscle) ? 'secondary' : null
      expect(role(ex), `${c.exerciseId} ${c.muscle} today`).toBe(c.from)
      expect(role(d), `${c.exerciseId} ${c.muscle} derived`).toBe(c.to)
    }
    expect(ADDITIONAL_CHANGES.every((c) => !SPEC_CHANGES.some((s) => s.exerciseId === c.exerciseId && s.muscle === c.muscle))).toBe(true)
  })

  it('withWorkMapLists swaps in the derived lists for library exercises only', () => {
    const custom = { ...LIBRARY[0], id: 'custom-1', primary: ['chest' as const], secondary: [] }
    const lookup = (id: string) => (id === 'custom-1' ? custom : LIBRARY.find((e) => e.id === id))
    const wrapped = withWorkMapLists(lookup)
    expect(wrapped('custom-1')).toBe(custom)
    expect(wrapped('nope')).toBeUndefined()
    expect(wrapped('leg-press')?.primary).toEqual(['quads'])
    expect(wrapped('leg-press')?.secondary).toEqual(['glutes', 'adductors'])
    expect(wrapped('leg-press')?.id).toBe('leg-press')
  })

  it('variant lookups', () => {
    expect(workMapFor('barbell-back-squat', 'half')).not.toBeNull()
    expect(workMapFor('barbell-back-squat', 'nope')).toBeNull()
    expect(clipWorkMap('custom-xyz')).toBeNull()
  })
})
