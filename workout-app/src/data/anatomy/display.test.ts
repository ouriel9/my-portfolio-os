// @vitest-environment node
/**
 * The §8.2 render rules as data: uniform unless sourced, hatching, stabilisers, the v2 fallback.
 */
import { describe, expect, it } from 'vitest'
import { displayRegions, fallbackDisplay, type DisplayRegion } from './display'
import { clipWorkMap, workMapFor } from './workMaps'
import { regionsOfMuscle } from './regions'

const OFF = { showReasoningSplits: false }
const ON = { showReasoningSplits: true }

function shown(id: string, opts = OFF): DisplayRegion[] {
  const m = clipWorkMap(id)
  if (!m) throw new Error(id)
  return displayRegions(m, opts)
}
const at = (rs: DisplayRegion[], region: string) => {
  const r = rs.find((x) => x.region === region)
  if (!r) throw new Error(`no ${region}`)
  return r
}

describe('rule 1: uniform unless sourced', () => {
  it('draws a pectoralis split only where B evidence supports it', () => {
    for (const id of ['decline-barbell-bench-press', 'cable-crossover', 'pec-deck']) {
      const pec = shown(id).filter((r) => r.region.startsWith('pec-major.'))
      expect(pec.length, id).toBeGreaterThan(0)
      expect(new Set(pec.map((r) => r.level)), id).toEqual(new Set([3]))
    }
    const incline = shown('incline-barbell-bench-press')
    expect(at(incline, 'pec-major.clavicular').level).toBe(3)
    expect(at(incline, 'pec-major.sternocostal').level).toBe(2)
    expect(at(incline, 'pec-major.abdominal').level).toBe(2)
    const flat = shown('barbell-bench-press')
    expect(at(flat, 'pec-major.sternocostal').level).toBe(3)
    expect(at(flat, 'pec-major.clavicular').level).toBe(2)
  })

  it('draws the triceps flat for the pushdown (the long-head claim is C)', () => {
    const tri = shown('rope-triceps-pushdown').filter((r) => r.region.startsWith('triceps.'))
    expect(tri.map((r) => r.level)).toEqual([3, 3, 3])
    expect(tri.some((r) => r.reasoningSplit)).toBe(true)
  })

  it('draws the along split for the incline curl and the preacher curl, not for the seated leg curl', () => {
    const inc = at(shown('seated-dumbbell-curl'), 'biceps.long')
    expect(inc.level).toBe(3)
    expect(inc.along).toEqual({ proximal: 3, distal: 2 })
    const pre = at(shown('preacher-curl-machine'), 'biceps.short')
    expect(pre.along!.distal).toBeGreaterThan(pre.along!.proximal)
    for (const r of shown('seated-leg-curl')) expect(r.along, r.region).toBeUndefined()
  })

  it('a C region in a muscle with B evidence is raised to the nearest B level above it', () => {
    // Biceps: the short head is C in the incline curl; it is drawn at the long head's level.
    const curl = shown('seated-dumbbell-curl')
    expect(at(curl, 'biceps.short').level).toBe(at(curl, 'biceps.long').level)
  })

  it('a muscle with no A/B region at all is drawn at its maximum', () => {
    const lats = shown('lat-pulldown').filter((r) => r.region.startsWith('lats.'))
    expect(new Set(lats.map((r) => r.level)).size).toBe(1)
  })

  it('showReasoningSplits reveals the data levels, hatched', () => {
    const pushdown = clipWorkMap('rope-triceps-pushdown')!
    const revealed = displayRegions(pushdown, ON).filter((r) => r.region.startsWith('triceps.'))
    const data = pushdown.regions.filter((w) => w.region.startsWith('triceps.')).map((w) => w.work)
    expect(revealed.map((r) => r.level)).toEqual(data)
    for (const r of revealed.filter((x) => x.reasoningSplit)) expect(r.hatched).toBe(true)
    const legCurl = displayRegions(clipWorkMap('seated-leg-curl')!, ON)
    expect(legCurl.some((r) => r.along)).toBe(true)
  })

  it('never changes A/B levels, with or without the reasoning splits', () => {
    for (const id of ['leg-extension', 'barbell-back-squat', 'seated-leg-curl', 'leg-press-calf-raise']) {
      const m = clipWorkMap(id)!
      const off = displayRegions(m, OFF)
      for (const w of m.regions) {
        if (w.evidence === 'A' || w.evidence === 'B') expect(at(off, w.region).level, `${id} ${w.region}`).toBe(w.work)
      }
    }
  })
})

describe('rules 2 and 4: hatching and stabilisers', () => {
  it('hatches contested and C/D regions, not A/B ones', () => {
    const incline = shown('incline-barbell-bench-press')
    expect(at(incline, 'pec-major.clavicular').hatched).toBe(true) // B, angle contested
    const le = shown('leg-extension')
    expect(at(le, 'rectus-femoris').hatched).toBe(false)
    for (const r of shown('cable-crossover')) if (r.evidence === 'C' || r.evidence === 'D') expect(r.hatched).toBe(true)
  })

  it('a level-1 isometric region is a stabiliser (outline only)', () => {
    const plank = shown('plank')
    const stab = plank.filter((r) => r.stabiliser)
    expect(stab.length).toBeGreaterThan(0)
    for (const r of stab) expect(r.level).toBe(1)
    const squat = shown('barbell-back-squat')
    expect(squat.some((r) => r.stabiliser)).toBe(true)
  })

  it('marks deep regions deep', () => {
    expect(at(shown('leg-press-calf-raise'), 'soleus').deep).toBe(true)
    expect(at(shown('leg-extension'), 'rectus-femoris').deep).toBe(false)
  })
})

describe('variants and the fallback', () => {
  it('variant maps render through the same rules', () => {
    const half = workMapFor('barbell-back-squat', 'half')!
    expect(displayRegions(half, OFF).length).toBe(half.regions.length)
  })

  it('rule 5: without a map, the v2 highlight (primary 3, secondary 2) on every region of a muscle', () => {
    const fb = fallbackDisplay(['chest'], ['triceps', 'front-delts'])
    for (const r of regionsOfMuscle('chest')) expect(at(fb, r).level).toBe(3)
    for (const r of regionsOfMuscle('triceps')) expect(at(fb, r).level).toBe(2)
    expect(fb.every((r) => r.evidence === null && !r.hatched)).toBe(true)
    expect(new Set(fb.map((r) => r.region)).size).toBe(fb.length)
  })
})
