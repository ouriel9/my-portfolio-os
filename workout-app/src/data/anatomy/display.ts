/**
 * What the renderer draws for a work map: the rendering rules of V3-SPEC §8.2 applied as pure data,
 * so the shader side (later) only paints levels and flags.
 *
 * 1. Uniform unless sourced. Inside one anatomical muscle (the parts of the pectoralis major, the
 *    heads of the triceps), a region whose level rests on C or D evidence is never drawn LOWER than
 *    the nearest A/B level above it in that muscle; a muscle with no A/B region is drawn flat at its
 *    maximum. An `along` split is drawn only when its own grade is A or B. `showReasoningSplits`
 *    reveals the hidden splits, hatched (§17 decision 26).
 * 2. Contested or limited (C, D) evidence is hatched.
 * 4. A level-1 isometric region is a stabiliser: outline only.
 * 5. Without a map: the v2 highlight, primary → 3 and secondary → 2 on all of a muscle's regions.
 *
 * (Rule 3, "the variant must match the clip", is `clipWorkMap` in `workMaps.ts`.)
 */
import type { MuscleId } from '@/core/types'
import { regionDef, regionsOfMuscle, type RegionId } from './regions'
import { isSourcedGrade, type AlongSplit, type Evidence, type RegionalWorkMap, type WorkLevel, type WorkSide } from './workMap'

export interface DisplayRegion {
  region: RegionId
  side: WorkSide
  level: Exclude<WorkLevel, 0>
  /** Present only when the split along the muscle is drawn. */
  along?: AlongSplit
  /** Screen-space hatch: contested or limited evidence, or a revealed reasoning split. */
  hatched: boolean
  /** True when the data holds a finer split than drawn (or, with `showReasoningSplits`, this region is one). */
  reasoningSplit: boolean
  /** Level 1 and isometric: outline only. */
  stabiliser: boolean
  deep: boolean
  /** null for the v2 fallback (no map). */
  evidence: Evidence | null
  contested: boolean
}

export interface DisplayOptions {
  showReasoningSplits: boolean
}

const clampLevel = (v: number): WorkLevel => Math.max(0, Math.min(3, v)) as WorkLevel

function shiftAlong(a: AlongSplit, by: number): AlongSplit {
  const out: AlongSplit = { proximal: clampLevel(a.proximal + by), distal: clampLevel(a.distal + by) }
  if (a.middle !== undefined) out.middle = clampLevel(a.middle + by)
  return out
}

export function displayRegions(map: RegionalWorkMap, opts: DisplayOptions): DisplayRegion[] {
  const groups = new Map<string, RegionalWorkMap['regions']>()
  for (const w of map.regions) {
    const key = `${regionDef(w.region).muscle}|${w.side ?? 'both'}`
    const g = groups.get(key)
    if (g) g.push(w)
    else groups.set(key, [w])
  }
  return map.regions.map((w) => {
    const def = regionDef(w.region)
    const group = groups.get(`${def.muscle}|${w.side ?? 'both'}`) ?? [w]
    const sourced = group.filter((g) => isSourcedGrade(g.evidence)).map((g) => g.work as number)
    let flat: number = w.work
    if (!isSourcedGrade(w.evidence)) {
      if (!sourced.length) flat = Math.max(...group.map((g) => g.work))
      else flat = Math.min(...sourced.filter((l) => l >= w.work), Infinity)
      if (!Number.isFinite(flat)) flat = w.work
    }
    const levelHidden = flat !== w.work
    const alongSourced = w.along ? isSourcedGrade(w.alongEvidence ?? w.evidence) : true
    const reasoningSplit = levelHidden || !alongSourced
    const show = opts.showReasoningSplits
    const level = (show ? w.work : flat) as Exclude<WorkLevel, 0>
    let along: AlongSplit | undefined
    if (w.along && (show || alongSourced)) along = show ? { ...w.along } : shiftAlong(w.along, flat - w.work)
    const contested = !!w.contested
    const out: DisplayRegion = {
      region: w.region,
      side: w.side ?? 'both',
      level,
      hatched: contested || !isSourcedGrade(w.evidence) || (show && reasoningSplit),
      reasoningSplit,
      stabiliser: w.work === 1 && w.mode === 'isometric',
      deep: def.depth === 'deep',
      evidence: w.evidence,
      contested,
    }
    if (along) out.along = along
    return out
  })
}

/** Rule 5: the v2 highlight on the atlas, for exercises without a (matching) map. */
export function fallbackDisplay(primary: readonly MuscleId[], secondary: readonly MuscleId[]): DisplayRegion[] {
  const out: DisplayRegion[] = []
  const seen = new Set<string>()
  const add = (m: MuscleId, level: 2 | 3) => {
    for (const region of regionsOfMuscle(m)) {
      if (seen.has(region)) continue
      seen.add(region)
      out.push({
        region, side: 'both', level, hatched: false, reasoningSplit: false, stabiliser: false,
        deep: regionDef(region).depth === 'deep', evidence: null, contested: false,
      })
    }
  }
  for (const m of primary) add(m, 3)
  for (const m of secondary) add(m, 2)
  return out
}
