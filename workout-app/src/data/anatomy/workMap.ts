/**
 * The regional work map contract (V3-SPEC §8.2, [reg §4], aligned with [ana §5.2]).
 *
 * Levels are ordinal and RELATIVE within one exercise, never %MVIC or any other percentage:
 * - 3: the target, the muscle that limits the set. Counts as 1 set.
 * - 2: a major synergist. Counts as 0.5 set (X5: only level 2 is "secondary").
 * - 1: a minor synergist or an isometric stabiliser. Drawn, never counted.
 *
 * Evidence (X6): A = at least two longitudinal trials agree; B = one regional trial, or consistent
 * acute data plus mechanics; C = one EMG study, an extrapolation, or mechanics only; D = expert
 * opinion only. `contested` is a separate flag. A region's grade is the grade of ITS level claim
 * (for a region below its muscle's maximum: the claim that it works less).
 */
import type { LocalizedText } from '@/core/types'
import { isRegionId, type RegionId } from './regions'
import { isSourceKey, type SourceKey } from './sources'

export type WorkLevel = 0 | 1 | 2 | 3
export type Evidence = 'A' | 'B' | 'C' | 'D'
export type Basis = 'hypertrophy' | 'acute-imaging' | 'hd-emg' | 'emg' | 'moment-arm' | 'length' | 'expert'
export type WorkSide = 'l' | 'r' | 'both'
export type PeakAt = 'lengthened' | 'mid' | 'shortened'

/** A split along the muscle (proximal = near the origin). Rule: max(along) === work. */
export interface AlongSplit {
  proximal: WorkLevel
  middle?: WorkLevel
  distal: WorkLevel
}

export interface RegionWork {
  region: RegionId
  work: Exclude<WorkLevel, 0>
  /** Only when a source supports a split along the muscle; otherwise the region is uniform. */
  along?: AlongSplit
  /** Grade of the `along` split when it differs from `evidence` (a B region can carry a C split). */
  alongEvidence?: Evidence
  /** 'isometric' = holds a position (bracing, grip, spinal hold). Missing = dynamic. */
  mode?: 'dynamic' | 'isometric'
  /** Where the external resistance profile peaks for this region (stretch emphasis). */
  peakAt?: PeakAt
  evidence: Evidence
  contested?: boolean
  basis: Basis[]
  /** Keys of `sources.ts`. Empty only for a mechanics-only C or D claim. */
  sources: SourceKey[]
  /** Missing = both sides (the one-arm row and the split squat name their working side). */
  side?: WorkSide
  note?: LocalizedText
}

export interface RegionalWorkMap {
  /** `ExerciseDef.id`; its `animation` names the clip. */
  exerciseId: string
  /** The set-up this map describes, e.g. 'incline-30'. The default map's variant is the clip's (`clipVariants.ts`). */
  variant: string
  /** Grade of the row's headline regional claim. */
  evidence: Evidence
  /** The row's headline claim is contested (studies disagree). */
  contested?: boolean
  note?: LocalizedText
  regions: RegionWork[]
}

export const WORK_LEVELS: readonly WorkLevel[] = [0, 1, 2, 3]
export const EVIDENCE_GRADES: readonly Evidence[] = ['A', 'B', 'C', 'D']
export const BASES: readonly Basis[] = ['hypertrophy', 'acute-imaging', 'hd-emg', 'emg', 'moment-arm', 'length', 'expert']

/** A and B: the claim rests on data, so the renderer may draw a split it makes (§8.2 rule 1). */
export const isSourcedGrade = (e: Evidence) => e === 'A' || e === 'B'

/** Weekly volume credit of a level: 3 → 1 set, 2 → 0.5, 1 and 0 → nothing (X5, D16). */
export const levelCredit = (w: WorkLevel): number => (w === 3 ? 1 : w === 2 ? 0.5 : 0)

export const alongMax = (a: AlongSplit): WorkLevel =>
  Math.max(a.proximal, a.distal, a.middle ?? 0) as WorkLevel

const isLevel = (v: unknown): v is WorkLevel => v === 0 || v === 1 || v === 2 || v === 3
const isGrade = (v: unknown): v is Evidence => v === 'A' || v === 'B' || v === 'C' || v === 'D'

/**
 * Every rule the data must keep, as messages (empty = valid). Unknown region ids and source keys
 * are rejected here as well as by the types, because maps can also come from JSON in later phases.
 */
export function validateWorkMap(map: RegionalWorkMap): string[] {
  const at = `${map.exerciseId}/${map.variant}`
  const errs: string[] = []
  if (!map.exerciseId) errs.push(`${at}: no exerciseId`)
  if (!map.variant) errs.push(`${at}: no variant`)
  if (!isGrade(map.evidence)) errs.push(`${at}: row evidence ${String(map.evidence)} is not A-D`)
  if (!map.regions.length) errs.push(`${at}: no regions`)
  const seen = new Set<string>()
  for (const r of map.regions) {
    const here = `${at} ${String(r.region)}`
    if (!isRegionId(r.region)) errs.push(`${here}: unknown region id`)
    const key = `${r.region}|${r.side ?? 'both'}`
    if (seen.has(key)) errs.push(`${here}: listed twice for the same side`)
    seen.add(key)
    if (!(r.work === 1 || r.work === 2 || r.work === 3)) errs.push(`${here}: work ${String(r.work)} is not 1-3`)
    if (!isGrade(r.evidence)) errs.push(`${here}: evidence ${String(r.evidence)} is not A-D`)
    if (r.alongEvidence !== undefined && !isGrade(r.alongEvidence)) errs.push(`${here}: alongEvidence is not A-D`)
    if (r.alongEvidence !== undefined && !r.along) errs.push(`${here}: alongEvidence without along`)
    if (!r.basis.length) errs.push(`${here}: no basis`)
    for (const b of r.basis) if (!BASES.includes(b)) errs.push(`${here}: unknown basis ${String(b)}`)
    for (const s of r.sources) if (!isSourceKey(s)) errs.push(`${here}: unknown source ${String(s)}`)
    if (isSourcedGrade(r.evidence) && !r.sources.length) errs.push(`${here}: grade ${r.evidence} without a source`)
    if (r.along) {
      const vals = [r.along.proximal, r.along.middle, r.along.distal].filter((v) => v !== undefined)
      if (!vals.every(isLevel)) errs.push(`${here}: along level out of range`)
      else if (alongMax(r.along) !== r.work) errs.push(`${here}: max(along) ${alongMax(r.along)} !== work ${r.work}`)
      if (!r.sources.length) errs.push(`${here}: an along split needs a source`)
    }
    if (r.side !== undefined && r.side !== 'l' && r.side !== 'r' && r.side !== 'both') errs.push(`${here}: bad side`)
  }
  if (isSourcedGrade(map.evidence) && !map.regions.some((r) => r.sources.length)) {
    errs.push(`${at}: grade ${map.evidence} row without any source`)
  }
  return errs
}
