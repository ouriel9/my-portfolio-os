/**
 * Clip range-of-motion expectations (V3-SPEC §8.8, the clip-accuracy audit).
 *
 * A clip declares `expect: ClipExpect[]`: its key joints with a documented range
 * and the sources it comes from (rom-sources.ts). The validator (rig/validate.ts,
 * run by validate.test.ts for every clip) measures the solved pose with
 * rig/rom.ts and fails a clip whose joints leave a range by more than
 * `ROM_TOLERANCE_DEG`.
 *
 * - `at: 'start'`  – the pose at t = 0 (the rep's start position);
 * - `at: 'end'`    – the turnaround (rep progress 1, `phases[1].at`): the bottom of a press or
 *                    squat, the top of a curl or raise;
 * - `at: 'range'`  – max − min of the joint over the loop (how far it moves);
 * - `at: 'all'`    – every sample of the loop lies in the range (fixed joints and limits).
 *
 * Tolerance: 5° (§8.8). The documented ranges come from goniometry, 2-D video
 * and 3-D marker studies or from the exercise's own coaching text; the rig
 * measures idealised joint centres with exact segment axes. Marker placement,
 * soft tissue and the plane each source projects on differ by a few degrees, so a
 * clip inside the range ± 5° is not distinguishable from the source.
 * Bar paths: `max` is the bound itself (5 cm in the spec); no tolerance is added.
 */
import type { Side, SolvedPose } from '../rig/pose'
import { type RomJoint, SIDED_JOINTS, measureJoint, offsetFromMidfoot } from '../rig/rom'
import type { PropModel } from '../props/types'
import { evaluateClip } from './evaluate'
import type { RomSourceId } from './rom-sources'
import type { AnyClip } from './types'

export const ROM_TOLERANCE_DEG = 5
/** Samples over the loop for `range` / `all` and bar paths. */
export const ROM_SAMPLES = 96

export type RomAt = 'start' | 'end' | 'range' | 'all'

export interface RomExpect {
  joint: RomJoint
  /** Arm or leg measured (default `'l'`). Ignored for trunk and spine joints. */
  side?: Side
  at: RomAt
  /** Documented range, degrees (anatomical angle as defined in rig/rom.ts). */
  min: number
  max: number
  source: readonly RomSourceId[]
  /** What the range says and why it applies to this clip. */
  note: string
  /** The clip is known to leave the range: the reason it is accepted. The check still runs and must fail. */
  waive?: string
}

export interface PathExpect {
  /** `'midfoot'`: the anchor stays within `max` metres fore-aft of the mid-foot over the loop. */
  path: 'midfoot'
  prop: string
  anchor: string
  max: number
  source: readonly RomSourceId[]
  note: string
  waive?: string
}

export type ClipExpect = RomExpect | PathExpect

export interface ExpectResult {
  expect: ClipExpect
  /** The checked value (a joint angle, a range, or the worst path offset in metres). */
  value: number
  /** Lowest / highest sample (for `range` / `all` / paths); equal to value otherwise. */
  lo: number
  hi: number
  /** Time of the checked or worst sample. */
  t: number
  ok: boolean
  waived: boolean
  message: string
}

export const isPathExpect = (e: ClipExpect): e is PathExpect => 'path' in e

/** Normalised time of the rep's turnaround (progress 1). */
export function turnaroundT(clip: AnyClip): number {
  return clip.phases[1]?.at ?? 0
}

export function expectLabel(e: ClipExpect): string {
  if (isPathExpect(e)) return `${e.prop}.${e.anchor} over the mid-foot`
  const side = SIDED_JOINTS.has(e.joint) ? ` (${e.side ?? 'l'})` : ''
  return `${e.joint}${side} ${e.at}`
}

/** Measure every expectation a clip declares. */
export function checkClipExpectations(clip: AnyClip, samples = ROM_SAMPLES): ExpectResult[] {
  const list = clip.expect ?? []
  if (list.length === 0) return []
  const loop: { t: number; s: SolvedPose; props: Record<string, unknown> }[] = []
  for (let i = 0; i < samples; i++) {
    const e = evaluateClip(clip, i / samples)
    loop.push({ t: e.t, s: e.solved, props: e.propStates })
  }
  const at = (t: number) => evaluateClip(clip, t).solved
  const tEnd = turnaroundT(clip)

  return list.map((x) => {
    const waived = !!x.waive
    if (isPathExpect(x)) {
      const model = (clip.props as Record<string, PropModel<unknown>>)[x.prop]
      let worst = 0
      let wt = 0
      let lo = Infinity
      let hi = -Infinity
      for (const f of loop) {
        const a = model?.anchors(f.props[x.prop])[x.anchor]
        const d = a ? offsetFromMidfoot(f.s, a.p) : Number.NaN
        lo = Math.min(lo, d)
        hi = Math.max(hi, d)
        if (!Number.isFinite(d) || Math.abs(d) > Math.abs(worst)) {
          worst = d
          wt = f.t
        }
      }
      const ok = Number.isFinite(lo) && Number.isFinite(hi) && Math.max(Math.abs(lo), Math.abs(hi)) <= x.max
      const cm = (m: number) => (m * 100).toFixed(1)
      return {
        expect: x,
        value: worst,
        lo,
        hi,
        t: wt,
        ok,
        waived,
        message: `${expectLabel(x)}: ${cm(lo)}…${cm(hi)} cm from the mid-foot, allowed ±${cm(x.max)} cm (${x.source.join(', ')})`,
      }
    }

    const side = x.side ?? 'l'
    let value: number
    let lo: number
    let hi: number
    let t: number
    if (x.at === 'start' || x.at === 'end') {
      t = x.at === 'start' ? 0 : tEnd
      value = lo = hi = measureJoint(at(t), x.joint, side)
    } else {
      lo = Infinity
      hi = -Infinity
      let tlo = 0
      let thi = 0
      for (const f of loop) {
        const v = measureJoint(f.s, x.joint, side)
        if (!Number.isFinite(v)) continue
        if (v < lo) [lo, tlo] = [v, f.t]
        if (v > hi) [hi, thi] = [v, f.t]
      }
      if (x.at === 'range') {
        value = hi - lo
        t = thi
      } else {
        const below = x.min - lo
        const above = hi - x.max
        ;[value, t] = above >= below ? [hi, thi] : [lo, tlo]
      }
    }
    const tol = ROM_TOLERANCE_DEG
    const ok =
      Number.isFinite(value) && (x.at === 'all' ? lo >= x.min - tol && hi <= x.max + tol : value >= x.min - tol && value <= x.max + tol)
    const shown = x.at === 'all' ? `${lo.toFixed(1)}…${hi.toFixed(1)}°` : `${value.toFixed(1)}°`
    return {
      expect: x,
      value,
      lo,
      hi,
      t,
      ok,
      waived,
      message: `${expectLabel(x)} = ${shown}, documented ${x.min}…${x.max}° ± ${tol}° (${x.source.join(', ')})`,
    }
  })
}
