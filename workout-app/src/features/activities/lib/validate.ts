/**
 * v3 log-form checks (§6.1, §6.5, [act §11] 7 and 19).
 *
 * Blocking (the form cannot be saved): no duration, an entry under 1 min ("too short to log"), a
 * tennis entry without singles / doubles, an "other" entry without a label.
 * Soft (shown inline, NEVER blocking): speed outside the type's bounds, incline outside −5..40 %,
 * heart rate outside 30–230, average above maximum, jump-rope cadence above 300/min (unless
 * double-unders), work time above the duration, a treadmill segment that will not be saved, an end
 * in the future.
 *
 * An end in the future (W3-A14): the form WARNS (`ends-in-future`, never blocking) and, on save,
 * MOVES THE START back so the entry ends now (`draft.clampEndToNow`), keeping the duration the
 * lifter typed. It is not blocked, because a start picked a little too late is the usual cause and
 * the typed duration is the number the lifter means.
 */
import { MIN_ACTIVITY_SEC, speedKmhOf } from '@/core/activityEnergy'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { activityDefOf } from '@/data/activities'
import { segmentComplete, type DraftSegment } from './treadmill'

export const HR_BOUNDS = [30, 230] as const
/** An end up to this far ahead of the clock is the clock's own jitter, not a future end. */
export const FUTURE_SLACK_MS = 60_000
export const MAX_ROPE_CADENCE = 300

export type ActivityIssueCode =
  | 'duration-missing'
  | 'too-short'
  | 'variant-required'
  | 'label-required'
  | 'speed-range'
  | 'incline-range'
  | 'hr-range'
  | 'hr-avg-above-max'
  | 'cadence-high'
  | 'work-above-duration'
  | 'segment-incomplete'
  | 'ends-in-future'

export type ActivityIssueField = 'duration' | 'variant' | 'label' | 'distance' | 'speed' | 'incline' | 'segments' | 'hrAvg' | 'hrMax' | 'skips' | 'workTime'

export interface ActivityIssue {
  code: ActivityIssueCode
  field: ActivityIssueField
  blocking: boolean
  /** Treadmill segment index, for a per-segment message. */
  segment?: number
  /** The value that triggered it (canonical units) and the range it should sit in. */
  value?: number
  range?: readonly [number, number]
}

export interface ActivityCheck {
  /** Blocking issues; empty means the form can be saved. */
  errors: ActivityIssue[]
  warnings: ActivityIssue[]
  canSave: boolean
}

/** What the checks read: an activity's values, with the duration possibly not typed yet. */
export type ActivityCheckInput = Partial<Omit<Activity, 'durationSec' | 'segments'>> & {
  type: string
  durationSec?: number | null
  /** Stored or form segments. */
  segments?: ReadonlyArray<DraftSegment> | null
}

const num = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const pos = (v: unknown): v is number => num(v) && v > 0
const outside = (v: number, [lo, hi]: readonly [number, number]) => v < lo || v > hi

export function checkActivity(a: ActivityCheckInput, now: number = Date.now()): ActivityCheck {
  const errors: ActivityIssue[] = []
  const warnings: ActivityIssue[] = []
  const def = activityDefOf(a)
  const known = activityTypeOf(a) === a.type
  const type = activityTypeOf(a)
  const dur = a.durationSec

  // Blocking.
  if (!pos(dur)) errors.push({ code: 'duration-missing', field: 'duration', blocking: true })
  else if (dur < MIN_ACTIVITY_SEC) errors.push({ code: 'too-short', field: 'duration', blocking: true, value: dur })
  if (known && def.variantRequired && !def.variants.some((v) => v.id === a.variant)) errors.push({ code: 'variant-required', field: 'variant', blocking: true })
  if (known && def.labelRequired && !a.label?.trim()) errors.push({ code: 'label-required', field: 'label', blocking: true })

  // Soft: an end in the future.
  if (num(a.endedAt) && a.endedAt > now + FUTURE_SLACK_MS) warnings.push({ code: 'ends-in-future', field: 'duration', blocking: false, value: a.endedAt })

  // Soft: speed and incline.
  const speedRange = def.bounds.speedKmh
  if (type === 'run' && speedRange && pos(dur)) {
    const kmh = speedKmhOf({ distanceM: a.distanceM, durationSec: dur })
    if (kmh != null && outside(kmh, speedRange)) warnings.push({ code: 'speed-range', field: 'distance', blocking: false, value: kmh, range: speedRange })
  }
  if (type === 'treadmill') {
    const segs = a.segments ?? []
    const single = segs.filter((s) => pos(s.speedKmh)).length <= 1
    segs.forEach((s, i) => {
      if (speedRange && pos(s.speedKmh) && outside(s.speedKmh, speedRange))
        warnings.push({ code: 'speed-range', field: 'speed', blocking: false, segment: i, value: s.speedKmh, range: speedRange })
      const incl = def.bounds.inclinePct
      if (incl && num(s.inclinePct) && outside(s.inclinePct, incl))
        warnings.push({ code: 'incline-range', field: 'incline', blocking: false, segment: i, value: s.inclinePct, range: incl })
      const touched = s.speedKmh != null || s.durationSec != null || (s.inclinePct != null && s.inclinePct !== 0)
      if (segs.length > 1 && touched && !segmentComplete(s, single)) warnings.push({ code: 'segment-incomplete', field: 'segments', blocking: false, segment: i })
    })
    if (speedRange && !segs.some((s) => pos(s.speedKmh)) && pos(dur)) {
      const kmh = speedKmhOf({ distanceM: a.distanceM, durationSec: dur })
      if (kmh != null && outside(kmh, speedRange)) warnings.push({ code: 'speed-range', field: 'distance', blocking: false, value: kmh, range: speedRange })
    }
  }

  // Soft: heart rate.
  for (const field of ['hrAvg', 'hrMax'] as const) {
    const v = a[field]
    if (num(v) && outside(v, HR_BOUNDS)) warnings.push({ code: 'hr-range', field, blocking: false, value: v, range: HR_BOUNDS })
  }
  if (pos(a.hrAvg) && pos(a.hrMax) && a.hrAvg > a.hrMax) warnings.push({ code: 'hr-avg-above-max', field: 'hrAvg', blocking: false, value: a.hrAvg })

  // Soft: jump rope.
  if (type === 'jump-rope' && a.jumps) {
    const work = a.jumps.workSec
    if (pos(work) && pos(dur) && work > dur) warnings.push({ code: 'work-above-duration', field: 'workTime', blocking: false, value: work })
    const sec = pos(work) ? Math.min(work, pos(dur) ? dur : work) : pos(dur) ? dur : 0
    const count = a.jumps.count
    if (!a.jumps.doubleUnders && pos(count) && sec > 0) {
      const cadence = count / (sec / 60)
      if (cadence > MAX_ROPE_CADENCE) warnings.push({ code: 'cadence-high', field: 'skips', blocking: false, value: cadence, range: [0, MAX_ROPE_CADENCE] })
    }
  }

  return { errors, warnings, canSave: errors.length === 0 }
}
