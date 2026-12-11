/**
 * v3 (§6.1): treadmill segments (speed × incline × time) as the log form edits them, and the
 * stored canonical segments. The owner runs only (decision 15): no walk variant is offered; a
 * stored 'walk' entry still estimates with the ACSM walking equation (core/activityEnergy).
 *
 * Stored rule (core/activityEnergy `treadmillSegmentsOf`): ONE segment covers the whole entry (its
 * own duration is the entry's); two or more each carry their own time, and the entry's duration
 * is their sum.
 */
import { speedKmhOf, treadmillSegmentsOf } from '@/core/activityEnergy'
import type { Activity, TreadmillSegment } from '@/core/types'

/** A segment as the form holds it: any value may still be empty. Canonical units (s, km/h, %). */
export interface DraftSegment {
  durationSec: number | null
  speedKmh: number | null
  inclinePct: number | null
}

export const emptySegment = (): DraftSegment => ({ durationSec: null, speedKmh: null, inclinePct: null })

const pos = (v: number | null | undefined): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0
const r3 = (v: number) => Math.round(v * 1000) / 1000

/** True when a form segment can be stored: a speed, and (with two or more segments) a time. */
export const segmentComplete = (s: DraftSegment, single: boolean): boolean => pos(s.speedKmh) && (single || pos(s.durationSec))

/**
 * The segments to store: complete ones only (speed rounded to 0.001 km/h, incline default 0). A
 * single segment takes `wholeSec` as its time. Undefined when none is complete.
 */
export function normalizeSegments(segs: readonly DraftSegment[], wholeSec: number | null): TreadmillSegment[] | undefined {
  const single = segs.filter((s) => pos(s.speedKmh)).length === 1
  const out = segs
    .filter((s) => segmentComplete(s, single))
    .map((s) => ({
      durationSec: single ? Math.max(0, Math.round(wholeSec ?? s.durationSec ?? 0)) : Math.round(s.durationSec!),
      speedKmh: r3(s.speedKmh!),
      inclinePct: typeof s.inclinePct === 'number' && Number.isFinite(s.inclinePct) ? r3(s.inclinePct) : 0,
    }))
  return out.length ? out : undefined
}

/** Seconds of the segments that have a time. */
export const segmentsTotalSec = (segs: ReadonlyArray<Pick<DraftSegment, 'durationSec'>>): number =>
  segs.reduce((t, s) => t + (pos(s.durationSec) ? s.durationSec : 0), 0)

/** Metres covered by the segments that have both a speed and a time. */
export const segmentsDistanceM = (segs: ReadonlyArray<Pick<DraftSegment, 'durationSec' | 'speedKmh'>>): number =>
  segs.reduce((t, s) => t + (pos(s.durationSec) && pos(s.speedKmh) ? (s.speedKmh * s.durationSec) / 3.6 : 0), 0)

/** Time-weighted average speed of the segments, km/h; null without one complete segment. */
export function segmentsAvgKmh(segs: ReadonlyArray<Pick<DraftSegment, 'durationSec' | 'speedKmh'>>): number | null {
  const timed = segs.filter((s) => pos(s.durationSec) && pos(s.speedKmh))
  const sec = segmentsTotalSec(timed)
  return sec > 0 ? (segmentsDistanceM(timed) / sec) * 3.6 : null
}

/**
 * "+ segment": a new segment copying the last one's speed and incline, with an empty time. When
 * the list goes from one segment to two, the first one (which covered the whole entry) gets
 * `wholeSec` as its own time, so nothing typed is lost.
 */
export function addSegment(segs: readonly DraftSegment[], wholeSec: number | null): DraftSegment[] {
  const list = segs.length ? [...segs] : [emptySegment()]
  if (list.length === 1 && !pos(list[0].durationSec) && pos(wholeSec)) list[0] = { ...list[0], durationSec: wholeSec }
  const last = list[list.length - 1]
  return [...list, { durationSec: null, speedKmh: last.speedKmh, inclinePct: last.inclinePct }]
}

/** Removes segment `i`; the list keeps at least one (empty) segment. */
export function removeSegment(segs: readonly DraftSegment[], i: number): DraftSegment[] {
  const out = segs.filter((_, j) => j !== i)
  return out.length ? out : [emptySegment()]
}

/** A stored entry's segments as the form shows them (one empty row when it has none). */
export function draftSegmentsOf(a: Pick<Activity, 'segments' | 'durationSec'>): DraftSegment[] {
  const segs = a.segments ?? []
  if (!segs.length) return [emptySegment()]
  if (segs.length === 1) return [{ durationSec: a.durationSec, speedKmh: segs[0].speedKmh, inclinePct: segs[0].inclinePct }]
  return segs.map((s) => ({ durationSec: s.durationSec, speedKmh: s.speedKmh, inclinePct: s.inclinePct }))
}

/**
 * The distance of a treadmill entry: the typed display distance when there is one (it wins for
 * pace, [act §3.3]), else what the segments cover. Null without either.
 */
export function treadmillDistanceM(a: Pick<Activity, 'segments' | 'durationSec' | 'distanceM'>): number | null {
  if (pos(a.distanceM)) return a.distanceM
  const m = segmentsDistanceM(treadmillSegmentsOf(a))
  return m > 0 ? m : null
}

/** Average speed of a treadmill entry, km/h: from its distance (typed or from segments) and time. */
export function treadmillAvgKmh(a: Pick<Activity, 'segments' | 'durationSec' | 'distanceM'>): number | null {
  if (pos(a.distanceM)) return speedKmhOf(a)
  return segmentsAvgKmh(treadmillSegmentsOf(a))
}

/** Largest incline of the stored segments, %; null without segments. */
export function treadmillMaxIncline(a: Pick<Activity, 'segments'>): number | null {
  const segs = a.segments ?? []
  return segs.length ? Math.max(...segs.map((s) => (Number.isFinite(s.inclinePct) ? s.inclinePct : 0))) : null
}
