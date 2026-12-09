/**
 * v3 (b, phase 2b): the pure heart-rate maths (V3-SPEC §7.3, §7.4, §7.8; docs/V3-CONTRACTS.md
 * "Garmin 2b"). No Dexie, no clock: every function takes its inputs and returns a new value.
 *
 *  - The watch streams 1 Hz samples in batches `{g, o, h[]}` (segment, offset of the first sample in
 *    seconds, bpm with 0 = none). Each (session, segment) has an anchor: the phone time of offset 0,
 *    `min(receivedAt − e)` over its batches (the least-delayed message wins, `anchor`). Sample i of a
 *    batch sits at `anchor + (o + i) × 1000`.
 *  - `mergeBatches` writes batches into a stored series by offset: idempotent (a resend after a
 *    rewind changes nothing), a 0 never erases a reading, and a smaller anchor re-bases the series.
 *  - `stats`, `zoneTime`, `setHeartRate`, `recovery`, `sparkline` read a series (one segment, or the
 *    `combinedHeartRate` view of all of an owner's segments).
 *  - Calories (X4, decision 17): Garmin's kcal include resting energy; `activeFromParts` takes
 *    `kg / 3600` per recorded second off each part (segment) and adds what is left.
 */
import { DEFAULT_BODYWEIGHT_KG, deviceActiveKcal } from './energy'
import { combinedHeartRate, heartRateSummary, zoneLowerBounds, zoneMaxHr, zoneProfile, type ImportedHeartRate } from './importMap'
import type { HeartRateSeries, SessionMetrics } from './types'

export { combinedHeartRate, heartRateSummary, zoneMaxHr, zoneProfile }

/** A series as the maths reads it: `bpm[i]` at `t0 + i × stepSec` seconds; 0 = no reading. */
export interface SeriesLike {
  t0: number
  stepSec?: number
  bpm: readonly number[]
}

/** One `hr` batch as the watch sent it (V3-SPEC §5.3). */
export interface HrBatch {
  /** Offset of the first sample, seconds from the segment start. */
  o: number
  /** bpm per second; 0 = no reading. */
  h: readonly number[]
}

/** A reading outside this range is a glitch (lost contact) and is stored as 0. */
export const BPM_MIN = 25
export const BPM_MAX = 250
/** A live bpm older than this shows dim (V3-WORKOUT-UX §3.1, the native card's 15 s). */
export const HR_FRESH_MS = 15_000
/** The sparkline on the rest panel: the last 3 minutes (V3-SPEC §10.2 row 18). */
export const SPARK_WINDOW_SEC = 180
/** Recovery: the drop 60 s into the rest (V3-SPEC §7.4 `setHeartRate`). */
export const RECOVERY_AFTER_SEC = 60
/** At most this many seconds of samples per segment (6 h): a corrupt offset never allocates gigabytes. */
export const MAX_SERIES_SEC = 6 * 3600

const ok = (v: number) => Number.isFinite(v) && v >= BPM_MIN && v <= BPM_MAX
const step = (s: SeriesLike) => (s.stepSec && s.stepSec > 0 ? s.stepSec : 1)

/** V3-SPEC §7.3: a segment's anchor is `min(receivedAt − e)`; `current` null = none yet. */
export function anchor(current: number | null | undefined, receivedAt: number, e: number): number {
  const a = receivedAt - Math.max(0, Number.isFinite(e) ? e : 0)
  return current == null || !Number.isFinite(current) ? a : Math.min(current, a)
}

/**
 * Writes `batches` into a 1 Hz segment series whose offset 0 is at `t0` (the segment's anchor).
 * Idempotent by offset; a 0 or an out-of-range reading never erases a stored one; a later batch wins
 * a second both carry. When `t0` is earlier than the stored series' start, the stored samples move
 * to their offsets against the new start (whole seconds). Returns a new series (never mutates).
 */
export function mergeBatches(series: SeriesLike | null | undefined, batches: readonly HrBatch[], t0: number): { t0: number; bpm: number[] } {
  let start = t0
  if (series && step(series) === 1 && series.t0 < start) start = series.t0
  const out: number[] = []
  const put = (i: number, v: number) => {
    if (i < 0 || i >= MAX_SERIES_SEC || !ok(v)) return
    while (out.length <= i) out.push(0)
    out[i] = Math.round(v)
  }
  if (series) {
    const shift = Math.round((series.t0 - start) / 1000)
    const st = step(series)
    for (let i = 0; i < series.bpm.length; i++) for (let k = 0; k < st; k++) put(shift + i * st + k, series.bpm[i])
  }
  const shift = Math.round((t0 - start) / 1000)
  for (const b of batches) {
    if (!Number.isFinite(b.o) || b.o < 0) continue
    for (let i = 0; i < b.h.length; i++) put(shift + Math.round(b.o) + i, b.h[i])
  }
  return { t0: start, bpm: out }
}

/** Index range of [from, to) epoch ms in a series (clamped). */
function rangeOf(s: SeriesLike, from: number, to: number): [number, number] {
  const st = step(s) * 1000
  const a = Math.max(0, Math.ceil((from - s.t0) / st))
  const b = Math.min(s.bpm.length, Math.ceil((to - s.t0) / st))
  return [a, Math.max(a, b)]
}

export interface HrStats {
  avg: number
  max: number
  min: number
  /** Readings counted (non-zero). */
  count: number
}

/** Average, maximum and minimum of the readings in [from, to) (the whole series without a range); null when none. */
export function stats(s: SeriesLike | null | undefined, range?: { from: number; to: number }): HrStats | null {
  if (!s) return null
  const [a, b] = range ? rangeOf(s, range.from, range.to) : [0, s.bpm.length]
  let sum = 0
  let count = 0
  let max = 0
  let min = Infinity
  for (let i = a; i < b; i++) {
    const v = s.bpm[i]
    if (!(v > 0)) continue
    sum += v
    count++
    if (v > max) max = v
    if (v < min) min = v
  }
  return count ? { avg: Math.round(sum / count), max, min, count } : null
}

/** The newest reading at or before `at` (no later than `maxAgeMs` before it); null when none. */
export function latest(s: SeriesLike | null | undefined, at = Infinity, maxAgeMs = Infinity): { bpm: number; at: number } | null {
  if (!s || !s.bpm.length) return null
  const st = step(s) * 1000
  const last = Number.isFinite(at) ? Math.min(s.bpm.length - 1, Math.floor((at - s.t0) / st)) : s.bpm.length - 1
  for (let i = last; i >= 0; i--) {
    const t = s.t0 + i * st
    if (Number.isFinite(at) && at - t > maxAgeMs) return null
    if (s.bpm[i] > 0) return { bpm: s.bpm[i], at: t }
  }
  return null
}

/** The reading nearest to `at` within `toleranceSec` (either side); null when none. */
export function sampleAt(s: SeriesLike | null | undefined, at: number, toleranceSec = 3): number | null {
  if (!s) return null
  const st = step(s) * 1000
  const i0 = Math.round((at - s.t0) / st)
  for (let d = 0; d <= Math.ceil(toleranceSec / step(s)); d++) {
    for (const i of d ? [i0 - d, i0 + d] : [i0]) if (i >= 0 && i < s.bpm.length && s.bpm[i] > 0) return s.bpm[i]
  }
  return null
}

/* ───────────────────────── Zones ───────────────────────── */

/**
 * Six zone bounds `[z1 low, z1 high, z2 high, z3 high, z4 high, z5 high]` (Garmin's
 * `UserProfile.getHeartRateZones` order): the watch's (`z` of `rec started`) when they are six
 * increasing numbers, else from the profile's maximum heart rate (50/60/70/80/90/100 %), else null.
 * With the resting heart rate as well, the same percentages are of the heart-rate reserve
 * (rest + % × (max − rest); the top bound is still the maximum), W3-A17.
 */
export function zoneBounds(opts: { watch?: readonly number[] | null; maxHr?: number | null; restingHr?: number | null }): number[] | null {
  const w = opts.watch
  if (w && w.length === 6 && w.every((x, i) => Number.isFinite(x) && x > 0 && (i === 0 || x >= w[i - 1])) && w[5] > w[0]) return [...w]
  const m = opts.maxHr
  if (m && m >= 100 && m <= 240) return [...zoneLowerBounds(m, opts.restingHr), m]
  return null
}

/** Zone 1–5 of a reading (0 = under zone 1, or no bounds). Above the top bound is zone 5. */
export function zoneOf(bpm: number, bounds: readonly number[] | null | undefined): number {
  if (!bounds || bounds.length !== 6 || !(bpm > 0) || bpm < bounds[0]) return 0
  for (let z = 1; z <= 4; z++) if (bpm <= bounds[z]) return z
  return 5
}

/** Seconds in zones 1–5 (readings under zone 1 count nowhere). */
export function zoneTime(s: SeriesLike | null | undefined, bounds: readonly number[] | null | undefined): number[] {
  const out = [0, 0, 0, 0, 0]
  if (!s || !bounds) return out
  const st = step(s)
  for (const v of s.bpm) {
    const z = zoneOf(v, bounds)
    if (z) out[z - 1] += st
  }
  return out
}

/* ───────────────────────── Sets and recovery ───────────────────────── */

export interface SetHeartRate {
  /** The highest reading in the set's window, and when. */
  peak: number
  peakAt: number
  mean: number
  /** The reading 60 s after the set ended (null when it is not known yet, or there is none). */
  after: number | null
}

/**
 * V3-SPEC §7.4 `setHeartRate`: the set's peak and mean over `[startedAt, completedAt]` (V3-WORKOUT-UX
 * §2.7; without a start, the 45 s before the end), and the reading `RECOVERY_AFTER_SEC` into the rest.
 * The peak may come just after the last rep, so the window reaches 10 s past the end.
 */
export function setHeartRate(s: SeriesLike | null | undefined, set: { startedAt?: number | null; completedAt: number }): SetHeartRate | null {
  if (!s || !Number.isFinite(set.completedAt)) return null
  const from = set.startedAt != null && set.startedAt < set.completedAt ? set.startedAt : set.completedAt - 45_000
  const [a, b] = rangeOf(s, from, set.completedAt + 10_000)
  const st = step(s) * 1000
  let peak = 0
  let peakAt = 0
  let sum = 0
  let n = 0
  for (let i = a; i < b; i++) {
    const v = s.bpm[i]
    if (!(v > 0)) continue
    if (s.t0 + i * st <= set.completedAt) {
      sum += v
      n++
    }
    if (v > peak) {
      peak = v
      peakAt = s.t0 + i * st
    }
  }
  if (!peak) return null
  return { peak, peakAt, mean: n ? Math.round(sum / n) : peak, after: sampleAt(s, set.completedAt + RECOVERY_AFTER_SEC * 1000, 3) }
}

/**
 * The rest panel's recovery line (V3-SPEC §10.2 row 18): the logged set's peak → the newest reading
 * (at most `HR_FRESH_MS` old at `now`). Null when either is missing.
 */
export function recovery(s: SeriesLike | null | undefined, set: { startedAt?: number | null; completedAt: number } | null | undefined, now: number): { from: number; to: number } | null {
  if (!s || !set) return null
  const hr = setHeartRate(s, set)
  const cur = latest(s, now, HR_FRESH_MS)
  if (!hr || !cur || cur.at < hr.peakAt) return null
  return { from: hr.peak, to: cur.bpm }
}

/**
 * Downsamples readings in [from, to) to one value per `stepSec` (the mean of the bin's readings, 0
 * for an empty bin). For charts and the sparkline.
 */
export function resample(s: SeriesLike | null | undefined, from: number, to: number, stepSec: number): number[] {
  if (!s || !(to > from) || !(stepSec > 0)) return []
  const bins = Math.ceil((to - from) / (stepSec * 1000))
  const sum = new Array<number>(bins).fill(0)
  const cnt = new Array<number>(bins).fill(0)
  const [a, b] = rangeOf(s, from, to)
  const st = step(s) * 1000
  for (let i = a; i < b; i++) {
    const v = s.bpm[i]
    if (!(v > 0)) continue
    const k = Math.floor((s.t0 + i * st - from) / (stepSec * 1000))
    if (k < 0 || k >= bins) continue
    sum[k] += v
    cnt[k]++
  }
  return sum.map((x, k) => (cnt[k] ? Math.round(x / cnt[k]) : 0))
}

/** The last 3 minutes before `now`, one value every 3 s, empty bins dropped (the rest panel's sparkline). */
export function sparkline(s: SeriesLike | null | undefined, now: number): number[] {
  return resample(s, now - SPARK_WINDOW_SEC * 1000, now, 3).filter((v) => v > 0)
}

/* ───────────────────────── Calories (X4, decision 17) ───────────────────────── */

/** One recording segment's calories: the watch's kcal so far and the seconds they cover. */
export interface KcalPart {
  kc?: number | null
  sec?: number | null
}

/**
 * Garmin's kcal made active (V3-SPEC §7.8): each part loses `kg / 3600` per recorded second (the
 * resting energy, floored at 0 per part), and the parts add up. `total` is the raw sum. Null when
 * no part carries kcal.
 */
export function activeFromParts(parts: readonly KcalPart[] | null | undefined, kg: number | null | undefined): { total: number; active: number } | null {
  let total = 0
  let active = 0
  let any = false
  for (const p of parts ?? []) {
    if (p.kc == null || !Number.isFinite(p.kc) || p.kc < 0) continue
    any = true
    total += p.kc
    active += deviceActiveKcal({ kcalTotal: p.kc }, kg, Math.max(0, p.sec ?? 0)) ?? 0
  }
  return any ? { total: Math.round(total), active: Math.round(active) } : null
}

/**
 * The headline calories of a session's device summary (decision 17): the per-part rule when the
 * watch recorded parts, else `deviceActiveKcal` over `durationSec`. `raw` is the device's own total
 * (resting included) for the details sheet. Null when the summary has no calories.
 */
export function metricsKcal(
  m: SessionMetrics | null | undefined,
  kg: number | null | undefined,
  durationSec: number,
): { active: number; raw: number | null; source: SessionMetrics['source'] } | null {
  if (!m) return null
  const parts = m.garmin?.parts
  if (m.source === 'watch' && parts?.some((p) => p.kc != null)) {
    const r = activeFromParts(parts, kg)
    if (r) return { active: r.active, raw: r.total, source: m.source }
  }
  const active = deviceActiveKcal(m, kg, durationSec)
  if (active == null) return null
  return { active: Math.round(active), raw: m.kcalTotal != null && Number.isFinite(m.kcalTotal) ? Math.round(m.kcalTotal) : null, source: m.source }
}

/** The bodyweight the calorie rule falls back to (75 kg), re-exported for the screens. */
export const FALLBACK_KG = DEFAULT_BODYWEIGHT_KG

/** The combined 1 Hz view of an owner's stored series (watch segments, then segment 0 in the gaps). */
export function ownerSeries(rows: readonly Pick<HeartRateSeries, 'segment' | 't0' | 'stepSec' | 'bpm'>[] | null | undefined): ImportedHeartRate | null {
  return rows?.length ? combinedHeartRate(rows) : null
}
