/**
 * The estimated end time of a lifting workout (phone only; requests §17). Pure: `now` is always a
 * parameter, nothing reads the clock or the database.
 *
 *   end ≈ now + what is left of a rest running now
 *             + the set in progress (its typical length minus what has passed)
 *             + every set not started yet × the typical set length
 *             + the planned rest after each remaining set but the last
 *
 * The typical set length is the median working time (startedAt → completedAt) of this workout's
 * logged sets, else of the lifter's recent workouts (`historySetSec`), else `DEFAULT_SET_SEC`.
 * A set with a planned hold (`targetSec`) counts that instead.
 *
 * The number on screen is quiet: rounded to the minute, and it only moves once the raw estimate is
 * a full minute away from what is shown (`stableEnd`), so it never flickers between two minutes.
 */

/** One set of the workout, in session order. */
export interface EtaSet {
  done: boolean
  /** Skipped in focus mode: never counted. */
  skipped?: boolean
  /** The rest planned after a set of this exercise, seconds. */
  restSec: number
  /** Start of the working phase (focus mode), epoch ms. */
  startedAt?: number | null
  /** When it was ticked, epoch ms (0 or missing when not done). */
  completedAt?: number | null
  /** A timed set's planned hold, seconds (a plank): counts instead of the typical set length. */
  targetSec?: number | null
}

export interface EtaInput {
  now: number
  sets: readonly EtaSet[]
  /** Seconds left of the rest running now (0 or missing when none). */
  restLeftSec?: number
  /** The typical set length of recent workouts, seconds (null without history). */
  historySetSec?: number | null
}

/** Used when neither this workout nor history has a timed set yet. */
export const DEFAULT_SET_SEC = 40
/** Set lengths outside this range are not lifting (a set ticked long after, a mis-tap). */
const MIN_SET_SEC = 5
const MAX_SET_SEC = 300
/** A rest longer than this is a typo or a stretch break, not a rest: capped. */
const MAX_REST_SEC = 600

const median = (xs: number[]): number | null => {
  if (!xs.length) return null
  const s = [...xs].sort((a, b) => a - b)
  const mid = s.length >> 1
  return s.length % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2
}

/** The working seconds of each done set that has both ends (and a plausible length). */
export function setLengths(sets: readonly EtaSet[]): number[] {
  const out: number[] = []
  for (const s of sets) {
    if (!s.done || !s.startedAt || !s.completedAt) continue
    const sec = (s.completedAt - s.startedAt) / 1000
    if (sec >= MIN_SET_SEC && sec <= MAX_SET_SEC) out.push(sec)
  }
  return out
}

/** The typical set length: this workout's median (2 sets or more), else history, else the default. */
export function typicalSetSec(sets: readonly EtaSet[], historySetSec?: number | null): number {
  const own = setLengths(sets)
  if (own.length >= 2) return median(own)!
  if (historySetSec != null && historySetSec >= MIN_SET_SEC && historySetSec <= MAX_SET_SEC) return historySetSec
  if (own.length === 1) return own[0]
  return DEFAULT_SET_SEC
}

/** The raw estimate (epoch ms), or null when nothing is left to do. */
export function estimateEnd({ now, sets, restLeftSec = 0, historySetSec = null }: EtaInput): number | null {
  const left = sets.filter((s) => !s.done && !s.skipped)
  if (!left.length) return null
  const setSec = typicalSetSec(sets, historySetSec)
  let sec = Math.max(0, restLeftSec)
  left.forEach((s, i) => {
    const length = s.targetSec != null && s.targetSec > 0 ? s.targetSec : setSec
    // The set being worked now: only what is left of it.
    const passed = s.startedAt ? Math.max(0, (now - s.startedAt) / 1000) : 0
    sec += Math.max(0, length - passed)
    if (i < left.length - 1) sec += Math.min(MAX_REST_SEC, Math.max(0, s.restSec))
  })
  return now + sec * 1000
}

const MINUTE = 60_000

/** Rounded to the nearest minute (epoch ms of a whole minute). */
export const roundToMinute = (t: number): number => Math.round(t / MINUTE) * MINUTE

/**
 * What to show next: `shown` (the minute on screen, or null) unless the raw estimate has moved a
 * full minute or more away from it; then the raw estimate rounded to the minute. null clears it.
 */
export function stableEnd(shown: number | null, raw: number | null): number | null {
  if (raw == null) return null
  if (shown != null && Math.abs(raw - shown) < MINUTE) return shown
  return roundToMinute(raw)
}

/** Before the start: now + the typical length, to the minute (null without a typical length). */
export function plannedEnd(now: number, minutes: number | null | undefined): number | null {
  return minutes != null && minutes > 0 ? roundToMinute(now + minutes * MINUTE) : null
}

/** The typical set length of past sets (the history fallback), seconds; null with fewer than 3. */
export function historySetSec(sets: readonly EtaSet[]): number | null {
  const own = setLengths(sets)
  return own.length >= 3 ? median(own) : null
}
