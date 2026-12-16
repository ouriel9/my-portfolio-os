/**
 * Pure view model of the focus main screen (unit-tested in view.test.ts): what the screen shows
 * for a plan + state at time `now`. The components only lay it out.
 *
 * v3 (V3-WORKOUT-UX §3.4, §3.6, §3.7, §3.10): the GO hero's size and parts, the plausibility check
 * (plausibility.test.ts), the week ordinal and small copy helpers.
 */
import { formatWeight } from '@/core/units'
import { common } from '@/i18n/common'
import type { Locale, LogType, SetKind, Units } from '@/core/types'
import type { LogSource } from './machine'
import {
  currentSet,
  overtimeSec,
  prefill,
  progress,
  restRemainingSec,
  type FocusPhase,
  type FocusPlan,
  type FocusProgress,
  type FocusState,
  type FocusValues,
  type PlanExercise,
  type PlanSet,
} from './machine'

export type DotStatus = 'done' | 'skipped' | 'current' | 'open'

export interface SetDot {
  setId: string
  status: DotStatus
  warmup: boolean
}

export interface Segment {
  done: number
  total: number
  current: boolean
}

export type ButtonKind =
  | { kind: 'start'; number: number; warmup: boolean }
  | { kind: 'finish'; hold: boolean }
  | { kind: 'startNext'; number: number; warmup: boolean; otherExercise: boolean }
  | { kind: 'finishWorkout' }

export interface MainView {
  phase: FocusPhase
  /** Rest only: the countdown is over. */
  overtime: boolean
  /** The exercise the screen is about (in rest: the upcoming set's). */
  exerciseIndex: number
  exercise: PlanExercise | null
  /** The cursor set (in rest: the upcoming one). */
  set: PlanSet | null
  /** Rest only: the set just logged. */
  logged: PlanSet | null
  /** Rest only: the upcoming set belongs to another exercise than the one just logged (exercise intro). */
  nextExercise: boolean
  dots: SetDot[]
  segments: Segment[]
  progress: FocusProgress
  /** ready / working: what a tap logs; rest: the logged set's values. */
  pending: FocusValues
  /** The cursor set's start values (rest: what the next set starts with). */
  target: FocusValues | null
  restRemainingSec: number
  overtimeSec: number
  /** Remaining share of the rest, 1 → 0. */
  restFraction: number
  /** Seconds since the phase began (working: the set timer). */
  phaseSec: number
  button: ButtonKind
}

const NO_VALUES: FocusValues = { weightKg: null, reps: null, durationSec: null }

export function mainView(plan: FocusPlan, state: FocusState, now: number): MainView {
  const c = state.cursor
  const set = currentSet(plan, state)
  const exerciseIndex = set?.exerciseIndex ?? Math.min(c.exerciseIndex, Math.max(0, plan.exercises.length - 1))
  const exercise = plan.exercises[exerciseIndex] ?? null
  const logged = c.phase === 'rest' && c.logged ? (plan.exercises[c.logged.exerciseIndex]?.sets[c.logged.setIndex] ?? null) : null
  const nextExercise = c.phase === 'rest' && !!set && !!logged && logged.exerciseIndex !== set.exerciseIndex

  const dots: SetDot[] = (exercise?.sets ?? []).map((s) => {
    const st = state.status[s.setId]
    const status: DotStatus = st === 'done' ? 'done' : st === 'skipped' ? 'skipped' : set && s.setId === set.setId && c.phase !== 'done' ? 'current' : 'open'
    return { setId: s.setId, status, warmup: s.kind === 'warmup' }
  })

  const segments: Segment[] = plan.exercises.map((ex, i) => {
    let done = 0
    let total = 0
    for (const s of ex.sets) {
      const st = state.status[s.setId]
      if (st === 'skipped') continue
      total++
      if (st === 'done') done++
    }
    return { done, total, current: c.phase !== 'done' && i === exerciseIndex }
  })

  const remaining = restRemainingSec(state, now)
  const over = overtimeSec(state, now)
  const restSec = c.restSec ?? 0
  const overtime = c.phase === 'rest' && c.restEndsAt != null && c.restEndsAt <= now
  const restFraction = c.phase !== 'rest' || overtime || restSec <= 0 || c.restEndsAt == null ? 0 : Math.min(1, Math.max(0, (c.restEndsAt - now) / (restSec * 1000)))

  let button: ButtonKind
  if (c.phase === 'done' || !set) button = { kind: 'finishWorkout' }
  else if (c.phase === 'working') button = { kind: 'finish', hold: exercise?.logType === 'duration' }
  else if (c.phase === 'rest') button = { kind: 'startNext', number: set.number, warmup: set.kind === 'warmup', otherExercise: nextExercise }
  else button = { kind: 'start', number: set.number, warmup: set.kind === 'warmup' }

  return {
    phase: c.phase,
    overtime,
    exerciseIndex,
    exercise,
    set,
    logged,
    nextExercise,
    dots,
    segments,
    progress: progress(plan, state),
    pending: c.phase === 'done' ? NO_VALUES : { weightKg: c.pendingWeight, reps: c.pendingReps, durationSec: logged ? logged.target.durationSec : null },
    target: set ? (c.phase === 'rest' ? prefill(state, set) : set.target) : null,
    restRemainingSec: remaining,
    overtimeSec: over,
    restFraction,
    phaseSec: Math.max(0, Math.floor((now - c.phaseStartedAt) / 1000)),
    button,
  }
}

/* ───────────────────────── Screen split ───────────────────────── */

/** The big button's floor, a share of the screen height (spec §5: the lower ~60 %, with the undo row under it). */
export const BUTTON_SHARE = 0.55
/** The button never gets smaller (a short screen, large system text): whole-width, three fingers tall. */
export const BUTTON_MIN_PX = 120
/** The hero numeral gives way down to this before the button gives way under its share. */
export const HERO_COMFORT_PX = 64

/**
 * The big button's height on the focus screen (spec §5: one big tap target, the lower ~60 % of
 * the screen). `avail`: the height the middle column and the button share; `fixed`: the column's
 * content without the hero numeral; `ratio`: the numeral's line box per px of font size; `cap`:
 * the numeral's largest size; `viewportH`: the screen height.
 *  - The numeral at its cap still leaves the button its share: the button takes all the rest.
 *  - Otherwise the numeral gives way (down to HERO_COMFORT_PX) so the button keeps its share.
 *  - Still short (a short screen, large text, a busy rest): the button gives way, never under
 *    BUTTON_MIN_PX (then the numeral shrinks further, and only then does the column scroll).
 */
export function mainButtonPx(o: { avail: number; fixed: number; ratio: number; cap: number; viewportH: number }): number {
  const floor = o.viewportH * BUTTON_SHARE
  const grow = o.avail - o.fixed - o.cap * o.ratio
  if (grow >= floor) return Math.floor(grow)
  const squeeze = o.avail - o.fixed - Math.min(o.cap, HERO_COMFORT_PX) * o.ratio
  return Math.floor(Math.max(BUTTON_MIN_PX, Math.min(floor, squeeze)))
}

/**
 * The set the last undoable step logged, while it is still logged. In the done state this is the
 * set that ended the workout: it had no rest to be corrected in, so the done screen offers its
 * quick entry. Null after a skip, an undo or an untick.
 */
export function lastLoggedSet(plan: FocusPlan, state: FocusState): PlanSet | null {
  const id = state.history[state.history.length - 1]?.logged[0]
  if (!id || state.status[id] !== 'done') return null
  for (const ex of plan.exercises) for (const s of ex.sets) if (s.setId === id) return s
  return null
}

/* ───────────────────────── v3: the GO hero (§3.4) ───────────────────────── */

/** The GO hero's largest size, px. */
export const HERO_MAX_PX = 112

/**
 * The hero text's width in em at weight 700 (tabular digits): 0.58 per digit, 0.30 per dot, comma
 * or colon, 0.70 per "×", 0.58 per sign, 0.62 for any other glyph, spaces free, plus 0.5 for the
 * gaps around the "×" and the unit.
 */
export function heroEmWidth(label: string): number {
  let em = 0.5
  for (const ch of label) {
    if (/\d/.test(ch)) em += 0.58
    else if (ch === '.' || ch === ',' || ch === ':') em += 0.3
    else if (ch === '×') em += 0.7
    else if (ch === '+' || ch === '−' || ch === '-') em += 0.58
    else if (/\s/.test(ch)) continue
    else em += 0.62
  }
  return em
}

/** `min(112, width / emWidth(label))`: the GO hero's font size that fits `widthPx`, whole px. */
export function heroFontPx(label: string, widthPx: number, cap = HERO_MAX_PX): number {
  const em = heroEmWidth(label)
  if (!(widthPx > 0)) return 0
  return Math.floor(Math.min(cap, widthPx / em))
}

export interface HeroLoadParts {
  /** The load in the display unit: "80", "12.5", "+5" (added), "−10" (assisted); null without one. */
  num: string | null
  /** "ק״ג" / "kg" (or lb), with "לכל יד" / "per hand" for a per-hand load; "" without a load. */
  unit: string
  /** The reps ("8"), or the hold ("0:45") of a timed set; null when unknown. */
  reps: string | null
  /** "חזרות" / "reps" when there is no load to show next to them; "" otherwise. */
  repsUnit: string
  /** The glyphs the hero is sized by (`heroFontPx`): "80 × 8", "+5 × 8", "8", "0:45". */
  fit: string
}

const PER_HAND_TEXT = { he: 'לכל יד', en: 'per hand', fr: 'par main' } as const

/** m:ss (h:mm:ss from an hour), for holds and the late / started lines. */
export function clockText(totalSec: number): string {
  const t = Math.max(0, Math.floor(totalSec))
  const h = Math.floor(t / 3600)
  const m = Math.floor((t % 3600) / 60)
  const s = String(t % 60).padStart(2, '0')
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${s}` : `${m}:${s}`
}

/**
 * The GO hero's parts (a sibling of `weightLabel` in sessionPlan.ts): the load and its unit, and
 * the reps. A bodyweight exercise shows a load only when one is added or assisted.
 */
export function heroLoadParts(
  values: Pick<FocusValues, 'weightKg' | 'reps' | 'durationSec'>,
  ex: { logType: LogType; perHand?: boolean },
  units: Units,
  locale: Locale,
): HeroLoadParts {
  const t = { ...common[locale], hand: PER_HAND_TEXT[locale] }
  const timed = ex.logType === 'duration'
  const kg = values.weightKg
  const hasLoad = kg != null && (ex.logType === 'weight_reps' || kg !== 0)
  let num: string | null = null
  if (hasLoad) {
    const n = formatWeight(Math.abs(kg), units)
    num = ex.logType === 'weight_reps' ? (kg < 0 ? `−${n}` : n) : `${kg < 0 ? '−' : '+'}${n}`
  }
  const unit = num == null ? '' : `${units === 'kg' ? t.kg : t.lb}${ex.perHand && ex.logType === 'weight_reps' ? ` ${t.hand}` : ''}`
  const reps = timed ? (values.durationSec != null ? clockText(values.durationSec) : null) : values.reps != null ? String(values.reps) : null
  const repsUnit = !timed && num == null && reps != null ? t.reps : ''
  const fit = num != null && reps != null ? `${num} × ${reps}` : (num ?? reps ?? '')
  return { num, unit, reps, repsUnit, fit }
}

/* ───────────────────────── v3: plausibility (§3.7) ───────────────────────── */

/** A set the reference is picked from: earlier sets of the same exercise in this session. */
export interface PlausibilitySet {
  kind: SetKind
  weightKg: number | null
  done: boolean
}

/**
 * The reference weight for a set of `kind` (§3.7). `earlier`: the sets of this exercise before it
 * in this session, in order. Warm-up and drop sets are never a reference for another set.
 *  - normal / failure: the newest earlier logged normal or failure set; else the planned weight;
 *    else last session's top working set; else none.
 *  - warmup: the planned weight; else the first working set's planned weight.
 *  - drop: the set it drops from (the newest earlier non-drop set, logged or planned).
 */
export function plausibilityRef(o: {
  kind: SetKind
  plannedKg: number | null
  earlier: readonly PlausibilitySet[]
  firstWorkingPlannedKg?: number | null
  lastTopKg?: number | null
}): number | null {
  const pos = (x: number | null | undefined): number | null => (x != null && Number.isFinite(x) && x > 0 ? x : null)
  if (o.kind === 'warmup') return pos(o.plannedKg) ?? pos(o.firstWorkingPlannedKg)
  if (o.kind === 'drop') {
    for (let i = o.earlier.length - 1; i >= 0; i--) if (o.earlier[i].kind !== 'drop') return pos(o.earlier[i].weightKg)
    return null
  }
  for (let i = o.earlier.length - 1; i >= 0; i--) {
    const s = o.earlier[i]
    if (s.done && (s.kind === 'normal' || s.kind === 'failure') && pos(s.weightKg) != null) return s.weightKg
  }
  return pos(o.plannedKg) ?? pos(o.lastTopKg)
}

export interface PlausibilityVerdict {
  suspect: boolean
  /** The value to offer instead (a decimal slip of `value`, or the reference); null when fine. */
  suggest: number | null
}

const FINE: PlausibilityVerdict = { suspect: false, suggest: null }

/** No reference: a load above this is suspect. */
export const PLAUSIBLE_MAX_KG = 400

/** w / 10, w × 10 or w / 100: the one closest to `ref` within ±25 % of it; else `ref`. */
export function suggestWeight(w: number, ref: number): number {
  let best: number | null = null
  for (const c of [w / 10, w * 10, w / 100]) {
    if (Math.abs(c - ref) <= ref * 0.25 && (best == null || Math.abs(c - ref) < Math.abs(best - ref))) best = c
  }
  return Number((best ?? ref).toFixed(3))
}

/**
 * Is weight `w` (kg) plausible for a set of `kind` against `ref` (`plausibilityRef`)? Normal and
 * failure sets: suspect above ref × 1.5 or ref + 30 kg (inclusive), or below ref / 2 when that is
 * 10 kg or more less; with no ref, above 400 kg. Warm-ups: only the "too high" rules. Drop sets:
 * suspect at or above ref, or below ref / 5.
 */
export function weightPlausibility(w: number, ref: number | null, kind: SetKind): PlausibilityVerdict {
  if (!Number.isFinite(w) || w <= 0) return FINE
  if (ref == null || !(ref > 0)) return w > PLAUSIBLE_MAX_KG ? { suspect: true, suggest: null } : FINE
  const off = (): PlausibilityVerdict => ({ suspect: true, suggest: suggestWeight(w, ref) })
  if (kind === 'drop') return w >= ref || w < ref / 5 ? off() : FINE
  const tooHigh = w > ref * 1.5 || w - ref >= 30
  if (tooHigh) return off()
  if (kind !== 'warmup' && w < ref / 2 && ref - w >= 10) return off()
  return FINE
}

/** Reps are suspect above twice the top of the range when that is 5 or more over it; the suggestion is the top. */
export function repsPlausibility(r: number, repMax: number | null): PlausibilityVerdict {
  if (repMax == null || !(repMax > 0) || !Number.isFinite(r)) return FINE
  return r > 2 * repMax && r - repMax >= 5 ? { suspect: true, suggest: repMax } : FINE
}

/* ───────────────────────── v3: copy helpers (§3.6, §3.10) ───────────────────────── */

const ORDINALS: Readonly<Record<Locale, readonly string[]>> = {
  he: ['ראשון', 'שני', 'שלישי', 'רביעי', 'חמישי', 'שישי', 'שביעי'],
  en: ['First', 'Second', 'Third', 'Fourth', 'Fifth', 'Sixth', 'Seventh'],
  // Feminine, as « séance »: « Troisième séance de la semaine ».
  fr: ['Première', 'Deuxième', 'Troisième', 'Quatrième', 'Cinquième', 'Sixième', 'Septième'],
}

/**
 * The DONE line's ordinal: "אימון שלישי השבוע" agrees with "אימון" (masculine), 1 to 7. Null from
 * 8 on (the number, `doneWeekN`). English: "Third workout this week"; French agrees with « séance ».
 */
export function weekOrdinal(n: number, locale: Locale): string | null {
  if (!Number.isInteger(n) || n < 1) return null
  return ORDINALS[locale][n - 1] ?? null
}

/** Where a log came from, for the undo caption ("סט 3 נרשם מההתראה"); null for the app itself. */
export function undoSourceKey(source: LogSource | null | undefined): 'fromWatch' | 'fromNotification' | null {
  return source === 'watch' ? 'fromWatch' : source === 'notification' || source === 'media' ? 'fromNotification' : null
}

export type LastTimeMoment = { moment: 'moreReps'; value: number } | { moment: 'moreKg'; value: number }

/**
 * The "beats last time" line of the logged card (§3.6): more load at no fewer reps, or more reps
 * at the same load. Null when it does not beat it (or nothing to compare with).
 */
export function lastTimeMoment(
  now: { weightKg: number | null; reps: number | null },
  previous: { weightKg: number | null; reps: number | null } | null | undefined,
): LastTimeMoment | null {
  if (!previous || now.reps == null || previous.reps == null) return null
  const w = now.weightKg ?? 0
  const pw = previous.weightKg ?? 0
  if (w - pw > 1e-9 && now.reps >= previous.reps) return { moment: 'moreKg', value: Number((w - pw).toFixed(3)) }
  if (Math.abs(w - pw) <= 1e-9 && now.reps > previous.reps) return { moment: 'moreReps', value: now.reps - previous.reps }
  return null
}
