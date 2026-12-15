/**
 * Pure logic behind the Train tab: next workout with a manual override, the
 * week strip, break detection (with the workout's own suggested weights) and a
 * typical-duration estimate.
 * Kept free of React and Dexie so it is unit-tested (train.test.ts).
 */
import { addDays, calendarDaysBetween, dayKey, startOfDay, startOfWeek } from '@/core/dates'
import { isLifting } from '@/core/kinds'
import { suggestNext, type SessionSets, type Suggestion } from '@/core/progression'
import { nextWorkout } from '@/core/rotation'
import type { Activity, ExerciseDef, Program, ProgramWorkout, Session, Units } from '@/core/types'
import { deloadFloorOf, suggestionIncrementKg } from '@/features/workout/suggest'
import {
  activitiesOn,
  missedWorkout,
  nextTrainingDay,
  stretchDay,
  todayPlan,
  trainedOn,
  weekdayOf,
  dayItemStates,
  type ActivityRef,
  type PlanHistory,
  type ScheduledDay,
  type StretchDay,
} from '@/features/schedule/schedule'
import { routinesOnDate, type DayItemState, type PlanSource } from '@/features/schedule/plan'

/** Days without any finished lifting session before the "welcome back" note shows (activities never reset it, §4.5). */
export const BREAK_DAYS = 14

/** "Do B instead of A": stored per device until a session of that program finishes. */
export interface NextOverride {
  programId: string
  workoutId: string
  /** When it was set (ms). A session of the program finishing after this clears it. */
  at: number
  /** Fixed days: set from the missed-workout prompt, making up that day ('YYYY-MM-DD'). */
  makeUp?: string
}

type SessionLike = Pick<Session, 'id' | 'programId' | 'workoutId' | 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'kind'>>

/** Most recent finished LIFTING session that belongs to the program's rotation. Newest-first input. */
export function lastRotationSession<S extends SessionLike>(program: Program, newestFirst: readonly S[]): S | null {
  return (
    newestFirst.find(
      (s) => s.endedAt != null && isLifting(s) && s.programId === program.id && program.workouts.some((w) => w.id === s.workoutId),
    ) ?? null
  )
}

/** An override is live while it points at a workout of this program and nothing of the program finished since. */
export function isOverrideLive(
  override: NextOverride | null | undefined,
  program: Program,
  lastFinished: Pick<Session, 'endedAt'> | null,
): override is NextOverride {
  if (!override || override.programId !== program.id) return false
  if (!program.workouts.some((w) => w.id === override.workoutId)) return false
  return !(lastFinished?.endedAt != null && lastFinished.endedAt > override.at)
}

export interface NextResolution {
  /** What the Train tab offers now. */
  workout: ProgramWorkout
  /** What the plain rotation says (A → B → A…). */
  rotation: ProgramWorkout
  /** True when the user picked something other than the rotation's choice. */
  overridden: boolean
}

export function resolveNext(
  program: Program,
  newestFirst: readonly Session[],
  override: NextOverride | null | undefined,
): NextResolution | null {
  const last = lastRotationSession(program, newestFirst)
  const rotation = nextWorkout(program, last ? [last] : [])
  if (!rotation) return null
  if (isOverrideLive(override, program, last)) {
    const picked = program.workouts.find((w) => w.id === override.workoutId)!
    return { workout: picked, rotation, overridden: picked.id !== rotation.id }
  }
  return { workout: rotation, rotation, overridden: false }
}

/**
 * Calendar days since `at`, counted exactly as the workout's suggestions count a break
 * (core/progression suggestNext) and as the "Last done" line and date labels count, so the
 * Train tab and the workout never show two different numbers for the same gap.
 */
export function daysSince(at: number, now = Date.now()): number {
  return calendarDaysBetween(at, now)
}

/** Days since the last finished session when it is a break (≥ BREAK_DAYS), else null. */
export function breakDays(lastFinishedAt: number | null | undefined, now = Date.now()): number | null {
  if (lastFinishedAt == null) return null
  const d = daysSince(lastFinishedAt, now)
  return d >= BREAK_DAYS ? d : null
}

/* ───────────────────────── Fixed training days ───────────────────────── */

export interface ScheduledToday {
  /** Today's planned workout (null = rest day). */
  planned: string | null
  /**
   * Something was trained today: a finished session of any program started today, the same
   * rule (`trainedOn`) that marks today's cell 'done' in the week strip.
   */
  doneToday: boolean
  /**
   * The workout the Train tab offers as its hero, or null for the rest / done screen:
   * planned = today's, picked = chosen in "Pick another workout", makeUp = from the missed prompt,
   * extra = picked after something was already trained today (another workout today, whichever
   * it is: today's own workout again too).
   */
  hero: { workoutId: string; reason: 'planned' | 'picked' | 'makeUp' | 'extra' } | null
  /** Yesterday's planned workout, still waiting (the gentle prompt), when it should show. */
  missed: ScheduledDay | null
  /**
   * v3: stand-alone activities on the missed day, oldest first. Non-empty → the prompt's copy
   * variant "Tennis on Tuesday · A is still waiting" (§6.3, §10.1 row 7); the logic is unchanged.
   */
  missedActivities: ActivityRef[]
  /** The next training day after today. */
  next: ScheduledDay | null
}

/**
 * What the Train tab shows in fixed-days mode. A pick ("Pick another workout" / "Do B today")
 * only counts on the day it was made and until a session of the program finishes after it.
 */
export function resolveScheduledToday(args: {
  program: Program
  /** Recent sessions (any order): this week and the days before today. Only lifting sessions count. */
  sessions: readonly (Pick<Session, 'programId' | 'workoutId' | 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'kind'>>)[]
  /** v3: recent activities (any order), for the missed prompt's copy variant. They never count as training. */
  activities?: readonly Pick<Activity, 'id' | 'type' | 'startedAt' | 'endedAt' | 'durationSec' | 'label' | 'variant' | 'sessionId'>[]
  override: NextOverride | null | undefined
  /** Latest finished session of the program's rotation (expires a pick). */
  lastFinished: Pick<Session, 'endedAt'> | null
  /** Which past days the plan covers (no "missed" before it). */
  history?: PlanHistory
  /** The day the missed prompt was dismissed ('YYYY-MM-DD'). */
  dismissed?: string | null
  /** 3.2: the weekly plan and the dates with their own list (a one-off skip, swap or addition). */
  plan?: PlanSource
  now?: number
}): ScheduledToday {
  const { program, sessions, override, lastFinished, history, dismissed, plan } = args
  const now = args.now ?? Date.now()
  const today = todayPlan(program, now, plan)
  const planned = today.mode === 'weekdays' ? today.workoutId : null
  const todayKey = dayKey(now)
  const doneToday = trainedOn(sessions, todayKey)
  const picked = isOverrideLive(override, program, lastFinished) && dayKey(override.at) === todayKey ? override : null

  let hero: ScheduledToday['hero'] = null
  if (picked)
    hero = {
      workoutId: picked.workoutId,
      reason: picked.makeUp ? 'makeUp' : doneToday ? 'extra' : picked.workoutId === planned ? 'planned' : 'picked',
    }
  else if (planned && !doneToday) hero = { workoutId: planned, reason: 'planned' }

  const lost = missedWorkout(program, sessions, now, 1, history, plan)
  const missed =
    lost && !doneToday && !picked && lost.workoutId !== planned && dismissed !== todayKey ? lost : null

  return {
    planned,
    doneToday,
    hero,
    missed,
    missedActivities: missed ? activitiesOn(args.activities, missed.day).filter((a) => !a.live) : [],
    next: nextTrainingDay(program, now, { includeToday: false }, plan),
  }
}

/* ───────────────────────── Suggested weights ───────────────────────── */

export interface PreviewSlot {
  id: string
  exerciseId: string
  repMin: number
  repMax: number
}

export interface PreviewHistory {
  recent: SessionSets[]
  /** The user's own weight step (exercise prefs), when set. */
  incrementKg?: number
}

/**
 * What the workout will suggest for each slot: the SAME call the logger makes
 * (suggestNext over the last 3 sessions, the slot's rep range, the logger's weight
 * step: the user's, else the exercise's fitted to last time's loads, the display
 * units and the clock). Timed exercises and exercises without history get no
 * suggestion (null), as in the logger.
 */
export function previewSuggestions(
  slots: readonly PreviewSlot[],
  exerciseOf: (id: string) => Pick<ExerciseDef, 'logType' | 'incrementKg'> & Partial<Pick<ExerciseDef, 'equipment'>>,
  history: Record<string, PreviewHistory | undefined>,
  units: Units,
  now = Date.now(),
  /** The empty bar (settings.barKg): barbell suggestions never go below it, as in the logger. */
  barKg?: number,
): Record<string, Suggestion | null> {
  const out: Record<string, Suggestion | null> = {}
  for (const s of slots) {
    const ex = exerciseOf(s.exerciseId)
    const h = history[s.exerciseId]
    if (!h || ex.logType === 'duration') {
      out[s.id] = null
      continue
    }
    const inc = suggestionIncrementKg(h.incrementKg, ex.incrementKg, h.recent[0]?.sets, units)
    out[s.id] = suggestNext(h.recent, s.repMin, s.repMax, inc, {
      units,
      now,
      barKg: ex.equipment === 'barbell' ? barKg : undefined,
      deloadFloor: deloadFloorOf(ex),
    })
  }
  return out
}

/** A lighter restart weight after a break, when the suggestion is one (else null). */
export function breakRestartKg(s: Suggestion | null | undefined, lastLoad: number | null | undefined): number | null {
  // A break back at the same weight (sameLoad) eases in through the reps: no restart weight.
  if (!s || s.kind !== 'deload' || s.reason !== 'break' || s.weightKg == null || s.sameLoad) return null
  return lastLoad == null || Math.abs(s.weightKg - lastLoad) > 0.01 ? s.weightKg : null
}

export interface BreakNote {
  /** The day count to show: the one the workout's hints will show for this workout's exercises. */
  days: number
  /** True when the count is about this workout's exercises, false when about the last session of any kind. */
  ofWorkout: boolean
  /** Some suggested weights start lighter; else they repeat last time (a hold, or reps only). */
  lighter: boolean
}

/**
 * The "welcome back" note: shown after BREAK_DAYS without any finished session.
 * Its numbers come from the same suggestions the workout shows, so "start lighter"
 * only appears when weights really are lighter, and the day count is the one the
 * workout's "back after N days" hint will repeat. Without history for these
 * exercises it falls back to the days since the last session.
 */
export function breakNote(
  lastFinishedAt: number | null | undefined,
  suggestions: readonly (Suggestion | null | undefined)[],
  now = Date.now(),
): BreakNote | null {
  const since = breakDays(lastFinishedAt, now)
  if (since == null) return null
  const breaks = suggestions.filter((s): s is Suggestion => s?.reason === 'break' && s.gapDays != null)
  if (!breaks.length) return { days: since, ofWorkout: false, lighter: false }
  return {
    days: Math.min(...breaks.map((s) => s.gapDays!)),
    ofWorkout: true,
    // A reps-only restart (mixed loads, nothing lighter to load) keeps every weight.
    lighter: breaks.some((s) => s.kind === 'deload' && !s.mixed && !s.sameLoad),
  }
}

/* ───────────────────────── Week strip ───────────────────────── */

export interface WeekDot {
  sessionId: string
  /** Position of the workout in the active program (colour), −1 = other / ad-hoc. */
  colorIndex: number
  title: string
  active: boolean
}

export interface WeekDay {
  /** Local midnight of the day. */
  start: number
  isToday: boolean
  isFuture: boolean
  /** Lifting sessions started that day (workout dots). */
  dots: WeekDot[]
  /** v3: stand-alone activities started that day (the activity mark; §6.3). Never dots. */
  activities: ActivityRef[]
  /** v3 (phase 4): the routines planned that day and whether a stretch session was done (§6.3). Never dots. */
  stretch?: StretchDay
  /** 3.2: everything planned that day, in order, each closed by what was done. Present when a plan was passed. */
  items?: DayItemState[]
}

/**
 * The 7 days of the week containing `now`, each with the LIFTING sessions started that day (oldest
 * first) and, v3, the stand-alone activities (`activities`, optional), which never become dots.
 */
export function buildWeek(
  sessions: readonly (Pick<Session, 'id' | 'programId' | 'workoutId' | 'startedAt' | 'endedAt' | 'title'> & Partial<Pick<Session, 'kind' | 'routineId'>>)[],
  program: Pick<Program, 'id' | 'workouts'> & Partial<Pick<Program, 'schedule'>> | null,
  now = Date.now(),
  weekStartsOn: 0 | 1 = 0,
  activities?: readonly Pick<Activity, 'id' | 'type' | 'startedAt' | 'endedAt' | 'durationSec' | 'label' | 'variant' | 'sessionId'>[],
  plan?: PlanSource,
): WeekDay[] {
  const first = startOfWeek(now, weekStartsOn)
  const today = startOfDay(now)
  const days: WeekDay[] = Array.from({ length: 7 }, (_, i) => {
    const start = addDays(first, i)
    const day = dayKey(start)
    const weekday = weekdayOf(start)
    const stretch = plan ? stretchDay(routinesOnDate(program, day, weekday, plan), sessions, day) : undefined
    return {
      start,
      isToday: start === today,
      isFuture: start > today,
      dots: [],
      activities: activitiesOn(activities, day),
      ...(stretch ? { stretch } : {}),
      ...(plan ? { items: dayItemStates(program, day, weekday, plan, sessions, activities) } : {}),
    }
  })
  const sorted = sessions.filter(isLifting).sort((a, b) => a.startedAt - b.startedAt)
  for (const s of sorted) {
    const day = startOfDay(s.startedAt)
    const slot = days.find((d) => d.start === day)
    if (!slot) continue
    const colorIndex =
      program && s.programId === program.id ? program.workouts.findIndex((w) => w.id === s.workoutId) : -1
    slot.dots.push({ sessionId: s.id, colorIndex, title: s.title, active: s.endedAt == null })
  }
  return days
}

/** Lifting workouts this week ("N workouts this week"); activities are the "+ n" clause (`activityClause`). */
export const weekSessionCount = (week: readonly WeekDay[]) => week.reduce((n, d) => n + d.dots.length, 0)

/* ───────────────────────── Week streak (lifting only) ───────────────────────── */

/**
 * The start times the week streak needs, lifting only (§17 decision 5: only lifting keeps the
 * streak). `starts` are every session start (the cheap startedAt index); `hasLifting(weekStart)`
 * says whether that week holds a finished-or-live lifting session (one small read per week). The
 * chain is walked as `weekStreak` walks it (this week, else last week, then back until a gap), so
 * only the weeks of the current streak are read. Returns one start per lifting week of the chain,
 * which `weekStreak` turns into the same number as the full list would.
 */
export async function liftingStreakStarts(
  starts: readonly number[],
  hasLifting: (weekStart: number) => Promise<number | null>,
  now = Date.now(),
  weekStartsOn: 0 | 1 = 0,
): Promise<number[]> {
  const weeks = new Set(starts.map((t) => startOfWeek(t, weekStartsOn)))
  const out: number[] = []
  let cursor = startOfWeek(now, weekStartsOn)
  const check = async (w: number) => (weeks.has(w) ? hasLifting(w) : null)
  const first = await check(cursor)
  if (first != null) out.push(first)
  cursor = addDays(cursor, -7)
  // A streak is alive when this week has no lifting yet but last week did (weekStreak's rule).
  for (;;) {
    const hit = await check(cursor)
    if (hit == null) break
    out.push(hit)
    cursor = addDays(cursor, -7)
  }
  return out
}

/* ───────────────────────── Duration ───────────────────────── */

/** Typical length in minutes from recent sessions (median of up to 3, rounded to 5), null without data. */
export function typicalMinutes(durationsMs: readonly number[]): number | null {
  const mins = durationsMs
    .slice(0, 3)
    .map((d) => d / 60000)
    .filter((m) => m >= 5 && m <= 360)
    .sort((a, b) => a - b)
  if (!mins.length) return null
  const mid = mins[Math.floor(mins.length / 2)]
  return Math.max(5, Math.round(mid / 5) * 5)
}

/** Median of per-session kcal estimates (nulls ignored), rounded to 5; null without data. */
export function medianKcal(values: readonly (number | null | undefined)[]): number | null {
  const v = values.filter((x): x is number => x != null && Number.isFinite(x) && x > 0).sort((a, b) => a - b)
  if (!v.length) return null
  const mid = v.length % 2 ? v[(v.length - 1) / 2] : (v[v.length / 2 - 1] + v[v.length / 2]) / 2
  return Math.round(mid / 5) * 5
}
