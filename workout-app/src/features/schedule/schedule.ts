/**
 * Fixed training days (spec §4, docs/V2-CONTRACTS.md §8). Pure: no React, no Dexie; `now` is
 * always a parameter. Weekday index 0 = Sunday … 6 = Saturday (local time). A program without
 * `schedule` is `{ mode: 'rotation' }` (v1 behaviour).
 *
 * Calendar maths goes through `@/core/dates` (setDate / setHours), so a day is a local calendar
 * day on both sides of a DST change (23 or 25 hours long) and never "24 h after".
 *
 * Rules worth knowing:
 *  - A day whose stored workout id is no longer in the program is a REST day, and `stale`
 *    (the editor flags it so the lifter can pick another workout).
 *  - "Trained on a day" = any finished session that started that local day, of any program: a
 *    lifter who switched programs, or trained something else that day, is never told a workout
 *    "is still waiting". In-progress sessions do not count yet.
 *  - `since` (when the days were last changed) keeps days before the plan existed from ever
 *    being "missed": setting Monday = B on a Tuesday does not report Monday as missed.
 */
import { addDays, dayKey, startOfDay, startOfWeek } from '@/core/dates'
import type { ID, Locale, Program, ProgramSchedule, Session, WeekdayPlan } from '@/core/types'

export type WeekdayIndex = 0 | 1 | 2 | 3 | 4 | 5 | 6

/** Sunday … Saturday (storage order). */
export const WEEKDAYS: readonly WeekdayIndex[] = [0, 1, 2, 3, 4, 5, 6]

export const ROTATION: ProgramSchedule = { mode: 'rotation' }

/** Reminder time used until the lifter picks one. */
export const DEFAULT_REMINDER_TIME = '18:00'

type WeekdaysSchedule = Extract<ProgramSchedule, { mode: 'weekdays' }>
type ScheduleSource = Pick<Program, 'schedule' | 'workouts'>

/** The program's schedule with the default filled in. */
export function scheduleOf(program: Pick<Program, 'schedule'> | null | undefined): ProgramSchedule {
  const s = program?.schedule
  return s && s.mode === 'weekdays' ? s : ROTATION
}

export const isWeekdays = (program: Pick<Program, 'schedule'> | null | undefined): boolean =>
  scheduleOf(program).mode === 'weekdays'

export const weekdayOf = (t: number): WeekdayIndex => new Date(t).getDay() as WeekdayIndex

/**
 * First day of the week as the schedule shows it (display only; storage is always Sunday-first):
 * Sunday in Hebrew (the Israeli week), Monday in English.
 */
export const scheduleWeekStart = (locale: Locale): 0 | 1 => (locale === 'he' ? 0 : 1)

/** The 7 weekday indexes in display order, starting at `weekStart`. */
export const displayOrder = (weekStart: 0 | 1): WeekdayIndex[] => WEEKDAYS.map((d) => ((d + weekStart) % 7) as WeekdayIndex)

/** An all-rest week. */
export const emptyDays = (): WeekdayPlan => [null, null, null, null, null, null, null]

/** The stored days as a clean 7-tuple (short / long / malformed arrays from old or imported data). */
export function planDays(schedule: ProgramSchedule | null | undefined): WeekdayPlan {
  const out = emptyDays()
  if (!schedule || schedule.mode !== 'weekdays' || !Array.isArray(schedule.days)) return out
  for (const d of WEEKDAYS) {
    const v = schedule.days[d]
    out[d] = typeof v === 'string' && v ? v : null
  }
  return out
}

/* ───────────────────────── Resolved days ───────────────────────── */

export interface ResolvedDay {
  weekday: WeekdayIndex
  /** The workout trained that weekday; null = rest. */
  workoutId: ID | null
  /** A workout id is stored but it is no longer in the program: a rest day, flagged in the editor. */
  stale: boolean
}

/** Every weekday (index = weekday) with deleted workouts turned into flagged rest days. Rotation: all rest. */
export function resolveDays(program: ScheduleSource): ResolvedDay[] {
  const s = scheduleOf(program)
  const days = planDays(s)
  const ids = new Set(program.workouts.map((w) => w.id))
  return WEEKDAYS.map((weekday) => {
    const id = days[weekday]
    const valid = id != null && ids.has(id)
    return { weekday, workoutId: valid ? id : null, stale: id != null && !valid }
  })
}

/** Weekdays whose planned workout was deleted from the program. */
export const staleWeekdays = (program: ScheduleSource): WeekdayIndex[] =>
  resolveDays(program)
    .filter((d) => d.stale)
    .map((d) => d.weekday)

/** Number of training days a week (0 in rotation mode). */
export const trainingDayCount = (program: ScheduleSource): number =>
  isWeekdays(program) ? resolveDays(program).filter((d) => d.workoutId).length : 0

function validWorkout(program: Pick<Program, 'workouts'>, id: ID | null | undefined): ID | null {
  return id && program.workouts.some((w) => w.id === id) ? id : null
}

/* ───────────────────────── Editing ───────────────────────── */

/** `days` with one weekday changed. */
export function withDay(days: WeekdayPlan, weekday: WeekdayIndex, workoutId: ID | null): WeekdayPlan {
  const next = [...planDays({ mode: 'weekdays', days })] as WeekdayPlan
  next[weekday] = workoutId
  return next
}

export type PresetKind = 'three' | 'four' | 'everyOther'

/**
 * Training days of each quick preset, as offsets from the display week start: with a Sunday
 * week, three = Sun · Tue · Thu, four = Sun · Mon · Wed · Thu, every other day = Sun · Tue · Thu · Sat;
 * with a Monday week, Mon · Wed · Fri, Mon · Tue · Thu · Fri, Mon · Wed · Fri · Sun.
 */
export const PRESET_OFFSETS: Record<PresetKind, readonly number[]> = {
  three: [0, 2, 4],
  four: [0, 1, 3, 4],
  everyOther: [0, 2, 4, 6],
}

export const PRESETS: readonly PresetKind[] = ['three', 'four', 'everyOther']

/** A preset's days, the program's workouts taking turns in program order (A, B, A, B / A, B, C …). */
export function presetDays(kind: PresetKind, workoutIds: readonly ID[], weekStart: 0 | 1): WeekdayPlan {
  const days = emptyDays()
  if (!workoutIds.length) return days
  PRESET_OFFSETS[kind].forEach((offset, i) => {
    days[(weekStart + offset) % 7] = workoutIds[i % workoutIds.length]
  })
  return days
}

/** The preset a program starts from when fixed days are switched on: A/B → 4 days, otherwise 3. */
export const defaultPreset = (workoutCount: number): PresetKind => (workoutCount === 2 ? 'four' : 'three')

/** First fixed-days schedule of a program (the default preset, reminder off). */
export function defaultWeekdays(program: Pick<Program, 'workouts'>, weekStart: 0 | 1): WeekdaysSchedule {
  const ids = program.workouts.map((w) => w.id)
  return { mode: 'weekdays', days: presetDays(defaultPreset(ids.length), ids, weekStart) }
}

/** The schedule with every workout id mapped through `idMap` (duplicated programs get new ids). */
export function remapSchedule(
  schedule: ProgramSchedule | undefined,
  idMap: ReadonlyMap<ID, ID> | Readonly<Record<ID, ID>>,
): ProgramSchedule | undefined {
  if (!schedule || schedule.mode !== 'weekdays') return schedule
  const get = (id: ID) => (idMap instanceof Map ? idMap.get(id) : (idMap as Record<ID, ID>)[id])
  const days = planDays(schedule).map((id) => (id ? (get(id) ?? id) : null)) as WeekdayPlan
  return { ...schedule, days }
}

/* ───────────────────────── Reminder time ───────────────────────── */

/** 'HH:MM' (24 h, also 'H:MM') → hour + minute, null when invalid. */
export function parseTime(s: string | null | undefined): { hour: number; minute: number } | null {
  const m = /^(\d{1,2}):(\d{2})$/.exec((s ?? '').trim())
  if (!m) return null
  const hour = Number(m[1])
  const minute = Number(m[2])
  return hour <= 23 && minute <= 59 ? { hour, minute } : null
}

export const formatTime = (hour: number, minute: number): string =>
  `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}`

/** The reminder of a schedule with defaults (off, 18:00) and a normalised 'HH:MM'. */
export function reminderOf(schedule: ProgramSchedule | null | undefined): { enabled: boolean; time: string } {
  const r = schedule && schedule.mode === 'weekdays' ? schedule.reminder : undefined
  const t = parseTime(r?.time) ?? parseTime(DEFAULT_REMINDER_TIME)!
  return { enabled: !!r?.enabled, time: formatTime(t.hour, t.minute) }
}

/* ───────────────────────── Today / next / missed ───────────────────────── */

/** Today under the schedule. rotation: the Train tab keeps its v1 logic (rotation.ts). */
export type TodayPlan =
  | { mode: 'rotation' }
  | {
      mode: 'weekdays'
      /** Local 'YYYY-MM-DD'. */
      day: string
      weekday: WeekdayIndex
      /** Today's workout; null = rest day. */
      workoutId: ID | null
    }

export function todayPlan(program: ScheduleSource, now: number = Date.now()): TodayPlan {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return { mode: 'rotation' }
  const weekday = weekdayOf(now)
  return { mode: 'weekdays', day: dayKey(now), weekday, workoutId: validWorkout(program, planDays(s)[weekday]) }
}

export interface ScheduledDay {
  day: string
  weekday: WeekdayIndex
  workoutId: ID
  /** Calendar days from `from` (0 = that same day). */
  daysAway: number
}

/**
 * The next scheduled training day on or after `from` (`includeToday` default true; false =
 * strictly after today), within the next 7 days. null in rotation mode or with no training day.
 */
export function nextTrainingDay(
  program: ScheduleSource,
  from: number = Date.now(),
  opts: { includeToday?: boolean } = {},
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  const days = planDays(s)
  for (let k = opts.includeToday === false ? 1 : 0; k <= 7; k++) {
    const t = addDays(from, k)
    const weekday = weekdayOf(t)
    const workoutId = validWorkout(program, days[weekday])
    if (workoutId) return { day: dayKey(t), weekday, workoutId, daysAway: k }
  }
  return null
}

type SessionLike = Pick<Session, 'programId' | 'workoutId' | 'startedAt' | 'endedAt'>

/** Local day keys with at least one finished session. */
const trainedDayKeys = (sessions: ReadonlyArray<SessionLike>) =>
  new Set(sessions.filter((x) => x.endedAt != null).map((x) => dayKey(x.startedAt)))

/**
 * The most recent scheduled training day in the `lookbackDays` days before today (default 1 =
 * yesterday) on which nothing was trained, when nothing was trained since either (a session
 * today already made up for it). Days before `opts.since` (when the days were last changed)
 * never count. null when nothing was missed or in rotation mode.
 */
export function missedWorkout(
  program: Pick<Program, 'id' | 'schedule' | 'workouts'>,
  sessions: ReadonlyArray<SessionLike>,
  now: number = Date.now(),
  lookbackDays = 1,
  opts: { since?: number | null } = {},
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  const days = planDays(s)
  const trained = trainedDayKeys(sessions)
  const floor = opts.since != null ? startOfDay(opts.since) : -Infinity
  for (let k = 1; k <= lookbackDays; k++) {
    const t = addDays(now, -k)
    if (startOfDay(t) < floor) return null
    const weekday = weekdayOf(t)
    const workoutId = validWorkout(program, days[weekday])
    if (!workoutId) continue
    // Trained on that day or any day since → nothing to make up.
    for (let j = k; j >= 0; j--) if (trained.has(dayKey(addDays(now, -j)))) return null
    return { day: dayKey(t), weekday, workoutId, daysAway: -k }
  }
  return null
}

/* ───────────────────────── Week strip ───────────────────────── */

/**
 *  - done: something was trained that day (also on a rest day)
 *  - today: today's planned workout, not done yet
 *  - missed: a past planned day with nothing trained
 *  - past: a past planned day from before the plan existed (`since`), nothing trained
 *  - upcoming: a planned day later this week
 *  - rest: no workout planned (and nothing trained)
 */
export type DayState = 'done' | 'missed' | 'today' | 'upcoming' | 'rest' | 'past'

export interface WeekSessionRef {
  id: ID
  programId?: ID | null
  workoutId?: ID | null
  title: string
  /** Still in progress. */
  active: boolean
}

export interface ScheduleDay {
  /** Local midnight. */
  start: number
  day: string
  weekday: WeekdayIndex
  isToday: boolean
  /** The planned workout (null = rest). */
  planned: ID | null
  /** A deleted workout was planned (shown as rest). */
  stale: boolean
  state: DayState
  /** Sessions started that day, oldest first (finished and in progress). */
  sessions: WeekSessionRef[]
}

/** The 7 days of the week containing `now` (starting `weekStart`), each with its plan and state. */
export function scheduleWeek(
  program: ScheduleSource,
  sessions: ReadonlyArray<SessionLike & { id: ID; title: string }>,
  now: number = Date.now(),
  weekStart: 0 | 1 = 0,
  opts: { since?: number | null } = {},
): ScheduleDay[] {
  const resolved = resolveDays(program)
  const first = startOfWeek(now, weekStart)
  const today = startOfDay(now)
  const floor = opts.since != null ? startOfDay(opts.since) : -Infinity
  const sorted = [...sessions].sort((a, b) => a.startedAt - b.startedAt)
  return Array.from({ length: 7 }, (_, i) => {
    const start = addDays(first, i)
    const weekday = weekdayOf(start)
    const { workoutId: planned, stale } = resolved[weekday]
    const day = dayKey(start)
    const own = sorted
      .filter((s) => dayKey(s.startedAt) === day)
      .map((s) => ({ id: s.id, programId: s.programId, workoutId: s.workoutId, title: s.title, active: s.endedAt == null }))
    const trained = own.some((s) => !s.active)
    const state: DayState = trained
      ? 'done'
      : !planned
        ? 'rest'
        : start === today
          ? 'today'
          : start > today
            ? 'upcoming'
            : start >= floor
              ? 'missed'
              : 'past'
    return { start, day, weekday, isToday: start === today, planned, stale, state, sessions: own }
  })
}

/** Finished sessions vs planned training days of a week (for "2/4 workouts this week"). */
export function weekProgress(days: readonly ScheduleDay[]): { done: number; planned: number } {
  return {
    done: days.reduce((n, d) => n + d.sessions.filter((s) => !s.active).length, 0),
    planned: days.filter((d) => d.planned).length,
  }
}

/** The workout a finished session of `program` trained that day (first one), else null. */
export function trainedWorkout(day: ScheduleDay, program: Pick<Program, 'id' | 'workouts'>): ID | null {
  const s = day.sessions.find((x) => !x.active && x.programId === program.id && program.workouts.some((w) => w.id === x.workoutId))
  return s?.workoutId ?? null
}
