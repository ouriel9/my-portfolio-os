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
 *  - "Trained on a day" (`trainedOn`) = any finished LIFTING session that started that local day,
 *    of any program. ONE rule for the week strip ('done'), today's hero (done today) and the missed
 *    prompt: a lifter who switched programs is never told a workout "is still waiting", and the
 *    strip never shows today as done while the hero still offers today's workout. In-progress
 *    sessions do not count yet.
 *  - v3 (V3-SPEC §6.3, phase 1): activities never mark a day, move the rotation or count as a
 *    workout. They are not sessions, so `trainedOn` never sees them; `scheduleWeek` only lists them
 *    per day (`ScheduleDay.activities`) for the strip's activity mark and the "+ n" clause. A
 *    session of another kind (a stretch session from a newer backup) is filtered out with
 *    `isLifting` before any of these rules (the per-kind `trainedOn(sessions, day, kind)` is
 *    phase 4).
 *  - Plan history (`PlanHistory`, stored per program in `meta`, schedule/data.ts) keeps days
 *    from being judged against a plan they never had: `since` = when the fixed days were
 *    switched on (setting them up on a Tuesday does not report Monday as missed); `changed[w]` =
 *    when weekday w's workout last changed (turning last Wednesday's rest into B today does not
 *    report it as missed, while editing Saturday leaves Wednesday's missed A as it was). The
 *    Train tab also judges no day before the program became the active one (`withActivation`).
 */
import { addDays, dayKey, startOfDay, startOfWeek } from '@/core/dates'
import { activityTypeOf, isLifting, isStretch } from '@/core/kinds'
import type { Activity, ActivityTypeId, ID, Program, ProgramSchedule, Session, WeekdayPlan } from '@/core/types'
import { closeItems, itemsOn, liftingOnDate, routinesOnDate, type DayItemState, type ExtraDone, type PlanSource } from './plan'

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

/*
 * The program editor's day chips (display only; storage is always Sunday-first) and its presets
 * start the week like every other week view: `weekStartFor` (progress/lib/weeks): Sunday in
 * Hebrew and Monday in English by default (spec §4), or the day the lifter picked in Settings,
 * so the chips match the Train strip they produce.
 */

/** `meta` keys of a program's plan history (schedule/data.ts). */
export const scheduleSinceKey = (programId: string) => `schedule.since:${programId}`
export const scheduleChangedKey = (programId: string) => `schedule.changed:${programId}`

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

/** Weekdays whose resolved value (workout id or rest) differs between two fixed-days plans. */
export function changedWeekdays(before: ProgramSchedule | null | undefined, after: ProgramSchedule | null | undefined): WeekdayIndex[] {
  const a = planDays(before)
  const b = planDays(after)
  return WEEKDAYS.filter((d) => a[d] !== b[d])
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

export function todayPlan(program: ScheduleSource, now: number = Date.now(), plan?: PlanSource): TodayPlan {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return { mode: 'rotation' }
  const weekday = weekdayOf(now)
  const day = dayKey(now)
  return { mode: 'weekdays', day, weekday, workoutId: liftingOnDate(program, day, weekday, plan) }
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
  plan?: PlanSource,
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  // 3.2: a date with its own list (a one-off skip, swap or addition) counts as that list says.
  for (let k = opts.includeToday === false ? 1 : 0; k <= 7; k++) {
    const t = addDays(from, k)
    const weekday = weekdayOf(t)
    const workoutId = liftingOnDate(program, dayKey(t), weekday, plan)
    if (workoutId) return { day: dayKey(t), weekday, workoutId, daysAway: k }
  }
  return null
}

type SessionLike = Pick<Session, 'programId' | 'workoutId' | 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'kind' | 'routineId'>>
type Trainable = Pick<Session, 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'kind' | 'routineId'>>

/** Local day keys with at least one finished lifting session (any program). */
export const trainedDays = (sessions: ReadonlyArray<Trainable>): Set<string> =>
  new Set(sessions.filter((x) => x.endedAt != null && isLifting(x)).map((x) => dayKey(x.startedAt)))

/**
 * Something was trained on `day` ('YYYY-MM-DD'): a finished session of `kind` that started then.
 * v3 (V3-SPEC §6.3): one rule per kind. 'lifting' (the default, every v2 caller) never sees a
 * stretch session, and 'stretch' never sees a lifting one, so a mobility session never marks a
 * lifting day and a workout never marks a stretch slot.
 */
export const trainedOn = (sessions: ReadonlyArray<Trainable>, day: string, kind: 'lifting' | 'stretch' = 'lifting'): boolean =>
  sessions.some((x) => x.endedAt != null && (kind === 'stretch' ? isStretch(x) : isLifting(x)) && dayKey(x.startedAt) === day)

/* ───────────────────────── Stretch slots beside the plan (v3, §6.3) ───────────────────────── */

/** A day's planned stretch routines and whether a stretch session was finished that day. */
export interface StretchDay {
  /** The routines the plan has on that date (3.2: the weekly plan or the date's own list). */
  routineIds: ID[]
  /** A finished stretch session started that day (by any routine, planned or not). Never "missed". */
  done: boolean
  /** Present when `done`: each finished stretch session's length in seconds (endedAt − startedAt), for the week's "+ n" clause. */
  doneSec?: number[]
}

/** The stretch mark of `day`, or undefined when nothing is planned and nothing was done. */
export function stretchDay(routineIds: readonly ID[], sessions: ReadonlyArray<Trainable>, day: string): StretchDay | undefined {
  const doneSec = sessions
    .filter((x) => x.endedAt != null && isStretch(x) && dayKey(x.startedAt) === day)
    .map((x) => Math.max(0, Math.round(((x.endedAt as number) - x.startedAt) / 1000)))
  const done = doneSec.length > 0
  return routineIds.length || done ? { routineIds: [...routineIds], done, ...(done ? { doneSec } : {}) } : undefined
}

/* ───────────────────────── Activities beside the plan (v3, §6.3) ───────────────────────── */

/** An activity as the week strip, the Train tab and the missed prompt see it. */
export interface ActivityRef {
  id: ID
  /** The catalog id it is shown as (an unknown stored type reads 'other'). */
  type: ActivityTypeId
  label?: string
  variant?: string
  startedAt: number
  /** Moving time; 0 while live. */
  durationSec: number
  /** A phone-timer activity still running. */
  live: boolean
}

type ActivityLike = Pick<Activity, 'id' | 'type' | 'startedAt' | 'endedAt' | 'durationSec'> &
  Partial<Pick<Activity, 'label' | 'variant' | 'sessionId'>>

export const activityRef = (a: ActivityLike): ActivityRef => ({
  id: a.id,
  type: activityTypeOf(a),
  ...(a.label ? { label: a.label } : {}),
  ...(a.variant ? { variant: a.variant } : {}),
  startedAt: a.startedAt,
  durationSec: a.durationSec,
  live: a.endedAt == null,
})

/**
 * The activities that stand on their own on `day` ('YYYY-MM-DD'), oldest first. A warm-up linked
 * to a lifting session (`sessionId`) is part of that workout ("Add cardio", §6.5), so it gets no
 * mark of its own. An activity belongs to the day it started (midnight belongs to the start day).
 */
export function activitiesOn(activities: ReadonlyArray<ActivityLike> | undefined, day: string): ActivityRef[] {
  if (!activities?.length) return []
  return activities
    .filter((a) => !a.sessionId && dayKey(a.startedAt) === day)
    .sort((a, b) => a.startedAt - b.startedAt)
    .map(activityRef)
}

/**
 * The "+ n" clause after "N/M workouts this week" (§6.3, §10.1 row 6): finished stand-alone
 * activities of the given days and their total moving time, plus each finished stretch session
 * ("a stretch session adds to the '+ n' clause", §6.3 phase 4) with its length. `count` 0 = no clause.
 */
export function activityClause(
  days: ReadonlyArray<{ activities?: readonly ActivityRef[]; stretch?: Pick<StretchDay, 'doneSec'> }>,
): { count: number; totalSec: number } {
  let count = 0
  let totalSec = 0
  for (const d of days) {
    for (const a of d.activities ?? [])
      if (!a.live) {
        count++
        totalSec += Math.max(0, a.durationSec)
      }
    for (const sec of d.stretch?.doneSec ?? []) {
      count++
      totalSec += Math.max(0, sec)
    }
  }
  return { count, totalSec }
}

/**
 * When the plan behind each day began (epoch ms; schedule/data.ts keeps it per program).
 *  - since: the fixed days were switched on (on the Train tab: or the program became the
 *    active one, if later; `withActivation`). No day before it is judged.
 *  - changed[w]: weekday w's workout last changed. No earlier day w is judged.
 */
export interface PlanHistory {
  since?: number | null
  changed?: Readonly<Partial<Record<number, number>>> | null
}

/**
 * Which program is the active one, and since when (`meta` row `ACTIVE_PROGRAM_KEY`,
 * schedule/history.ts). Written wherever the app makes a program active (programs/data.ts).
 * `since` null: it was already active before the record was kept (no limit).
 */
export interface ActiveRecord {
  programId: string
  since: number | null
}

export const ACTIVE_PROGRAM_KEY = 'schedule.active'

const later = (a: number | null | undefined, b: number): number => (a != null && a > b ? a : b)

/**
 * The plan history the Train tab judges past days by: the program's own history, and no day
 * before the program became the active one. A program made active on Tuesday never reports
 * Monday as missed, whatever its fixed days said: it was not the plan on Monday.
 * `store`: the record to keep (outside a live query) when
 *  - there is none yet: the program has been active since before records were kept (no limit);
 *  - it names another program: the active program changed through a path that did not record
 *    it, some time up to now, so no day before today is certain to have been under this plan.
 */
export function withActivation(
  history: PlanHistory,
  record: ActiveRecord | null | undefined,
  programId: string,
  now: number,
): { history: PlanHistory; store: ActiveRecord | null } {
  if (!record) return { history, store: { programId, since: null } }
  if (record.programId !== programId) return { history: { ...history, since: later(history.since, now) }, store: { programId, since: now } }
  return { history: record.since == null ? history : { ...history, since: later(history.since, record.since) }, store: null }
}

/**
 * The local midnight after `t`. The day a plan starts or changes is never judged against it:
 * the lifter may have trained or rested hours before switching it on (a session that day still
 * shows it as done).
 */
const dayAfter = (t: number): number => startOfDay(addDays(startOfDay(t), 1))

/** Local midnight from which a day of `weekday` is judged against the plan (−Infinity: always). */
export function judgedFrom(weekday: WeekdayIndex, history: PlanHistory = {}): number {
  const since = history.since != null ? dayAfter(history.since) : -Infinity
  const changedAt = history.changed?.[weekday]
  return Math.max(since, typeof changedAt === 'number' ? dayAfter(changedAt) : -Infinity)
}

/**
 * The most recent scheduled training day in the `lookbackDays` days before today (default 1 =
 * yesterday) on which nothing was trained, when nothing was trained since either (a session
 * today already made up for it). Days the plan did not cover yet (`history`) never count.
 * null when nothing was missed or in rotation mode.
 */
export function missedWorkout(
  program: Pick<Program, 'id' | 'schedule' | 'workouts'>,
  sessions: ReadonlyArray<SessionLike>,
  now: number = Date.now(),
  lookbackDays = 1,
  history: PlanHistory = {},
  plan?: PlanSource,
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  const trained = trainedDays(sessions)
  const since = history.since != null ? dayAfter(history.since) : -Infinity
  for (let k = 1; k <= lookbackDays; k++) {
    const t = addDays(now, -k)
    if (startOfDay(t) < since) return null
    const weekday = weekdayOf(t)
    // 3.2: a date skipped on its own list is never missed; a swapped one waits with its swap.
    const workoutId = liftingOnDate(program, dayKey(t), weekday, plan)
    if (!workoutId || startOfDay(t) < judgedFrom(weekday, history)) continue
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
 *  - past: a past planned day the plan did not cover yet (`PlanHistory`), nothing trained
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
  /** Lifting sessions started that day, oldest first (finished and in progress). */
  sessions: WeekSessionRef[]
  /** On or after the day the plan was switched on / the program became active (weekProgress). */
  inPlan?: boolean
  /**
   * v3: stand-alone activities started that day, oldest first (`activitiesOn`): the strip's
   * activity mark. They never change `state` (§6.3). Empty when no activities were passed.
   */
  activities: ActivityRef[]
  /**
   * v3 (phase 4): the stretch routines planned that weekday and whether a stretch session was done
   * (the mobility mark). Never changes `state`: a stretch slot is never missed (§6.3). Missing when
   * no routines were passed or nothing is planned or done.
   */
  stretch?: StretchDay
  /**
   * 3.2: everything planned that date, in order, each closed by what was done (`closeItems`).
   * Present when a plan was passed.
   */
  items?: DayItemState[]
}

/**
 * The 7 days of the week containing `now` (starting `weekStart`), each with its plan and state.
 * v3: `activities` (optional) adds each day's stand-alone activities; they never change a state.
 * Only lifting sessions are listed and judged.
 */
export function scheduleWeek(
  program: ScheduleSource,
  sessions: ReadonlyArray<SessionLike & { id: ID; title: string }>,
  now: number = Date.now(),
  weekStart: 0 | 1 = 0,
  history: PlanHistory = {},
  activities?: ReadonlyArray<ActivityLike>,
  plan?: PlanSource,
): ScheduleDay[] {
  const resolved = resolveDays(program)
  const first = startOfWeek(now, weekStart)
  const today = startOfDay(now)
  const trainedSet = trainedDays(sessions)
  const sorted = sessions.filter(isLifting).sort((a, b) => a.startedAt - b.startedAt)
  const planStart = history.since != null ? startOfDay(history.since) : -Infinity
  return Array.from({ length: 7 }, (_, i) => {
    const start = addDays(first, i)
    const weekday = weekdayOf(start)
    const day = dayKey(start)
    const { stale } = resolved[weekday]
    const planned = liftingOnDate(program, day, weekday, plan)
    const own = sorted
      .filter((s) => dayKey(s.startedAt) === day)
      .map((s) => ({ id: s.id, programId: s.programId, workoutId: s.workoutId, title: s.title, active: s.endedAt == null }))
    const state: DayState = trainedSet.has(day)
      ? 'done'
      : !planned
        ? 'rest'
        : start === today
          ? 'today'
          : start > today
            ? 'upcoming'
            : start >= judgedFrom(weekday, history)
              ? 'missed'
              : 'past'
    return {
      start,
      day,
      weekday,
      isToday: start === today,
      planned,
      stale,
      state,
      sessions: own,
      inPlan: start >= planStart,
      activities: activitiesOn(activities, day),
      ...(plan ? withStretch(stretchDay(routinesOnDate(program, day, weekday, plan), sessions, day)) : {}),
      ...(plan ? { items: dayItemStates(program, day, weekday, plan, sessions, activities) } : {}),
    }
  })
}

type DaySessions = ReadonlyArray<Pick<Session, 'startedAt' | 'endedAt'> & Partial<Pick<Session, 'id' | 'kind' | 'routineId'>>>

/**
 * 3.2: the plan of a date with each item closed by that day's sessions and activities
 * (`closeItems`), and what was done that day without closing anything (`extra`: a workout on a rest
 * day, an unplanned match).
 */
export function dayPlanStates(
  program: ScheduleSource | null | undefined,
  day: string,
  weekday: WeekdayIndex,
  plan: PlanSource,
  sessions: DaySessions,
  activities?: ReadonlyArray<ActivityLike>,
): { items: DayItemState[]; extra: ExtraDone[] } {
  const own = sessions.filter((s) => dayKey(s.startedAt) === day)
  const ref = (s: (typeof own)[number]) => ({ id: s.id ?? '', startedAt: s.startedAt, active: s.endedAt == null })
  return closeItems(itemsOn(program, day, weekday, plan), {
    lifting: own.filter(isLifting).map(ref),
    stretch: own.filter(isStretch).map((s) => ({ ...ref(s), ...(s.routineId ? { routineId: s.routineId } : {}) })),
    activities: activitiesOn(activities, day).map((a) => ({ id: a.id, type: a.type, label: a.label, startedAt: a.startedAt, live: a.live })),
  })
}

/** The planned items of a date with their status (`dayPlanStates` without the extras). */
export const dayItemStates = (
  program: ScheduleSource | null | undefined,
  day: string,
  weekday: WeekdayIndex,
  plan: PlanSource,
  sessions: DaySessions,
  activities?: ReadonlyArray<ActivityLike>,
): DayItemState[] => dayPlanStates(program, day, weekday, plan, sessions, activities).items

const withStretch = (stretch: StretchDay | undefined) => (stretch ? { stretch } : {})

/**
 * "2/4 workouts this week": days trained (one per day, however many sessions) against the
 * planned training days, never above the plan. A make-up or "Train anyway" on a rest day counts
 * (the missed prompt invites it, and the strip shows its plate), so a missed Thursday made up on
 * Friday still ends the week at 4/4; a second workout on a day, or a fifth day, does not make 5/4.
 * Only days from the day the plan started count: planned days it did not cover yet ('past', or
 * before that day) are left out, so a plan set up on Wednesday reads 0/2, not an unreachable 0/4.
 * `planned` 0 = no training day (the line is hidden).
 */
export function weekProgress(days: readonly ScheduleDay[]): { done: number; planned: number } {
  const own = days.filter((d) => d.inPlan !== false)
  const planned = own.filter((d) => d.planned && d.state !== 'past').length
  return { done: Math.min(planned, own.filter((d) => d.state === 'done').length), planned }
}

/** The workout a finished session of `program` trained that day (first one), else null. */
export function trainedWorkout(day: ScheduleDay, program: Pick<Program, 'id' | 'workouts'>): ID | null {
  const s = day.sessions.find((x) => !x.active && x.programId === program.id && program.workouts.some((w) => w.id === x.workoutId))
  return s?.workoutId ?? null
}
