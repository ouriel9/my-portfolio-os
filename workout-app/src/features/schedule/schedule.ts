// V2-STUB owner: SCHEDULE
/**
 * Fixed training days (spec §4, docs/V2-CONTRACTS.md §8). Pure: no React, no Dexie; `now` is
 * always a parameter. Weekday index 0 = Sunday … 6 = Saturday (local time). A program without
 * `schedule` is `{ mode: 'rotation' }` (v1 behaviour).
 *
 * Baseline implementation so other modules can import it; SCHEDULE owns and refines it (+ tests).
 */
import { addDays, dayKey } from '@/core/dates'
import type { ID, Program, ProgramSchedule, Session } from '@/core/types'

export type WeekdayIndex = 0 | 1 | 2 | 3 | 4 | 5 | 6

export const ROTATION: ProgramSchedule = { mode: 'rotation' }

/** The program's schedule with the default filled in. */
export function scheduleOf(program: Pick<Program, 'schedule'> | null | undefined): ProgramSchedule {
  return program?.schedule ?? ROTATION
}

export const weekdayOf = (t: number): WeekdayIndex => new Date(t).getDay() as WeekdayIndex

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

export function todayPlan(program: Pick<Program, 'schedule' | 'workouts'>, now: number = Date.now()): TodayPlan {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return { mode: 'rotation' }
  const weekday = weekdayOf(now)
  return { mode: 'weekdays', day: dayKey(now), weekday, workoutId: validWorkout(program, s.days[weekday]) }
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
  program: Pick<Program, 'schedule' | 'workouts'>,
  from: number = Date.now(),
  opts: { includeToday?: boolean } = {},
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  for (let k = opts.includeToday === false ? 1 : 0; k <= 7; k++) {
    const t = addDays(from, k)
    const weekday = weekdayOf(t)
    const workoutId = validWorkout(program, s.days[weekday])
    if (workoutId) return { day: dayKey(t), weekday, workoutId, daysAway: k }
  }
  return null
}

/**
 * The most recent scheduled training day in the `lookbackDays` days before today (default 1 =
 * yesterday) on which no session of this program was trained (any workout counts). null when
 * nothing was missed, in rotation mode, or when the lifter already trained since then.
 */
export function missedWorkout(
  program: Pick<Program, 'id' | 'schedule' | 'workouts'>,
  sessions: ReadonlyArray<Pick<Session, 'programId' | 'workoutId' | 'startedAt' | 'endedAt'>>,
  now: number = Date.now(),
  lookbackDays = 1,
): ScheduledDay | null {
  const s = scheduleOf(program)
  if (s.mode !== 'weekdays') return null
  const trainedDays = new Set(sessions.filter((x) => x.programId === program.id && x.endedAt != null).map((x) => dayKey(x.startedAt)))
  for (let k = 1; k <= lookbackDays; k++) {
    const t = addDays(now, -k)
    const weekday = weekdayOf(t)
    const workoutId = validWorkout(program, s.days[weekday])
    if (!workoutId) continue
    // Trained on that day or any day since → nothing to make up.
    for (let j = k; j >= 0; j--) if (trainedDays.has(dayKey(addDays(now, -j)))) return null
    return { day: dayKey(t), weekday, workoutId, daysAway: -k }
  }
  return null
}

function validWorkout(program: Pick<Program, 'workouts'>, id: ID | null | undefined): ID | null {
  return id && program.workouts.some((w) => w.id === id) ? id : null
}
