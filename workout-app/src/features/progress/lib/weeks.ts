/**
 * Week bucketing and the weekly hard-sets-per-muscle view model.
 * Every week view (Train strip and counters, the schedule editor's day chips, History,
 * Progress) starts its week with `weekStartFor`. By default it follows the language (Sunday in
 * Hebrew, Monday in English: v2 spec §4); once the lifter picks a day in Settings, that day
 * wins in every language.
 */
import { addDays, startOfDay, startOfWeek } from '@/core/dates'
import { isLifting } from '@/core/kinds'
import { isHardSet, volumeBand, type VolumeBand } from '@/core/stats'
import { MUSCLES, WEEK_START, type Locale, type MuscleId, type Session, type WorkoutSet, type WeekStartPref } from '@/core/types'

/** The first weekday (0 = Sunday, 1 = Monday) of every week view, from the week-start setting. */
export function weekStartFor(locale: Locale, setting: WeekStartPref | null | undefined): 0 | 1 {
  if (setting === WEEK_START.monday) return 1
  if (setting === WEEK_START.sunday) return 0
  // By language (the default, and any value this build does not know).
  return locale === 'he' ? 0 : 1
}

/** [start, end) of the week containing `t` (local midnights, DST-safe). */
export function weekBounds(t: number, weekStartsOn: 0 | 1): { start: number; end: number } {
  const start = startOfWeek(t, weekStartsOn)
  return { start, end: addDays(start, 7) }
}

/** Week start `n` weeks after (n < 0: before) the week starting at `weekStart`. */
export const shiftWeek = (weekStart: number, n: number) => addDays(weekStart, 7 * n)

/** Group items by the start of their week. Keys are week-start timestamps. */
export function bucketByWeek<T>(items: T[], at: (item: T) => number, weekStartsOn: 0 | 1): Map<number, T[]> {
  const out = new Map<number, T[]>()
  for (const it of items) {
    const k = startOfWeek(at(it), weekStartsOn)
    const arr = out.get(k)
    if (arr) arr.push(it)
    else out.set(k, [it])
  }
  return out
}

export type BandGroup = 'above' | 'in' | 'below'

export const bandGroup = (b: VolumeBand): BandGroup =>
  b === 'productive' ? 'in' : b === 'high' || b === 'very-high' ? 'above' : 'below'

export interface MuscleRow {
  muscle: MuscleId
  sets: number
  band: VolumeBand
}

/** Trained muscles, most sets first (ties in anatomical order). */
export function muscleRows(perMuscle: Partial<Record<MuscleId, number>>): MuscleRow[] {
  return MUSCLES.filter((m) => (perMuscle[m] ?? 0) > 0)
    .map((m) => ({ muscle: m, sets: perMuscle[m]!, band: volumeBand(perMuscle[m]!) }))
    .sort((a, b) => b.sets - a.sets || MUSCLES.indexOf(a.muscle) - MUSCLES.indexOf(b.muscle))
}

/** Rows grouped above / in / below the 10–20 productive band, in that order, empty groups dropped. */
export function groupByBand(rows: MuscleRow[]): Array<{ group: BandGroup; rows: MuscleRow[] }> {
  const order: BandGroup[] = ['above', 'in', 'below']
  return order
    .map((group) => ({ group, rows: rows.filter((r) => bandGroup(r.band) === group) }))
    .filter((g) => g.rows.length > 0)
}

export interface WeekWorkouts {
  /** Workouts started in the week that have at least one done set, with those sets. */
  workouts: Array<{ session: Session; sets: WorkoutSet[] }>
  /** Every done set of those workouts (including any logged after midnight at the week's end). */
  sets: WorkoutSet[]
  hardSets: number
}

/** One week's LIFTING workouts (v3 §4.5), each counted once, in the week it STARTED in ([start, end)). */
export function weekWorkouts(sessions: Session[], sets: WorkoutSet[], start: number, end: number): WeekWorkouts {
  const inWeek = new Map(sessions.filter((x) => isLifting(x) && x.startedAt >= start && x.startedAt < end).map((x) => [x.id, x]))
  const bySession = new Map<string, WorkoutSet[]>()
  for (const x of sets) {
    if (!x.done || !inWeek.has(x.sessionId)) continue
    const arr = bySession.get(x.sessionId)
    if (arr) arr.push(x)
    else bySession.set(x.sessionId, [x])
  }
  const workouts = [...bySession].map(([id, own]) => ({ session: inWeek.get(id)!, sets: own }))
  const all = workouts.flatMap((w) => w.sets)
  return { workouts, sets: all, hardSets: all.filter(isHardSet).length }
}

/** [start, end) of the last seven days: six days back from today's midnight to tomorrow's. */
export function lastSevenDays(now: number): { start: number; end: number } {
  const today = startOfDay(now)
  return { start: addDays(today, -6), end: addDays(today, 1) }
}

/**
 * The window of "Sets per muscle" (V3-WORKOUT-UX §3.16). A past week is that calendar week. This
 * week too, unless it has no lifting yet (a Sunday, say) while the last seven days do: then the
 * last seven days, so the card is never empty on the first day of the week.
 * `sessions` / `sets` must cover both windows.
 */
export function muscleWindow(
  sessions: Session[],
  sets: WorkoutSet[],
  calendar: { start: number; end: number },
  offset: number,
  now: number,
): { start: number; end: number; rolling: boolean } {
  if (offset !== 0 || weekWorkouts(sessions, sets, calendar.start, calendar.end).workouts.length > 0) return { ...calendar, rolling: false }
  const roll = lastSevenDays(now)
  if (weekWorkouts(sessions, sets, roll.start, roll.end).workouts.length === 0) return { ...calendar, rolling: false }
  return { ...roll, rolling: true }
}
