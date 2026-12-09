/**
 * Week bucketing and the weekly hard-sets-per-muscle view model.
 * Every week view (Train strip and counters, the schedule editor's day chips, History,
 * Progress) starts its week with `weekStartFor`: the lifter's week-start setting, in every
 * language. Its default is Sunday, so Hebrew stays Sunday-first until the lifter picks Monday.
 */
import { addDays, startOfWeek } from '@/core/dates'
import { isHardSet, volumeBand, type VolumeBand } from '@/core/stats'
import { MUSCLES, type Locale, type MuscleId, type Session, type WorkoutSet } from '@/core/types'

export const weekStartFor = (_locale: Locale, setting: 0 | 1 | null | undefined): 0 | 1 => (setting === 1 ? 1 : 0)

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

/** One week's workouts, each counted once, in the week it STARTED in ([start, end)). */
export function weekWorkouts(sessions: Session[], sets: WorkoutSet[], start: number, end: number): WeekWorkouts {
  const inWeek = new Map(sessions.filter((x) => x.startedAt >= start && x.startedAt < end).map((x) => [x.id, x]))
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
