/**
 * Week bucketing and the weekly hard-sets-per-muscle view model.
 * Weeks start on Sunday in Hebrew (Israeli calendar); English follows the setting.
 */
import { addDays, startOfWeek } from '@/core/dates'
import { volumeBand, type VolumeBand } from '@/core/stats'
import { MUSCLES, type Locale, type MuscleId } from '@/core/types'

export const weekStartFor = (locale: Locale, setting: 0 | 1): 0 | 1 => (locale === 'he' ? 0 : setting)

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
