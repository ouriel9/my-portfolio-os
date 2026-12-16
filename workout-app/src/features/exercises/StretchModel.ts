/**
 * The library's "Stretching" chip (V3-SPEC §10.4 row 45): which stretch items to list for a query
 * and an area filter, and how to group them. Pure; the page only renders it.
 *
 * Stretch items never enter the lifting library (`selectableExercises` leaves them out), so the
 * strength list, its filters and its search are not touched by any of this.
 */
import type { ExerciseDef, ExerciseKind, Locale, MuscleGroup } from '@/core/types'
import { groupOfMuscle, GROUP_ORDER } from '@/data/muscles'
import { buildSearchIndex, rankExercises } from './search'

/** Section order of the stretch list. */
export const STRETCH_KIND_ORDER = ['stretch', 'mobility', 'drill'] as const satisfies readonly ExerciseKind[]
export type StretchKindKey = (typeof STRETCH_KIND_ORDER)[number]

/** The muscle groups an item stretches (from `stretched`), in the library's group order. */
export function stretchedGroups(item: Pick<ExerciseDef, 'stretched'>): MuscleGroup[] {
  const set = new Set((item.stretched ?? []).map(groupOfMuscle))
  return GROUP_ORDER.filter((g) => set.has(g))
}

/** The groups at least one of the items stretches (the filter sheet offers only these). */
export function availableStretchGroups(items: readonly ExerciseDef[]): MuscleGroup[] {
  const set = new Set(items.flatMap(stretchedGroups))
  return GROUP_ORDER.filter((g) => set.has(g))
}

/** Search (names in both languages, aliases) then the area filter (OR inside it). Empty query: library order. */
export function stretchResults(items: readonly ExerciseDef[], locale: Locale, query: string, groups: readonly MuscleGroup[]): ExerciseDef[] {
  const ranked = rankExercises(buildSearchIndex([...items], locale), query)
  if (!groups.length) return ranked
  return ranked.filter((e) => stretchedGroups(e).some((g) => groups.includes(g)))
}

/** Items by kind, in section order; a ranked (searching) list is kept as one list by the caller. */
export function groupStretchByKind(items: readonly ExerciseDef[]): Array<{ kind: StretchKindKey; items: ExerciseDef[] }> {
  return STRETCH_KIND_ORDER.map((kind) => ({ kind, items: items.filter((e) => (e.kind ?? 'stretch') === kind) })).filter((g) => g.items.length)
}


/**
 * `sideRef` is a noun phrase ("The arm being pulled across"); inside "Right means: …" the English
 * and French ones start in lower case. Hebrew has no case.
 */
export function sideRefText(ref: string, locale: Locale): string {
  const r = ref.trim()
  if (locale === 'he' || r.length < 2) return r
  // Keep an acronym or a name ("PNF", "I") as written.
  return /[A-Z]/.test(r[1]) ? r : r[0].toLowerCase() + r.slice(1)
}

/** The bundled routines (and the lifter's own) that hold an item, hidden ones left out; order as stored. */
export function routinesWithItem<R extends { hidden?: boolean; exercises: Array<{ exerciseId: string }> }>(routines: readonly R[], itemId: string): R[] {
  return routines.filter((r) => !r.hidden && r.exercises.some((s) => s.exerciseId === itemId))
}
