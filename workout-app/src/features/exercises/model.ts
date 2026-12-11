/**
 * Shared list model for the library page and the picker: search index,
 * filters, program order and ranking boosts. Pure helpers + one hook.
 */
import { useMemo } from 'react'
import type { Equipment, ExerciseDef, Locale, MuscleGroup, Program } from '@/core/types'
import { GROUP_ORDER } from '@/data/muscles'
import { buildSearchIndex, rankExercises } from './search'
import { programExerciseOrder, type ProgramEntry } from './data'

export interface Filters {
  groups: MuscleGroup[]
  equipment: Equipment[]
}

export const NO_FILTERS: Filters = { groups: [], equipment: [] }

export const EQUIPMENT_ORDER: Equipment[] = ['barbell', 'dumbbell', 'machine', 'cable', 'bodyweight', 'ez-bar', 'smith', 'other']

export const filterCount = (f: Filters) => f.groups.length + f.equipment.length

/** OR inside a dimension, AND across dimensions. */
export function applyFilters(list: ExerciseDef[], f: Filters): ExerciseDef[] {
  if (!filterCount(f)) return list
  return list.filter(
    (e) => (!f.groups.length || f.groups.includes(e.group)) && (!f.equipment.length || f.equipment.includes(e.equipment)),
  )
}

/** Library order: built-ins as authored, then custom exercises by name. */
export function groupByMuscle(list: ExerciseDef[]): Array<{ group: MuscleGroup; items: ExerciseDef[] }> {
  return GROUP_ORDER.map((group) => ({ group, items: list.filter((e) => e.group === group) })).filter((g) => g.items.length)
}

export interface ListModel {
  /** Every exercise ranked for the query (or library order without one), filters applied. */
  results: ExerciseDef[]
  /** Active-program entries (unique, workout order). */
  programEntries: ProgramEntry[]
  programIds: Set<string>
  searching: boolean
}

export function useExerciseListModel({
  all,
  locale,
  query,
  filters,
  program,
  recentIds = [],
}: {
  all: ExerciseDef[]
  locale: Locale
  query: string
  filters: Filters
  program: Program | null | undefined
  recentIds?: string[]
}): ListModel {
  const index = useMemo(() => buildSearchIndex(all, locale), [all, locale])
  const programEntries = useMemo(() => programExerciseOrder(program), [program])
  const programIds = useMemo(() => new Set(programEntries.map((e) => e.exerciseId)), [programEntries])
  const recentKey = recentIds.join('|')
  const results = useMemo(() => {
    const recent = new Map(recentIds.map((id, i) => [id, i]))
    const boost = (id: string) => (programIds.has(id) ? 6 : 0) + (recent.has(id) ? 4 - Math.min(3, recent.get(id)! / 3) : 0)
    return applyFilters(rankExercises(index, query, { boost }), filters)
  }, [index, query, filters, programIds, recentKey]) // eslint-disable-line react-hooks/exhaustive-deps
  return { results, programEntries, programIds, searching: query.trim().length > 0 }
}
