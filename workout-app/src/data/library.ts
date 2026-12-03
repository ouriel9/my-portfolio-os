/**
 * The exercise library = generated coaching content + curated structural meta
 * + the user's custom exercises (DB). Use these helpers everywhere instead of
 * importing the raw tables.
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { useMemo } from 'react'
import { db } from '@/core/db'
import { healIncrementKg } from '@/core/units'
import type { ExerciseDef, Locale } from '@/core/types'
import { GENERATED_EXERCISES } from './exercises.generated'
import { EXERCISE_META } from './exerciseMeta'

export const LIBRARY: ExerciseDef[] = GENERATED_EXERCISES.filter((g) => EXERCISE_META[g.id]).map((g) => {
  const m = EXERCISE_META[g.id]
  return {
    id: g.id,
    name: g.name,
    aliases: g.aliases,
    equipment: m.equipment,
    category: g.category,
    group: m.group,
    primary: g.primary,
    secondary: g.secondary,
    logType: m.logType,
    repRange: g.repRange,
    restSec: g.restSec,
    incrementKg: g.incrementKg,
    animation: g.id,
    content: g.content,
    alternatives: m.alternatives,
    perHand: m.perHand,
  }
})

const BY_ID = new Map(LIBRARY.map((e) => [e.id, e]))

/** Built-in exercise by id (sync). Custom exercises need `useExerciseLookup`. */
export const getBuiltinExercise = (id: string) => BY_ID.get(id)

export const isBuiltin = (id: string) => BY_ID.has(id)

/** Placeholder used when an id is unknown (e.g. a deleted custom exercise in old history). */
export function unknownExercise(id: string): ExerciseDef {
  return {
    id,
    name: { he: id, en: id },
    equipment: 'other',
    category: 'isolation',
    group: 'core',
    primary: [],
    secondary: [],
    logType: 'weight_reps',
    repRange: [8, 12],
    restSec: 90,
    incrementKg: 2.5,
    animation: null,
    custom: true,
    missing: true,
  }
}

/**
 * A stored custom exercise as the app reads it: an older build's exact-kg lb step (1.134 kg for
 * "2.5 lb") becomes today's code (units healIncrementKg), so steppers, suggestions and the edit
 * form agree, and the next save stores the healed value.
 */
export function healCustomExercise(ex: ExerciseDef): ExerciseDef {
  const incrementKg = healIncrementKg(ex.incrementKg)
  return incrementKg === ex.incrementKg ? ex : { ...ex, incrementKg }
}

/**
 * All exercises (built-in + custom, INCLUDING archived custom ones), live.
 * Use it for lookups (history, records, programs). Pickers and the library
 * list use `useSelectableExercises`.
 */
export function useAllExercises(): ExerciseDef[] {
  const custom = useLiveQuery(() => db.customExercises.toArray(), [], [])
  return useMemo(() => [...LIBRARY, ...(custom ?? []).map(healCustomExercise)], [custom])
}

/** Exercises the user can pick or browse: everything except archived custom exercises. */
export const selectableExercises = (all: ExerciseDef[]) => all.filter((e) => !e.archived)

/** Live list for pickers and the library: archived custom exercises are left out. */
export function useSelectableExercises(): ExerciseDef[] {
  const all = useAllExercises()
  return useMemo(() => selectableExercises(all), [all])
}

/** Lookup that also resolves custom exercises; never returns undefined. */
export function useExerciseLookup(): (id: string) => ExerciseDef {
  const all = useAllExercises()
  return useMemo(() => {
    const map = new Map(all.map((e) => [e.id, e]))
    return (id: string) => map.get(id) ?? unknownExercise(id)
  }, [all])
}

export function useExercise(id: string | undefined): ExerciseDef | undefined {
  const lookup = useExerciseLookup()
  return id ? lookup(id) : undefined
}

/** Strip Hebrew niqqud/geresh and case so "סקוואט", "squat" and "Squat" match. */
export function normalize(s: string) {
  return s
    .toLowerCase()
    .normalize('NFKD')
    .replace(/[֑-ׇ]/g, '')
    .replace(/[׳״'"`.\-_/()]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

/** Search names + aliases in both languages; current-locale name matches rank first. */
export function searchExercises(list: ExerciseDef[], query: string, locale: Locale): ExerciseDef[] {
  const q = normalize(query)
  if (!q) return list
  const terms = q.split(' ')
  const scored: Array<[number, ExerciseDef]> = []
  for (const e of list) {
    const own = normalize(e.name[locale])
    const other = normalize(e.name[locale === 'he' ? 'en' : 'he'])
    const aliases = [...(e.aliases?.he ?? []), ...(e.aliases?.en ?? [])].map(normalize).join(' | ')
    const hay = `${own} | ${other} | ${aliases}`
    if (!terms.every((t) => hay.includes(t))) continue
    let score = 0
    if (own.startsWith(q)) score += 100
    else if (own.includes(q)) score += 60
    else if (other.includes(q)) score += 40
    else score += 10
    scored.push([score, e])
  }
  return scored.sort((a, b) => b[0] - a[0]).map(([, e]) => e)
}
