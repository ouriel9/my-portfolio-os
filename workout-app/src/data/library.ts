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
import { LOCALES, pickText } from '@/i18n'
import { GENERATED_EXERCISES } from './exercises.generated'
import { EXERCISE_META } from './exerciseMeta'
import { isStretchKind, STRETCH_ITEMS } from './stretches'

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

/**
 * v3 stretching (V3-SPEC §4.5): the bundled stretch / mobility / drill items are NOT in LIBRARY, so
 * no lifting picker, program editor or progress list sees them. They resolve by id everywhere a
 * name or a cue is looked up (history, focus mode, the routine editor), and `useStretchExercises`
 * lists them for the Stretching screen and the library's "Stretching" chip.
 */
const BY_ID = new Map<string, ExerciseDef>([...LIBRARY, ...STRETCH_ITEMS].map((e) => [e.id, e]))

/** Built-in exercise by id (sync). Custom exercises need `useExerciseLookup`. */
export const getBuiltinExercise = (id: string) => BY_ID.get(id)

export const isBuiltin = (id: string) => BY_ID.has(id)

/** The bundled stretch, mobility and drill items (V3-SPEC §9.3). */
export const STRETCH_LIBRARY: readonly ExerciseDef[] = STRETCH_ITEMS

/** Placeholder used when an id is unknown (e.g. a deleted custom exercise in old history). */
export function unknownExercise(id: string): ExerciseDef {
  return {
    id,
    name: { he: id, en: id, fr: id },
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
  return useMemo(() => [...LIBRARY, ...STRETCH_ITEMS, ...(custom ?? []).map(healCustomExercise)], [custom])
}

/**
 * Exercises the user can pick or browse for lifting: everything except archived custom exercises
 * and the stretch items (they have their own list, `useStretchExercises`).
 */
export const selectableExercises = (all: ExerciseDef[]) => all.filter((e) => !e.archived && !isStretchKind(e))

/** The stretch items, for the Stretching screen and the routine editor's picker. */
export function useStretchExercises(): readonly ExerciseDef[] {
  return STRETCH_ITEMS
}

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
    // Hebrew points and Latin accents ("developpe" finds "Développé", D74), œ as "oe".
    .replace(/[֑-ׇ\u0300-\u036f]/g, '')
    .replace(/œ/g, 'oe')
    .replace(/[׳״'\u2019"`\u00ab\u00bb.\-_/()]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

/** Search names + aliases in every language; current-locale name matches rank first. */
export function searchExercises(list: ExerciseDef[], query: string, locale: Locale): ExerciseDef[] {
  const q = normalize(query)
  if (!q) return list
  const terms = q.split(' ')
  const scored: Array<[number, ExerciseDef]> = []
  for (const e of list) {
    const own = normalize(pickText(e.name, locale))
    const other = LOCALES.filter((l) => l !== locale)
      .map((l) => normalize(e.name[l] ?? ''))
      .join(' | ')
    const aliases = LOCALES.flatMap((l) => e.aliases?.[l] ?? []).map(normalize).join(' | ')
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
