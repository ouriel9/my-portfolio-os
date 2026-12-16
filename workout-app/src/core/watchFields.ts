/**
 * The fields the Garmin watch shows (3.2.0, requests §10 and §15, DECISIONS D55, D56), as
 * Settings keeps them and as the watch receives them.
 *
 * `Settings.watchFields` lists the fields that are on, first first: the order is the priority.
 * Each watch screen has fixed places: the time of day and the sync dot sit in the status row at
 * the top; the zone sits beside the heart rate; the others fill the screen's top line in this
 * order, at most three groups with the screen's own word, and a field that does not fit is
 * dropped (never squeezed, and the big number never moves).
 *
 * The watch gets the list as `wf` (numbers, in order) with every workout state (V3-CONTRACTS),
 * keeps it, and uses it for idle and tennis too. Absent: the watch keeps the last list it had
 * (an older phone, an idle state).
 */
import type { WatchFieldId } from './types'

/** Every field, in the order the settings sheet lists them. */
export const WATCH_FIELDS: readonly WatchFieldId[] = ['time', 'hr', 'zone', 'set', 'exercise', 'elapsed', 'kcal', 'prev', 'sync']

/** The look before 3.2.0, plus the time of day. */
export const DEFAULT_WATCH_FIELDS: readonly WatchFieldId[] = ['time', 'set', 'hr', 'sync']

/** The fields that only switch on or off: they have a place of their own, so their order means nothing. */
export const PLACED_FIELDS: readonly WatchFieldId[] = ['time', 'zone', 'sync']

/** The watch's code of each field (`Ui.F_*` in workout-app/garmin/source/Ui.mc). Never renumber. */
export const WATCH_FIELD_CODE: Readonly<Record<WatchFieldId, number>> = {
  time: 1,
  hr: 2,
  zone: 3,
  set: 4,
  exercise: 5,
  elapsed: 6,
  kcal: 7,
  prev: 8,
  sync: 9,
}

const isField = (v: unknown): v is WatchFieldId => typeof v === 'string' && (WATCH_FIELDS as readonly string[]).includes(v)

/** A stored list: unknown and repeated entries dropped; not a list → the default. Always a fresh array. */
export function watchFieldsOf(v: unknown): WatchFieldId[] {
  if (!Array.isArray(v)) return [...DEFAULT_WATCH_FIELDS]
  return [...new Set(v.filter(isField))]
}

/** `wf` for the watch: the codes in order. */
export const watchFieldCodes = (fields: readonly WatchFieldId[]): number[] => watchFieldsOf(fields).map((f) => WATCH_FIELD_CODE[f])

/** `fields` with `id` on (added last) or off. */
export function toggleWatchField(fields: readonly WatchFieldId[], id: WatchFieldId, on: boolean): WatchFieldId[] {
  const rest = fields.filter((f) => f !== id)
  return on ? [...rest, id] : rest
}

/** `fields` with `id` moved one place up (-1) or down (+1) among the ordered fields (the placed ones keep their places). */
export function moveWatchField(fields: readonly WatchFieldId[], id: WatchFieldId, by: -1 | 1): WatchFieldId[] {
  const out = [...fields]
  const ordered = out.map((f, i) => [f, i] as const).filter(([f]) => !PLACED_FIELDS.includes(f))
  const at = ordered.findIndex(([f]) => f === id)
  const to = at + by
  if (at < 0 || to < 0 || to >= ordered.length) return out
  const a = ordered[at][1]
  const b = ordered[to][1]
  ;[out[a], out[b]] = [out[b], out[a]]
  return out
}
