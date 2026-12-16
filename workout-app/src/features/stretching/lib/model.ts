/**
 * Pure helpers of the Stretching screens (V3-SPEC §10.4 rows 33, 34, 41): how a slot's dose reads,
 * a routine's meta line, and the routine editor's edits. No React, no database: the pages call
 * these and `db.routines.put` the result, so every rule here is unit tested (model.ui.test.ts).
 */
import { uid } from '@/core/id'
import type { ExerciseDef, ProgramExercise, StretchRole, StretchRoutine } from '@/core/types'
import type { WeekdayIndex } from '@/features/schedule/schedule'
import { getStretchItem, stretchMeta } from '@/data/stretches'
import { DEFAULT_GAP_SEC, DEFAULT_PREP_SEC, routineMinutes, routineSeconds, slotHoldSec, type Side, type SidePolicy } from './expand'

/* ───────────────────────── The dose of a slot, as a sentence key + numbers ───────────────────────── */

/** Which dose sentence to say, and the numbers that fill it (the component picks the words). */
export type Dose =
  | { kind: 'plain'; n: number }
  | { kind: 'plainRounds'; n: number; r: number }
  | { kind: 'perSide'; n: number }
  | { kind: 'rounds'; n: number; r: number }
  | { kind: 'extra'; n: number; r: number }
  | { kind: 'only'; n: number; side: 'dominant' }
  | { kind: 'pnf'; n: number; c: number }
  | { kind: 'pnfOnly'; n: number; c: number; side: 'dominant' }

/**
 * A slot's dose. An item with no side (a drill, a hold done once) reads as a plain hold, or as its
 * rounds when it has more than one (the butterfly of the weekly whole-body session: 2 × 60 s).
 */
export function slotDose(slot: ProgramExercise, item: Pick<ExerciseDef, 'perSide' | 'hold'> | undefined = getStretchItem(slot.exerciseId)): Dose {
  const n = slotHoldSec(slot, item)
  if (!item?.perSide) {
    const r = Math.max(1, slot.sets ?? 1)
    return r > 1 ? { kind: 'plainRounds', n, r } : { kind: 'plain', n }
  }
  const policy: SidePolicy = slot.sidePolicy ?? 'both'
  const c = Math.max(0, slot.pnfCycles ?? 0)
  if (c > 0) return policy === 'dominant-only' ? { kind: 'pnfOnly', n, c, side: 'dominant' } : { kind: 'pnf', n, c }
  if (policy === 'dominant-only') return { kind: 'only', n, side: 'dominant' }
  if (policy === 'dominant-extra')
    return {
      kind: 'extra',
      n,
      r: 1 + Math.max(1, slot.extraDominantSets ?? 1),
    }
  const r = Math.max(1, slot.sets ?? 1)
  return r > 1 ? { kind: 'rounds', n, r } : { kind: 'perSide', n }
}

/** Minutes and item count of a routine, as the list shows them ("12 min · 7 items"). */
export function routineMeta(routine: Pick<StretchRoutine, 'exercises'>, dominant: Side, sleeper: boolean): { min: number; items: number } {
  const slots = visibleSlots(routine, sleeper)
  return {
    min: routineMinutes(routineSeconds(slots, dominant)),
    items: slots.length,
  }
}

/** The slots that run: known items only, and the modified sleeper only while Settings allows it. */
export const visibleSlots = (routine: Pick<StretchRoutine, 'exercises'>, sleeper: boolean): ProgramExercise[] =>
  routine.exercises.filter((s) => !!getStretchItem(s.exerciseId) && (sleeper || !stretchMeta(s.exerciseId)?.optIn))

/* ───────────────────────── The routine list ───────────────────────── */

/** Visible routines, the lifter's own after the bundled ones (table order within each). */
export function shownRoutines(rows: readonly StretchRoutine[]): StretchRoutine[] {
  return [...rows].filter((r) => !r.hidden).sort((a, b) => a.createdAt - b.createdAt)
}

export const hiddenRoutines = (rows: readonly StretchRoutine[]): StretchRoutine[] =>
  rows.filter((r) => r.hidden).sort((a, b) => a.createdAt - b.createdAt)

/* ───────────────────────── The routine editor's edits ───────────────────────── */

const touch = (r: StretchRoutine, exercises: ProgramExercise[], now: number): StretchRoutine => ({ ...r, exercises, updatedAt: now })

/** A new slot for an item, with the item's default hold and both sides. */
export function newSlot(itemId: string): ProgramExercise | null {
  const item = getStretchItem(itemId)
  if (!item) return null
  const hold = item.hold?.defaultSec ?? 30
  return {
    id: `custom:${itemId}:${uid()}`,
    exerciseId: itemId,
    sets: 1,
    repMin: hold,
    repMax: hold,
    restSec: DEFAULT_GAP_SEC,
    pace: 'auto',
    holdSec: hold,
    transitionSec: DEFAULT_PREP_SEC,
    ...(item.perSide ? { sidePolicy: 'both' as const } : {}),
  }
}

export function addItem(r: StretchRoutine, itemId: string, now = Date.now()): StretchRoutine {
  const slot = newSlot(itemId)
  return slot ? touch(r, [...r.exercises, slot], now) : r
}

export const removeSlot = (r: StretchRoutine, slotId: string, now = Date.now()): StretchRoutine =>
  touch(
    r,
    r.exercises.filter((s) => s.id !== slotId),
    now,
  )

/** Moves a slot one place (delta -1 up, +1 down); unchanged at the ends. */
export function moveSlot(r: StretchRoutine, slotId: string, delta: -1 | 1, now = Date.now()): StretchRoutine {
  const from = r.exercises.findIndex((s) => s.id === slotId)
  const to = from + delta
  if (from < 0 || to < 0 || to >= r.exercises.length) return r
  const next = [...r.exercises]
  ;[next[from], next[to]] = [next[to], next[from]]
  return touch(r, next, now)
}

/**
 * The shown slots in a new order (the editor's drag handles). Slots the editor does not show (an
 * opt-in item while it is off) keep their places; the shown ones fill the other places in `ids` order.
 * Unknown ids are ignored; a shown slot missing from `ids` keeps its order after them.
 */
export function reorderSlots(r: StretchRoutine, ids: readonly string[], now = Date.now()): StretchRoutine {
  const byId = new Map(r.exercises.map((s) => [s.id, s]))
  const moved = ids.map((id) => byId.get(id)).filter((s): s is ProgramExercise => !!s)
  const movedIds = new Set(moved.map((s) => s.id))
  const queue = [...moved]
  const next = r.exercises.map((s) => (movedIds.has(s.id) ? queue.shift()! : s))
  return next.every((s, i) => s === r.exercises[i]) ? r : touch(r, next, now)
}

/** A removed slot put back at its old index (the editor's undo). */
export function insertSlotAt(r: StretchRoutine, slot: ProgramExercise, at: number, now = Date.now()): StretchRoutine {
  if (r.exercises.some((s) => s.id === slot.id)) return r
  const next = [...r.exercises]
  next.splice(Math.max(0, Math.min(at, next.length)), 0, slot)
  return touch(r, next, now)
}

export const HOLD_MIN_SEC = 5
export const HOLD_LIMIT_SEC = 120

export function setHold(r: StretchRoutine, slotId: string, sec: number, now = Date.now()): StretchRoutine {
  const hold = Math.max(HOLD_MIN_SEC, Math.min(HOLD_LIMIT_SEC, Math.round(sec)))
  return touch(
    r,
    r.exercises.map((s) => (s.id === slotId ? { ...s, holdSec: hold, repMin: hold, repMax: hold } : s)),
    now,
  )
}

export function setPolicy(r: StretchRoutine, slotId: string, policy: SidePolicy, now = Date.now()): StretchRoutine {
  return touch(
    r,
    r.exercises.map((s) => {
      if (s.id !== slotId) return s
      const { extraDominantSets: _drop, ...rest } = s
      return policy === 'dominant-extra' ? { ...rest, sidePolicy: policy, extraDominantSets: 1 } : { ...rest, sidePolicy: policy }
    }),
    now,
  )
}

export const PNF_LIMIT = 3

/** PNF cycles per side (0 = a plain hold). Only an item that has a PNF dose can take them. */
export function setPnf(r: StretchRoutine, slotId: string, cycles: number, now = Date.now()): StretchRoutine {
  const c = Math.max(0, Math.min(PNF_LIMIT, Math.round(cycles)))
  return touch(
    r,
    r.exercises.map((s) => {
      if (s.id !== slotId) return s
      const { pnfCycles: _drop, ...rest } = s
      return c > 0 ? { ...rest, pnfCycles: c } : rest
    }),
    now,
  )
}

/** True when the item of this slot has a PNF dose (so the editor offers the cycles). */
export const hasPnf = (itemId: string): boolean => !!getStretchItem(itemId)?.hold?.pnf

/** The lifter's own name for a routine; an empty or unchanged name goes back to the bundled one. */
export function renameRoutine(r: StretchRoutine, name: string, bundledName: string, now = Date.now()): StretchRoutine {
  const v = name.trim()
  const { name: _drop, ...rest } = r
  return v && v !== bundledName ? { ...rest, name: v, updatedAt: now } : { ...rest, updatedAt: now }
}

/** A new routine of the lifter's own: empty, not offered after any workout (its days are the weekly plan's). */
export function blankRoutine(name: string, role: StretchRole = 'mobility', now = Date.now()): StretchRoutine {
  return {
    id: uid(),
    name: name.trim(),
    role,
    exercises: [],
    record: true,
    createdAt: now,
    updatedAt: now,
  }
}

/** A copy of a routine as the lifter's own (no template link, never hidden, on no day of the plan). */
export function copyRoutine(r: StretchRoutine, name: string, now = Date.now()): StretchRoutine {
  return {
    id: uid(),
    name: name.trim(),
    role: r.role,
    exercises: r.exercises.map((s) => ({
      ...s,
      id: `custom:${s.exerciseId}:${uid()}`,
    })),
    ...(r.record != null ? { record: r.record } : {}),
    createdAt: now,
    updatedAt: now,
  }
}

/** Weekday indexes, Sunday first. */
export const WEEKDAY_INDEXES: readonly WeekdayIndex[] = [0, 1, 2, 3, 4, 5, 6]
