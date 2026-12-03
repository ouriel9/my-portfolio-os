/**
 * Pure program-editing helpers. Every function returns a NEW program/workout
 * (no mutation), so callers can hand the result straight to repo.saveProgram.
 * Editing a program never touches sessions or sets: history keeps its own
 * snapshot of names, rep ranges and rests.
 */
import { uid } from '@/core/id'
import type { ExerciseDef, Program, ProgramExercise, ProgramWorkout } from '@/core/types'

export const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'

/** Rotation letter for a position: 0 → A, 1 → B … */
export const letterFor = (index: number) => LETTERS[((index % 26) + 26) % 26]

/** Short names ("A", "B2") read as labels; longer ones ("Push", "דחיפה") are titles. */
export const isShortName = (name: string) => name.trim().length > 0 && name.trim().length <= 3

/** The label shown on a plate / chip: the name when short, else the rotation letter. */
export const plateLabel = (name: string, index: number) => (isShortName(name) ? name.trim() : letterFor(index))

/** "A/B", "A/B/C": the split as the user sees it in chips. */
export function splitLabel(workouts: Pick<ProgramWorkout, 'name'>[]): string {
  return workouts.map((w, i) => plateLabel(w.name, i)).join('/')
}

/** The letter of the next position (D after Push/Pull/Legs), else the first unused letter A–Z. */
export function nextWorkoutName(workouts: Pick<ProgramWorkout, 'name'>[]): string {
  const used = new Set(workouts.map((w) => w.name.trim().toUpperCase()))
  const byPosition = letterFor(workouts.length)
  if (workouts.length < 26 && !used.has(byPosition)) return byPosition
  for (const l of LETTERS) if (!used.has(l)) return l
  return String(workouts.length + 1)
}

export const totalSets = (w: Pick<ProgramWorkout, 'exercises'>) => w.exercises.reduce((n, e) => n + e.sets, 0)

export function moveItem<T>(list: readonly T[], from: number, to: number): T[] {
  const next = [...list]
  if (from < 0 || from >= next.length) return next
  const clamped = Math.max(0, Math.min(next.length - 1, to))
  const [item] = next.splice(from, 1)
  next.splice(clamped, 0, item)
  return next
}

/** Reorder `items` to follow `ids`; unknown ids are ignored, missing items keep their relative order at the end. */
export function orderBy<T extends { id: string }>(items: readonly T[], ids: readonly string[]): T[] {
  const byId = new Map(items.map((i) => [i.id, i]))
  const out: T[] = []
  for (const id of ids) {
    const it = byId.get(id)
    if (it) {
      out.push(it)
      byId.delete(id)
    }
  }
  return [...out, ...byId.values()]
}

const sameOrder = (a: readonly { id: string }[], b: readonly { id: string }[]) =>
  a.length === b.length && a.every((x, i) => x.id === b[i].id)

/* ───────────────────────── Workouts ───────────────────────── */

export function blankWorkouts(count: number): ProgramWorkout[] {
  const n = Math.max(1, Math.min(26, Math.round(count)))
  return Array.from({ length: n }, (_, i) => ({ id: uid(), name: letterFor(i), focus: '', exercises: [] }))
}

export function updateWorkout(p: Program, wid: string, fn: (w: ProgramWorkout) => ProgramWorkout): Program {
  return { ...p, workouts: p.workouts.map((w) => (w.id === wid ? fn(w) : w)) }
}

export function addWorkout(p: Program): { program: Program; workout: ProgramWorkout } {
  const workout: ProgramWorkout = { id: uid(), name: nextWorkoutName(p.workouts), focus: '', exercises: [] }
  return { program: { ...p, workouts: [...p.workouts, workout] }, workout }
}

/** Copy a workout (new ids, next free letter) and insert it right after the original. */
export function duplicateWorkout(p: Program, wid: string): { program: Program; workout: ProgramWorkout | null } {
  const i = p.workouts.findIndex((w) => w.id === wid)
  if (i < 0) return { program: p, workout: null }
  const src = p.workouts[i]
  const groups = new Map<string, string>()
  const workout: ProgramWorkout = {
    ...src,
    id: uid(),
    name: nextWorkoutName(p.workouts),
    exercises: src.exercises.map((e) => ({
      ...e,
      id: uid(),
      supersetGroup: e.supersetGroup ? (groups.get(e.supersetGroup) ?? groups.set(e.supersetGroup, uid()).get(e.supersetGroup)!) : null,
    })),
  }
  const workouts = [...p.workouts]
  workouts.splice(i + 1, 0, workout)
  return { program: { ...p, workouts }, workout }
}

export function removeWorkout(p: Program, wid: string): Program {
  return { ...p, workouts: p.workouts.filter((w) => w.id !== wid) }
}

export function renameWorkout(p: Program, wid: string, name: string, focus: string): Program {
  const clean = name.trim()
  return updateWorkout(p, wid, (w) => ({ ...w, name: clean || w.name, focus: focus.trim() }))
}

export function reorderWorkouts(p: Program, ids: readonly string[]): Program {
  const workouts = orderBy(p.workouts, ids)
  return sameOrder(workouts, p.workouts) ? p : { ...p, workouts }
}

/* ───────────────────────── Exercise slots ───────────────────────── */

/** A new slot with the library defaults: 3 sets, the exercise's rep range and rest. */
export function newSlot(ex: Pick<ExerciseDef, 'id' | 'repRange' | 'restSec'>): ProgramExercise {
  return {
    id: uid(),
    exerciseId: ex.id,
    sets: 3,
    repMin: ex.repRange[0],
    repMax: ex.repRange[1],
    restSec: ex.restSec,
    supersetGroup: null,
  }
}

export function insertSlot(w: ProgramWorkout, slot: ProgramExercise, index = w.exercises.length): ProgramWorkout {
  const exercises = [...w.exercises]
  exercises.splice(Math.max(0, Math.min(exercises.length, index)), 0, slot)
  return { ...w, exercises: normalizeSupersets(exercises) }
}

export function removeSlot(w: ProgramWorkout, slotId: string): ProgramWorkout {
  return { ...w, exercises: normalizeSupersets(w.exercises.filter((e) => e.id !== slotId)) }
}

export function updateSlot(w: ProgramWorkout, slotId: string, patch: Partial<Omit<ProgramExercise, 'id'>>): ProgramWorkout {
  return { ...w, exercises: w.exercises.map((e) => (e.id === slotId ? { ...e, ...patch } : e)) }
}

export function reorderSlots(w: ProgramWorkout, ids: readonly string[]): ProgramWorkout {
  const exercises = orderBy(w.exercises, ids)
  return sameOrder(exercises, w.exercises) ? w : { ...w, exercises: normalizeSupersets(exercises) }
}

/** Keeps sets/reps/rest inside sane bounds (min ≤ max, at least one set). */
export function clampSlot(s: ProgramExercise): ProgramExercise {
  const sets = Math.max(1, Math.min(20, Math.round(s.sets)))
  const repMin = Math.max(1, Math.round(s.repMin))
  const repMax = Math.max(repMin, Math.round(s.repMax))
  const restSec = Math.max(0, Math.min(900, Math.round(s.restSec / 15) * 15))
  return { ...s, sets, repMin, repMax, restSec }
}

/* ───────────────────────── Supersets ───────────────────────── */

/** True when slot `i` is performed as a superset with slot `i + 1`. */
export const linkedWithNext = (slots: readonly ProgramExercise[], i: number) =>
  !!slots[i]?.supersetGroup && slots[i + 1]?.supersetGroup === slots[i].supersetGroup

/**
 * Supersets are runs of ADJACENT slots sharing a group id. After a reorder or a
 * removal, a group can be left with one member or split in two: single members
 * lose their group and a second run of the same id gets a fresh id.
 */
export function normalizeSupersets(slots: readonly ProgramExercise[]): ProgramExercise[] {
  const out = slots.map((s) => ({ ...s }))
  const seen = new Set<string>()
  let i = 0
  while (i < out.length) {
    const g = out[i].supersetGroup
    if (!g) {
      out[i].supersetGroup = null
      i++
      continue
    }
    let j = i
    while (j + 1 < out.length && out[j + 1].supersetGroup === g) j++
    if (j === i) out[i].supersetGroup = null
    else {
      const id = seen.has(g) ? uid() : g
      seen.add(g)
      for (let k = i; k <= j; k++) out[k].supersetGroup = id
    }
    i = j + 1
  }
  return out
}

/** Link (or unlink) slot `slotId` with the slot right after it. */
export function setSupersetWithNext(w: ProgramWorkout, slotId: string, on: boolean): ProgramWorkout {
  const slots = w.exercises.map((s) => ({ ...s }))
  const i = slots.findIndex((s) => s.id === slotId)
  if (i < 0 || i + 1 >= slots.length) return w
  if (on) {
    if (linkedWithNext(slots, i)) return w
    const own = slots[i].supersetGroup ?? null
    const absorb = slots[i + 1].supersetGroup ?? null
    const keep = own ?? absorb ?? uid()
    for (const s of slots) if (s.supersetGroup && (s.supersetGroup === absorb || s.supersetGroup === own)) s.supersetGroup = keep
    slots[i].supersetGroup = keep
    slots[i + 1].supersetGroup = keep
  } else {
    if (!linkedWithNext(slots, i)) return w
    // Everything after the cut that belonged to the same run moves to a new group.
    const g = slots[i].supersetGroup
    const fresh = uid()
    for (let k = i + 1; k < slots.length && slots[k].supersetGroup === g; k++) slots[k].supersetGroup = fresh
  }
  return { ...w, exercises: normalizeSupersets(slots) }
}
