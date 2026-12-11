/**
 * The cool-down the done view of a lifting workout offers (V3-SPEC §9.2, decision 33): the routine
 * whose `offerAfter` lists the finished workout; if none does (a program switch, ids that no longer
 * match), the cool-down whose items' `stretched` muscles overlap most with the session's primary
 * muscles; with no overlap, nothing.
 */
import type { ExerciseDef, MuscleId, Session, StretchRoutine, WorkoutSet } from '@/core/types'
import { isLifting } from '@/core/kinds'
import { getStretchItem } from '@/data/stretches'

type DefLookup = (exerciseId: string) => Pick<ExerciseDef, 'primary'> | undefined

/** The visible cool-down routines (hidden ones are never offered). */
export const coolDowns = (routines: readonly StretchRoutine[]): StretchRoutine[] => routines.filter((r) => r.role === 'cool-down' && !r.hidden && r.exercises.length > 0)

/** The muscles a routine stretches (its items' `stretched`), with how many items name each. */
export function routineStretched(r: Pick<StretchRoutine, 'exercises'>): Map<MuscleId, number> {
  const out = new Map<MuscleId, number>()
  for (const slot of r.exercises) for (const m of getStretchItem(slot.exerciseId)?.stretched ?? []) out.set(m, (out.get(m) ?? 0) + 1)
  return out
}

/** The session's primary muscles with their done working sets (warm-up sets excluded). */
export function sessionPrimary(sets: ReadonlyArray<Pick<WorkoutSet, 'done' | 'kind' | 'exerciseId'>>, lookup: DefLookup): Map<MuscleId, number> {
  const out = new Map<MuscleId, number>()
  for (const s of sets) {
    if (!s.done || s.kind === 'warmup') continue
    for (const m of lookup(s.exerciseId)?.primary ?? []) out.set(m, (out.get(m) ?? 0) + 1)
  }
  return out
}

/** Overlap score: for each muscle both sides name, done sets x items. */
export function overlapScore(stretched: ReadonlyMap<MuscleId, number>, primary: ReadonlyMap<MuscleId, number>): number {
  let n = 0
  for (const [m, items] of stretched) n += items * (primary.get(m) ?? 0)
  return n
}

/**
 * The cool-down to offer after a finished lifting session, or null (nothing offered).
 * `sets`: the session's sets; `lookup`: exercise definitions (built-in or custom).
 */
export function offerCoolDown(
  routines: readonly StretchRoutine[],
  session: Pick<Session, 'workoutId' | 'kind'>,
  sets: ReadonlyArray<Pick<WorkoutSet, 'done' | 'kind' | 'exerciseId'>>,
  lookup: DefLookup,
): StretchRoutine | null {
  if (!isLifting(session)) return null
  const pool = coolDowns(routines)
  if (!pool.length) return null
  if (session.workoutId) {
    const direct = pool.find((r) => r.offerAfter?.includes(session.workoutId as string))
    if (direct) return direct
  }
  const primary = sessionPrimary(sets, lookup)
  if (!primary.size) return null
  let best: StretchRoutine | null = null
  let bestScore = 0
  for (const r of pool) {
    const score = overlapScore(routineStretched(r), primary)
    // A tie goes to the routine made first (the pool is in table order, oldest first).
    if (score > bestScore) {
      best = r
      bestScore = score
    }
  }
  return best
}
