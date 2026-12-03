/**
 * What the workout's suggestion is computed from, shared with the Train tab's preview so both show
 * the same weights (unit-tested in suggest.test.ts). Free of React and Dexie, like home/train.ts.
 */
import { inferIncrementKg, workingLoad, type SessionSets } from '@/core/progression'
import type { Units, WorkoutSet } from '@/core/types'

/**
 * The weight step suggestions use: the lifter's own (exercise prefs), else the exercise default
 * unless last session's loads are off its grid (12.5 kg dumbbells with a default of 2 step by 2.5).
 */
export function suggestionIncrementKg(
  ownKg: number | null | undefined,
  defaultKg: number,
  lastSets: readonly WorkoutSet[] | undefined,
  units: Units,
): number {
  if (ownKg != null) return ownKg
  const loads = (lastSets ?? []).filter((x) => x.done && x.weightKg != null).map((x) => x.weightKg!)
  return inferIncrementKg(defaultKg, loads, units)
}

const isWorking = (s: WorkoutSet) => s.done && s.kind !== 'warmup' && s.reps != null && s.reps > 0

/**
 * One session's working (modal) load as `suggestNext` reads it: drop sets left out when the
 * session has other working sets. 100 × 10 then two drop sets at 70 worked at 100, not 70.
 */
export function mainWorkingLoad(sets: readonly WorkoutSet[]): number | null {
  const main = sets.filter((s) => s.kind !== 'drop')
  return workingLoad(main.some(isWorking) ? main : [...sets])
}

/**
 * The load a "weight" suggestion adds to, for its "+2.5 kg" hint: the working load of the session
 * `suggestNext` reads (the newest with working sets), without drop sets as `suggestNext` leaves
 * them out. 100 × 10 then two drop sets at 70 is +2.5 kg on 100, not +32.5 on 70.
 */
export function suggestionBaseLoad(recent: readonly SessionSets[] | undefined): number | null {
  const last = recent?.find((h) => h.sets.some(isWorking))
  return last ? mainWorkingLoad(last.sets) : null
}
