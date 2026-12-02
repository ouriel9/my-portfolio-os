/**
 * Double-progression suggestions.
 *
 * Rule set (per exercise, using the most recent completed session):
 *  1. Every working set reached the TOP of the rep range at the same load
 *     → increase load by the exercise increment ("weight").
 *  2. Any working set fell BELOW the bottom of the range for two sessions
 *     in a row at the same load → suggest a ~5–10% reduction ("deload").
 *  3. Otherwise keep the load and aim for +1 rep on the weakest set ("reps").
 *  4. No history → "new" (the user picks a starting weight).
 */
import type { WorkoutSet } from './types'

export type SuggestionKind = 'new' | 'weight' | 'reps' | 'deload' | 'hold'

export interface Suggestion {
  kind: SuggestionKind
  /** Proposed working load (kg) — null when unknown. */
  weightKg: number | null
  /** Target reps for the working sets. */
  reps: number | null
}

export interface SessionSets {
  sessionId: string
  completedAt: number
  sets: WorkoutSet[]
}

const isWorking = (s: WorkoutSet) => s.done && s.kind !== 'warmup' && s.reps != null

/** Most common (modal) working load of a session — the "working weight". */
export function workingLoad(sets: WorkoutSet[]): number | null {
  const loads = sets.filter(isWorking).map((s) => s.weightKg ?? 0)
  if (!loads.length) return null
  const freq = new Map<number, number>()
  for (const l of loads) freq.set(l, (freq.get(l) ?? 0) + 1)
  let best = loads[0]
  let bestN = 0
  for (const [l, n] of freq) if (n > bestN || (n === bestN && l > best)) [best, bestN] = [l, n]
  return best
}

export function suggestNext(
  history: SessionSets[], // newest first
  repMin: number,
  repMax: number,
  incrementKg: number,
): Suggestion {
  const last = history.find((h) => h.sets.some(isWorking))
  if (!last) return { kind: 'new', weightKg: null, reps: repMin }
  const load = workingLoad(last.sets)
  const working = last.sets.filter((s) => isWorking(s) && (s.weightKg ?? 0) === load)
  if (load == null || !working.length) return { kind: 'new', weightKg: null, reps: repMin }

  const reps = working.map((s) => s.reps ?? 0)
  const allTop = reps.every((r) => r >= repMax)
  if (allTop) {
    return { kind: 'weight', weightKg: round(load + incrementKg, incrementKg), reps: repMin }
  }

  const belowMin = reps.some((r) => r < repMin)
  if (belowMin) {
    const prev = history.slice(history.indexOf(last) + 1).find((h) => h.sets.some(isWorking))
    const prevLoad = prev ? workingLoad(prev.sets) : null
    const prevBelow =
      prev && prevLoad === load &&
      prev.sets.filter((s) => isWorking(s) && s.weightKg === load).some((s) => (s.reps ?? 0) < repMin)
    if (prevBelow && load > 0) {
      const reduced = Math.max(0, round(load * 0.9, incrementKg))
      return { kind: 'deload', weightKg: reduced, reps: repMin }
    }
    return { kind: 'hold', weightKg: load, reps: repMin }
  }

  const weakest = Math.min(...reps)
  return { kind: 'reps', weightKg: load, reps: Math.min(repMax, weakest + 1) }
}

function round(v: number, step: number) {
  if (!step) return v
  return Number((Math.round(v / step) * step).toFixed(3))
}
