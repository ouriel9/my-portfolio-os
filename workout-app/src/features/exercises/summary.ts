/**
 * What the exercise page's summary card and its closed section rows say about the lifter's own
 * record of an exercise: the last session's sets, the heaviest set, the best estimated 1RM.
 * Pure: the card and the page format the numbers (units, dates).
 */
import { buildPRBook, isWorkingSet, type LoadTraits } from '@/core/stats'
import type { WorkoutSet } from '@/core/types'

export interface ExerciseSnapshot {
  /** The newest session: its working sets in order (all its done sets when none is a working set). */
  last: { sessionId: string; at: number; sets: WorkoutSet[] } | null
  /** The heaviest working set (bodyweight exercises: the heaviest added load above 0). */
  heaviest: WorkoutSet | null
  /** The set with the most reps (ties: the latest), for bodyweight exercises without added load. */
  mostReps: WorkoutSet | null
  /** The longest hold (timed exercises). */
  longest: WorkoutSet | null
  /** Best estimated 1RM in kg (never for bodyweight or timed exercises). */
  e1rm: number | null
  /** Best single-session volume in kg (weighted exercises only). */
  volume: number | null
  /** Sessions this exercise was logged in. */
  sessions: number
}

export function exerciseSnapshot(sets: readonly WorkoutSet[], traits: LoadTraits = {}, timed = false): ExerciseSnapshot {
  const done = sets.filter((s) => s.done && s.completedAt > 0)
  const bySession = new Map<string, WorkoutSet[]>()
  for (const s of done) {
    const arr = bySession.get(s.sessionId)
    if (arr) arr.push(s)
    else bySession.set(s.sessionId, [s])
  }
  let last: ExerciseSnapshot['last'] = null
  for (const [sessionId, arr] of bySession) {
    const at = Math.min(...arr.map((s) => s.completedAt))
    if (!last || at > last.at) last = { sessionId, at, sets: arr }
  }
  if (last) {
    const working = last.sets.filter(isWorkingSet)
    last.sets = (working.length ? working : last.sets).slice().sort((a, b) => a.index - b.index || a.completedAt - b.completedAt)
  }

  const working = done.filter(isWorkingSet)
  const book = buildPRBook(working, traits)
  const byId = new Map(working.map((s) => [s.id, s]))
  const heaviest = book.weight?.setId ? (byId.get(book.weight.setId) ?? null) : null
  const mostReps = working.reduce<WorkoutSet | null>(
    (a, b) => (!a || (b.reps ?? 0) > (a.reps ?? 0) || ((b.reps ?? 0) === (a.reps ?? 0) && b.completedAt > a.completedAt) ? b : a),
    null,
  )
  const longest = working.reduce<WorkoutSet | null>((a, b) => ((b.durationSec ?? 0) > (a?.durationSec ?? 0) ? b : a), null)
  return {
    last,
    heaviest: timed ? null : heaviest,
    mostReps: timed ? null : mostReps,
    longest: timed && (longest?.durationSec ?? 0) > 0 ? longest : null,
    e1rm: timed || traits.bodyweight ? null : (book.e1rm?.value ?? null),
    volume: timed || traits.bodyweight ? null : (book.volume?.value ?? null),
    sessions: bySession.size,
  }
}

/**
 * "80 × 9", "+10 × 8" (added load), "12" (bodyweight reps), "−20 × 6" (assistance): weight first,
 * as the history list writes a set. `weight` formats kg in the user's unit without the unit.
 */
export function setText(s: WorkoutSet, weight: (kg: number) => string, bodyweight = false): string {
  const w = s.weightKg ?? 0
  if (bodyweight && !w) return String(s.reps ?? '–')
  return `${w < 0 ? '−' : bodyweight ? '+' : ''}${weight(Math.abs(w))} × ${s.reps ?? '–'}`
}
