/**
 * The live workout as the end-time estimate reads it (3.2, requests §17). Pure: the session's
 * exercises and sets in, `EtaSet`s out, in session order. Focus mode adds what only it knows: the
 * sets it skipped and the set being worked now (its start).
 */
import type { EtaSet } from '@/core/endEstimate'
import type { Session, WorkoutSet } from '@/core/types'

export interface EtaLive {
  /** Sets skipped in focus mode (never counted). */
  skipped?: ReadonlySet<string> | readonly string[]
  /** The set being worked now and when it began (focus mode's working phase). */
  current?: { setId: string; startedAt: number } | null
}

type SetLike = Pick<WorkoutSet, 'id' | 'sessionExerciseId' | 'index' | 'kind' | 'done' | 'completedAt' | 'durationSec'> & Partial<Pick<WorkoutSet, 'startedAt'>>

/** The sets in session order (exercise order, then set index) with the rest planned after each. */
export function etaSets(session: Pick<Session, 'exercises'>, sets: readonly SetLike[], live: EtaLive = {}): EtaSet[] {
  const skipped = live.skipped instanceof Set ? live.skipped : new Set(live.skipped ?? [])
  const out: EtaSet[] = []
  for (const ex of session.exercises) {
    const own = sets.filter((s) => s.sessionExerciseId === ex.id).sort((a, b) => a.index - b.index)
    own.forEach((s, i) => {
      const current = live.current?.setId === s.id
      // A drop set follows its set straight away: no rest after the set before it.
      const next = own.slice(i + 1).find((n) => !skipped.has(n.id))
      out.push({
        done: s.done,
        skipped: skipped.has(s.id),
        restSec: next?.kind === 'drop' ? 0 : Math.max(0, ex.restSec || 0),
        startedAt: current ? live.current!.startedAt : s.done ? (s.startedAt ?? null) : null,
        completedAt: s.done ? s.completedAt : null,
        // A planned hold (a plank, a stretch) lasts what it says.
        targetSec: ex.holdSec ?? null,
      })
    })
  }
  return out
}
