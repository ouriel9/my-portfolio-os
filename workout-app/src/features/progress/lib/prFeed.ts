/**
 * PR feed: every personal record across the whole history, computed in one pass.
 *
 * Same rules as the live banner (`core/stats.prsForSet`, DECISIONS D8/D16), applied
 * incrementally so a 1,000-session history stays O(n) instead of O(n²):
 *  - the first session of an exercise never mints PRs;
 *  - each later set is compared with every earlier working set (earlier sessions and
 *    earlier sets of the same session), so two equal sets in a row count once;
 *  - e1RM PRs only from ≤ 10 performed reps, never RPE-adjusted, never for bodyweight
 *    exercises or drop sets, and only against an earlier such set (the first one is the
 *    baseline); assisted sets only earn "less assistance" or rep PRs, and the first strict
 *    set (0 kg) after assisted ones is "less assistance" too.
 * prFeed.test.ts checks equivalence with prsForSet on randomised histories.
 */
import { estimate1RM } from '@/core/lifting'
import { isWorkingSet, LOAD_EPS, type LoadTraits, type PRKind } from '@/core/stats'
import type { WorkoutSet } from '@/core/types'

export interface PREvent {
  exerciseId: string
  sessionId: string
  /** completedAt of the headline set. */
  at: number
  /** Headline kind (e1rm > weight > assist > reps). */
  kind: PRKind
  /** Every kind reached in this session. */
  kinds: PRKind[]
  /** The set behind the headline. */
  set: WorkoutSet
  /** e1RM (kg) for 'e1rm', load (kg) for 'weight'/'assist', reps for 'reps'. */
  value: number
  /** Ids of every PR set of this exercise in this session. */
  setIds: string[]
}

export interface PRFeed {
  /** Newest first. */
  events: PREvent[]
  /** Set id → PR kinds it earned. */
  kindsBySet: Map<string, PRKind[]>
  /** Session id → number of exercises with a PR in it. */
  countBySession: Map<string, number>
}

const KIND_ORDER: PRKind[] = ['e1rm', 'weight', 'assist', 'reps']

const prE1RM = (s: WorkoutSet, traits: LoadTraits) =>
  traits.bodyweight || s.kind === 'drop' ? null : estimate1RM(s.weightKg ?? 0, s.reps ?? 0, 0, { forPR: true })

const repKey = (kg: number) => Math.round(kg * 100)

/** Running record state of one exercise (mirrors prsForSet's view of `history`). */
export class PRTracker {
  count = 0
  /** Best e1RM of the ≤ 10-rep sets so far (null: none yet, so no e1RM PR is possible). */
  private bestE: number | null = null
  private maxAll = -Infinity
  private maxPos = -Infinity
  private maxNeg = -Infinity
  /** A strict or weighted set (≥ 0 kg) has been logged. */
  private unassisted = false
  private repsAt = new Map<number, number>()
  constructor(private traits: LoadTraits = {}) {}

  /** PR kinds `s` earns against everything added so far. */
  evaluate(s: WorkoutSet): PRKind[] {
    if (!isWorkingSet(s) || this.count === 0) return []
    const out: PRKind[] = []
    const w = s.weightKg ?? 0
    const bw = !!this.traits.bodyweight
    const e = prE1RM(s, this.traits)
    if (e != null && this.bestE != null && e > this.bestE + LOAD_EPS) out.push('e1rm')
    if (!bw || w > 0) {
      const best = bw ? (this.maxPos > -Infinity ? this.maxPos : 0) : this.maxAll
      if (w > best + LOAD_EPS) out.push('weight')
    }
    if (bw && w < 0) {
      if (this.maxNeg > -Infinity && w > this.maxNeg + LOAD_EPS) out.push('assist')
    } else if (bw && Math.abs(w) < LOAD_EPS && this.maxNeg > -Infinity && !this.unassisted) out.push('assist')
    if (!out.length) {
      const k = repKey(w)
      let bestReps = -1
      // Same load within ±0.05 kg (keys are 0.01 kg).
      for (let d = -4; d <= 4; d++) {
        const r = this.repsAt.get(k + d)
        if (r != null && r > bestReps) bestReps = r
      }
      if (bestReps >= 0 && (s.reps ?? 0) > bestReps) out.push('reps')
    }
    return out
  }

  add(s: WorkoutSet) {
    if (!isWorkingSet(s)) return
    this.count++
    const w = s.weightKg ?? 0
    const e = prE1RM(s, this.traits)
    if (e != null && (this.bestE == null || e > this.bestE)) this.bestE = e
    if (w > this.maxAll) this.maxAll = w
    if (w > 0 && w > this.maxPos) this.maxPos = w
    if (w < 0 && w > this.maxNeg) this.maxNeg = w
    if (w > -LOAD_EPS) this.unassisted = true
    const k = repKey(w)
    const r = s.reps ?? 0
    if (r > (this.repsAt.get(k) ?? -1)) this.repsAt.set(k, r)
  }
}

const byTime = (a: WorkoutSet, b: WorkoutSet) => a.completedAt - b.completedAt || a.index - b.index

/** PR events of one exercise (oldest first) plus the kinds earned by each set. `sets` may include warm-ups, in any order. */
export function exercisePRs(
  exerciseId: string,
  sets: WorkoutSet[],
  traits: LoadTraits = {},
): { events: PREvent[]; kindsBySet: Map<string, PRKind[]> } {
  const sorted = sets.filter(isWorkingSet).sort(byTime)
  const tracker = new PRTracker(traits)
  const firstSession = sorted[0]?.sessionId
  const bySession = new Map<string, Array<{ set: WorkoutSet; kinds: PRKind[] }>>()
  const kindsBySet = new Map<string, PRKind[]>()
  const order: string[] = []
  for (const s of sorted) {
    const kinds = s.sessionId === firstSession ? [] : tracker.evaluate(s)
    tracker.add(s)
    if (!kinds.length) continue
    kindsBySet.set(s.id, kinds)
    let arr = bySession.get(s.sessionId)
    if (!arr) {
      arr = []
      bySession.set(s.sessionId, arr)
      order.push(s.sessionId)
    }
    arr.push({ set: s, kinds })
  }
  const events: PREvent[] = []
  for (const sessionId of order) {
    const hits = bySession.get(sessionId)!
    const kinds = KIND_ORDER.filter((k) => hits.some((h) => h.kinds.includes(k)))
    const kind = kinds[0]
    const score = (s: WorkoutSet) =>
      kind === 'e1rm' ? (prE1RM(s, traits) ?? 0) : kind === 'reps' ? (s.reps ?? 0) : (s.weightKg ?? 0)
    const set = hits
      .filter((h) => h.kinds.includes(kind))
      .map((h) => h.set)
      .reduce((a, b) => (score(b) > score(a) ? b : a))
    events.push({ exerciseId, sessionId, at: set.completedAt, kind, kinds, set, value: score(set), setIds: hits.map((h) => h.set.id) })
  }
  return { events, kindsBySet }
}

/** PR feed across exercises. */
export function buildPRFeed(
  setsByExercise: Map<string, WorkoutSet[]>,
  traitsFor: (exerciseId: string) => LoadTraits,
): PRFeed {
  const events: PREvent[] = []
  const kindsBySet = new Map<string, PRKind[]>()
  const countBySession = new Map<string, number>()
  for (const [exerciseId, sets] of setsByExercise) {
    const r = exercisePRs(exerciseId, sets, traitsFor(exerciseId))
    for (const ev of r.events) {
      events.push(ev)
      countBySession.set(ev.sessionId, (countBySession.get(ev.sessionId) ?? 0) + 1)
    }
    for (const [id, k] of r.kindsBySet) kindsBySet.set(id, k)
  }
  events.sort((a, b) => b.at - a.at)
  return { events, kindsBySet, countBySession }
}
