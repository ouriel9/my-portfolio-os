/**
 * Progress/history read model. One live query loads finished sessions, their done sets,
 * bodyweights and programs; everything else (PR feed, per-exercise and per-session
 * groupings) is derived once in memory (O(n), fine for ~1,000 sessions × 25 sets).
 * Writes never happen here: they go through core/repo (and history/data.ts).
 */
import { useMemo } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { summarizeSession, traitsOf, type LoadTraits, type SessionSummary } from '@/core/stats'
import type { BodyweightEntry, ExerciseDef, Program, Session, WorkoutSet } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { makeBodyweightAt } from './lib/bodyweight'
import { buildPRFeed, type PRFeed } from './lib/prFeed'

export interface TrainingData {
  /** Finished sessions, newest first. */
  sessions: Session[]
  /** Done sets of finished sessions. */
  sets: WorkoutSet[]
  bodyweights: BodyweightEntry[]
  programs: Program[]
}

export function useTrainingData(): TrainingData | undefined {
  return useLiveQuery(async () => {
    const [sessions, sets, bodyweights, programs] = await Promise.all([
      db.sessions.orderBy('startedAt').reverse().toArray(),
      db.sets.where('completedAt').above(0).toArray(),
      db.bodyweights.orderBy('day').toArray(),
      db.programs.toArray(),
    ])
    const finished = sessions.filter((s) => s.endedAt != null)
    const ids = new Set(finished.map((s) => s.id))
    return { sessions: finished, sets: sets.filter((s) => s.done && ids.has(s.sessionId)), bodyweights, programs }
  }, [])
}

export interface TrainingIndex extends TrainingData {
  sessionById: Map<string, Session>
  /** Sets per session, in session-exercise order then set index. */
  setsBySession: Map<string, WorkoutSet[]>
  /** Sets per exercise, oldest first. */
  setsByExercise: Map<string, WorkoutSet[]>
  bwAt: (t: number) => number | null
  feed: PRFeed
  traitsFor: (exerciseId: string) => LoadTraits
  dayIndex: (s: Session) => number
  summary: (s: Session) => SessionSummary
}

export function buildIndex(data: TrainingData, lookup: (id: string) => ExerciseDef): TrainingIndex {
  const sessionById = new Map(data.sessions.map((s) => [s.id, s]))
  const setsBySession = new Map<string, WorkoutSet[]>()
  const setsByExercise = new Map<string, WorkoutSet[]>()
  for (const s of data.sets) {
    push(setsBySession, s.sessionId, s)
    push(setsByExercise, s.exerciseId, s)
  }
  for (const [sid, arr] of setsBySession) {
    const order = new Map(sessionById.get(sid)?.exercises.map((e, i) => [e.id, i]) ?? [])
    arr.sort((a, b) => (order.get(a.sessionExerciseId) ?? 99) - (order.get(b.sessionExerciseId) ?? 99) || a.index - b.index)
  }
  for (const arr of setsByExercise.values()) arr.sort((a, b) => a.completedAt - b.completedAt || a.index - b.index)
  const traitsCache = new Map<string, LoadTraits>()
  const traitsFor = (id: string) => {
    let t = traitsCache.get(id)
    if (!t) traitsCache.set(id, (t = traitsOf(lookup(id))))
    return t
  }
  const bwAt = makeBodyweightAt(data.bodyweights)
  const feed = buildPRFeed(setsByExercise, traitsFor)
  const programsById = new Map(data.programs.map((p) => [p.id, p]))
  const summaries = new Map<string, SessionSummary>()
  return {
    ...data,
    sessionById,
    setsBySession,
    setsByExercise,
    bwAt,
    feed,
    traitsFor,
    dayIndex: (s) => dayIndexOf(s, programsById),
    summary: (s) => {
      let r = summaries.get(s.id)
      if (!r) summaries.set(s.id, (r = sessionSummary(s, setsBySession.get(s.id) ?? [], traitsFor, bwAt)))
      return r
    },
  }
}

export function useTrainingIndex(): TrainingIndex | undefined {
  const data = useTrainingData()
  const lookup = useExerciseLookup()
  return useMemo(() => (data ? buildIndex(data, lookup) : undefined), [data, lookup])
}

function push<K, V>(map: Map<K, V[]>, k: K, v: V) {
  const arr = map.get(k)
  if (arr) arr.push(v)
  else map.set(k, [v])
}

/** Volume uses the session's own bodyweight, else the logged bodyweight on that day. */
export function sessionSummary(
  s: Session,
  sets: WorkoutSet[],
  traitsFor: (id: string) => LoadTraits,
  bwAt: (t: number) => number | null,
): SessionSummary {
  return summarizeSession({ ...s, bodyweightKg: s.bodyweightKg ?? bwAt(s.startedAt) }, sets, traitsFor)
}

/** Plate-code index of a session's workout: its position in the program, else by its A/B/C letter. */
export function dayIndexOf(s: Pick<Session, 'programId' | 'workoutId' | 'title'>, programsById: Map<string, Program>): number {
  const p = s.programId ? programsById.get(s.programId) : undefined
  const i = p && s.workoutId ? p.workouts.findIndex((w) => w.id === s.workoutId) : -1
  if (i >= 0) return i
  const letter = s.title.trim().toUpperCase()
  return letter === 'A' ? 0 : letter === 'B' ? 1 : letter === 'C' ? 2 : 3
}

export function usePrograms(): Map<string, Program> | undefined {
  const programs = useLiveQuery(() => db.programs.toArray(), [])
  return useMemo(() => (programs ? new Map(programs.map((p) => [p.id, p])) : undefined), [programs])
}
