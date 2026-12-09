/**
 * Progress/history read model.
 *
 * The full index (every done set → PR feed, per-exercise series) needs one read of the
 * whole sets table: ~1.4 s for 1,000 sessions × 44 sets in Chromium, so it never blocks
 * first paint. Screens render from small scoped queries first (sessions, one week, one
 * page of sessions, one exercise) and fill PR counts / feeds in when the index arrives.
 * The last index is kept in memory (stale-while-revalidate), so revisits are instant and
 * an edit refreshes in the background. Derivation itself is O(n) (~30 ms).
 * Writes never happen here: they go through core/repo (and history/data.ts).
 *
 * v3 (V3-SPEC §4.5): the summary, PRs, e1RM, per-exercise series and weekly sets read LIFTING
 * sessions only (`isLifting`); activities are read separately (`useActivitiesInRange`,
 * `useAllActivities`) and merged where a screen shows both (lib/load, lib/activitySeries).
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { activitiesInRange } from '@/core/activities'
import { estimateSessionEnergy, linkedWarmupSec, type EnergyEstimate } from '@/core/energy'
import { isLifting } from '@/core/kinds'
import { summarizeSession, traitsOf, type LoadTraits, type SessionSummary } from '@/core/stats'
import type { Activity, BodyweightEntry, ExerciseDef, Program, Session, WorkoutSet } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { makeBodyweightAt } from './lib/bodyweight'
import { buildPRFeed, type PRFeed } from './lib/prFeed'

export interface TrainingData {
  /** Finished LIFTING sessions, newest first. */
  sessions: Session[]
  /** Done sets of those sessions. */
  sets: WorkoutSet[]
  bodyweights: BodyweightEntry[]
  programs: Program[]
}

let lastData: TrainingData | undefined
let lastIndex: { data: TrainingData; lookup: (id: string) => ExerciseDef; index: TrainingIndex } | undefined

/**
 * All finished sessions + their done sets (heavy; see the header). The read starts once
 * `enabled` and the browser is idle, and the last result is reused while it refreshes.
 */
export function useTrainingData(enabled = true): TrainingData | undefined {
  const [ready, setReady] = useState(!!lastData)
  useEffect(() => {
    if (ready || !enabled) return
    const w = window as Window & { requestIdleCallback?: (cb: () => void, o?: { timeout: number }) => number; cancelIdleCallback?: (id: number) => void }
    if (w.requestIdleCallback) {
      const id = w.requestIdleCallback(() => setReady(true), { timeout: 600 })
      return () => w.cancelIdleCallback?.(id)
    }
    const t = setTimeout(() => setReady(true), 300)
    return () => clearTimeout(t)
  }, [ready, enabled])
  const live = useLiveQuery(async () => {
    if (!ready) return undefined
    const [sessions, sets, bodyweights, programs] = await Promise.all([
      db.sessions.orderBy('startedAt').reverse().toArray(),
      // Whole-table read: one observed range (an index range makes liveQuery track every key).
      db.sets.toArray(),
      db.bodyweights.orderBy('day').toArray(),
      db.programs.toArray(),
    ])
    const finished = sessions.filter((s) => s.endedAt != null && isLifting(s))
    const ids = new Set(finished.map((s) => s.id))
    return { sessions: finished, sets: sets.filter((s) => s.done && s.completedAt > 0 && ids.has(s.sessionId)), bodyweights, programs }
  }, [ready])
  if (live) lastData = live
  return live ?? lastData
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

export function buildIndex(input: TrainingData, lookup: (id: string) => ExerciseDef): TrainingIndex {
  // Lifting only (§4.5): a stretch session's holds never reach PRs, e1RM or the summaries.
  const lifting = input.sessions.filter(isLifting)
  const sessionById = new Map(lifting.map((s) => [s.id, s]))
  const data: TrainingData = lifting.length === input.sessions.length ? input : { ...input, sessions: lifting, sets: input.sets.filter((x) => sessionById.has(x.sessionId)) }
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

/**
 * The full-history index. Pass `enabled = false` until the screen's own first data has
 * arrived, so this heavy read does not queue in front of it in IndexedDB.
 */
export function useTrainingIndex(enabled = true): TrainingIndex | undefined {
  const data = useTrainingData(enabled)
  const lookup = useExerciseLookup()
  return useMemo(() => {
    if (!data) return undefined
    if (lastIndex && lastIndex.data === data && lastIndex.lookup === lookup) return lastIndex.index
    const index = buildIndex(data, lookup)
    lastIndex = { data, lookup, index }
    return index
  }, [data, lookup])
}

/**
 * Workouts that STARTED in [start, end) and their done sets — one week of the weekly view.
 * A workout belongs to the week it started in, whole (one that runs past midnight into the
 * next week is not split or counted twice), as in History and the week strip.
 * Includes an open workout (its sets count as they are ticked).
 */
export function useWeekSessions(start: number, end: number): { sessions: Session[]; sets: WorkoutSet[] } | undefined {
  return useLiveQuery(async () => {
    const sessions = await db.sessions.where('startedAt').between(start, end, true, false).toArray()
    const lists = await Promise.all(sessions.map((x) => db.sets.where('sessionId').equals(x.id).toArray()))
    return { sessions, sets: lists.flat().filter((x) => x.done && x.completedAt > 0) }
  }, [start, end])
}

/** Done sets of the given sessions (one rendered page of the history list). */
export function useSetsOfSessions(ids: string[]): Map<string, WorkoutSet[]> | undefined {
  const key = ids.join(',')
  return useLiveQuery(async () => {
    // Parallel equality reads are ~3× faster than anyOf() in Chromium's IndexedDB.
    const ids = key ? key.split(',') : []
    const lists = await Promise.all(ids.map((id) => db.sets.where('sessionId').equals(id).toArray()))
    const map = new Map<string, WorkoutSet[]>()
    lists.forEach((list, i) => map.set(ids[i], list.filter((x) => x.done)))
    return map
  }, [key])
}

/** Cheap per-exercise traits lookup (no index needed). */
export function useTraitsFor(): (exerciseId: string) => LoadTraits {
  const lookup = useExerciseLookup()
  return useMemo(() => {
    const cache = new Map<string, LoadTraits>()
    return (id: string) => {
      let t = cache.get(id)
      if (!t) cache.set(id, (t = traitsOf(lookup(id))))
      return t
    }
  }, [lookup])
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

/**
 * Estimated active kcal (core/energy, MET method). Bodyweight: the session's own, else the
 * logged bodyweight for that day (latest on or before it, else the earliest), else the default.
 * v3: null for a session that is not lifting; `linked` (the session's warm-up activities, or any
 * list holding them) removes their minutes inside the session (§6.5).
 */
export function sessionEnergy(
  s: Session,
  sets: WorkoutSet[],
  groupOf: (exerciseId: string) => string | undefined,
  bwAt: (t: number) => number | null,
  linked: ReadonlyArray<Pick<Activity, 'sessionId' | 'startedAt' | 'endedAt' | 'durationSec'>> = [],
): EnergyEstimate | null {
  return estimateSessionEnergy({
    startedAt: s.startedAt,
    endedAt: s.endedAt,
    sets,
    groupOf,
    bodyweightKg: s.bodyweightKg ?? bwAt(s.startedAt),
    kind: s.kind,
    excludeSec: linked.length ? linkedWarmupSec(s, linked) : 0,
  })
}

/** Activities that started in [start, end) (one week of the week card), oldest first; live ones included. */
export function useActivitiesInRange(start: number, end: number): Activity[] | undefined {
  return useLiveQuery(() => activitiesInRange(start, end), [start, end])
}

/** Every activity, oldest first (the per-family Progress page). */
export function useAllActivities(): Activity[] | undefined {
  return useLiveQuery(() => db.activities.orderBy('startedAt').toArray(), [])
}

/** v3: whether any activity has been finished (Progress is not empty with activities alone). */
export function useHasFinishedActivity(): boolean | undefined {
  return useLiveQuery(async () => (await db.activities.filter((a) => a.endedAt != null).first()) != null, [])
}

/** Exercise id → muscle group (for the energy estimate's lower-body share). */
export function useGroupOf(): (exerciseId: string) => string | undefined {
  const lookup = useExerciseLookup()
  return useMemo(() => (id: string) => lookup(id).group, [lookup])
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
