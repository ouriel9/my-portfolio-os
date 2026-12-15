/**
 * Data for the Train tab in ONE scoped live query: settings, the active program,
 * an in-progress session (with set progress), and only as much session history
 * as the screen needs (newest first, stopping once this week, the rotation's
 * last session and the last 3 of every workout are found). Session start times
 * come from the startedAt index (no documents) for the week streak; only the weeks of
 * the current streak are read to keep it lifting-only.
 *
 * v3 (V3-SPEC §4.5, §6.3, §6.5): the break note, "last finished", the rotation, durations per
 * workout and the week streak are lifting only (`isLifting`). The snapshot also carries this
 * window's activities (strip marks, the "+ n" clause, the missed prompt's copy variant) and the
 * live phone-timer activity with its pauses (the live card).
 */
import { useEffect } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { addDays, startOfDay, startOfWeek } from '@/core/dates'
import { activitiesInRange, getLiveActivity, getLiveState, type LiveActivityState } from '@/core/activities'
import { isLifting } from '@/core/kinds'
import { getRecentSessionsForExercise, getSettings } from '@/core/repo'
import { estimateSessionEnergy, linkedWarmupSec } from '@/core/energy'
import type { SessionSets } from '@/core/progression'
import type { Activity, Program, Session, Settings, StretchRoutine, WorkoutSet } from '@/core/types'
import { mainWorkingLoad } from '@/features/workout/suggest'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { keepActiveRecord, loadActiveHistory } from '@/features/schedule/history'
import type { PlanSource } from '@/features/schedule/plan'
import { loadPlan } from '@/features/schedule/planData'
import type { ActiveRecord, PlanHistory } from '@/features/schedule/schedule'
import { liftingStreakStarts, medianKcal } from './train'

export type SessionLite = Pick<Session, 'id' | 'programId' | 'workoutId' | 'startedAt' | 'endedAt' | 'title' | 'kind' | 'routineId'>

export interface TrainSnapshot {
  settings: Settings
  program: Program | null
  active: Session | null
  /** Done / planned sets of the active session, overall and per session exercise. */
  progress: { done: number; total: number; byExercise: Record<string, { done: number; total: number }> } | null
  /** Sessions started this week (oldest order not guaranteed). */
  week: SessionLite[]
  /**
   * Sessions started in the fixed-days window: the week strip's week (Sunday- or Monday-first)
   * and the 8 days before today, whichever starts earlier (yesterday's missed workout on the
   * first day of a week). Newest first.
   */
  recent: SessionLite[]
  /**
   * The active program's plan history (schedule/history.ts): which past days its plan covers,
   * none before it became the active program.
   */
  scheduleHistory: PlanHistory
  /** An active-program record to store (`withActivation`): none yet, or it named another program. */
  storeActive: ActiveRecord | null
  /** Latest finished lifting session of the active program's rotation (for the next workout). */
  lastRotation: Session | null
  /** End of the most recent finished LIFTING session (break detection; activities never reset it). */
  lastFinishedAt: number | null
  /** Per workout id: last end time and the 3 most recent sessions (ids + durations in ms), newest first. */
  byWorkout: Record<string, { lastEndedAt: number; durations: number[]; sessionIds: string[] }>
  /**
   * Lifting session start times for the week streak (`weekStreak(starts, …)`): one per lifting
   * week of the current streak (`liftingStreakStarts`), which gives the same count as every start.
   */
  starts: number[]
  /** v3: activities started in the `recent` window (oldest first): strip marks, "+ n", the missed prompt's variant. */
  activities: Activity[]
  /** v3: the live phone-timer activity and its pauses (the Train live card), or null. */
  live: { activity: Activity; state: LiveActivityState } | null
  /** v3 (phase 4): the stretch routines (names, durations; hidden ones are not planned). Oldest first. */
  routines: StretchRoutine[]
  /** 3.2: the weekly plan and the dates with their own list, with `routines` (a `PlanSource`). */
  plan: PlanSource
}

const lite = (s: Session): SessionLite => ({
  id: s.id,
  programId: s.programId,
  workoutId: s.workoutId,
  startedAt: s.startedAt,
  endedAt: s.endedAt,
  title: s.title,
  ...(s.kind ? { kind: s.kind } : {}),
  ...(s.routineId ? { routineId: s.routineId } : {}),
})

async function loadTrain(): Promise<TrainSnapshot> {
  const settings = await getSettings()
  const program = settings.activeProgramId ? ((await db.programs.get(settings.activeProgramId)) ?? null) : null
  const now = Date.now()
  const weekStart = startOfWeek(now, weekStartFor(settings.locale, settings.weekStartsOn))
  const recentStart = Math.min(startOfWeek(now, 0), startOfWeek(now, 1), addDays(startOfDay(now), -8))
  const workoutIds = new Set(program?.workouts.map((w) => w.id) ?? [])

  let active: Session | null = null
  let lastRotation: Session | null = null
  let lastFinishedAt: number | null = null
  const week: SessionLite[] = []
  const recent: SessionLite[] = []
  const byWorkout: TrainSnapshot['byWorkout'] = {}
  let stop = false

  const complete = () =>
    lastFinishedAt != null &&
    (!program || !workoutIds.size || lastRotation != null) &&
    [...workoutIds].every((id) => (byWorkout[id]?.durations.length ?? 0) >= 3)

  await db.sessions
    .orderBy('startedAt')
    .reverse()
    .until(() => stop)
    .each((s) => {
      if (s.startedAt >= weekStart) week.push(lite(s))
      if (s.startedAt >= recentStart) recent.push(lite(s))
      if (s.endedAt == null) {
        if (!active) active = s
      } else if (isLifting(s)) {
        if (lastFinishedAt == null || s.endedAt > lastFinishedAt) lastFinishedAt = s.endedAt
        if (s.workoutId && workoutIds.has(s.workoutId)) {
          if (!lastRotation && s.programId === program?.id) lastRotation = s
          const entry = (byWorkout[s.workoutId] ??= { lastEndedAt: s.endedAt, durations: [], sessionIds: [] })
          if (entry.durations.length < 3) {
            entry.durations.push(s.endedAt - s.startedAt)
            entry.sessionIds.push(s.id)
          }
        }
      }
      if (s.startedAt < Math.min(weekStart, recentStart) && complete()) stop = true
    })

  let progress: TrainSnapshot['progress'] = null
  const act = active as Session | null
  if (act) {
    const sets = await db.sets.where('sessionId').equals(act.id).toArray()
    const byExercise: Record<string, { done: number; total: number }> = {}
    for (const st of sets) {
      const e = (byExercise[st.sessionExerciseId] ??= { done: 0, total: 0 })
      e.total++
      if (st.done) e.done++
    }
    progress = { done: sets.filter((x) => x.done).length, total: sets.length, byExercise }
  }

  const allStarts = (await db.sessions.orderBy('startedAt').keys()) as number[]
  const ws = weekStartFor(settings.locale, settings.weekStartsOn)
  const starts = await liftingStreakStarts(
    allStarts,
    async (w) =>
      (await db.sessions.where('startedAt').between(w, addDays(w, 7), true, false).filter(isLifting).first())?.startedAt ?? null,
    now,
    ws,
  )
  const { history: scheduleHistory, store: storeActive } = program
    ? await loadActiveHistory(program.id, now)
    : { history: {}, store: null }
  const activities = await activitiesInRange(Math.min(weekStart, recentStart), addDays(startOfDay(now), 1))
  const liveActivity = await getLiveActivity()
  const live = liveActivity ? { activity: liveActivity, state: await getLiveState(liveActivity.id) } : null
  const routines = (await db.routines.toArray()).sort((a, b) => a.createdAt - b.createdAt)
  const plan: PlanSource = { ...(await loadPlan()), routines }
  return {
    settings,
    program,
    active: act,
    progress,
    week,
    recent,
    scheduleHistory,
    storeActive,
    lastRotation,
    lastFinishedAt,
    byWorkout,
    starts,
    activities,
    live,
    routines,
    plan,
  }
}

/**
 * `day`: today's local date (schedule/useDayKey). The query re-runs when it changes, so the
 * week and the "recent" window move on at midnight and on resume, not only when data changes.
 * A missing or out-of-date active-program record is stored here (a live query cannot write);
 * the snapshot already judges the days as the stored record will.
 */
export function useTrainSnapshot(day: string): TrainSnapshot | undefined {
  const snap = useLiveQuery(loadTrain, [day])
  const store = snap?.storeActive
  const storeId = store?.programId
  const storeSince = store?.since
  useEffect(() => {
    if (storeId) void keepActiveRecord({ programId: storeId, since: storeSince ?? null })
  }, [storeId, storeSince])
  return snap
}

/* ───────────────────────── Last time, per exercise ───────────────────────── */

export interface LastLoad {
  /** Working (modal) load of the last session, kg. 0 = bodyweight only. */
  load: number | null
  /** Best reps at that load. */
  reps: number | null
  /** Longest hold (timed exercises). */
  durationSec: number | null
  /** The 3 most recent sessions of the exercise, newest first: what the workout's suggestion reads. */
  recent: SessionSets[]
  /** The user's own weight step for the exercise (exercise prefs), when set. */
  incrementKg?: number
}

/** Last time's working load (drop sets aside, as the workout's suggestion reads it), its best reps, its longest hold. */
export function summarize(sets: WorkoutSet[]): Pick<LastLoad, 'load' | 'reps' | 'durationSec'> {
  const working = sets.filter((s) => s.done && s.kind !== 'warmup')
  // 100 × 10 then two drop sets at 70 worked at 100: "restart at 90, was 70" would read backwards.
  const load = mainWorkingLoad(working)
  const atLoad = working.filter((s) => (s.weightKg ?? 0) === (load ?? 0))
  const reps = atLoad.reduce<number | null>((m, s) => (s.reps != null && (m == null || s.reps > m) ? s.reps : m), null)
  const durationSec = working.reduce<number | null>(
    (m, s) => (s.durationSec != null && (m == null || s.durationSec > m) ? s.durationSec : m),
    null,
  )
  return { load, reps, durationSec }
}

/**
 * Last session's working load for each exercise id (only the ids on screen), plus
 * the same history and weight step the workout logger feeds to `suggestNext`, so
 * the preview can show the weights the workout will actually suggest.
 */
export function useLastLoads(exerciseIds: readonly string[]): Record<string, LastLoad> | undefined {
  const key = exerciseIds.join('|')
  return useLiveQuery(async () => {
    const out: Record<string, LastLoad> = {}
    await Promise.all(
      exerciseIds.map(async (id) => {
        const [recent, prefs] = await Promise.all([getRecentSessionsForExercise(id, null, 3), db.exercisePrefs.get(id)])
        if (recent[0]) out[id] = { ...summarize(recent[0].sets), recent, incrementKg: prefs?.incrementKg ?? undefined }
      }),
    )
    return out
  }, [key]) // `key` encodes exerciseIds
}

/* ───────────────────────── Energy estimate ───────────────────────── */

/**
 * Typical active kcal of a workout: the median of `estimateSessionEnergy` over
 * its recent finished sessions (MET method, core/energy), without their linked warm-ups'
 * minutes (v3 §6.5). Null without history.
 */
export function useTypicalKcal(
  sessionIds: readonly string[],
  groupOf: (exerciseId: string) => string | undefined,
  bodyweightKg: number | null | undefined,
): number | null | undefined {
  const key = sessionIds.join('|')
  const data = useLiveQuery(async () => {
    if (!sessionIds.length) return []
    const [sessions, sets, warmups] = await Promise.all([
      db.sessions.bulkGet([...sessionIds]),
      db.sets.where('sessionId').anyOf([...sessionIds]).toArray(),
      db.activities.where('sessionId').anyOf([...sessionIds]).toArray(),
    ])
    return sessions.flatMap((s) =>
      s && s.endedAt != null
        ? [{ startedAt: s.startedAt, endedAt: s.endedAt, sets: sets.filter((x) => x.sessionId === s.id), excludeSec: linkedWarmupSec(s, warmups) }]
        : [],
    )
  }, [key]) // `key` encodes sessionIds
  if (data === undefined) return undefined
  return medianKcal(
    data.map((d) => estimateSessionEnergy({ ...d, groupOf, bodyweightKg })?.kcal ?? null),
  )
}
