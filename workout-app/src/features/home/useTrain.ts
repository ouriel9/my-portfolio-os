/**
 * Data for the Train tab in ONE scoped live query: settings, the active program,
 * an in-progress session (with set progress), and only as much session history
 * as the screen needs (newest first, stopping once this week, the rotation's
 * last session and the last 3 of every workout are found). Session start times
 * come from the startedAt index alone (no documents) for the week streak.
 */
import { useMemo } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { startOfWeek } from '@/core/dates'
import { getRecentSessionsForExercise, getSettings } from '@/core/repo'
import { estimateSessionEnergy } from '@/core/energy'
import { workingLoad } from '@/core/progression'
import type { Program, Session, Settings, WorkoutSet } from '@/core/types'
import { localizeProgram, localizeTemplateText } from '@/features/programs/localize'
import { useLocale } from '@/i18n'
import { medianKcal } from './train'

export type SessionLite = Pick<Session, 'id' | 'programId' | 'workoutId' | 'startedAt' | 'endedAt' | 'title'>

export interface TrainSnapshot {
  settings: Settings
  program: Program | null
  active: Session | null
  /** Done / planned sets of the active session, overall and per session exercise. */
  progress: { done: number; total: number; byExercise: Record<string, { done: number; total: number }> } | null
  /** Sessions started this week (oldest order not guaranteed). */
  week: SessionLite[]
  /** Latest finished session of the active program's rotation (for the next workout). */
  lastRotation: Session | null
  /** End of the most recent finished session of any kind (break detection). */
  lastFinishedAt: number | null
  /** Per workout id: last end time and the 3 most recent sessions (ids + durations in ms), newest first. */
  byWorkout: Record<string, { lastEndedAt: number; durations: number[]; sessionIds: string[] }>
  /** All session start times (from the index), for the week streak. */
  starts: number[]
}

const lite = (s: Session): SessionLite => ({
  id: s.id,
  programId: s.programId,
  workoutId: s.workoutId,
  startedAt: s.startedAt,
  endedAt: s.endedAt,
  title: s.title,
})

async function loadTrain(): Promise<TrainSnapshot> {
  const settings = await getSettings()
  const program = settings.activeProgramId ? ((await db.programs.get(settings.activeProgramId)) ?? null) : null
  const weekStart = startOfWeek(Date.now(), settings.weekStartsOn)
  const workoutIds = new Set(program?.workouts.map((w) => w.id) ?? [])

  let active: Session | null = null
  let lastRotation: Session | null = null
  let lastFinishedAt: number | null = null
  const week: SessionLite[] = []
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
      if (s.endedAt == null) {
        if (!active) active = s
      } else {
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
      if (s.startedAt < weekStart && complete()) stop = true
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

  const starts = (await db.sessions.orderBy('startedAt').keys()) as number[]
  return { settings, program, active: act, progress, week, lastRotation, lastFinishedAt, byWorkout, starts }
}

/**
 * The Train snapshot, with template texts (program name, workout names and focus lines
 * from a template installed in another language) shown in the current language.
 * Starting a workout from it stores the session title and focus in that language too.
 */
export function useTrainSnapshot(): TrainSnapshot | undefined {
  const snap = useLiveQuery(loadTrain, [])
  const locale = useLocale()
  return useMemo(() => {
    if (!snap) return snap
    const program = snap.program && localizeProgram(snap.program, locale)
    const active = snap.active && {
      ...snap.active,
      title: localizeTemplateText(snap.active.title, locale),
      focus: snap.active.focus && localizeTemplateText(snap.active.focus, locale),
    }
    const week = snap.week.map((s) => ({ ...s, title: localizeTemplateText(s.title, locale) }))
    return { ...snap, program, active, week }
  }, [snap, locale])
}

/* ───────────────────────── Last time, per exercise ───────────────────────── */

export interface LastLoad {
  /** Working (modal) load of the last session, kg. 0 = bodyweight only. */
  load: number | null
  /** Best reps at that load. */
  reps: number | null
  /** Longest hold (timed exercises). */
  durationSec: number | null
}

function summarize(sets: WorkoutSet[]): LastLoad {
  const working = sets.filter((s) => s.done && s.kind !== 'warmup')
  const load = workingLoad(working)
  const atLoad = working.filter((s) => (s.weightKg ?? 0) === (load ?? 0))
  const reps = atLoad.reduce<number | null>((m, s) => (s.reps != null && (m == null || s.reps > m) ? s.reps : m), null)
  const durationSec = working.reduce<number | null>(
    (m, s) => (s.durationSec != null && (m == null || s.durationSec > m) ? s.durationSec : m),
    null,
  )
  return { load, reps, durationSec }
}

/** Last session's working load for each exercise id (only the ids on screen). */
export function useLastLoads(exerciseIds: readonly string[]): Record<string, LastLoad> | undefined {
  const key = exerciseIds.join('|')
  return useLiveQuery(async () => {
    const out: Record<string, LastLoad> = {}
    await Promise.all(
      exerciseIds.map(async (id) => {
        const [last] = await getRecentSessionsForExercise(id, null, 1)
        if (last) out[id] = summarize(last.sets)
      }),
    )
    return out
  }, [key]) // `key` encodes exerciseIds
}

/* ───────────────────────── Energy estimate ───────────────────────── */

/**
 * Typical active kcal of a workout: the median of `estimateSessionEnergy` over
 * its recent finished sessions (MET method, core/energy). Null without history.
 */
export function useTypicalKcal(
  sessionIds: readonly string[],
  groupOf: (exerciseId: string) => string | undefined,
  bodyweightKg: number | null | undefined,
): number | null | undefined {
  const key = sessionIds.join('|')
  const data = useLiveQuery(async () => {
    if (!sessionIds.length) return []
    const [sessions, sets] = await Promise.all([
      db.sessions.bulkGet([...sessionIds]),
      db.sets.where('sessionId').anyOf([...sessionIds]).toArray(),
    ])
    return sessions.flatMap((s) =>
      s && s.endedAt != null
        ? [{ startedAt: s.startedAt, endedAt: s.endedAt, sets: sets.filter((x) => x.sessionId === s.id) }]
        : [],
    )
  }, [key]) // `key` encodes sessionIds
  if (data === undefined) return undefined
  return medianKcal(
    data.map((d) => estimateSessionEnergy({ ...d, groupOf, bodyweightKg })?.kcal ?? null),
  )
}
