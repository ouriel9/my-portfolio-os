/**
 * Data-access layer. Every write to IndexedDB goes through these functions so
 * invariants live in one place (set indices are contiguous, one active session,
 * kg canonical storage, `updatedAt` bumps…). UI reads via `useLiveQuery`.
 */
import { db, type FormaDB } from './db'
import { uid } from './id'
import { dayKey } from './dates'
import { DEFAULT_PLATES_KG } from './lifting'
import { backupShapeOk, cleanV3Data, dropOrphanSets, type V3Repairs } from './backupShape'
import { planFromRoutines, reverseFlyProgram, withoutDays, type MetaRow } from './migrations'
import { activityLiveKey, unlinkSessionActivities } from './activities'
import { cursorAfterRestore, IMPORT_HC_KEY, type HcImportCursor } from './importCursor'
import { isPendingOwner } from './heartRateStore'
// Pure (no Dexie, no React): the schedule's storage keys and id mapping.
import {
  ACTIVE_PROGRAM_KEY,
  remapSchedule,
  scheduleChangedKey,
  scheduleSinceKey,
  type ActiveRecord,
} from '@/features/schedule/schedule'
// Device-local timer preference (localStorage) that still travels in the backup (below).
import { isRestAlertMode, useTimerPrefs } from '@/features/timer/timerPrefs'
import type { RestAlertMode } from '@/features/timer/nativeSync'
import type {
  Activity,
  ActivityTypeId,
  BodyweightEntry,
  DayPlan,
  DistanceUnit,
  ExerciseDef,
  ExerciseMemo,
  ExerciseMemoItem,
  ExercisePrefs,
  HeartRateSeries,
  Program,
  ProgramWorkout,
  Session,
  SessionExercise,
  Settings,
  SetKind,
  StretchRoutine,
  Units,
  WeekPlanDay,
  WorkoutSet,
} from './types'
import { ACTIVITY_TYPES, WEEK_START } from './types'

/* ───────────────────────── Settings ───────────────────────── */

export const DEFAULT_SETTINGS: Settings = {
  id: 'app',
  locale: 'he',
  units: 'kg',
  theme: 'system',
  activeProgramId: null,
  defaultRestSec: 120,
  autoStartRest: true,
  restSound: true,
  restVibration: true,
  keepScreenOn: true,
  barKg: 20,
  platesKg: DEFAULT_PLATES_KG,
  // By language (Sunday in Hebrew, Monday in English) until the lifter picks a day.
  weekStartsOn: WEEK_START.byLanguage,
  onboarded: false,
  showRpe: false,
  defaultStartMode: 'focus',
  watchMediaControl: false,
  garminEnabled: true,
  watchLanguage: 'en',
  // v3 (V3-SPEC §4.1). distanceUnit here is only the fallback: withSettingsDefaults derives it
  // from `units` until the lifter picks one.
  distanceUnit: 'km',
  treadmillSpeedUnit: 'kmh',
  profile: Object.freeze({}),
  askSessionEffort: true,
  volumeFromWorkMap: false,
  showReasoningSplits: false,
  // v3 workout screen and notification (V3-WORKOUT-UX §6.2). A v2 row's keepScreenOn maps to
  // screenAwake on read (withSettingsDefaults); new installs get 'smart'.
  screenAwake: 'smart',
  notificationStyle: 'auto',
  earbudChime: true,
  debugForceLive: false,
  garminRecord: true,
  watchHeartRate: true,
  openWatchApp: true,
  // Off until the lifter connects Health Connect; run, treadmill and tennis are added at once (decision 11).
  healthConnectImport: Object.freeze({ enabled: false, auto: ['run', 'treadmill', 'tennis'], walks: false }) as Settings['healthConnectImport'],
  // v3 stretching (§9, §10.4): the modified sleeper is opt-in; dominantHand / backhand stay unset until asked.
  stretchSleeper: false,
  guidedTicks: false,
}

/** The distance unit that goes with a weight unit: kg → km, lb → mi (§17 decision 8 recommends km). */
export const distanceUnitFor = (units: Units): DistanceUnit => (units === 'lb' ? 'mi' : 'km')

const isObj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === 'object' && !Array.isArray(v)
const bool = (v: unknown, fallback: boolean) => (typeof v === 'boolean' ? v : fallback)

/**
 * The stored settings row with every default filled in. Use it wherever a raw row is read
 * (`useSettings`, the timer sync), so every reader agrees with `getSettings`:
 *  - `distanceUnit` follows `units` (kg → km, lb → mi) while the row has none of its own;
 *  - a v3 key with a value of the wrong type (a hand-edited or newer backup) reads as its default;
 *  - `profile` is always a fresh object.
 */
export function withSettingsDefaults(row?: Partial<Settings> | null): Settings {
  const s: Settings = { ...DEFAULT_SETTINGS, ...row }
  const r: Partial<Record<keyof Settings, unknown>> = row ?? {}
  s.distanceUnit = r.distanceUnit === 'km' || r.distanceUnit === 'mi' ? r.distanceUnit : distanceUnitFor(s.units)
  s.treadmillSpeedUnit = r.treadmillSpeedUnit === 'kmh' || r.treadmillSpeedUnit === 'mph' ? r.treadmillSpeedUnit : DEFAULT_SETTINGS.treadmillSpeedUnit
  s.profile = isObj(r.profile) ? { ...r.profile } : {}
  s.askSessionEffort = bool(r.askSessionEffort, DEFAULT_SETTINGS.askSessionEffort)
  s.volumeFromWorkMap = bool(r.volumeFromWorkMap, DEFAULT_SETTINGS.volumeFromWorkMap)
  s.showReasoningSplits = bool(r.showReasoningSplits, DEFAULT_SETTINGS.showReasoningSplits)
  // V3-WORKOUT-UX §6.4: a row without screenAwake (Spotter 2.0, an older backup) keeps its v2
  // behaviour: keepScreenOn true → 'always', false → 'off'; no row at all → 'smart'.
  s.screenAwake = isScreenAwake(r.screenAwake)
    ? r.screenAwake
    : typeof r.keepScreenOn === 'boolean'
      ? r.keepScreenOn
        ? 'always'
        : 'off'
      : DEFAULT_SETTINGS.screenAwake
  s.keepScreenOn = s.screenAwake !== 'off'
  s.notificationStyle = r.notificationStyle === 'auto' || r.notificationStyle === 'card' || r.notificationStyle === 'live' ? r.notificationStyle : DEFAULT_SETTINGS.notificationStyle
  s.earbudChime = bool(r.earbudChime, DEFAULT_SETTINGS.earbudChime)
  s.debugForceLive = bool(r.debugForceLive, DEFAULT_SETTINGS.debugForceLive)
  s.garminRecord = bool(r.garminRecord, DEFAULT_SETTINGS.garminRecord)
  s.watchHeartRate = bool(r.watchHeartRate, DEFAULT_SETTINGS.watchHeartRate)
  s.openWatchApp = bool(r.openWatchApp, DEFAULT_SETTINGS.openWatchApp)
  s.healthConnectImport = healthConnectImportOf(r.healthConnectImport)
  s.stretchSleeper = bool(r.stretchSleeper, DEFAULT_SETTINGS.stretchSleeper)
  s.guidedTicks = bool(r.guidedTicks, DEFAULT_SETTINGS.guidedTicks)
  if (r.dominantHand !== 'right' && r.dominantHand !== 'left') delete s.dominantHand
  if (r.backhand !== 'one' && r.backhand !== 'two') delete s.backhand
  return s
}

/** A stored `healthConnectImport`, every field checked (an unknown type in `auto` is dropped); always a fresh object. */
function healthConnectImportOf(v: unknown): Settings['healthConnectImport'] {
  const d = DEFAULT_SETTINGS.healthConnectImport
  if (!isObj(v)) return { ...d, auto: [...d.auto] }
  const known = ACTIVITY_TYPES as readonly unknown[]
  return {
    enabled: bool(v.enabled, d.enabled),
    auto: Array.isArray(v.auto) ? [...new Set(v.auto.filter((x): x is ActivityTypeId => known.includes(x)))] : [...d.auto],
    walks: bool(v.walks, d.walks),
  }
}

const isScreenAwake = (v: unknown): v is Settings['screenAwake'] => v === 'smart' || v === 'always' || v === 'off'

export async function getSettings(d: FormaDB = db): Promise<Settings> {
  return withSettingsDefaults(await d.settings.get('app'))
}

/**
 * Merges `patch` into the stored settings. Defaults are written along (as in v2), except a derived
 * `distanceUnit`: it stays unstored until the lifter picks one, so it keeps following `units`.
 */
export async function updateSettings(patch: Partial<Omit<Settings, 'id'>>, d: FormaDB = db) {
  const stored = await d.settings.get('app')
  const current = withSettingsDefaults(stored)
  const next: Partial<Settings> = { ...current, ...patch, id: 'app' }
  if (stored?.distanceUnit == null && patch.distanceUnit == null) delete next.distanceUnit
  // keepScreenOn is screenAwake's v2 shadow (V3-WORKOUT-UX §6.4): a v2-style switch maps onto
  // screenAwake (on keeps a 'smart' choice), and the stored row always carries both.
  if (patch.screenAwake === undefined && typeof patch.keepScreenOn === 'boolean')
    next.screenAwake = patch.keepScreenOn ? (current.screenAwake === 'off' ? 'always' : current.screenAwake) : 'off'
  next.keepScreenOn = next.screenAwake !== 'off'
  await d.settings.put(next as Settings)
}

/* ───────────────────────── Programs ───────────────────────── */

export async function saveProgram(p: Program, d: FormaDB = db) {
  await d.programs.put({ ...p, updatedAt: Date.now() })
}

export async function createProgram(name: string, workouts: ProgramWorkout[] = [], d: FormaDB = db): Promise<Program> {
  const now = Date.now()
  const p: Program = { id: uid(), name, workouts, createdAt: now, updatedAt: now }
  await d.programs.put(p)
  return p
}

/**
 * A copy with new ids for the program, its workouts and slots. Its fixed training days point at
 * the copy's own workouts (same order), and it carries the plan history of those days
 * (`schedule.since:` / `schedule.changed:` meta rows), so the copy's week reads like the source's.
 */
export async function duplicateProgram(id: string, nameSuffix: string, d: FormaDB = db): Promise<Program | null> {
  return d.transaction('rw', d.programs, d.meta, async () => {
    const p = await d.programs.get(id)
    if (!p) return null
    const copy: Program = structuredClone(p)
    copy.id = uid()
    copy.name = `${p.name} ${nameSuffix}`.trim()
    copy.createdAt = copy.updatedAt = Date.now()
    const ids = new Map<string, string>()
    copy.workouts = copy.workouts.map((w) => {
      const wid = uid()
      ids.set(w.id, wid)
      return { ...w, id: wid, exercises: w.exercises.map((e) => ({ ...e, id: uid() })) }
    })
    const schedule = remapSchedule(copy.schedule, ids)
    if (schedule) copy.schedule = schedule
    await d.programs.put(copy)
    for (const key of [scheduleSinceKey, scheduleChangedKey]) {
      const row = await d.meta.get(key(id))
      if (row) await d.meta.put({ ...row, key: key(copy.id) })
    }
    return copy
  })
}

/**
 * Makes `programId` the active program. When that changes it, it also records since when
 * (`ACTIVE_PROGRAM_KEY`, features/schedule/history.ts) in the same transaction, so the Train tab
 * never judges a day before it against this program's fixed days. Joins the caller's transaction
 * (whose scope must include `settings` and `meta`). `null` (no active program) keeps the record.
 */
export async function activateProgram(programId: string | null, d: FormaDB = db): Promise<void> {
  await d.transaction('rw', d.settings, d.meta, async () => {
    if ((await getSettings(d)).activeProgramId === programId) return
    await updateSettings({ activeProgramId: programId }, d)
    if (programId) await setMeta<ActiveRecord>(ACTIVE_PROGRAM_KEY, { programId, since: Date.now() }, d)
  })
}

export async function deleteProgram(id: string, d: FormaDB = db) {
  await d.transaction('rw', d.programs, d.settings, d.meta, async () => {
    await d.programs.delete(id)
    await d.meta.bulkDelete([scheduleSinceKey(id), scheduleChangedKey(id)])
    const s = await getSettings(d)
    if (s.activeProgramId === id) {
      // An archived program is hidden everywhere: it never becomes the active one.
      const other = await d.programs
        .orderBy('updatedAt')
        .reverse()
        .filter((p) => !p.archived)
        .first()
      await activateProgram(other?.id ?? null, d)
    }
  })
}

/* ───────────────────────── Sessions ───────────────────────── */

export async function getActiveSession(d: FormaDB = db): Promise<Session | undefined> {
  return d.sessions.orderBy('startedAt').reverse().filter((s) => s.endedAt == null).first()
}

/**
 * Start a session from a program workout. Creates the session-exercise list
 * and one empty (not done) set row per planned set. Inputs stay empty — the UI
 * shows last time's numbers / the progression suggestion as placeholders.
 * The "already active?" check runs inside the write transaction, so a double
 * tap on "Start workout" can never create two active sessions.
 */
export async function startSession(
  args: { program?: Program | null; workout?: ProgramWorkout | null; title?: string },
  d: FormaDB = db,
): Promise<Session> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const existing = await getActiveSession(d)
    if (existing) return existing
    const now = Date.now()
    const exercises: SessionExercise[] = (args.workout?.exercises ?? []).map((slot) => ({
      id: uid(),
      exerciseId: slot.exerciseId,
      slotId: slot.id,
      repMin: slot.repMin,
      repMax: slot.repMax,
      restSec: slot.restSec,
      notes: slot.notes,
      supersetGroup: slot.supersetGroup ?? null,
    }))
    const session: Session = {
      id: uid(),
      programId: args.program?.id ?? null,
      workoutId: args.workout?.id ?? null,
      title: args.workout?.name ?? args.title ?? '',
      focus: args.workout?.focus,
      startedAt: now,
      endedAt: null,
      exercises,
    }
    const sets: WorkoutSet[] = []
    for (const [i, se] of exercises.entries()) {
      const slot = args.workout!.exercises[i]
      for (let k = 0; k < slot.sets; k++) sets.push(blankSet(session.id, se, k, now))
    }
    await d.sessions.put(session)
    await d.sets.bulkPut(sets)
    return session
  })
}

function blankSet(sessionId: string, se: SessionExercise, index: number, now = Date.now(), kind: SetKind = 'normal'): WorkoutSet {
  return {
    id: uid(),
    sessionId,
    sessionExerciseId: se.id,
    exerciseId: se.exerciseId,
    index,
    kind,
    weightKg: null,
    reps: null,
    rpe: null,
    done: false,
    completedAt: 0,
    createdAt: now,
  }
}

export async function getSessionSets(sessionId: string, d: FormaDB = db): Promise<WorkoutSet[]> {
  const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
  return sets.sort((a, b) => a.index - b.index)
}

export async function updateSession(id: string, patch: Partial<Omit<Session, 'id'>>, d: FormaDB = db) {
  await d.sessions.update(id, patch)
}

/** Append a set to a session exercise, copying the previous set's numbers. */
export async function addSet(sessionId: string, sessionExerciseId: string, kind: SetKind = 'normal', d: FormaDB = db) {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const se = session?.exercises.find((e) => e.id === sessionExerciseId)
    if (!session || !se) return null
    const siblings = (await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()).sort(
      (a, b) => a.index - b.index,
    )
    const last = siblings[siblings.length - 1]
    const s = blankSet(sessionId, se, siblings.length, Date.now(), kind)
    if (last) {
      s.weightKg = last.weightKg
      s.reps = last.reps
    }
    await d.sets.put(s)
    return s
  })
}

export async function updateSet(id: string, patch: Partial<Omit<WorkoutSet, 'id' | 'sessionId'>>, d: FormaDB = db) {
  await d.sets.update(id, patch)
}

/**
 * Tick / untick a set. When ticking with empty inputs, `fallback` (the
 * placeholder the user saw) is committed — one tap logs "same as shown".
 */
export async function toggleSetDone(
  id: string,
  fallback?: { weightKg: number | null; reps: number | null; durationSec?: number | null },
  d: FormaDB = db,
): Promise<WorkoutSet | undefined> {
  return d.transaction('rw', d.sets, async () => {
    const s = await d.sets.get(id)
    if (!s) return undefined
    if (s.done) {
      await d.sets.update(id, { done: false, completedAt: 0 })
      return { ...s, done: false, completedAt: 0 }
    }
    const patch: Partial<WorkoutSet> = {
      done: true,
      completedAt: Date.now(),
      weightKg: s.weightKg ?? fallback?.weightKg ?? null,
      reps: s.reps ?? fallback?.reps ?? null,
      durationSec: s.durationSec ?? fallback?.durationSec ?? null,
    }
    await d.sets.update(id, patch)
    return { ...s, ...patch }
  })
}

export async function removeSet(id: string, d: FormaDB = db) {
  await d.transaction('rw', d.sets, async () => {
    const s = await d.sets.get(id)
    if (!s) return
    await d.sets.delete(id)
    await reindex(s.sessionExerciseId, d)
  })
}

async function reindex(sessionExerciseId: string, d: FormaDB) {
  const rest = (await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()).sort(
    (a, b) => a.index - b.index,
  )
  await Promise.all(rest.map((r, i) => (r.index !== i ? d.sets.update(r.id, { index: i }) : null)))
}

/**
 * Add an exercise mid-workout. Rest: the user's own rest for that exercise
 * (exercise prefs) → the exercise's rest → Settings › default rest (for
 * exercises without a rest of their own, e.g. a custom exercise saved with 0).
 */
export async function addExerciseToSession(
  sessionId: string,
  ex: ExerciseDef,
  opts: { sets?: number; afterId?: string } = {},
  d: FormaDB = db,
) {
  return d.transaction('rw', [d.sessions, d.sets, d.exercisePrefs, d.settings], async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return null
    const prefs = await d.exercisePrefs.get(ex.id)
    const restSec = prefs?.restSec || ex.restSec || (await getSettings(d)).defaultRestSec
    const se: SessionExercise = {
      id: uid(),
      exerciseId: ex.id,
      slotId: null,
      repMin: ex.repRange[0],
      repMax: ex.repRange[1],
      restSec,
    }
    const list = [...session.exercises]
    const at = opts.afterId ? list.findIndex((e) => e.id === opts.afterId) + 1 : list.length
    list.splice(at <= 0 ? list.length : at, 0, se)
    await d.sessions.update(sessionId, { exercises: list })
    const n = opts.sets ?? 3
    await d.sets.bulkPut(Array.from({ length: n }, (_, k) => blankSet(sessionId, se, k)))
    return se
  })
}

/**
 * Swap the exercise of a session slot (e.g. the machine is taken). Logged
 * history is never re-labelled:
 *  - nothing ticked yet → the session exercise is re-pointed in place;
 *  - some sets ticked → those sets stay with the ORIGINAL exercise (same
 *    session exercise, same slotId) and only the unticked sets move to a new
 *    session exercise for `ex`, inserted right after it.
 * Unticked sets that move lose their drafts (numbers typed for the old
 * exercise), so ghosts come from the new exercise's own history.
 * Returns the session exercise that now holds `ex` (null if not found).
 */
export async function replaceSessionExercise(
  sessionId: string,
  sessionExerciseId: string,
  ex: Pick<ExerciseDef, 'id'>,
  d: FormaDB = db,
): Promise<SessionExercise | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const at = session ? session.exercises.findIndex((e) => e.id === sessionExerciseId) : -1
    if (!session || at < 0) return null
    const old = session.exercises[at]
    const sets = (await d.sets.where('sessionExerciseId').equals(sessionExerciseId).toArray()).sort(
      (a, b) => a.index - b.index,
    )
    const done = sets.filter((s) => s.done)
    const open = sets.filter((s) => !s.done)
    const clearDraft = { weightKg: null, reps: null, durationSec: null, rpe: null }

    if (!done.length) {
      const se: SessionExercise = { ...old, exerciseId: ex.id, slotId: null }
      const exercises = session.exercises.map((e, i) => (i === at ? se : e))
      await d.sessions.update(sessionId, { exercises })
      await Promise.all(open.map((s) => d.sets.update(s.id, { exerciseId: ex.id, ...clearDraft })))
      return se
    }

    // Split: the original keeps its logged sets; the rest move to a new session exercise.
    const se: SessionExercise = { ...old, id: uid(), exerciseId: ex.id, slotId: null }
    const exercises = [...session.exercises]
    exercises.splice(at + 1, 0, se)
    await d.sessions.update(sessionId, { exercises })
    await Promise.all([
      ...done.map((s, i) => (s.index !== i ? d.sets.update(s.id, { index: i }) : null)),
      ...open.map((s, i) =>
        d.sets.update(s.id, { sessionExerciseId: se.id, exerciseId: ex.id, index: i, ...clearDraft }),
      ),
    ])
    // Every set was ticked: the new exercise still gets one set to log.
    if (!open.length) await d.sets.put(blankSet(sessionId, se, 0))
    return se
  })
}

export async function removeSessionExercise(sessionId: string, sessionExerciseId: string, d: FormaDB = db) {
  await d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return
    await d.sessions.update(sessionId, { exercises: session.exercises.filter((e) => e.id !== sessionExerciseId) })
    await d.sets.where('sessionExerciseId').equals(sessionExerciseId).delete()
  })
}

export async function reorderSessionExercises(sessionId: string, orderedIds: string[], d: FormaDB = db) {
  const session = await d.sessions.get(sessionId)
  if (!session) return
  const byId = new Map(session.exercises.map((e) => [e.id, e]))
  const exercises = orderedIds.map((id) => byId.get(id)).filter(Boolean) as SessionExercise[]
  await d.sessions.update(sessionId, { exercises })
}

/* ───────────────────────── Focus menu: Replace and Later, with their undo (v3) ───────────────────────── */
// V3-WORKOUT-UX §3.8 / §6.2. Each returns the updated session; the focus controller rebuilds its
// plan from the live queries and pushes `start(plan, snapshot)` again, and keeps the inverse on its
// own undo stack (`planUndo`).

/** What `replaceSessionExerciseAt` changed, so `undoReplaceSessionExercise` can put it back. */
export interface ReplaceUndo {
  sessionId: string
  /** The session exercise that was replaced (it keeps its logged sets). */
  originalSeId: string
  /** The session exercise that holds the new exercise now (= originalSeId when nothing was logged). */
  seId: string
  /** The session's exercises before the replace. */
  exercises: SessionExercise[]
  /** The original session exercise's set rows before the replace. */
  sets: WorkoutSet[]
  /** The blank set the replace added (every set was already logged); removed on undo while open. */
  addedSetId: string | null
}

/**
 * Replace (focus menu): the remaining sets of the exercise at `exerciseIndex` switch to
 * `exerciseId`, with the same set count, rep range and rest; logged sets stay with the original
 * (see `replaceSessionExercise`, which this wraps). Null when there is nothing to replace (no such
 * exercise, or the same exercise).
 */
export async function replaceSessionExerciseAt(
  sessionId: string,
  exerciseIndex: number,
  exerciseId: string,
  d: FormaDB = db,
): Promise<{ session: Session; undo: ReplaceUndo } | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(sessionId)
    const old = session?.exercises[exerciseIndex]
    if (!session || !old || old.exerciseId === exerciseId) return null
    const before = await d.sets.where('sessionExerciseId').equals(old.id).toArray()
    const se = await replaceSessionExercise(sessionId, old.id, { id: exerciseId }, d)
    const after = await d.sessions.get(sessionId)
    if (!se || !after) return null
    const known = new Set(before.map((x) => x.id))
    const added = se.id !== old.id ? (await d.sets.where('sessionExerciseId').equals(se.id).toArray()).find((x) => !known.has(x.id)) : undefined
    return {
      session: after,
      undo: { sessionId, originalSeId: old.id, seId: se.id, exercises: structuredClone(session.exercises), sets: structuredClone(before), addedSetId: added?.id ?? null },
    }
  })
}

/**
 * Undoes `replaceSessionExerciseAt`: every set that was moved and is still not logged goes back to
 * the original exercise (its session exercise, index and typed values), the original session
 * exercise gets its exercise and program slot back, and the new one is removed unless sets were
 * logged on it since (those keep the exercise they were done with). Other changes made since
 * (exercises added or reordered) stay. Returns the updated session (null when it is gone).
 */
export async function undoReplaceSessionExercise(undo: ReplaceUndo, d: FormaDB = db): Promise<Session | null> {
  return d.transaction('rw', d.sessions, d.sets, async () => {
    const session = await d.sessions.get(undo.sessionId)
    const original = undo.exercises.find((e) => e.id === undo.originalSeId)
    if (!session || !original) return null
    const now = await d.sets.where('sessionId').equals(undo.sessionId).toArray()
    const byId = new Map(now.map((x) => [x.id, x]))
    const holder = session.exercises.find((e) => e.id === undo.seId)
    // Sets logged on the new exercise since the replace keep it, under their own session exercise.
    const loggedSince = now.filter((x) => x.sessionExerciseId === undo.seId && x.done && x.exerciseId !== original.exerciseId)
    let keep: SessionExercise | null = null
    if (holder && loggedSince.length) keep = undo.seId === undo.originalSeId ? { ...holder, id: uid() } : holder
    for (const b of undo.sets) {
      const cur = byId.get(b.id)
      if (!cur) continue
      if (cur.done && !b.done) continue // logged with the new exercise since: stays there
      await d.sets.update(b.id, {
        sessionExerciseId: b.sessionExerciseId,
        exerciseId: b.exerciseId,
        index: b.index,
        weightKg: b.weightKg ?? null,
        reps: b.reps ?? null,
        durationSec: b.durationSec ?? null,
        rpe: b.rpe ?? null,
      })
    }
    if (undo.addedSetId) {
      const added = byId.get(undo.addedSetId)
      if (added && !added.done) await d.sets.delete(added.id)
    }
    if (keep) for (const x of loggedSince) await d.sets.update(x.id, { sessionExerciseId: keep.id })
    const exercises: SessionExercise[] = []
    for (const e of session.exercises) {
      if (e.id === undo.originalSeId) {
        exercises.push(original)
        if (keep && keep.id !== e.id && undo.seId === undo.originalSeId) exercises.push(keep)
      } else if (e.id === undo.seId) {
        if (keep) exercises.push(keep)
      } else exercises.push(e)
    }
    await d.sessions.update(undo.sessionId, { exercises })
    await reindex(undo.originalSeId, d)
    if (keep) await reindex(keep.id, d)
    return { ...session, exercises }
  })
}

/** The consecutive superset block (same non-empty group, at least 2) around index `i`. */
function sessionBlock(exercises: readonly SessionExercise[], i: number): [number, number] {
  const g = exercises[i]?.supersetGroup
  if (!g) return [i, i]
  let lo = i
  let hi = i
  while (lo > 0 && exercises[lo - 1].supersetGroup === g) lo--
  while (hi < exercises.length - 1 && exercises[hi + 1].supersetGroup === g) hi++
  return hi > lo ? [lo, hi] : [i, i]
}

/**
 * Later (focus menu): the exercise at `exerciseIndex` (its whole superset block, so partners stay
 * together) moves to the end of the session, logged sets included. Returns the updated session and
 * the previous order for `restoreSessionExerciseOrder`; null when it already is last.
 */
export async function moveSessionExerciseToEnd(
  sessionId: string,
  exerciseIndex: number,
  d: FormaDB = db,
): Promise<{ session: Session; order: string[] } | null> {
  return d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session || !session.exercises[exerciseIndex]) return null
    const [lo, hi] = sessionBlock(session.exercises, exerciseIndex)
    if (hi === session.exercises.length - 1) return null
    const order = session.exercises.map((e) => e.id)
    const exercises = [...session.exercises.slice(0, lo), ...session.exercises.slice(hi + 1), ...session.exercises.slice(lo, hi + 1)]
    await d.sessions.update(sessionId, { exercises })
    return { session: { ...session, exercises }, order }
  })
}

/**
 * Puts the session's exercises back in `order` (the undo of Later). Exercises the order does not
 * know (added since) keep their relative order after the known ones; ids that are gone are ignored.
 */
export async function restoreSessionExerciseOrder(sessionId: string, order: readonly string[], d: FormaDB = db): Promise<Session | null> {
  return d.transaction('rw', d.sessions, async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return null
    const rank = new Map(order.map((id, i) => [id, i]))
    const known = session.exercises.filter((e) => rank.has(e.id)).sort((a, b) => rank.get(a.id)! - rank.get(b.id)!)
    const exercises = [...known, ...session.exercises.filter((e) => !rank.has(e.id))]
    await d.sessions.update(sessionId, { exercises })
    return { ...session, exercises }
  })
}

/** Finishing more than this long after the last ticked set counts as "left open". */
export const STALE_FINISH_MS = 30 * 60_000
/** A session left open ends this long after its last ticked set (cool-down, re-racking). */
export const STALE_FINISH_PAD_MS = 2 * 60_000

export interface FinishTime {
  /** The endedAt that `finishSession` will store. */
  endedAt: number
  /** True when the session was left open and endedAt was moved back to the last set. */
  adjusted: boolean
  /** completedAt of the last ticked set (null when nothing is ticked). */
  lastSetAt: number | null
}

/**
 * When a workout ends. Normally `now`; when the last ticked set is more than
 * 30 min old (the session was left open), the last set's time + 2 min so
 * duration, energy and "last done" are not inflated. The finish sheet can call
 * this with the live sets to tell the user before they confirm.
 */
export function finishTimeFor(
  sets: ReadonlyArray<Pick<WorkoutSet, 'done' | 'completedAt'>>,
  startedAt: number,
  now = Date.now(),
): FinishTime {
  let last = 0
  for (const s of sets) if (s.done && s.completedAt > last) last = s.completedAt
  if (!last) return { endedAt: now, adjusted: false, lastSetAt: null }
  if (now - last <= STALE_FINISH_MS) return { endedAt: now, adjusted: false, lastSetAt: last }
  return { endedAt: Math.max(startedAt, Math.min(now, last + STALE_FINISH_PAD_MS)), adjusted: true, lastSetAt: last }
}

export type FinishedSession = Session & {
  /** True when endedAt was moved back to the last set (see `finishTimeFor`). Not stored. */
  endedAtAdjusted: boolean
}

/**
 * Finish: drop sets that were never ticked, stamp endedAt (see
 * `finishTimeFor` for sessions left open), and remove exercises that ended
 * with no logged sets. Returns null (and deletes the session) when nothing at
 * all was logged.
 */
export async function finishSession(sessionId: string, d: FormaDB = db, now = Date.now()): Promise<FinishedSession | null> {
  return d.transaction('rw', [d.sessions, d.sets, d.meta, d.activities], async () => {
    const session = await d.sessions.get(sessionId)
    if (!session) return null
    await d.meta.delete(focusStateKey(sessionId))
    const sets = await d.sets.where('sessionId').equals(sessionId).toArray()
    const undone = sets.filter((s) => !s.done)
    await d.sets.bulkDelete(undone.map((s) => s.id))
    const kept = sets.filter((s) => s.done)
    if (!kept.length) {
      await d.sessions.delete(sessionId)
      // v3 (§6.5): an "Add cardio" warm-up outlives the empty workout, unlinked ("Keep").
      await unlinkSessionActivities(sessionId, d, now)
      return null
    }
    const withSets = new Set(kept.map((s) => s.sessionExerciseId))
    const exercises = session.exercises.filter((e) => withSets.has(e.id))
    for (const e of exercises) await reindex(e.id, d)
    const { endedAt, adjusted } = finishTimeFor(kept, session.startedAt, now)
    await d.sessions.update(sessionId, { endedAt, exercises })
    return { ...session, endedAt, exercises, endedAtAdjusted: adjusted }
  })
}

export async function discardSession(sessionId: string, d: FormaDB = db) {
  await d.transaction('rw', [d.sessions, d.sets, d.meta, d.activities], async () => {
    await d.sets.where('sessionId').equals(sessionId).delete()
    await d.sessions.delete(sessionId)
    await d.meta.delete(focusStateKey(sessionId))
    // v3 (§6.5): linked warm-ups are kept, unlinked, so no activity points to a missing workout.
    await unlinkSessionActivities(sessionId, d)
  })
}

/** Delete a finished session from history (with its sets). */
export const deleteSession = discardSession

/* ───────────────────────── History queries ───────────────────────── */

/** All DONE sets of an exercise, oldest → newest. */
export async function getExerciseSets(exerciseId: string, d: FormaDB = db): Promise<WorkoutSet[]> {
  return d.sets
    .where('[exerciseId+completedAt]')
    .between([exerciseId, 1], [exerciseId, Infinity])
    .toArray()
}

/**
 * The most recent finished-session sets of an exercise, excluding
 * `excludeSessionId` — powers the "previous" column. Returns newest-first
 * groups, up to `limit` sessions.
 */
export async function getRecentSessionsForExercise(
  exerciseId: string,
  excludeSessionId: string | null,
  limit = 3,
  d: FormaDB = db,
): Promise<Array<{ sessionId: string; completedAt: number; sets: WorkoutSet[] }>> {
  const groups: Array<{ sessionId: string; completedAt: number; sets: WorkoutSet[] }> = []
  const seen = new Map<string, WorkoutSet[]>()
  await d.sets
    .where('[exerciseId+completedAt]')
    .between([exerciseId, 1], [exerciseId, Infinity])
    .reverse()
    .until(() => seen.size > limit)
    .each((s) => {
      if (s.sessionId === excludeSessionId) return
      const arr = seen.get(s.sessionId)
      if (arr) arr.push(s)
      else seen.set(s.sessionId, [s])
    })
  for (const [sessionId, sets] of seen) {
    if (groups.length >= limit) break
    sets.sort((a, b) => a.index - b.index)
    groups.push({ sessionId, completedAt: Math.max(...sets.map((s) => s.completedAt)), sets })
  }
  return groups
}

export async function getFinishedSessions(d: FormaDB = db): Promise<Session[]> {
  const all = await d.sessions.orderBy('startedAt').reverse().toArray()
  return all.filter((s) => s.endedAt != null)
}

/* ───────────────────────── Bodyweight ───────────────────────── */

export async function logBodyweight(kg: number, day = dayKey(), d: FormaDB = db) {
  const existing = await d.bodyweights.where('day').equals(day).first()
  const entry: BodyweightEntry = { id: existing?.id ?? uid(), day, kg, createdAt: Date.now() }
  await d.bodyweights.put(entry)
  return entry
}

export async function deleteBodyweight(id: string, d: FormaDB = db) {
  await d.bodyweights.delete(id)
}

/** Latest bodyweight on or before `t` (for bodyweight-exercise volume). */
export async function bodyweightAt(t: number, d: FormaDB = db): Promise<number | null> {
  const all = await d.bodyweights.orderBy('day').toArray()
  const key = dayKey(t)
  let best: number | null = null
  for (const e of all) if (e.day <= key) best = e.kg
  return best ?? all[0]?.kg ?? null
}

/* ───────────────────────── Custom exercises ───────────────────────── */

export async function saveCustomExercise(ex: ExerciseDef, d: FormaDB = db) {
  await d.customExercises.put({ ...ex, custom: true })
}

/**
 * Hard delete. Only safe when no set references the exercise; prefer
 * `archiveCustomExercise` once it has history (names in old sessions must
 * keep resolving).
 */
export async function deleteCustomExercise(id: string, d: FormaDB = db) {
  await d.customExercises.delete(id)
}

/** True when any set (logged or planned) or program slot uses the exercise. */
export async function isExerciseInUse(id: string, d: FormaDB = db): Promise<boolean> {
  if ((await d.sets.where('exerciseId').equals(id).count()) > 0) return true
  const programs = await d.programs.toArray()
  return programs.some((p) => p.workouts.some((w) => w.exercises.some((e) => e.exerciseId === id)))
}

/**
 * Hide a custom exercise from pickers and the library (`useSelectableExercises`)
 * while keeping it for lookups, so history, records and programs still show
 * its name. Undo with `restoreCustomExercise`.
 */
export async function archiveCustomExercise(id: string, d: FormaDB = db) {
  await d.customExercises.update(id, { archived: true })
}

export async function restoreCustomExercise(id: string, d: FormaDB = db) {
  await d.customExercises.update(id, { archived: false })
}

/* ───────────────────────── Exercise prefs ───────────────────────── */

/**
 * Saves exercise prefs. A `setup` patch is mirrored into `exerciseMemos` (label → key), so the
 * v1 setup editor and the v2 memo UI always show the same notes.
 */
export async function saveExercisePrefs(exerciseId: string, patch: Partial<Omit<ExercisePrefs, 'exerciseId' | 'updatedAt'>>, d: FormaDB = db) {
  await d.transaction('rw', d.exercisePrefs, d.exerciseMemos, async () => {
    const now = Date.now()
    const current = await d.exercisePrefs.get(exerciseId)
    await d.exercisePrefs.put({ ...current, ...patch, exerciseId, updatedAt: now })
    if (patch.setup) {
      const items = cleanMemoItems(patch.setup.map((s) => ({ key: s.label, value: s.value })))
      if (items.length) await d.exerciseMemos.put({ exerciseId, items, updatedAt: now })
      else await d.exerciseMemos.delete(exerciseId)
    }
  })
}

/* ───────────────────────── Exercise memos (v2) ───────────────────────── */

/** Trims keys / values and drops rows where both are empty. */
export function cleanMemoItems(items: readonly ExerciseMemoItem[]): ExerciseMemoItem[] {
  return items.map((i) => ({ key: i.key.trim(), value: i.value.trim() })).filter((i) => i.key || i.value)
}

/** The lifter's memo for an exercise (undefined when there is none). */
export async function getExerciseMemo(exerciseId: string, d: FormaDB = db): Promise<ExerciseMemo | undefined> {
  return d.exerciseMemos.get(exerciseId)
}

/**
 * Replaces the memo items of an exercise (empty rows dropped; no rows = memo deleted). Mirrored
 * into the legacy `ExercisePrefs.setup` so the classic workout card shows the same notes.
 */
export async function setExerciseMemo(exerciseId: string, items: readonly ExerciseMemoItem[], d: FormaDB = db): Promise<ExerciseMemo | null> {
  return d.transaction('rw', d.exerciseMemos, d.exercisePrefs, async () => {
    const now = Date.now()
    const clean = cleanMemoItems(items)
    const prefs = await d.exercisePrefs.get(exerciseId)
    const setup = clean.map((i) => ({ label: i.key, value: i.value }))
    if (prefs || setup.length) await d.exercisePrefs.put({ ...prefs, exerciseId, setup, updatedAt: now })
    if (!clean.length) {
      await d.exerciseMemos.delete(exerciseId)
      return null
    }
    const memo: ExerciseMemo = { exerciseId, items: clean, updatedAt: now }
    await d.exerciseMemos.put(memo)
    return memo
  })
}

/* ───────────────────────── Meta (v2 key/value) ───────────────────────── */

/** Key of the persisted focus-mode state of a session (features/focus/machine.ts FocusState). */
export const focusStateKey = (sessionId: string) => `focus:${sessionId}`

export async function getMeta<T>(key: string, d: FormaDB = db): Promise<T | undefined> {
  const row = (await d.meta.get(key)) as MetaRow<T> | undefined
  return row?.value
}

export async function setMeta<T>(key: string, value: T, d: FormaDB = db): Promise<void> {
  await d.meta.put({ key, value, updatedAt: Date.now() })
}

export async function deleteMeta(key: string, d: FormaDB = db): Promise<void> {
  await d.meta.delete(key)
}

/* ───────────────────────── Backup ───────────────────────── */

/**
 * The backup file's format id. It keeps the app's former name on purpose: every backup saved
 * before the rename to Spotter carries it, and an older build (still installed somewhere) can
 * restore a new backup only while the id stays the same. Only the file NAME changed
 * (`spotter-backup-….json`, settings/backup.ts). Never shown to the user.
 */
export const BACKUP_FORMAT = 'forma-backup'
export const BACKUP_VERSION = 1

export interface Backup {
  format: typeof BACKUP_FORMAT
  version: number
  exportedAt: number
  data: {
    programs: Program[]
    sessions: Session[]
    sets: WorkoutSet[]
    bodyweights: BodyweightEntry[]
    customExercises: ExerciseDef[]
    settings: Settings[]
    exercisePrefs?: ExercisePrefs[]
    /** v2. Older backups lack it: import rebuilds memos from `exercisePrefs[].setup`. */
    exerciseMemos?: ExerciseMemo[]
    /**
     * v2. The Android rest-alert mode (Settings > Rest timer), which lives in localStorage
     * (timerPrefs.ts) and would otherwise reset after a reinstall. Optional: older backups lack
     * it (the device keeps its own mode) and older builds ignore it.
     */
    restAlertMode?: RestAlertMode
    /**
     * v3 (V3-SPEC §4.4). Optional: a file made before v3 has none of them, and an older build
     * ignores them (BACKUP_VERSION stays 1 so it can still restore the lifting data).
     */
    activities?: Activity[]
    /** v3: heart-rate series of sessions and activities (§17 decision 9: kept in backups). */
    heartRate?: HeartRateSeries[]
    /** v3: stretch routines (phase 4 fills the table). */
    routines?: StretchRoutine[]
    /**
     * 3.2: the weekly plan and the dates with their own list. Optional: a file made before 3.2 has
     * none (its routines carry their weekday slots, `days`, which the import moves into the plan),
     * and an older build ignores them.
     */
    weekPlan?: WeekPlanDay[]
    dayPlans?: DayPlan[]
  }
}

export async function exportBackup(d: FormaDB = db): Promise<Backup> {
  // One read transaction: a set logged while exporting can never land without its workout.
  const tables = [
    d.programs,
    d.sessions,
    d.sets,
    d.bodyweights,
    d.customExercises,
    d.settings,
    d.exercisePrefs,
    d.exerciseMemos,
    d.activities,
    d.heartRate,
    d.routines,
    d.weekPlan,
    d.dayPlans,
  ]
  const [programs, sessions, sets, bodyweights, customExercises, settings, exercisePrefs, exerciseMemos, activities, heartRate, routines, weekPlan, dayPlans] =
    await d.transaction('r', tables, () =>
      Promise.all([
        d.programs.toArray(),
        d.sessions.toArray(),
        d.sets.toArray(),
        d.bodyweights.toArray(),
        d.customExercises.toArray(),
        d.settings.toArray(),
        d.exercisePrefs.toArray(),
        d.exerciseMemos.toArray(),
        d.activities.toArray(),
        d.heartRate.filter((h) => !isPendingOwner(h.ownerId)).toArray(),
        d.routines.toArray(),
        d.weekPlan.toArray(),
        d.dayPlans.toArray(),
      ]),
    )
  return {
    format: BACKUP_FORMAT,
    version: BACKUP_VERSION,
    exportedAt: Date.now(),
    data: {
      programs,
      sessions,
      sets,
      bodyweights,
      customExercises,
      settings,
      exercisePrefs,
      exerciseMemos,
      restAlertMode: useTimerPrefs.getState().alertMode,
      activities,
      heartRate,
      routines,
      weekPlan,
      dayPlans,
    },
  }
}

export class BackupError extends Error {}

/**
 * A validated backup, ready to import, and what was left out of it or repaired. The v3 counts
 * (`V3Repairs`: duplicate activities, cleared links, dropped heart-rate series) are 0 for every
 * clean file and every v2 file.
 */
export interface CheckedBackup extends V3Repairs {
  backup: Backup
  /** Sets whose workout (or whose exercise in that workout) is not in the file; not imported. */
  droppedSets: number
}

/**
 * Validates a parsed backup file. Throws BackupError('format' | 'version' | 'shape') when it
 * cannot be imported; drops sets that belong to no workout in the file, and makes the v3 repairs
 * (duplicate `externalKey`s, orphan links and series; see backupShape.ts).
 */
export function checkBackup(raw: unknown): CheckedBackup {
  const b = raw as Backup
  if (!b || typeof b !== 'object' || b.format !== BACKUP_FORMAT) throw new BackupError('format')
  if (typeof b.version !== 'number' || b.version > BACKUP_VERSION) throw new BackupError('version')
  const d = b.data
  const arrays = ['programs', 'sessions', 'sets', 'bodyweights', 'customExercises', 'settings'] as const
  if (!d || arrays.some((k) => !Array.isArray(d[k]))) throw new BackupError('shape')
  if (!backupShapeOk(d)) throw new BackupError('shape')
  const { data: withoutOrphans, dropped } = dropOrphanSets(d)
  const { data, repairs } = cleanV3Data(withoutOrphans)
  return { backup: data === d ? b : { ...b, data }, droppedSets: dropped.length, ...repairs }
}

/** `checkBackup` without the count: the backup exactly as it will be imported. */
export function validateBackup(raw: unknown): Backup {
  return checkBackup(raw).backup
}

/**
 * Replace ALL local data with the backup (atomic). Sets that belong to no workout are left out.
 * v3: activities, heart rate and routines are replaced too (a file made before v3 empties them;
 * `importImpact` counts what that removes, for the confirmation), and the device state that must
 * follow the restore is reset in the same transaction: the Health Connect cursor (`import.hc`,
 * `cursorAfterRestore`) and the pauses of a live activity the file does not hold.
 */
export async function importBackup(raw: unknown, d: FormaDB = db) {
  const b = validateBackup(raw)
  const replaced = [
    d.programs,
    d.sessions,
    d.sets,
    d.bodyweights,
    d.customExercises,
    d.settings,
    d.exercisePrefs,
    d.exerciseMemos,
    d.activities,
    d.heartRate,
    d.routines,
    d.weekPlan,
    d.dayPlans,
  ]
  await d.transaction('rw', [...replaced, d.meta], async () => {
    await Promise.all(replaced.map((t) => t.clear()))
    // The focus cursor belongs to the replaced live session; migration flags stay.
    await d.meta.where('key').startsWith(focusStateKey('')).delete()
    // A live activity's pauses stay only when the file holds that same live activity.
    const liveKeys = new Set((b.data.activities ?? []).filter((a) => a.endedAt == null).map((a) => activityLiveKey(a.id)))
    await d.meta
      .where('key')
      .startsWith(activityLiveKey(''))
      .filter((r) => !liveKeys.has(r.key))
      .delete()
    // A backup made before v2 (no exerciseMemos key) never went through the v2 data migration
    // (db.ts upgrade), so apply it here: face-pull slots -> cable reverse fly (memos: below).
    const preV2 = b.data.exerciseMemos === undefined
    await d.programs.bulkPut(preV2 ? b.data.programs.map((p) => reverseFlyProgram(p) ?? p) : b.data.programs)
    await d.sessions.bulkPut(b.data.sessions)
    await d.sets.bulkPut(b.data.sets)
    await d.bodyweights.bulkPut(b.data.bodyweights)
    await d.customExercises.bulkPut(b.data.customExercises)
    await d.settings.bulkPut(b.data.settings)
    await d.exercisePrefs.bulkPut(b.data.exercisePrefs ?? [])
    await d.exerciseMemos.bulkPut(b.data.exerciseMemos ?? memosFromPrefs(b.data.exercisePrefs ?? []))
    await d.activities.bulkPut(b.data.activities ?? [])
    await d.heartRate.bulkPut(b.data.heartRate ?? [])
    // 3.2: a file made before the weekly plan carries the routines' weekday slots: they move into
    // the plan, exactly as the v4 upgrade moves them (core/migrations.ts).
    const routines = b.data.routines ?? []
    const before32 = b.data.weekPlan === undefined
    await d.routines.bulkPut(before32 ? routines.map(withoutDays) : routines)
    await d.weekPlan.bulkPut(before32 ? planFromRoutines(routines, uid, Date.now()) : (b.data.weekPlan ?? []))
    await d.dayPlans.bulkPut(b.data.dayPlans ?? [])
    const cursor = cursorAfterRestore(await getMeta<Partial<HcImportCursor>>(IMPORT_HC_KEY, d), b.data.activities ?? [])
    if (cursor) await setMeta<HcImportCursor>(IMPORT_HC_KEY, cursor, d)
  })
  // After the data is in. Missing (older backup) or unknown (a newer build's mode): keep the device's.
  const mode = b.data.restAlertMode
  if (isRestAlertMode(mode)) useTimerPrefs.getState().setAlertMode(mode)
}

/** What replacing this phone's data with a backup removes (V3-SPEC §10.1 row 16). */
export interface ImportImpact {
  /**
   * Activities on this phone that the file does not hold (by id, or by an import key) and the
   * restore deletes. A file made before v3 removes them all.
   */
  activitiesRemoved: number
  /** True when one of them is the live (running) activity. */
  liveActivityRemoved: boolean
  /** Heart-rate series on this phone that the file does not hold. */
  heartRateRemoved: number
  /** Stretch routines on this phone that the file does not hold (bundled ones are seeded again). */
  routinesRemoved: number
}

/** Counts what `importBackup(b)` would remove from this phone. Read-only. */
export async function importImpact(b: Backup, d: FormaDB = db): Promise<ImportImpact> {
  const [activities, heartRate, routines] = await d.transaction('r', [d.activities, d.heartRate, d.routines], () =>
    Promise.all([d.activities.toArray(), d.heartRate.filter((h) => !isPendingOwner(h.ownerId)).toArray(), d.routines.toArray()]),
  )
  const file = b.data
  const ids = new Set((file.activities ?? []).map((a) => a.id))
  const keys = new Set<string>()
  for (const a of file.activities ?? []) for (const k of [a.externalKey, ...(a.importKeys ?? [])]) if (k) keys.add(k)
  const gone = activities.filter((a) => !ids.has(a.id) && !(a.externalKey && keys.has(a.externalKey)))
  const series = new Set((file.heartRate ?? []).map((h) => `${h.ownerId}|${h.segment}`))
  const routineIds = new Set((file.routines ?? []).map((r) => r.id))
  return {
    activitiesRemoved: gone.length,
    liveActivityRemoved: gone.some((a) => a.endedAt == null),
    heartRateRemoved: heartRate.filter((h) => !series.has(`${h.ownerId}|${h.segment}`)).length,
    routinesRemoved: routines.filter((r) => !routineIds.has(r.id)).length,
  }
}

/** Memos rebuilt from v1 setup memory (backups made before v2). */
function memosFromPrefs(prefs: readonly ExercisePrefs[]): ExerciseMemo[] {
  const out: ExerciseMemo[] = []
  for (const p of prefs) {
    const items = cleanMemoItems((p.setup ?? []).map((s) => ({ key: String(s.label ?? ''), value: String(s.value ?? '') })))
    if (items.length) out.push({ exerciseId: p.exerciseId, items, updatedAt: p.updatedAt || Date.now() })
  }
  return out
}
