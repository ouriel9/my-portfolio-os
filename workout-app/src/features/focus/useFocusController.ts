/**
 * The focus-mode controller (docs/V2-CONTRACTS.md §5–6): live session + sets + exercise history
 * → ghosts (exactly the classic logger's) → plan → state (restored from meta, reconciled with the
 * classic view) → reducer → effects in order → persisted → pushed to the native session bridge.
 *
 *   const c = useFocusController(session)
 *   c.tap()                       // the big button (guarded against double taps)
 *   c.dispatch({ type: 'SKIP_SET' })
 *
 * Writes are optimistic: every DB effect is laid over the live sets as an override until the
 * live query shows it, so a plan rebuilt mid-write never "unticks" a set (or re-ticks an undone
 * one). Effects run strictly in order on one queue; the state is persisted (coalesced) after
 * every change; native commands queued while JS was paused are drained on open, on resume and on
 * every bridge 'event'.
 */
import { createElement, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { navigate as hashNavigate } from 'wouter/use-hash-location'
import { useProgram, useSessionSets } from '@/app/hooks'
import { liveWorkoutRoute, routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { startOfWeek } from '@/core/dates'
import type { SessionSets } from '@/core/progression'
import {
  discardSession,
  finishSession,
  focusStateKey,
  getExerciseSets,
  getMeta,
  getRecentSessionsForExercise,
  moveSessionExerciseToEnd,
  replaceSessionExerciseAt,
  restoreSessionExerciseOrder,
  setMeta,
  undoReplaceSessionExercise,
  updateSet,
} from '@/core/repo'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef, ExerciseMemo, ExerciseMemoItem, ExercisePrefs, Session, SessionExercise, WorkoutSet } from '@/core/types'
import { watchFieldCodes } from '@/core/watchFields'
import { useExerciseLookup } from '@/data/library'
import { adjustRest, skipRest, startRest, updateRestMeta, type RestMeta } from '@/features/timer/api'
import { restDisplayBits } from '@/features/timer/restDisplay'
import { useTimer } from '@/features/timer/timerStore'
import { LoadText } from '@/features/workout/components/LoadText'
import type { PRNotice } from '@/features/workout/components/PRBanner'
import { restoreSession } from '@/features/workout/data'
import { prsForLiveSet } from '@/features/workout/logic'
import { INTL_LOCALE, useLocale } from '@/i18n'
import { heavy, success } from '@/native/haptics'
import { getWorkoutSession, type RestoredSession } from '@/native/workoutSession'
import { playRecordChime } from '@/features/timer/cue'
import { queueEffortAsk } from '@/features/workout/effortAsk'
import { reportLiveCard } from './liveCard'
import { toast, toastError, toastUndo } from '@/ui/Toaster'
import {
  addOverride,
  applyOverrides,
  createDrainer,
  createTapGuard,
  createVisibleGuard,
  exerciseGhosts,
  followLoggedValues,
  followOutsideLogs,
  followSwap,
  dropOverrides,
  followTargets,
  inFlightLogs,
  isPartialSnapshot,
  ackSeq,
  logAction,
  startAction,
  nativePush,
  nextUndo,
  pendingSaveEvents,
  pushPlanUndo,
  type PlanUndoEntry,
  overrideOf,
  restMetaFor,
  restoreFocusState,
  restoreRestTimer,
  runEffects,
  savedStateOf,
  settleOverrides,
  slotTargets,
  timerDrift,
  transitionOf,
  type NativePushed,
  type SetOverride,
  type TimerSnapshot,
  type Transition,
} from './controller'
import { getTemplate } from '@/data/stretchTemplates'
import {
  autoDue,
  buildPlan,
  focusReducer,
  isQuietRest,
  type FocusEffect,
  type FocusEvent,
  type FocusPlan,
  type FocusState,
  type FocusUndoEntry,
  type FocusValues,
} from './machine'
import { toSessionPlan, toSnapshot, weekNumber, type SnapshotExtras } from './sessionPlan'
import { lastTimeMoment } from './view'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { markLeaving } from './leaving'
import { focusStrings } from './strings'

type DistributiveOmit<T, K extends keyof never> = T extends unknown ? Omit<T, K> : never
export type FocusAction = DistributiveOmit<FocusEvent, 'at'>

/** Everything the screens need about one exercise of the plan (same index as plan.exercises). */
export interface ExerciseInfo {
  se: SessionExercise
  ex: ExerciseDef
  previous: Map<string, WorkoutSet | undefined>
  /** Weight step for steppers, kg (the classic keypad's). */
  stepKg: number
  /** Last finished sessions of this exercise, newest first (up to 3). */
  recent: SessionSets[]
  prefs: ExercisePrefs | undefined
}

export interface UndoChipState {
  id: number
  /** What the step did; null for a step from before this screen opened (a reload, back from the full log). */
  transition: Transition | null
  /** The undo entry it names (a later cut of the history makes the text generic). */
  entry: FocusUndoEntry | null
  /** v3: a plan change (Replace, Later) the undo button undoes (§3.8). */
  plan?: PlanUndoEntry['kind']
}

export interface FocusController {
  ready: boolean
  plan: FocusPlan | null
  state: FocusState | null
  info: ExerciseInfo[]
  /** Live sets with in-flight writes applied. */
  sets: WorkoutSet[]
  dispatch: (action: FocusAction) => void
  /** Runs one event at its own time (phase 4: RESUME at the pause for "jump to now", PAUSE at the hide). */
  send: (event: FocusEvent) => void
  /** The big button: TAP, ignored within 350 ms of the last accepted tap (double taps). */
  tap: () => boolean
  /**
   * v3 (V3-WORKOUT-UX §2.5, §3.9): the one-action button. LOG of the set on screen (its id, source
   * 'app'), ignored within 500 ms of the page becoming visible and within 350 ms of the last tap.
   * False = ignored (or nothing to log).
   */
  log: () => boolean
  /**
   * 3.0.1 (V3-WORKOUT-UX §2.5): the big button outside a set. TAP of the set on screen (its id,
   * source 'app'): the rest ends and the set's clock starts. Ignored like `log`, and by the machine
   * within START_GUARD_MS of a log. True = the set started.
   */
  start: () => boolean
  /**
   * The tap guard alone (consumes the window): for a big-button press the screen handles itself
   * (finish workout, the weight prompt) before dispatching. False = ignore this press.
   */
  acceptTap: () => boolean
  undoChip: UndoChipState | null
  dismissUndo: () => void
  prNotice: PRNotice | null
  dismissPr: () => void
  /** Details / quick entry: change a set's values (routes the cursor's own values through the reducer). */
  editSet: (setId: string, values: Partial<FocusValues>) => void
  /**
   * v3 (§3.8): the undo button. Undoes the newest step of the machine or of the plan (Replace,
   * Later), by time.
   */
  undo: () => void
  /** What the undo button would undo: a machine step, a plan change, or nothing. */
  canUndo: boolean
  /** v3: replace the exercise at `exerciseIndex` for its remaining sets (undoable). False = nothing changed. */
  replaceExercise: (exerciseIndex: number, exerciseId: string) => Promise<boolean>
  /** The exercise the slot held before an earlier replace in this session (the "Back to …" row), if any. */
  replacedFrom: (exerciseIndex: number) => string | null
  /** v3: Later: the exercise (its superset block) moves to the end and the next one starts (undoable). */
  later: (exerciseIndex: number) => Promise<boolean>
  /** v3: sets of this session that are records (§3.6), by set id. */
  prSets: ReadonlySet<string>
  /** v3: what the snapshot carries about the logged set beyond the machine (record, more than last time). */
  extras: SnapshotExtras | undefined
  /** v3: this workout's number in its week (DONE), null when unknown. */
  weekNo: number | null
  /** v3: station memo items per exerciseId (the station card). */
  memos: ReadonlyMap<string, readonly ExerciseMemoItem[]>
  discard: () => Promise<void>
  /**
   * v3 (d): FINISH, and once the session is saved run `next` instead of opening the summary (the
   * cool-down offer starts its stretch session from the lifting done view). Not saved: as FINISH.
   */
  finishThen: (next: (sessionId: string) => void | Promise<void>) => void
  /** Called before the screen navigates away for good (finish / discard): no redirect to Train. */
  leaving: boolean
}

const noop = () => undefined

/**
 * Sets with a logSet write queued but not landed yet, across controller instances: focus mode
 * and the headless controller (FocusNativeSync) take over from each other on a route change,
 * and the one that restores must not read a log still on its way as an untick.
 */
const pendingLogs = new Map<string, number>()
const pendingLogIds = (also?: Iterable<string>) => new Set([...pendingLogs.keys(), ...(also ?? [])])
const EMPTY_SETS: WorkoutSet[] = []
const EMPTY_RECENT: SessionSets[] = []

const timerSnap = (s: ReturnType<typeof useTimer.getState>): TimerSnapshot => ({
  endsAt: s.endsAt,
  pausedLeftSec: s.pausedLeftSec,
  finishedAt: s.finishedAt,
  startedAt: s.startedAt,
  meta: s.meta,
})

export function useFocusController(session: Session): FocusController {
  const settings = useSettings()
  const locale = useLocale()
  const units = settings.units
  const lookup = useExerciseLookup()
  const program = useProgram(session.programId ?? null)
  const liveSets = useSessionSets(session.id)
  const bridge = getWorkoutSession()

  const idsKey = useMemo(() => [...new Set(session.exercises.map((e) => e.exerciseId))].sort().join('|'), [session.exercises])
  const recentMap = useLiveQuery(async () => {
    const out: Record<string, SessionSets[]> = {}
    for (const id of idsKey ? idsKey.split('|') : []) out[id] = await getRecentSessionsForExercise(id, session.id, 3)
    return out
  }, [idsKey, session.id])
  const prefsRows = useLiveQuery(async () => (idsKey ? db.exercisePrefs.bulkGet(idsKey.split('|')) : []), [idsKey])
  const prefsMap = useMemo(
    () => new Map((prefsRows ?? []).filter((r): r is ExercisePrefs => !!r).map((r) => [r.exerciseId, r])),
    [prefsRows],
  )
  // v3 (V3-CONTRACTS §11.2): the station memos and this workout's number in its week, for the card
  // and the watch. Both queries resolve to "none" on a failure, so the native push never waits forever.
  const memoRows = useLiveQuery(async () => {
    try {
      return idsKey ? await db.exerciseMemos.bulkGet(idsKey.split('|')) : []
    } catch {
      return []
    }
  }, [idsKey])
  const memos = useMemo(
    () => new Map<string, ExerciseMemoItem[]>((memoRows ?? []).filter((r): r is ExerciseMemo => !!r).map((r) => [r.exerciseId, r.items])),
    [memoRows],
  )
  const weekFirstDay = weekStartFor(locale, settings.weekStartsOn)
  const weekNo = useLiveQuery(async () => {
    try {
      const from = startOfWeek(session.startedAt, weekFirstDay)
      const rows = await db.sessions.where('startedAt').between(from, session.startedAt, true, true).toArray()
      return weekNumber(session.startedAt, from, rows, session.id)
    } catch {
      return null
    }
  }, [session.id, session.startedAt, weekFirstDay])

  // Phase 4 (V3-CONTRACTS §14.1): a guide-only routine (T1: `record === false`) never records on
  // the watch, so Garmin's own activity can start right after it.
  const routineRecord = useLiveQuery(async () => {
    if (session.kind !== 'stretch') return true
    try {
      const r = session.routineId ? await db.routines.get(session.routineId) : undefined
      return (r?.record ?? (session.templateId ? getTemplate(session.templateId)?.record : undefined)) !== false
    } catch {
      return true
    }
  }, [session.kind, session.routineId, session.templateId])

  // The persisted state, read once per session.
  const [saved, setSaved] = useState<{ value: unknown } | undefined>(undefined)
  useEffect(() => {
    let alive = true
    getMeta<FocusState>(focusStateKey(session.id))
      .then((value) => alive && setSaved({ value }))
      .catch(() => alive && setSaved({ value: undefined }))
    return () => {
      alive = false
    }
  }, [session.id])

  // v3 (§4.12): what native holds after a process restart or a native save, read once before the
  // first push (a pending save is replayed and finished instead of started again).
  const [nativeHeld, setHeld] = useState<{ value: RestoredSession | null } | undefined>(() => (bridge.available ? undefined : { value: null }))
  useEffect(() => {
    if (!bridge.available) return
    let alive = true
    bridge
      .restore()
      .then((value) => alive && setHeld({ value }))
      .catch(() => alive && setHeld({ value: null }))
    return () => {
      alive = false
    }
  }, [bridge, session.id])
  /** Set while a pending native save is being finished: no navigation, an effort question later. */
  const autoFinishRef = useRef<RestoredSession | null>(null)

  /* ── optimistic overrides ── */
  const [overrides, setOverrides] = useState<ReadonlyMap<string, SetOverride>>(() => new Map())
  const overridesRef = useRef(overrides)
  overridesRef.current = overrides
  useEffect(() => {
    if (liveSets) setOverrides((o) => settleOverrides(liveSets, o))
  }, [liveSets])
  const sets = useMemo(() => applyOverrides(liveSets ?? EMPTY_SETS, overrides), [liveSets, overrides])
  const setsRef = useRef(sets)
  setsRef.current = sets

  /* ── ghosts + plan ── */
  const loaded = liveSets !== undefined && recentMap !== undefined && prefsRows !== undefined && program !== undefined
  const targets = useMemo(() => slotTargets(program, session), [program, session])

  // A write that changes the session and its sets together (swap, remove) reaches the two live
  // queries one after the other. A set filed under an exercise the session does not list (yet, or
  // any more) marks that in-between snapshot: the last plan stands for it (a few snapshots at
  // most), or reconcile would move the cursor off a set that only seems gone.
  const lastDerived = useRef<{ plan: FocusPlan; info: ExerciseInfo[] } | null>(null)
  const held = useRef(0)
  const derived = useMemo(() => {
    if (!loaded) return null
    if (lastDerived.current && held.current < 3 && isPartialSnapshot(session.exercises, sets)) {
      held.current++
      return lastDerived.current
    }
    held.current = 0
    const bySe = new Map<string, WorkoutSet[]>()
    for (const e of session.exercises) bySe.set(e.id, [])
    for (const s of sets) bySe.get(s.sessionExerciseId)?.push(s)
    const ghosts = new Map<string, FocusValues>()
    const info: ExerciseInfo[] = []
    for (const se of session.exercises) {
      const ex = lookup(se.exerciseId)
      const recent = recentMap?.[se.exerciseId] ?? EMPTY_RECENT
      const prefs = prefsMap.get(se.exerciseId)
      const g = exerciseGhosts({
        se,
        ex,
        sets: bySe.get(se.id) ?? [],
        recent,
        ownIncrementKg: prefs?.incrementKg,
        targetKg: targets.get(se.id),
        units,
        barKg: settings.barKg,
      })
      for (const [id, v] of g.ghosts) ghosts.set(id, v)
      info.push({ se, ex, previous: g.previous, stepKg: g.stepKg, recent, prefs })
    }
    const plan = buildPlan({
      session,
      sets,
      exercise: (id) => {
        const ex = lookup(id)
        // v3 (d): a stretch item's per-side flag and hold (PNF push, cue offsets).
        return { name: ex.name, logType: ex.logType, perHand: ex.perHand, perSide: ex.perSide, hold: ex.hold }
      },
      ghosts,
    })
    lastDerived.current = { plan, info }
    return lastDerived.current
  }, [loaded, session, sets, lookup, recentMap, prefsMap, targets, units, settings.barKg])
  const plan = derived?.plan ?? null
  const info = derived?.info ?? []

  /* ── state ── */
  const [state, setState] = useState<FocusState | null>(null)
  const stateRef = useRef<FocusState | null>(null)
  const planRef = useRef<FocusPlan | null>(null)
  const prevPlanRef = useRef<FocusPlan | null>(null)
  planRef.current = plan
  const sessionRef = useRef(session)
  sessionRef.current = session
  const liveSetsRef = useRef(liveSets)
  liveSetsRef.current = liveSets
  const settingsRef = useRef(settings)
  settingsRef.current = settings
  const localeRef = useRef(locale)
  localeRef.current = locale
  const lookupRef = useRef(lookup)
  lookupRef.current = lookup

  const finishedRef = useRef(false)
  const [leaving, setLeaving] = useState(false)
  /** finishThen: what runs after a successful save instead of the summary. */
  const afterFinishRef = useRef<((sessionId: string) => void | Promise<void>) | null>(null)

  /* ── persistence (coalesced: only the newest state is written) ── */
  const persistTarget = useRef<FocusState | null>(null)
  const persistLoop = useRef<Promise<void> | null>(null)
  const persist = useCallback((s: FocusState) => {
    persistTarget.current = s
    if (persistLoop.current) return
    persistLoop.current = (async () => {
      while (persistTarget.current) {
        const v = persistTarget.current
        persistTarget.current = null
        if (finishedRef.current) break
        // Only while the workout is still open: a finish / discard (here, in the full log or by a
        // headless sync) deletes the row, and a late write must not bring it back.
        await db
          .transaction('rw', db.sessions, db.meta, async () => {
            const live = await db.sessions.get(v.sessionId)
            if (live && live.endedAt == null) await setMeta(focusStateKey(v.sessionId), v)
          })
          .catch(noop)
      }
      persistTarget.current = null
      persistLoop.current = null
    })()
  }, [])
  const persistIdle = () => persistLoop.current ?? Promise.resolve()

  const commit = useCallback(
    (s: FocusState) => {
      stateRef.current = s
      setState(s)
      persist(s)
    },
    [persist],
  )

  /* ── rest timer (features/timer: dock, sound, vibration, native rest alarm) ── */
  const applyingTimer = useRef(false)
  const alignTimer = useCallback((endsAt: number, meta: RestMeta) => {
    const s = useTimer.getState()
    const left = (endsAt - Date.now()) / 1000
    applyingTimer.current = true
    try {
      if (left <= 0.5) {
        if (s.endsAt != null || s.pausedLeftSec != null) skipRest()
        return
      }
      if (s.endsAt != null && s.meta?.sessionId === meta.sessionId && s.meta?.fromSetId === meta.fromSetId) {
        // The same rest (±30, undo): move its end, keep its total for the ring.
        if (Math.abs(endsAt - s.endsAt) > 50) adjustRest((endsAt - s.endsAt) / 1000)
        updateRestMeta(meta)
      } else {
        startRest(Math.ceil(left), meta)
        const t = useTimer.getState().endsAt
        if (t != null && Math.abs(t - endsAt) > 50) adjustRest((endsAt - t) / 1000)
      }
    } finally {
      applyingTimer.current = false
    }
  }, [])
  const stopTimer = useCallback(() => {
    const s = useTimer.getState()
    if (s.endsAt == null && s.pausedLeftSec == null) return
    applyingTimer.current = true
    try {
      skipRest()
    } finally {
      applyingTimer.current = false
    }
  }, [])

  /* ── records (§3.6: the app's rules, on plausible or confirmed values only) ── */
  const [prNotice, setPrNotice] = useState<PRNotice | null>(null)
  const dismissPr = useCallback(() => setPrNotice(null), [])
  const [prSets, setPrSets] = useState<ReadonlySet<string>>(() => new Set())
  const prSetsRef = useRef(prSets)
  prSetsRef.current = prSets
  const checkPr = useCallback(async (setId: string) => {
    const s = (liveSetsRef.current ?? []).find((x) => x.id === setId)
    if (!s) return
    const ex = lookupRef.current(s.exerciseId)
    const all = await getExerciseSets(s.exerciseId)
    const done = all.find((x) => x.id === setId)
    const had = prSetsRef.current.has(setId)
    const drop = () => {
      if (!had) return
      const next = new Set(prSetsRef.current)
      next.delete(setId)
      prSetsRef.current = next
      setPrSets(next)
    }
    if (!done?.done) return drop()
    const sid = sessionRef.current.id
    const kinds = prsForLiveSet(
      done,
      all.filter((x) => x.sessionId !== sid),
      all.filter((x) => x.sessionId === sid),
      traitsOf(ex),
    )
    // A correction can also take a record back (725 → 72.5).
    if (!kinds.includes('weight') && !kinds.includes('e1rm')) return drop()
    if (had) return
    const next = new Set(prSetsRef.current)
    next.add(setId)
    prSetsRef.current = next
    setPrSets(next)
    // Heavy, then success 150 ms later, and the two-note chime (§3.5), per the rest settings.
    const st = settingsRef.current
    if (st.restVibration) {
      heavy()
      setTimeout(success, 150)
    }
    if (st.restSound) playRecordChime()
    const name = ex.name[localeRef.current] || ex.name.en
    setPrNotice({
      id: Date.now(),
      value: createElement(LoadText, { kg: done.weightKg, reps: done.reps, logType: ex.logType }),
      text: `${done.weightKg ?? 0} × ${done.reps ?? 0}`,
      exercise: name,
    })
  }, [])

  /* ── finish / discard ── */
  const snapshotForUndo = () => ({ session: structuredClone(sessionRef.current), sets: structuredClone(liveSetsRef.current ?? []) })
  const restoreLater = (snap: { session: Session; sets: WorkoutSet[] }) => async () => {
    const ok = await restoreSession(snap.session, snap.sets)
    if (ok) hashNavigate(liveWorkoutRoute(settingsRef.current.defaultStartMode))
    else toastError(focusStrings[localeRef.current].restoreBlocked)
  }

  const finishWorkout = useCallback(async () => {
    if (finishedRef.current) return
    const auto = autoFinishRef.current
    const snap = snapshotForUndo()
    if (!auto) {
      markLeaving()
      setLeaving(true)
    }
    await persistIdle()
    finishedRef.current = true
    const res = await finishSession(sessionRef.current.id)
    stopTimer()
    // v3: acknowledges every command applied, and tells the watch the session was saved.
    const seq = auto ? ackSeq(stateRef.current ?? { nativeSeq: 0 }, auto) : (stateRef.current?.nativeSeq ?? 0)
    void bridge.stop({ reason: 'save', nativeSeq: seq }).catch(noop)
    if (auto) {
      // Saved from the card while Spotter was closed (§4.12): no navigation; the effort question
      // comes later as a chip, never as a blocking sheet.
      if (res) {
        if (settingsRef.current.askSessionEffort) queueEffortAsk({ sessionId: sessionRef.current.id, startedAt: sessionRef.current.startedAt, at: Date.now() })
        // Hebrew weekdays read "יום רביעי"; the copy already says "מיום".
        const day = new Intl.DateTimeFormat(INTL_LOCALE[localeRef.current], { weekday: 'long' }).format(sessionRef.current.startedAt).replace(/^יום\s+/u, '')
        toast(focusStrings[localeRef.current].autoSaved.replace('{day}', day))
      }
      return
    }
    if (!res) {
      hashNavigate(routes.train, { replace: true })
      toastUndo(focusStrings[localeRef.current].notSaved, restoreLater(snap))
      return
    }
    success()
    const then = afterFinishRef.current
    afterFinishRef.current = null
    if (then) {
      await then(sessionRef.current.id)
      return
    }
    hashNavigate(doneRoute(sessionRef.current), { replace: true })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const discard = useCallback(async () => {
    if (finishedRef.current) return
    const snap = snapshotForUndo()
    markLeaving()
    setLeaving(true)
    await persistIdle()
    finishedRef.current = true
    await discardSession(sessionRef.current.id)
    stopTimer()
    void bridge.stop({ reason: 'discard', nativeSeq: stateRef.current?.nativeSeq ?? 0 }).catch(noop)
    hashNavigate(routes.train, { replace: true })
    toastUndo(focusStrings[localeRef.current].discarded(snap.session.title), restoreLater(snap))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  /* ── effects queue ── */
  const guard = useRef(createTapGuard(350)).current
  const visibleGuard = useRef(createVisibleGuard()).current
  useEffect(() => {
    const onVisible = () => document.visibilityState === 'visible' && visibleGuard.visible(performance.now())
    document.addEventListener('visibilitychange', onVisible)
    return () => document.removeEventListener('visibilitychange', onVisible)
  }, [visibleGuard])
  const effectsChain = useRef<Promise<void>>(Promise.resolve())

  const perform = useCallback(
    (effects: FocusEffect[], planAt: FocusPlan, stateAt: FocusState) => {
      if (!effects.length) return
      // Optimistic: the plan shows the writes at once.
      let o = overridesRef.current
      for (const e of effects) {
        const ov = overrideOf(e)
        if (ov) o = addOverride(o, ov[0], ov[1])
      }
      if (o !== overridesRef.current) {
        overridesRef.current = o
        setOverrides(o)
      }
      const logged: string[] = []
      let failed = false
      const queuedLogs = effects.flatMap((e) => (e.type === 'logSet' ? [e.setId] : []))
      for (const id of queuedLogs) pendingLogs.set(id, (pendingLogs.get(id) ?? 0) + 1)
      effectsChain.current = effectsChain.current
        .then(() =>
          runEffects(effects, {
            logSet: async (setId, values, completedAt, startedAt) => {
              await updateSet(setId, { ...values, done: true, completedAt, ...(startedAt != null ? { startedAt } : {}) })
              logged.push(setId)
            },
            updateSet: (setId, values) => updateSet(setId, values),
            // An undone log is not done: its start time goes with it (Dexie drops an undefined key).
            restoreSet: (setId, values) => updateSet(setId, { ...values, done: false, completedAt: 0, startedAt: undefined }),
            // Focus mode always times its rests (the screen counts them down; the alarm must follow),
            // whatever "start rest after each set" says for the classic log's ticks. An auto-paced
            // countdown is quiet (V3-SPEC §9.4 rule 6): no rest timer, dock or rest-end alert.
            startRest: (e) => {
              if (!e.quiet) alignTimer(e.endsAt, restMetaFor(planAt, stateAt, localeRef.current, settingsRef.current.units))
            },
            stopRest: stopTimer,
            finish: finishWorkout,
          }),
        )
        .catch((err) => {
          failed = true
          console.error('[focus] effect failed', err)
          // Hand it to main.tsx's storage-error handler: the same "not saved" toast the full log shows.
          void Promise.reject(err)
        })
        .finally(() => {
          for (const id of queuedLogs) {
            const n = (pendingLogs.get(id) ?? 1) - 1
            if (n > 0) pendingLogs.set(id, n)
            else pendingLogs.delete(id)
          }
          if (failed) {
            // The plan shows what the database holds again: a set whose log failed is open again
            // (reconcile reopens it once it is no longer in flight).
            const ids = effects.flatMap((e) => overrideOf(e)?.[0] ?? [])
            const o = dropOverrides(overridesRef.current, ids)
            if (o !== overridesRef.current) {
              overridesRef.current = o
              setOverrides(o)
            }
          }
          for (const id of logged) void checkPr(id).catch(noop)
          // A correction of a logged set (the logged card, the details) can make or take a record.
          for (const e of effects)
            if (e.type === 'updateSet' && !logged.includes(e.setId) && (e.values.weightKg !== undefined || e.values.reps !== undefined) && setsRef.current.find((x) => x.id === e.setId)?.done)
              void checkPr(e.setId).catch(noop)
        })
    },
    [alignTimer, stopTimer, finishWorkout, checkPr],
  )

  /* ── undo chip ── */
  const [undoChip, setUndoChip] = useState<UndoChipState | null>(null)
  const dismissUndo = useCallback(() => setUndoChip(null), [])

  /** Runs one event at its own time on the latest state. */
  const run = useCallback(
    (event: FocusEvent) => {
      const p = planRef.current
      const s = stateRef.current
      if (!p || !s || finishedRef.current) return
      const r = focusReducer(p, s, event)
      if (r.state === s && !r.effects.length) return
      commit(r.state)
      if (event.type === 'UNDO') setUndoChip(null)
      else {
        const tr = transitionOf(p, s, r.state, event)
        if (tr) setUndoChip({ id: event.at, transition: tr, entry: r.state.history[r.state.history.length - 1] ?? null })
      }
      perform(r.effects, p, r.state)
    },
    [commit, perform],
  )

  const dispatch = useCallback((action: FocusAction) => run({ ...action, at: Date.now() } as FocusEvent), [run])
  const finishThen = useCallback(
    (next: (sessionId: string) => void | Promise<void>) => {
      afterFinishRef.current = next
      run({ type: 'FINISH', at: Date.now() })
    },
    [run],
  )
  const send = useCallback((event: FocusEvent) => run(event), [run])

  const acceptTap = useCallback(() => guard.tryTap(performance.now()), [guard])

  const tap = useCallback(() => {
    if (!guard.tryTap(performance.now())) return false
    run({ type: 'TAP', at: Date.now() })
    return true
  }, [guard, run])

  const log = useCallback(() => {
    const now = performance.now()
    if (!visibleGuard.accept(now)) return false
    const action = logAction(stateRef.current)
    if (!action || !guard.tryTap(now)) return false
    const before = stateRef.current
    run({ ...action, at: Date.now() })
    return stateRef.current !== before
  }, [guard, visibleGuard, run])

  const start = useCallback(() => {
    const now = performance.now()
    if (!visibleGuard.accept(now)) return false
    const action = startAction(stateRef.current)
    if (!action || !guard.tryTap(now)) return false
    const before = stateRef.current
    run({ ...action, at: Date.now() })
    return stateRef.current !== before
  }, [guard, visibleGuard, run])

  /* ── v3: plan changes and their undo (§3.8) ── */
  const planUndoRef = useRef<PlanUndoEntry[]>([])
  const [planUndoRev, setPlanUndoRev] = useState(0)
  const setPlanUndo = (next: PlanUndoEntry[]) => {
    planUndoRef.current = next
    setPlanUndoRev((n) => n + 1)
  }
  /** The exercise a slot held before it was replaced in this session, by the holder's session exercise id. */
  const replacedRef = useRef(new Map<string, string>())
  /** Later: the jump to the next unfinished exercise waits for the plan to show the new order. */
  const pendingJump = useRef<{ movedSeId: string; exerciseIndex: number; at: number } | null>(null)

  const undo = useCallback(() => {
    const n = nextUndo(stateRef.current, planUndoRef.current)
    if (!n || finishedRef.current) return
    setUndoChip(null)
    if (n.from === 'machine') {
      run({ type: 'UNDO', at: Date.now() })
      return
    }
    setPlanUndo(planUndoRef.current.slice(0, -1))
    if (n.alsoMachine) run({ type: 'UNDO', at: Date.now() })
    // The plan follows the repository: the push effect restarts the native session on the new plan.
    void n.entry.inverse().catch(noop)
  }, [run])

  const replaceExercise = useCallback(async (exerciseIndex: number, exerciseId: string) => {
    if (finishedRef.current) return false
    const sid = sessionRef.current.id
    const before = new Map(replacedRef.current)
    const r = await replaceSessionExerciseAt(sid, exerciseIndex, exerciseId).catch(() => null)
    if (!r) return false
    const first = before.get(r.undo.originalSeId) ?? r.undo.exercises.find((e) => e.id === r.undo.originalSeId)?.exerciseId
    const map = new Map(before)
    map.delete(r.undo.originalSeId)
    if (first && first !== exerciseId) map.set(r.undo.seId, first)
    replacedRef.current = map
    const at = Date.now()
    setPlanUndo(
      pushPlanUndo(planUndoRef.current, {
        at,
        kind: 'replace',
        inverse: async () => {
          await undoReplaceSessionExercise(r.undo)
          replacedRef.current = before
        },
      }),
    )
    setUndoChip({ id: at, transition: null, entry: null, plan: 'replace' })
    return true
  }, [])

  const replacedFrom = useCallback((exerciseIndex: number) => {
    const se = sessionRef.current.exercises[exerciseIndex]
    return (se && replacedRef.current.get(se.id)) ?? null
  }, [])

  const later = useCallback(async (exerciseIndex: number) => {
    if (finishedRef.current) return false
    const sid = sessionRef.current.id
    const se = sessionRef.current.exercises[exerciseIndex]
    if (!se) return false
    const r = await moveSessionExerciseToEnd(sid, exerciseIndex).catch(() => null)
    if (!r) return false
    const at = Date.now()
    pendingJump.current = { movedSeId: se.id, exerciseIndex, at }
    setPlanUndo(pushPlanUndo(planUndoRef.current, { at, kind: 'later', inverse: () => restoreSessionExerciseOrder(sid, r.order), machineAt: at }))
    setUndoChip({ id: at, transition: null, entry: null, plan: 'later' })
    return true
  }, [])

  const editSet = useCallback(
    (setId: string, values: Partial<FocusValues>) => {
      const s = stateRef.current
      const c = s?.cursor
      const own = c && ((c.phase === 'rest' && c.logged?.setId === setId) || ((c.phase === 'ready' || c.phase === 'working') && c.setId === setId))
      if (own) {
        if (values.reps !== undefined) run({ type: 'SET_REPS', reps: values.reps, at: Date.now() })
        if (values.weightKg !== undefined) run({ type: 'SET_WEIGHT', weightKg: values.weightKg, at: Date.now() })
        // Hold seconds are not a pending value: in rest they correct the logged hold, in ready /
        // working they are the typed target (the set row's draft), like any set's own values.
        if (values.durationSec !== undefined) perform([{ type: 'updateSet', setId, values: { durationSec: values.durationSec } }], planRef.current!, stateRef.current!)
        return
      }
      perform([{ type: 'updateSet', setId, values }], planRef.current!, s!)
    },
    [run, perform],
  )

  /* ── init + reconcile whenever the plan changes ── */
  useLayoutEffect(() => {
    if (!plan || finishedRef.current) return
    const now = Date.now()
    const timer = timerSnap(useTimer.getState())
    if (!stateRef.current) {
      if (saved === undefined || nativeHeld === undefined) return
      // The persisted state, re-anchored on the plan (only logs still on their way count as in
      // flight: a set unticked in the full log is open again); sets ticked there meanwhile (and
      // the rest it started) taken over; a logged set corrected there followed by the rest's
      // quick entry; then the rest timer: the same rest keeps the timer's end, a lost one
      // restarts at its absolute end, one skipped meanwhile ends.
      const prev = savedStateOf(plan, saved.value)
      let restored = followOutsideLogs(plan, prev, restoreFocusState(plan, saved.value, now, { inFlight: pendingLogIds() }), setsRef.current, timer, now, {
        autoStartRest: settingsRef.current.autoStartRest,
      })
      restored = followLoggedValues(plan, restored, setsRef.current, overridesRef.current, now)
      // An auto-paced countdown never had a rest timer: nothing to follow or start (§9.4 rule 6).
      const { state: s, action } = isQuietRest(plan, restored) ? { state: restored, action: { type: 'none' as const } } : restoreRestTimer(restored, timer, now)
      prevPlanRef.current = plan
      commit(s)
      // Undo stays one tap away after a reload: the chip for the last step still in the history.
      if (s.history.length) setUndoChip({ id: 0, transition: null, entry: null })
      if (action.type === 'align') alignTimer(action.endsAt, restMetaFor(plan, s, localeRef.current, settingsRef.current.units))
      else if (action.type === 'stop') stopTimer()
      // v3 (§4.12 step 4): saved natively while Spotter was closed: replay the presses, write the
      // sets, finish, acknowledge. FINISH's effect runs finishWorkout in its auto mode.
      const events = pendingSaveEvents(nativeHeld.value, plan.sessionId, now)
      if (events) {
        autoFinishRef.current = nativeHeld.value
        for (const ev of events) run(ev)
      }
      return
    }
    const prevPlan = prevPlanRef.current
    prevPlanRef.current = plan
    // Edits made elsewhere (classic view, details), and targets that moved (history loaded late,
    // a corrected load carried on): re-anchor (this controller's unsettled logs and any log still
    // on its way count as in flight), follow the logged set's own row in the rest, then let untouched values follow
    // their target.
    const inFlight = pendingLogIds(inFlightLogs(overridesRef.current))
    // A swapped exercise starts its set afresh (followSwap): not the old exercise's load or set timer.
    const reconciled = followSwap(prevPlan, plan, reconcileSafe(plan, stateRef.current, now, inFlight), now)
    let s = followOutsideLogs(plan, stateRef.current, reconciled, setsRef.current, timer, now, { autoStartRest: settingsRef.current.autoStartRest })
    s = followLoggedValues(plan, s, setsRef.current, overridesRef.current, now)
    for (const ev of followTargets(prevPlan, plan, s, now)) s = focusReducer(plan, s, ev).state
    if (s !== stateRef.current) commit(s)
    // Later (§3.8): once the plan shows the new order, start the next unfinished exercise.
    const pj = pendingJump.current
    if (pj && plan.exercises[pj.exerciseIndex]?.sessionExerciseId !== pj.movedSeId) {
      pendingJump.current = null
      const to = plan.exercises.findIndex((ex, i) => i >= pj.exerciseIndex && ex.sets.some((x) => !s.status[x.setId]))
      if (to >= 0) {
        run({ type: 'JUMP_TO', exerciseIndex: to, at: pj.at })
        setUndoChip({ id: pj.at, transition: null, entry: null, plan: 'later' })
      }
    } else if (pj && Date.now() - pj.at > 5000) pendingJump.current = null
  }, [plan, saved, nativeHeld, commit, alignTimer, stopTimer, run])

  /* ── phase 4: auto pace (V3-SPEC §9.4 rule 5) ── */
  // ONE timeout for the next auto edge. It dispatches AUTO at the due time (the reducer clamps to
  // it), so a late timer (a throttled background, the jump to now) catches up edge by edge, each
  // logging exactly its target. AUTO is idempotent: the watch's ae / as and the native replay may
  // land first.
  useEffect(() => {
    if (!plan || !state || finishedRef.current) return
    const due = autoDue(plan, state)
    if (!due) return
    const h = setTimeout(() => run({ type: 'AUTO', at: due.at, setId: due.setId, edge: due.edge }), Math.max(0, due.at - Date.now()))
    return () => clearTimeout(h)
  }, [plan, state, run])

  /* ── rest timer changed outside focus (old rest notification ±15 / Skip) ── */
  useEffect(
    () =>
      useTimer.subscribe((next, prev) => {
        const s = stateRef.current
        if (applyingTimer.current || !s) return
        const ev = timerDrift(s, timerSnap(prev), timerSnap(next), sessionRef.current.id, Date.now())
        if (ev) run(ev)
      }),
    [run],
  )

  /* ── the running rest's text follows the upcoming set ── */
  // Skip / jump in a rest, a correction that moved the carried load, a set edited in the details:
  // the dock, the rest notification and the full log's next-set highlight name the set that is
  // really up next (startRest effects set it only when a rest starts or moves).
  useEffect(() => {
    if (!plan || !state || finishedRef.current) return
    const c = state.cursor
    const t = useTimer.getState()
    if (c.phase !== 'rest' || !c.logged || t.endsAt == null) return
    if (t.meta?.sessionId !== plan.sessionId || t.meta?.fromSetId !== c.logged.setId) return
    const m = restMetaFor(plan, state, locale, units)
    if (m.label === t.meta.label && m.next === t.meta.next && m.nextSetId === t.meta.nextSetId && m.sessionExerciseId === t.meta.sessionExerciseId) return
    applyingTimer.current = true
    try {
      updateRestMeta(m)
    } finally {
      applyingTimer.current = false
    }
  }, [plan, state, locale, units])

  /* ── v3: the logged set's moments for the card and the watch (§3.6) ── */
  const extras = useMemo<SnapshotExtras | undefined>(() => {
    if (!state) return undefined
    const c = state.cursor
    let prCount = 0
    for (const id of prSets) if (state.status[id] === 'done') prCount++
    const lg = c.phase === 'rest' ? c.logged : null
    if (!lg) return prCount ? { prCount } : undefined
    const pr = prSets.has(lg.setId)
    const prev = info[lg.exerciseIndex]?.previous.get(lg.setId)
    const mo = pr ? null : lastTimeMoment({ weightKg: c.pendingWeight, reps: c.pendingReps }, prev ? { weightKg: prev.weightKg, reps: prev.reps } : null)
    return {
      setId: lg.setId,
      ...(pr ? { pr: true, moment: 'pr' as const } : mo ? { moment: mo.moment, momentValue: mo.value } : {}),
      ...(prCount ? { prCount } : {}),
    }
  }, [state, info, prSets])

  /* ── native bridge: push ── */
  const lastPushed = useRef<NativePushed>({ plan: null, snap: null, state: null })
  useEffect(() => {
    if (!bridge.available || !plan || !state || finishedRef.current) return
    if (memoRows === undefined || weekNo === undefined || routineRecord === undefined) return // one start with everything, not two
    if (nativeHeld === undefined || autoFinishRef.current) return // a pending save is finished, never started again
    const sp = toSessionPlan(plan, state, {
      units,
      locale,
      // D76: the watch follows the app's language unless the lifter keeps it in English.
      watchLanguage: settings.watchEnglish ? 'en' : locale,
      mediaControl: settings.watchMediaControl,
      garmin: settings.garminEnabled,
      notificationStyle: settings.notificationStyle,
      debugForceLive: settings.debugForceLive,
      garminRecord: settings.garminRecord && routineRecord,
      ...(session.kind === 'stretch' ? { activityKind: 'stretch' as const } : {}),
      earbudChime: settings.earbudChime,
      watchHeartRate: settings.watchHeartRate,
      openWatchApp: settings.openWatchApp,
      restDisplay: restDisplayBits(settings),
      watchFields: watchFieldCodes(settings.watchFields),
      weekNo,
      memos,
      incrementKg: info.map((x) => x.stepKg),
      repCount: settings.watchRepCount,
    })
    const snap = toSnapshot(plan, state, extras)
    const key = JSON.stringify(sp)
    const snapKey = JSON.stringify(snap)
    const kind = nativePush(lastPushed.current, key, snapKey, state)
    lastPushed.current = { plan: key, snap: snapKey, state }
    if (kind === 'start') void bridge.start(sp, snap).catch(noop)
    else if (kind === 'update') void bridge.update(snap).catch(noop)
  }, [
    bridge,
    plan,
    state,
    units,
    locale,
    settings.watchEnglish,
    settings.watchMediaControl,
    settings.garminEnabled,
    settings.notificationStyle,
    settings.debugForceLive,
    settings.garminRecord,
    settings.earbudChime,
    settings.watchHeartRate,
    settings.openWatchApp,
    settings.restCountUp,
    settings.restShowTotal,
    settings.watchFields,
    settings.watchRepCount,
    session.kind,
    routineRecord,
    weekNo,
    memoRows,
    memos,
    info,
    nativeHeld,
    extras,
  ])

  /* ── native bridge: drain (open, resume, every 'event') ── */
  // An 'event' that arrives while a drain is in flight drains again right after it (createDrainer).
  const drainer = useMemo(
    () => createDrainer(() => bridge.drainEvents(), (commands) => run({ type: 'NATIVE', commands, at: Date.now() })),
    [bridge, run],
  )
  const drain = useCallback(async () => {
    if (!bridge.available || !stateRef.current) return
    await drainer()
  }, [bridge, drainer])
  const hasState = state !== null
  useEffect(() => {
    if (!bridge.available || !hasState) return
    void drain()
    let remove: (() => void) | null = null
    let alive = true
    void bridge
      .addListener('event', () => void drain())
      .then((h) => {
        if (alive) remove = () => void h.remove()
        else void h.remove()
      })
      .catch(noop)
    // v3 (§4.2): back in the foreground, native re-posts the card from its current frame.
    const refresh = () => void bridge.refreshCard().then((r) => reportLiveCard(r.liveCard), noop)
    refresh()
    let cardHandle: { remove(): Promise<void> } | null = null
    void bridge
      .addCardListener((e) => reportLiveCard(e.liveCard))
      .then((h) => {
        if (alive) cardHandle = h
        else void h.remove()
      })
      .catch(noop)
    // §4.12: saved natively (the DONE card's Save, its dismissal, 10 min in DONE, the stale alarm)
    // while this screen stayed mounted in the background: native queues nothing for a save, so ask.
    const nativeSave = () =>
      void drain()
        .then(() => bridge.restore())
        .then((r) => {
          const s = stateRef.current
          if (!s || autoFinishRef.current || finishedRef.current) return
          const sessionId = planRef.current?.sessionId
          if (!sessionId) return
          const events = pendingSaveEvents(r, sessionId, Date.now())
          if (!events) return
          autoFinishRef.current = r
          for (const ev of events) run(ev)
        }, noop)
    const onVisible = () => {
      if (document.visibilityState !== 'visible') return
      nativeSave()
      refresh()
    }
    document.addEventListener('visibilitychange', onVisible)
    let appHandle: { remove(): Promise<void> } | null = null
    void import('@capacitor/app')
      .then(({ App }) =>
        App.addListener('resume', () => {
          nativeSave()
          refresh()
        }),
      )
      .then((h) => {
        if (alive) appHandle = h
        else void h.remove()
      })
      .catch(noop)
    return () => {
      alive = false
      remove?.()
      void appHandle?.remove()
      void cardHandle?.remove()
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [bridge, hasState, drain, run])

  return {
    ready: !!plan && !!state,
    plan,
    state,
    info,
    sets,
    dispatch,
    send,
    tap,
    log,
    start,
    acceptTap,
    undoChip,
    dismissUndo,
    prNotice,
    dismissPr,
    editSet,
    undo,
    canUndo: !!nextUndo(state, planUndoRef.current) && planUndoRev >= 0,
    replaceExercise,
    replacedFrom,
    later,
    prSets,
    extras,
    weekNo: weekNo ?? null,
    memos,
    discard,
    finishThen,
    leaving,
  }
}

/**
 * Where a saved session goes: the summary; a stretch session (it has its own done view) goes back
 * to the lifting summary it was a cool-down of, or to the Stretching screen.
 */
function doneRoute(session: Pick<Session, 'id' | 'kind' | 'afterSessionId'>): string {
  if (session.kind !== 'stretch') return routes.summary(session.id)
  return session.afterSessionId ? routes.summary(session.afterSessionId) : routes.stretching
}

/** reconcile, but never throws on a malformed persisted state (fresh state instead). */
function reconcileSafe(plan: FocusPlan, s: FocusState, at: number, inFlight: ReadonlySet<string>): FocusState {
  try {
    return restoreFocusState(plan, s, at, { inFlight })
  } catch {
    return restoreFocusState(plan, null, at)
  }
}
