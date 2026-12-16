/**
 * Active workout (/workout) — the logging screen used between sets.
 *
 * Data: the active session + its sets (live), per-exercise history inside each
 * ExerciseBlock. Every edit is written to IndexedDB immediately (repo / ./data),
 * so a reload restores the exact state; transient UI (keypad, sheets) starts closed.
 *
 * The core loop: ✓ on a row commits what it shows (typed value, else the ghost),
 * gives a haptic tick, checks PRs, advances supersets and starts the rest.
 */
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type MutableRefObject } from 'react'
import { Redirect, useLocation } from 'wouter'
import { navigate as hashNavigate } from 'wouter/use-hash-location'
import { useActiveSession, useProgram, useSessionSets } from '@/app/hooks'
import { goBack, isOverlayEntry } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import {
  addExerciseToSession,
  addSet,
  discardSession,
  finishSession,
  removeSessionExercise,
  removeSet,
  replaceSessionExercise,
  toggleSetDone,
  updateSet,
} from '@/core/repo'
import type { Session, SetKind, WorkoutSet } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useExerciseLookup } from '@/data/library'
import { ExercisePickerSheet } from '@/features/exercises/components/ExercisePickerSheet'
import {
  getRestMeta,
  skipRest,
  startRest,
  updateRestMeta,
  useKeepAwake,
  useLargeText,
  type RestMeta,
} from '@/features/timer/api'
import { localizedFocus } from '@/features/history/lib/focus'
import { dismissRestOver } from '@/features/timer/api'
import { RestDock } from '@/features/timer/RestDock'
import { useTimer } from '@/features/timer/timerStore'
import { PlateCalculatorSheet } from '@/features/tools/components/PlateCalculatorSheet'
import { isRTL, useL, useLocale, useStrings } from '@/i18n'
import { heavy, success, tap } from '@/native/haptics'
import { getWorkoutSession } from '@/native/workoutSession'
import { focusStrings } from '@/features/focus/strings'
import { Button } from '@/ui/Button'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { EmptyState } from '@/ui/EmptyState'
import { LinkIcon, PersonSimpleRunIcon, PlusIcon, TargetIcon } from '@/ui/icons'
import { ActivitySheet } from '@/features/activities/components/ActivitySheet'
import { activityStrings } from '@/features/activities/strings'
import { IconButton } from '@/ui/IconButton'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup } from '@/ui/Skeleton'
import { toast, toastError, toastUndo } from '@/ui/Toaster'
import { useUnitLabel, useUnits } from '@/ui/units'
import { useStickyActionInset } from '@/ui/useStickyActionInset'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { EndEstimate } from './components/EndEstimate'
import { useWorkoutEnd } from './useWorkoutEnd'
import { ExerciseBlock } from './components/ExerciseBlock'
import { FinishSheet } from './components/FinishSheet'
import { LoadText } from './components/LoadText'
import { LogBar } from './components/LogBar'
import { PadDock } from './components/PadDock'
import { GRID } from './components/SetRow'
import { PRBanner, type PRNotice } from './components/PRBanner'
import {
  ExerciseMenuSheet,
  RestSheet,
  SetSheet,
  SetupSheet,
  TechniqueSheet,
  type MenuAction,
} from './components/Sheets'
import {
  WorkoutContext,
  type ExInfo,
  type PadField,
  type PadTarget,
  type WorkoutActions,
  type WorkoutCtx,
} from './context'
import {
  insertWarmupSets,
  leaveSuperset,
  movedExercises,
  moveSessionExercise,
  patchSessionExercise,
  restoreSession,
  restoreSessionExercise,
  restoreSet,
  supersetWithNext,
} from './data'
import { prefersReducedMotion, useNow, usePrefsMap, useSheetState, useWorkoutIndex } from './hooks'
import { afterTick, effective, groupBlocks, nextSetText, prsForLiveSet, warmupsFor, workoutOrder, type Values } from './logic'
import { heldSeconds, useStopwatch } from './stopwatch'
import { tplText } from './tpl'
import { workoutStrings } from './strings'

export default function WorkoutPage() {
  const session = useActiveSession()
  const [, navigate] = useLocation()
  const leaving = useRef(false)

  useEffect(() => {
    if (session === null && !leaving.current) navigate('/', { replace: true })
  }, [session, navigate])

  if (!session) return <WorkoutSkeleton />
  // v3 (d): a guided stretch session runs in focus mode only (its holds advance by themselves there).
  if (session.kind === 'stretch') return <Redirect to={routes.focus} replace />
  return <ActiveWorkout key={session.id} session={session} leaving={leaving} />
}

/* ───────────────────────── Screen ───────────────────────── */

function ActiveWorkout({ session, leaving }: { session: Session; leaving: MutableRefObject<boolean> }) {
  const t = useStrings(workoutStrings)
  const L = useL()
  const locale = useLocale()
  const rtl = isRTL(locale)
  const settings = useSettings()
  const units = useUnits()
  const unitLabel = useUnitLabel()
  const lookup = useExerciseLookup()
  const sets = useSessionSets(session.id)
  const prefsMap = usePrefsMap(session.exercises.map((e) => e.exerciseId))
  const dayIndex = useWorkoutIndex(session)
  const program = useProgram(session.programId ?? null)
  const largeText = useLargeText()
  // 3.2 (requests §17): the estimated end, quiet, under the title; the rest running now counts.
  const restEndsAt = useTimer((x) => x.endsAt)
  const restPausedLeftSec = useTimer((x) => x.pausedLeftSec)
  const endsAt = useWorkoutEnd(session, { restEndsAt, restPausedLeftSec })
  useKeepAwake(true)
  // "Add exercise" / "Finish workout" sit in the page flow: near the bottom edge they keep Undo
  // toasts (exercise removed, set deleted) above them instead of under the lifter's thumb.
  const endActionsRef = useRef<HTMLDivElement>(null)
  useStickyActionInset(endActionsRef, session.exercises.length > 0)

  // Program slot targets by session exercise, only while the exercise still is the slot's one
  // (a replaced exercise starts from its own history, not the old exercise's target).
  const targets = useMemo(() => {
    const m = new Map<string, number>()
    const workout = program?.workouts.find((w) => w.id === session.workoutId)
    if (!workout) return m
    for (const se of session.exercises) {
      const slot = se.slotId ? workout.exercises.find((x) => x.id === se.slotId) : undefined
      if (slot && slot.exerciseId === se.exerciseId && slot.targetKg != null) m.set(se.id, slot.targetKg)
    }
    return m
  }, [program, session.workoutId, session.exercises])

  const setsBySe = useMemo(() => {
    const m = new Map<string, WorkoutSet[]>()
    for (const e of session.exercises) m.set(e.id, [])
    for (const s of sets ?? []) m.get(s.sessionExerciseId)?.push(s)
    return m
  }, [sets, session.exercises])

  const registry = useRef(new Map<string, ExInfo>())
  const [, setRegistryTick] = useState(0)
  const bumpRegistry = useCallback(() => setRegistryTick((n) => n + 1), [])

  const [pad, setPad] = useState<PadTarget | null>(null)
  const [cardio, setCardio] = useState(false)
  const a = useStrings(activityStrings)
  const [focusSetId, setFocusSetId] = useState<string | null>(null)
  const [freshPrId, setFreshPrId] = useState<string | null>(null)
  const [prNotice, setPrNotice] = useState<PRNotice | null>(null)
  // The hold stopwatch lives in a persisted store (survives navigation, reload, process death).
  const swRunning = useStopwatch((s) => s.running)
  const stopwatch = useMemo(
    () =>
      swRunning && swRunning.sessionId === session.id ? { setId: swRunning.setId, startedAt: swRunning.startedAt } : null,
    [swRunning, session.id],
  )
  const menu = useSheetState<string>()
  const rest = useSheetState<string>()
  const setup = useSheetState<string>()
  const setSheet = useSheetState<string>()
  const technique = useSheetState<string>()
  const picker = useSheetState<{ mode: 'add' } | { mode: 'replace'; seId: string }>()
  const plates = useSheetState<number | null>()
  const finish = useSheetState<true>()

  // Latest render state for event handlers (keeps `actions` stable for memoised rows).
  const now = { session, sets: sets ?? [], setsBySe, settings, units, locale, pad, stopwatch, lookup, unitLabel }
  const latest = useRef(now)
  latest.current = now

  const order = useMemo(() => workoutOrder(session.exercises, setsBySe), [session.exercises, setsBySe])
  const focusOpen = focusSetId && order.find((s) => s.id === focusSetId && !s.done) ? focusSetId : null
  const nextUpId = focusOpen ?? order.find((s) => !s.done)?.id ?? null
  const nextUpRef = useRef(nextUpId)
  nextUpRef.current = nextUpId

  /* ── helpers ── */

  /**
   * Keep a set row clear of the sticky bar and the bottom chrome: the docked keypad, the rest
   * timer and the log bar (the bar is hidden while the keypad is open; its height is then 0).
   * 'nearest' scrolls the least; 'focus' (superset hand-off) brings the row to
   * about a third of the free area so the partner's header is visible too.
   */
  const ensureVisible = useCallback((setId: string, smooth = true, mode: 'nearest' | 'focus' = 'nearest') => {
    let tries = 0
    const run = () => {
      const el = document.querySelector<HTMLElement>(`[data-set-id="${CSS.escape(setId)}"]`)
      if (!el) {
        if (tries++ < 20) requestAnimationFrame(run)
        return
      }
      const css = getComputedStyle(document.documentElement)
      const dock =
        (parseFloat(css.getPropertyValue('--rest-dock-h')) || 0) +
        (parseFloat(css.getPropertyValue('--pad-dock-h')) || 0) +
        (parseFloat(css.getPropertyValue('--log-bar-h')) || 0)
      const r = el.getBoundingClientRect()
      const topLimit = 72
      const bottomLimit = window.innerHeight - dock - 12
      const behavior: ScrollBehavior = smooth && !prefersReducedMotion() ? 'smooth' : 'auto'
      const visible = r.top >= topLimit && r.bottom <= bottomLimit
      if (mode === 'focus' && !visible) {
        const target = topLimit + (bottomLimit - topLimit) * 0.35
        window.scrollBy({ top: r.top - target, behavior })
      } else if (r.bottom > bottomLimit) window.scrollBy({ top: r.bottom - bottomLimit, behavior })
      else if (r.top < topLimit) window.scrollBy({ top: r.top - topLimit, behavior })
    }
    requestAnimationFrame(() => requestAnimationFrame(run))
  }, [])

  /** Stops the inline stopwatch and stores its seconds; returns them (null when none ran). */
  const stopStopwatch = useCallback(async (): Promise<number | null> => {
    const sw = useStopwatch.getState().running
    if (!sw || sw.sessionId !== latest.current.session.id) return null
    useStopwatch.getState().clear()
    latest.current.stopwatch = null
    const sec = heldSeconds(sw.startedAt)
    await updateSet(sw.setId, { durationSec: sec })
    return sec
  }, [])

  // A stopwatch restored for a set that is gone, already ticked, from another workout or (after
  // "Replace exercise") now belonging to another exercise is dropped.
  useEffect(() => {
    if (!swRunning || !sets) return
    const s = swRunning.sessionId === session.id ? sets.find((x) => x.id === swRunning.setId) : undefined
    const moved = !!s && swRunning.exerciseId != null && s.exerciseId !== swRunning.exerciseId
    if (!s || s.done || moved) useStopwatch.getState().clear()
  }, [swRunning, sets, session.id])

  /**
   * What the rest timer says about the set coming up: label = its exercise, next = "Set 3 ·
   * 80 kg × 8" (never with the name in it: the dock puts the name on its own line when the rest
   * moves to another exercise, so the numbers are never cut). Read from the live sets and the
   * blocks' ghosts, so it can be re-derived when that set is edited.
   */
  const describeRest = useCallback(
    (nextSetId: string | null | undefined, fromSeId: string, all: WorkoutSet[], fallbackSeId?: string) => {
      const { locale, units } = latest.current
      const from = registry.current.get(fromSeId)
      const ordered = workoutOrder(latest.current.session.exercises, groupBySe(latest.current.session, all))
      let ns = nextSetId ? all.find((x) => x.id === nextSetId && !x.done) : undefined
      // The named set was deleted or ticked meanwhile: describe the next open set instead.
      if (!ns && nextSetId) ns = ordered.find((x) => !x.done && x.sessionExerciseId === fallbackSeId) ?? ordered.find((x) => !x.done)
      const ni = ns ? registry.current.get(ns.sessionExerciseId) : undefined
      // Its block has not registered yet (the page just opened on a rest focus mode or a reload
      // left running, blocks register one by one) or is still loading history: the text is not
      // final yet, and the set it names must not be dropped.
      if (ns && (!ni || !ni.ready)) return null
      if (!ns || !ni) {
        return { label: from?.name ?? '', next: undefined, sessionExerciseId: fromSeId, nextSetId: undefined } satisfies Partial<RestMeta>
      }
      const next = nextSetText({
        locale,
        units,
        kind: ns.kind,
        number: ni.numbers.get(ns.id) ?? ns.index + 1,
        logType: ni.ex.logType,
        values: effective(ns, ni.ghosts.get(ns.id)),
        perHand: ni.ex.perHand,
      })
      return { label: ni.name, next, sessionExerciseId: ns.sessionExerciseId, nextSetId: ns.id } satisfies Partial<RestMeta>
    },
    [],
  )

  const openPad = useCallback(
    (setId: string, field: PadField) => {
      setPad({ setId, field })
      ensureVisible(setId)
    },
    [ensureVisible],
  )

  // While typing, the row being edited stays above the keypad when the screen changes size (the
  // phone rotates, the browser bar slides, the window is resized).
  const padSetId = pad?.setId ?? null
  useEffect(() => {
    if (!padSetId) return
    const keep = () => ensureVisible(padSetId, false)
    window.addEventListener('resize', keep)
    return () => window.removeEventListener('resize', keep)
  }, [padSetId, ensureVisible])

  /* ── the ✓ ── */

  // Undo toasts this workout raised ("Set 2 deleted"): dismissed (and only these) once it ends.
  const undoToasts = useRef(new Set<string | number>())
  const undoToast = useCallback((message: string, onUndo: () => void) => {
    const id = toastUndo(message, () => {
      undoToasts.current.delete(id)
      onUndo()
    })
    undoToasts.current.add(id)
  }, [])
  const dismissUndoToasts = () => {
    for (const id of undoToasts.current) toast.dismiss(id)
    undoToasts.current.clear()
  }

  // Sets whose ✓ is being written: a fast double tap must not tick-then-untick.
  const inFlight = useRef(new Set<string>())

  const toggle = useCallback(
    async (setId: string, typed?: Partial<Values>) => {
      if (inFlight.current.has(setId)) return
      inFlight.current.add(setId)
      try {
        await commitToggle(setId, typed)
      } finally {
        // Let the live query catch up before the same ✓ is accepted again.
        setTimeout(() => inFlight.current.delete(setId), 250)
      }
    },
    [],
  )

  /** `typed`: values the keypad just wrote ("✓ רישום"), which the live sets may not show yet. */
  const commitToggle = async (setId: string, typed?: Partial<Values>) => {
    const { session, sets, settings, units, locale, stopwatch, unitLabel } = latest.current
    const t = workoutStrings[locale]
    const found = sets.find((x) => x.id === setId)
    const s = found && typed ? { ...found, ...withoutNulls(typed) } : found
    const info = s && registry.current.get(s.sessionExerciseId)
    if (!s || !info) return
    if (s.done) {
      tap()
      await toggleSetDone(setId)
      // Unticking the set whose tick started the running rest takes that rest back too.
      if (getRestMeta()?.fromSetId === setId) skipRest()
      return
    }
    const lt = info.ex.logType
    const timed = stopwatch?.setId === setId ? await stopStopwatch() : null
    const fresh: WorkoutSet = timed != null ? { ...s, durationSec: timed } : s
    const eff = effective(fresh, info.ghosts.get(setId))
    if (lt === 'weight_reps' && eff.weightKg == null) return openPad(setId, 'weight')
    if (lt !== 'duration' && eff.reps == null) return openPad(setId, 'reps')
    if (lt === 'duration' && eff.durationSec == null) return openPad(setId, 'duration')

    tap()
    if (latest.current.pad) setPad(null)
    // v3: the dock's green "rest is over" names this set; the tick answers it.
    dismissRestOver()
    const done = await toggleSetDone(setId, {
      weightKg: lt === 'bodyweight_reps' ? (eff.weightKg ?? 0) : eff.weightKg,
      reps: lt === 'duration' ? fresh.reps : eff.reps,
      durationSec: lt === 'duration' ? eff.durationSec : null,
    })
    if (!done) return
    const after = sets.map((x) => (x.id === setId ? done : x))

    // PR check against other sessions + sets ticked earlier today.
    const kinds = prsForLiveSet(
      done,
      info.prior,
      after.filter((x) => x.exerciseId === done.exerciseId),
      info.traits,
    )
    if (kinds.length) setFreshPrId(setId)
    // The banner and the heavy haptic are for load records (weight / e1RM). A rep record at a
    // known weight is marked quietly on its row and listed in the summary.
    if (kinds.includes('weight') || kinds.includes('e1rm')) {
      heavy()
      const w = done.weightKg ?? 0
      const bwOnly = lt === 'bodyweight_reps' && w === 0
      const wText =
        lt === 'bodyweight_reps' ? `${w < 0 ? '−' : '+'}${formatWeight(Math.abs(w), units)}` : formatWeight(w, units)
      const text = bwOnly ? `${done.reps} ${t.reps}` : `${wText} ${unitLabel} × ${done.reps}`
      setPrNotice({
        id: Date.now(),
        value: <LoadText kg={done.weightKg} reps={done.reps} logType={lt} />,
        text,
        exercise: info.name,
      })
    }

    // Superset advance + rest.
    const bySe = new Map<string, WorkoutSet[]>()
    for (const e of session.exercises) bySe.set(e.id, [])
    for (const x of after) bySe.get(x.sessionExerciseId)?.push(x)
    const next = afterTick(session.exercises, bySe, setId)
    setFocusSetId(next.focusSetId)
    if (next.focusSetId) ensureVisible(next.focusSetId, true, 'focus')

    const restSec = info.se.restSec
    if (next.rest && settings.autoStartRest && restSec > 0) {
      startRest(restSec, {
        label: info.name,
        ...describeRest(next.nextSetId, info.se.id, after),
        sessionId: session.id,
        fromSessionExerciseId: info.se.id,
        fromSetId: setId,
      })
    }
  }

  /**
   * Keep the running rest's "next" line (dock, scoreboard, notification) true when that set is
   * edited, deleted or changes kind during the rest. Called whenever a block registers fresh
   * ghosts (every block render) and after the page renders; updateRestMeta ignores no-ops.
   */
  const refreshRestMeta = useCallback(() => {
    const m = getRestMeta()
    if (!m || m.sessionId !== latest.current.session.id || !m.fromSessionExerciseId) return
    const fresh = describeRest(m.nextSetId, m.fromSessionExerciseId, latest.current.sets, m.sessionExerciseId)
    if (fresh) updateRestMeta(fresh)
  }, [describeRest])
  useEffect(() => {
    if (sets) refreshRestMeta()
  })

  /* ── other row actions ── */

  const actions = useMemo<WorkoutActions>(
    () => ({
      toggle: (id) => void toggle(id),
      openPad,
      register: (info) => {
        const before = registry.current.get(info.se.id)
        registry.current.set(info.se.id, info)
        refreshRestMeta()
        // The log bar names the next set from the registry: re-render once its block is ready
        // or that set's ghost (the value the bar shows) changes.
        const up = nextUpRef.current
        if (up && info.numbers.has(up) && (!before || before.ready !== info.ready || JSON.stringify(before.ghosts.get(up) ?? null) !== JSON.stringify(info.ghosts.get(up) ?? null))) bumpRegistry()
        // The keypad reads its step from the registry while rendering: re-render it when the open
        // exercise's step changes (blocks register after the page has rendered).
        if (before && before.incrementKg !== info.incrementKg) {
          const pad = latest.current.pad
          const padSet = pad && latest.current.sets.find((x) => x.id === pad.setId)
          if (padSet?.sessionExerciseId === info.se.id) bumpRegistry()
        }
      },
      copyPrevious: (setId) => {
        const s = latest.current.sets.find((x) => x.id === setId)
        const prev = s && registry.current.get(s.sessionExerciseId)?.previous.get(setId)
        if (!s || !prev) return
        tap()
        void updateSet(setId, {
          weightKg: prev.weightKg,
          reps: prev.reps,
          durationSec: prev.durationSec ?? null,
        })
      },
      deleteSet: (setId) => {
        const s = latest.current.sets.find((x) => x.id === setId)
        if (!s) return
        const n = registry.current.get(s.sessionExerciseId)?.numbers.get(setId) ?? s.index + 1
        if (latest.current.pad?.setId === setId) setPad(null)
        if (latest.current.stopwatch?.setId === setId) useStopwatch.getState().clear()
        tap()
        void removeSet(setId).then(() =>
          undoToast(workoutStrings[latest.current.locale].setDeleted(n), () =>
            void restoreSet(s).then((r) => {
              const t = workoutStrings[latest.current.locale]
              if (r === 'exercise-gone') toastError(t.restoreSetGone)
              else if (r === 'ended') toastError(t.restoreEnded)
            }),
          ),
        )
      },
      addSet: (seId) => {
        tap()
        void addSet(latest.current.session.id, seId).then((s) => s && ensureVisible(s.id))
      },
      openSetSheet: (setId) => {
        setPad(null)
        setSheet.show(setId)
      },
      openMenu: (seId) => {
        setPad(null)
        menu.show(seId)
      },
      openRest: (seId) => rest.show(seId),
      openSetup: (exerciseId) => {
        setPad(null)
        setup.show(exerciseId)
      },
      openTechnique: (exerciseId) => technique.show(exerciseId),
      toggleStopwatch: (setId) => {
        const sw = latest.current.stopwatch
        if (sw?.setId === setId) {
          tap()
          void stopStopwatch()
          return
        }
        if (sw) void stopStopwatch()
        tap()
        setPad(null)
        const exerciseId = latest.current.sets.find((x) => x.id === setId)?.exerciseId
        useStopwatch.getState().start({ sessionId: latest.current.session.id, setId, exerciseId, startedAt: Date.now() })
      },
    }),
    // Sheet `show`/`hide` only call stable state setters; handlers read state from `latest`.
    [toggle, openPad, ensureVisible, stopStopwatch, refreshRestMeta, undoToast, bumpRegistry],
  )

  /* ── exercise ⋯ actions ── */

  const onMenu = async (a: MenuAction) => {
    const seId = menu.data
    const se = session.exercises.find((e) => e.id === seId)
    if (!se) return
    const info = registry.current.get(se.id)
    const ex = lookup(se.exerciseId)
    const name = L.text(ex.name)
    menu.hide()
    switch (a) {
      case 'replace':
        return picker.show({ mode: 'replace', seId: se.id })
      case 'technique':
        return technique.show(se.exerciseId)
      case 'setup':
        return setup.show(se.exerciseId)
      case 'rest':
        return rest.show(se.id)
      case 'warmups': {
        const own = setsBySe.get(se.id) ?? []
        const first = own.find((s) => s.kind !== 'warmup')
        const eff = first && info ? effective(first, info.ghosts.get(first.id)) : null
        const ramp = warmupsFor(eff?.weightKg, {
          reps: eff?.reps ?? se.repMin,
          equipment: ex.equipment,
          barKg: settings.barKg,
          stepKg: info?.incrementKg ?? ex.incrementKg,
          units: settings.units,
        })
        if (!ramp) return void toast(t.warmupsNeedWeight)
        if (!ramp.length) return void toast(t.warmupsTooLight)
        const n = await insertWarmupSets(session.id, se.id, ramp)
        tap()
        return void toast(t.warmupsAdded(n))
      }
      case 'superset':
        return void supersetWithNext(session.id, se.id)
      case 'ungroup':
        return void leaveSuperset(session.id, se.id)
      case 'up':
      case 'down':
        return void moveSessionExercise(session.id, se.id, a === 'up' ? -1 : 1)
      case 'remove': {
        const position = session.exercises.findIndex((e) => e.id === se.id)
        const snapshot = [...(setsBySe.get(se.id) ?? [])]
        if (pad && snapshot.some((s) => s.id === pad.setId)) setPad(null)
        if (stopwatch && snapshot.some((s) => s.id === stopwatch.setId)) useStopwatch.getState().clear()
        await removeSessionExercise(session.id, se.id)
        undoToast(t.removedExercise(name), () =>
          void restoreSessionExercise(session.id, se, position, snapshot).then(
            (ok) => ok || toastError(workoutStrings[latest.current.locale].restoreEnded),
          ),
        )
        return
      }
    }
  }

  /* ── finish / discard ── */

  const snapshot = () => ({
    session: structuredClone(session),
    sets: structuredClone(sets ?? []),
  })
  const restoreLater = (snap: { session: Session; sets: WorkoutSet[] }) => async () => {
    const ok = await restoreSession(snap.session, snap.sets)
    if (ok) hashNavigate(routes.workout)
    else toastError(workoutStrings[latest.current.locale].restoreBlocked)
  }

  const doFinish = async () => {
    const snap = snapshot()
    leaving.current = true
    await stopStopwatch()
    setPad(null)
    const res = await finishSession(session.id)
    skipRest()
    // v2: end the live-workout notification / watch session focus mode may have started.
    void getWorkoutSession().stop().catch(() => undefined)
    finish.hide()
    // Undo toasts of this workout ("Set 2 deleted") no longer apply once it is finished.
    dismissUndoToasts()
    if (!res) {
      leaveWorkout()
      toastUndo(t.notSaved, restoreLater(snap))
      return
    }
    success()
    hashNavigate(routes.summary(session.id), { replace: true })
  }

  const doDiscard = async () => {
    const snap = snapshot()
    leaving.current = true
    setPad(null)
    useStopwatch.getState().clear()
    await discardSession(session.id)
    skipRest()
    void getWorkoutSession().stop().catch(() => undefined)
    finish.hide()
    dismissUndoToasts()
    leaveWorkout()
    toastUndo(t.discarded(session.title), restoreLater(snap))
  }

  /* ── resume: bring the set you're on into view once ── */

  const resumed = useRef(false)
  useLayoutEffect(() => {
    if (resumed.current || !sets) return
    resumed.current = true
    if (sets.some((s) => s.done) && nextUpId) ensureVisible(nextUpId, false)
  }, [sets, nextUpId, ensureVisible])

  const ctx = useMemo<WorkoutCtx>(
    () => ({
      sessionId: session.id,
      units,
      rtl,
      pad,
      nextUpId,
      freshPrId,
      showRpe: settings.showRpe,
      stopwatch,
      actions,
    }),
    [session.id, units, rtl, pad, nextUpId, freshPrId, settings.showRpe, stopwatch, actions],
  )

  /* ── pad target ── */

  const padSet = pad ? sets?.find((s) => s.id === pad.setId) : undefined
  const padInfo = padSet ? registry.current.get(padSet.sessionExerciseId) : undefined
  // "✓ רישום" on the last field of an open set: tick it with what was typed (closes the pad, starts the rest).
  const padLog = useMemo(() => {
    if (!pad || !padSet || !padInfo || padSet.done) return null
    const last = padInfo.ex.logType === 'duration' ? pad.field === 'duration' : pad.field === 'reps'
    if (!last) return null
    const setId = pad.setId
    return (typed: Partial<Values>) => void toggle(setId, typed)
  }, [pad, padSet, padInfo, toggle])
  const padNext = useMemo(() => {
    if (!pad || !padSet || !padInfo) return null
    if (pad.field === 'weight') return () => setPad({ setId: pad.setId, field: 'reps' })
    const i = order.findIndex((s) => s.id === pad.setId)
    const nxt = order.slice(i + 1).find((s) => !s.done)
    if (!nxt) return null
    const nInfo = registry.current.get(nxt.sessionExerciseId)
    const field: PadField = nInfo?.ex.logType === 'duration' ? 'duration' : 'weight'
    return () => {
      setPad({ setId: nxt.id, field })
      ensureVisible(nxt.id)
    }
  }, [pad, padSet, padInfo, order, ensureVisible])

  const dismissPr = useCallback(() => setPrNotice(null), [])

  // v3 (§3.11): classic mode's one tap, the sticky "✓ סט 2 · 70 ק״ג × 10" bar and the scoreboard's action.
  const resting = useTimer((x) => x.endsAt != null || x.pausedLeftSec != null)
  const nextUp = (() => {
    const set = nextUpId ? sets?.find((x) => x.id === nextUpId) : undefined
    const info = set ? registry.current.get(set.sessionExerciseId) : undefined
    if (!set || !info || !info.ready) return null
    const number = info.numbers.get(set.id) ?? set.index + 1
    const label = nextSetText({ locale, units, kind: set.kind, number, logType: info.ex.logType, values: effective(set, info.ghosts.get(set.id)), perHand: info.ex.perHand })
    return { setId: set.id, number, warmup: set.kind === 'warmup', label, exercise: info.name }
  })()
  const logNext = nextUp ? () => void toggle(nextUp.setId) : null
  const openFinish = () => {
    setPad(null)
    finish.show(true)
  }
  const openAdd = () => {
    setPad(null)
    picker.show({ mode: 'add' })
  }

  /* ── render ── */

  const blocks = groupBlocks(session.exercises)
  const menuSe = session.exercises.find((e) => e.id === menu.data)
  const menuIdx = menuSe ? session.exercises.indexOf(menuSe) : -1
  const restSe = session.exercises.find((e) => e.id === rest.data)
  const setSheetSet = sets?.find((s) => s.id === setSheet.data)
  const setSheetInfo = setSheetSet ? registry.current.get(setSheetSet.sessionExerciseId) : undefined
  const setupEx = setup.data ? lookup(setup.data) : null
  // The step the block uses without a step of the lifter's own (inferred from logged loads).
  const setupIncrement = (exerciseId: string | null) => {
    if (!exerciseId || prefsMap.get(exerciseId)?.incrementKg != null) return undefined
    for (const info of registry.current.values()) if (info.ex.id === exerciseId) return info.incrementKg
    return undefined
  }
  const replaceSe =
    picker.data?.mode === 'replace'
      ? session.exercises.find((e) => e.id === (picker.data as { seId: string }).seId)
      : undefined
  const title = t.workoutTitle(session.title)
  // Template focus text follows the current language; the lifter's own wording stays as written.
  const focus = localizedFocus(session.focus, locale)

  return (
    <WorkoutContext.Provider value={ctx}>
      <PageHeader
        title={title}
        compactTitleShort={session.title}
        leading={<DayTag index={dayIndex} label={session.title} size="lg" />}
        subtitle={
          largeText ? (
            // Large text: the clock moves under the title so the top bar keeps room for "Finish".
            <>
              {focus && <>{focus} · </>}
              <Elapsed since={session.startedAt} label={t.elapsed} className="text-ink-2" />
              {endsAt != null && (
                <>
                  {' · '}
                  <EndEstimate at={endsAt} className="text-ink-3" />
                </>
              )}
            </>
          ) : focus || endsAt != null ? (
            <MetaLine>
              {[
                focus && <span key="f">{focus}</span>,
                endsAt != null && <EndEstimate key="e" at={endsAt} className="text-caption text-ink-3" />,
              ].filter(Boolean)}
            </MetaLine>
          ) : undefined
        }
        back="/"
        backLabel={t.leave}
        actions={
          <>
            {!largeText && <Elapsed since={session.startedAt} label={t.elapsed} className="px-1 text-label text-ink-2" />}
            {/* v2: the same workout in focus mode (one set at a time). The two are views of one
                screen: replace, so back / minimise leave the workout instead of ping-ponging. */}
            <IconButton label={focusStrings[locale].openFocus} icon={<TargetIcon />} onClick={() => hashNavigate(routes.focus, { replace: true })} />
            <Button variant="ghost" onClick={openFinish}>
              {t.finish}
            </Button>
          </>
        }
      />

      {!sets ? (
        <BlocksSkeleton />
      ) : session.exercises.length === 0 ? (
        <EmptyState
          title={t.emptyTitle}
          description={t.emptyBody}
          action={{
            label: t.addExercise,
            icon: <PlusIcon weight="bold" />,
            onClick: openAdd,
          }}
        />
      ) : (
        <div className="flex flex-col gap-8 pt-2">
          {blocks.map((b) =>
            b.kind === 'single' ? (
              <ExerciseBlock
                key={b.exercises[0].id}
                se={b.exercises[0]}
                ex={lookup(b.exercises[0].exerciseId)}
                sets={setsBySe.get(b.exercises[0].id) ?? []}
                prefs={prefsMap.get(b.exercises[0].exerciseId)}
                targetKg={targets.get(b.exercises[0].id)}
              />
            ) : (
              <div
                key={b.group}
                role="group"
                aria-label={t.superset}
                className="flex flex-col gap-6 border-y border-line py-4"
              >
                <p className="flex items-center gap-2 px-4 text-label text-ink">
                  <LinkIcon size={18} weight="bold" aria-hidden />
                  {t.superset}
                  <span className="min-w-0 truncate text-caption font-normal text-ink-2">· {t.supersetHint}</span>
                </p>
                {b.exercises.map((se, i) => (
                  <ExerciseBlock
                    key={se.id}
                    se={se}
                    ex={lookup(se.exerciseId)}
                    sets={setsBySe.get(se.id) ?? []}
                    prefs={prefsMap.get(se.exerciseId)}
                    supersetIndex={i + 1}
                    targetKg={targets.get(se.id)}
                  />
                ))}
              </div>
            ),
          )}
        </div>
      )}

      {session.exercises.length > 0 && (
        <div ref={endActionsRef} className="mt-8 flex flex-col gap-3 px-4">
          <div className="grid grid-cols-2 gap-3">
            <Button variant="secondary" block icon={<PlusIcon weight="bold" />} onClick={openAdd}>
              {t.addExercise}
            </Button>
            {/* v3 (§10.1 row 9): a warm-up linked to this workout. */}
            <Button variant="secondary" block icon={<PersonSimpleRunIcon />} onClick={() => setCardio(true)}>
              {a.pickCardio}
            </Button>
          </div>
          <Button size="lg" block onClick={openFinish}>
            {t.finishWorkout}
          </Button>
        </div>
      )}

      {/* Keeps the last rows clear of the docked keypad / rest timer. */}
      <div
        aria-hidden
        className="h-[calc(var(--rest-dock-h,0px)+var(--pad-dock-h,0px)+var(--log-bar-h,0px)+1.5rem+var(--safe-bottom))] shrink-0"
      />

      {nextUp && logNext && !pad && <LogBar label={nextUp.label} exercise={nextUp.exercise} action={t.logBarAction} resting={resting} onLog={logNext} />}
      {/* While typing the rest is a slim strip under the keypad; at large text the countdown folds
          into the keypad header instead. */}
      <RestDock
        hidden={largeText && !!pad}
        slim={!largeText && !!pad}
        sessionId={session.id}
        log={
          nextUp && logNext
            ? { label: tplText(focusStrings[locale][nextUp.warmup ? 'primaryLogWarmup' : 'primaryLog'], { n: String(nextUp.number) }), onLog: logNext }
            : null
        }
      />
      {pad && padSet && padInfo && (
        <PadDockMeasured>
          <PadDock
            set={padSet}
            field={pad.field}
            ex={padInfo.ex}
            exerciseName={padInfo.name}
            number={padInfo.numbers.get(padSet.id) ?? padSet.index + 1}
            ghost={padInfo.ghosts.get(padSet.id)}
            incrementKg={padInfo.incrementKg}
            units={units}
            onNext={padNext}
            onLog={padLog}
            onClose={() => setPad(null)}
            onPlates={(kg) => plates.show(kg)}
            captureKeyboard={!plates.open}
          />
        </PadDockMeasured>
      )}

      <PRBanner notice={prNotice} onDismiss={dismissPr} />

      {/* Sheets */}
      <ExerciseMenuSheet
        open={menu.open}
        onOpenChange={menu.onOpenChange}
        name={menuSe ? L.text(lookup(menuSe.exerciseId).name) : ''}
        canUp={!!menuSe && movedExercises(session.exercises, menuSe.id, -1) != null}
        canDown={!!menuSe && movedExercises(session.exercises, menuSe.id, 1) != null}
        canSuperset={menuIdx >= 0 && menuIdx < session.exercises.length - 1}
        inSuperset={
          !!menuSe && groupBlocks(session.exercises).some((b) => b.kind === 'superset' && b.exercises.includes(menuSe))
        }
        canWarmup={
          !!menuSe &&
          lookup(menuSe.exerciseId).logType === 'weight_reps' &&
          !(setsBySe.get(menuSe.id) ?? []).some((s) => s.kind === 'warmup')
        }
        onAction={(a) => void onMenu(a)}
      />
      <RestSheet
        open={rest.open}
        onOpenChange={rest.onOpenChange}
        name={restSe ? L.text(lookup(restSe.exerciseId).name) : ''}
        value={restSe?.restSec ?? 0}
        onChange={(sec) => restSe && void patchSessionExercise(session.id, restSe.id, { restSec: sec })}
      />
      <SetupSheet
        open={setup.open}
        onOpenChange={setup.onOpenChange}
        exerciseId={setup.data ?? ''}
        name={setupEx ? L.text(setupEx.name) : ''}
        prefs={setup.data ? prefsMap.get(setup.data) : undefined}
        defaultIncrementKg={setupIncrement(setup.data) ?? setupEx?.incrementKg ?? 2.5}
        units={units}
      />
      <SetSheet
        open={setSheet.open}
        onOpenChange={setSheet.onOpenChange}
        title={
          setSheetSet && setSheetInfo
            ? setSheetSet.kind === 'warmup'
              ? t.warmupLabel(setSheetInfo.numbers.get(setSheetSet.id) ?? 1)
              : t.setLabel(setSheetInfo.numbers.get(setSheetSet.id) ?? setSheetSet.index + 1)
            : ''
        }
        description={setSheetInfo?.name ?? ''}
        kind={setSheetSet?.kind ?? 'normal'}
        rpe={setSheetSet?.rpe ?? null}
        showRpe={settings.showRpe}
        onKind={(k: SetKind) => {
          if (!setSheetSet) return
          tap()
          void updateSet(setSheetSet.id, { kind: k })
          setSheet.hide()
        }}
        onRpe={(r) => setSheetSet && void updateSet(setSheetSet.id, { rpe: r })}
        onDelete={() => {
          if (!setSheetSet) return
          setSheet.hide()
          actions.deleteSet(setSheetSet.id)
        }}
      />
      <TechniqueSheet
        open={technique.open}
        onOpenChange={technique.onOpenChange}
        exerciseId={technique.data}
        name={technique.data ? L.text(lookup(technique.data).name) : ''}
      />
      <ExercisePickerSheet
        open={picker.open}
        onOpenChange={picker.onOpenChange}
        title={replaceSe ? t.replaceTitle(L.text(lookup(replaceSe.exerciseId).name)) : t.addExerciseTitle}
        excludeIds={replaceSe ? [replaceSe.exerciseId] : session.exercises.map((e) => e.exerciseId)}
        suggestedIds={replaceSe ? lookup(replaceSe.exerciseId).alternatives : undefined}
        onPick={async (exerciseId) => {
          const ex = lookup(exerciseId)
          picker.hide()
          if (replaceSe) {
            // A hold being timed belonged to the old exercise: it does not carry over.
            const sw = latest.current.stopwatch
            if (sw && (setsBySe.get(replaceSe.id) ?? []).some((x) => x.id === sw.setId)) useStopwatch.getState().clear()
            // With sets already ticked the exercise splits: the logged sets stay under the old
            // name and the new exercise continues as its own block right below.
            const se = await replaceSessionExercise(session.id, replaceSe.id, ex)
            if (se) scrollToExercise(se.id)
          } else {
            const se = await addExerciseToSession(session.id, ex, { sets: 3 })
            if (se) scrollToExercise(se.id)
          }
        }}
      />
      <PlateCalculatorSheet open={plates.open} onOpenChange={plates.onOpenChange} targetKg={plates.data ?? null} />
      <ActivitySheet open={cardio} onOpenChange={setCardio} step="cardio" sessionId={session.id} />
      <FinishSheet
        open={finish.open}
        onOpenChange={finish.onOpenChange}
        session={session}
        sets={sets ?? []}
        lookup={lookup}
        title={session.title}
        onFinish={doFinish}
        onDiscard={() => void doDiscard()}
      />
    </WorkoutContext.Provider>
  )
}

/**
 * Leave the logging screen after a discard (or an empty finish) by going BACK to the screen the
 * workout was opened from (normally Train), instead of replacing /workout with a second Train
 * entry (back would then show Train again). On the web the closing sheets first consume their
 * history entry; the pop waits for that so it never overshoots.
 */
function leaveWorkout() {
  let frames = 0
  const go = () => {
    if (isOverlayEntry(history.state)) {
      if (frames++ < 90) return void requestAnimationFrame(go)
      return hashNavigate('/', { replace: true })
    }
    goBack('/')
  }
  go()
}

/** The keypad's typed values that are set (an empty field leaves the stored value alone). */
function withoutNulls(v: Partial<Values>): Partial<WorkoutSet> {
  const out: Partial<WorkoutSet> = {}
  if (v.weightKg != null) out.weightKg = v.weightKg
  if (v.reps != null) out.reps = v.reps
  if (v.durationSec != null) out.durationSec = v.durationSec
  return out
}

function groupBySe(session: Session, sets: WorkoutSet[]) {
  const m = new Map<string, WorkoutSet[]>()
  for (const e of session.exercises) m.set(e.id, [])
  for (const s of sets) m.get(s.sessionExerciseId)?.push(s)
  return m
}

/** The workout clock in the top bar (re-renders itself only, once a second). */
function Elapsed({ since, label, className }: { since: number; label: string; className?: string }) {
  const now = useNow(1000)
  return (
    <span className={className} role="timer" aria-label={label}>
      <Duration seconds={(now - since) / 1000} />
    </span>
  )
}

/** Bring a just-added exercise's header to the top once it has rendered. */
function scrollToExercise(seId: string) {
  let tries = 0
  const run = () => {
    const el = document.querySelector<HTMLElement>(`[data-se-id="${CSS.escape(seId)}"]`)
    if (!el || !el.querySelector('[data-set-id]')) {
      if (tries++ < 30) requestAnimationFrame(run)
      return
    }
    const top = el.getBoundingClientRect().top + window.scrollY - 64
    window.scrollTo({
      top,
      behavior: prefersReducedMotion() ? 'auto' : 'smooth',
    })
  }
  requestAnimationFrame(run)
}

/** Publishes the keypad height as --pad-dock-h so the page can keep rows clear of it. */
function PadDockMeasured({ children }: { children: React.ReactNode }) {
  const ref = useRef<HTMLDivElement>(null)
  useLayoutEffect(() => {
    const root = document.documentElement
    const el = ref.current?.firstElementChild as HTMLElement | null
    if (!el) return
    const apply = () => root.style.setProperty('--pad-dock-h', `${el.offsetHeight}px`)
    apply()
    const ro = new ResizeObserver(apply)
    ro.observe(el)
    return () => {
      ro.disconnect()
      root.style.setProperty('--pad-dock-h', '0px')
    }
  }, [])
  return <div ref={ref}>{children}</div>
}

/* ───────────────────────── Loading ───────────────────────── */

function WorkoutSkeleton() {
  return (
    <div className="pt-safe">
      <div className="h-12" />
      <div className="flex items-center gap-3 px-4 pb-4 pt-1">
        <Skeleton className="size-10" />
        <Skeleton className="h-7 w-32" />
      </div>
      <BlocksSkeleton />
    </div>
  )
}

function BlocksSkeleton() {
  return (
    <SkeletonGroup className="flex flex-col gap-8 pt-2">
      {[0, 1].map((k) => (
        <div key={k} className="flex flex-col gap-2 px-4">
          <Skeleton className="h-6 w-48" />
          <Skeleton className="h-4 w-36" />
          <div className="mt-3 flex flex-col gap-1">
            {[0, 1, 2, 3].map((i) => (
              <div key={i} className={GRID}>
                <Skeleton className="h-14" />
                <Skeleton className="h-14 opacity-50" />
                <Skeleton className="h-14" />
                <Skeleton className="h-14" />
                <Skeleton className="h-14" />
              </div>
            ))}
          </div>
        </div>
      ))}
    </SkeletonGroup>
  )
}
