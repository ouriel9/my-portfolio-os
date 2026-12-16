/**
 * The v3 focus screen (V3-WORKOUT-UX §3): an owner mid-set, sweaty, one hand, glancing for under a
 * second, always sees what to do next and logs a set with one tap.
 *
 *   top bar 48       "A · 23:41 · 11/32" · ⌄ · (2b) ♥ chip · kcal
 *   watch strip 32   (2b) only while the recording waits for the watch app
 *   ticks 4          one per set
 *   exercise 54/46   name + "סט 3 מתוך 4 ●●◐○" (REST · next exercise: "✓ התרגיל הושלם · …")
 *   state label      מנוחה / עוד רגע / ▶ עכשיו / החזקה
 *   (station card)   REST · next exercise, GO · intro
 *   hero             REST: the time left · GO: the target · HOLD: the hold's clock
 *   time bar 8       REST and HOLD
 *   sub-line         "הבא: … · בפעם הקודמת …" / late / started
 *   (2b) recovery    REST
 *   rest pills       [פחות 15 שנ׳] [עוד 30 שנ׳]
 *   logged card      the set just logged, correctable
 *   primary button   clamp(176px, 26vh, 240px): ONE action, LOG (tonal in REST, green in GO)
 *   utility row 56   ↶ ביטול · פרטים ⌃ · ⋯ עוד
 *
 * Every zone keeps its place; on a short screen the shrink order of §3.1 applies and nothing
 * scrolls. The display state is the same `liveView` the card and the watch show.
 */
import { lazy, Suspense, useEffect, useLayoutEffect, useMemo, useReducer, useRef, useState } from 'react'
import { useLocation } from 'wouter'
import { navigate as hashNavigate } from 'wouter/use-hash-location'
import { useLatestBodyweight } from '@/app/hooks'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { setSessionEffort } from '@/core/effort'
import { FALLBACK_KG } from '@/core/heartRate'
import { traitsOf } from '@/core/stats'
import type { Session } from '@/core/types'
import { useExerciseLookup, useSelectableExercises } from '@/data/library'
import { hasClip } from '@/demo3d/clip-ids'
import { exerciseLoop } from '@/demo3d/still/exerciseLoops'
import { ActivitySheet } from '@/features/activities/components/ActivitySheet'
import { ExercisePickerSheet } from '@/features/exercises/components/ExercisePickerSheet'
import { startStretchSession } from '@/features/stretching/startStretch'
import { queueEffortAsk } from '@/features/workout/effortAsk'
import { FinishSheet } from '@/features/workout/components/FinishSheet'
import { LoadText, VolumeText } from '@/features/workout/components/LoadText'
import { liveTotals } from '@/features/workout/logic'
import { tpl, tplText } from '@/features/workout/tpl'
import { useL, useLocale, useStrings } from '@/i18n'
import { success, tap as tapHaptic } from '@/native/haptics'
import { acquireKeepAwake } from '@/native/keepAwake'
import { cn } from '@/ui/cn'
import { Duration, formatClock } from '@/ui/Duration'
import { CaretDownIcon, CheckCircleIcon, CheckIcon, PlayIcon, SkipForwardIcon, StopIcon } from '@/ui/icons'
import { IconButton } from '@/ui/IconButton'
import { useReducedMotion } from '@/ui/motion'
import { Num } from '@/ui/Num'
import { useUnits } from '@/ui/units'
import { toastError } from '@/ui/Toaster'
import { useTopBarInset } from '@/ui/useStickyActionInset'
import { AdjustSheet, type AdjustField } from './components/AdjustSheet'
import { DoneGarmin } from './components/DoneGarmin'
import { DoneView } from './components/DoneView'
import { EffortSheet } from './components/EffortSheet'
import { FocusMenu, JumpSheet, ReplaceSheet } from './components/FocusMenu'
import { HrChip, KcalChip, WatchStrip, type FocusLive } from './components/GarminChips'
import { useFocusLive } from './useFocusLive'
import { useWorkoutEnd } from '@/features/workout/useWorkoutEnd'
import { EndEstimate } from '@/features/workout/components/EndEstimate'
import { doneHrFrom } from './watchLive'
import { CoolDownOffer } from './stretch/CoolDownOffer'
import { stretchRunStrings } from './stretch/strings'
import { ClockHero, LoadHero } from './components/Hero'
import { restClock } from '@/features/timer/restDisplay'
import { Overtime } from '@/features/timer/RestCount'
import { Load } from './components/Load'
import { LoggedCard } from './components/LoggedCard'
import { DemoButton, ExerciseBlock, LiveRegion, LoopButton, NARROW_PX, ProgressTicks, RestPills, StateLabel, TimeBar, useViewport, type LabelTone } from './components/parts'
import { PlausibilitySheet, type PlausibilityAsk } from './components/PlausibilitySheet'
import { RecoveryRow } from './components/RecoveryRow'
import { SamsungTip } from './components/SamsungTip'
import { StationCard } from './components/StationCard'
import { UtilityRow } from './components/UtilityRow'
import type { Transition } from './controller'
import { liveView } from './liveView'
import { LOG_GUARD_MS, progress, type FocusPlan, type FocusState, type FocusValues, type PlanExercise, type PlanSet } from './machine'
import { focusScreen, loopRole, loopSize, MAX_SHRINK, spokenRest, type FocusScreen } from './screen'
import { toSessionPlan, toSnapshot } from './sessionPlan'
import { focusStrings } from './strings'
import type { FocusController } from './useFocusController'
import { lastLoggedSet, lastTimeMoment, plausibilityRef, repsPlausibility, undoSourceKey, weightPlausibility } from './view'

type T = (typeof focusStrings)['en']

/** What the keypad edits: the GO target (SET_NEXT) or the set just logged (SET_WEIGHT / SET_REPS). */
type Adjust = { target: 'go' | 'logged'; setId: string; fields: AdjustField[]; initial: FocusValues; firstField?: AdjustField } | null
type Plaus = { ask: PlausibilityAsk; apply: (v: number) => void; edit: () => void } | null

/** The smart screen-awake window after any tap (§3.9). */
const TAP_AWAKE_MS = 10_000

/** The 3D viewer and its panels load on the first tap on "Demo", never with the workout screen. */
const DemoSheet = lazy(() => import('./components/DemoSheet'))

export function FocusMain({ session, c }: { session: Session; c: FocusController }) {
  const t = useStrings(focusStrings)
  const L = useL()
  const locale = useLocale()
  const units = useUnits()
  const settings = useSettings()
  const lookup = useExerciseLookup()
  const allExercises = useSelectableExercises()
  const bw = useLatestBodyweight() ?? null
  const reduced = useReducedMotion()
  const [, navigate] = useLocation()
  const plan = c.plan!
  const state = c.state!
  const { w, h } = useViewport()
  const narrow = w < NARROW_PX

  /* ── 3.2 (requests §17): the estimated end, from the sets left, this workout's pace and the rests ── */
  const etaLive = useMemo(
    () => ({
      skipped: Object.keys(state.status).filter((id) => state.status[id] === 'skipped'),
      current: state.cursor.phase === 'working' && state.cursor.setId ? { setId: state.cursor.setId, startedAt: state.cursor.phaseStartedAt } : null,
      restEndsAt: state.cursor.phase === 'rest' ? (state.cursor.restEndsAt ?? null) : null,
    }),
    [state.status, state.cursor],
  )
  const endsAt = useWorkoutEnd(session, etaLive)

  /* ── the model: the same display state the card and the watch get ── */
  const sp = useMemo(
    () => toSessionPlan(plan, state, { units, locale, watchLanguage: locale, mediaControl: false, garmin: false }),
    [plan, state, units, locale],
  )
  const snap = useMemo(() => toSnapshot(plan, state, c.extras), [plan, state, c.extras])
  const now = useAlignedNow(clockAnchor(state, plan))
  const lv = liveView(sp, snap, now)
  const s = focusScreen(plan, state, lv, now, snap.logged?.durationSec ?? null)
  // 3.2 (requests §9, D64): the rest count as the owner chose it; the bar and colours stay on the time left.
  const restCount = restClock(s.restLeftSec, s.restTotalSec, settings)

  /* ── Garmin 2b: heart rate, live kcal, recovery (REST), the watch strip ── */
  const restRow = s.kind === 'rest' && s.logged ? c.sets.find((x) => x.id === s.logged!.setId) : undefined
  const live = useFocusLive(session, {
    now,
    kg: session.bodyweightKg ?? bw,
    restSet: restRow?.completedAt ? { startedAt: restRow.startedAt ?? null, completedAt: restRow.completedAt } : null,
  })
  const ex = s.exercise
  const info = s.set ? c.info[s.set.exerciseIndex] : undefined
  // The exercise loop (§3.13): the picture of the exercise on screen (REST · next exercise: the next one), if it has one.
  const clipId = info?.ex.animation ?? null
  const role = s.set && exerciseLoop(clipId) ? loopRole(s) : null

  /* ── sheets ── */
  const [menu, setMenu] = useState(false)
  const [jump, setJump] = useState(false)
  const [finish, setFinish] = useState(false)
  const [cardio, setCardio] = useState(false)
  const [replace, setReplace] = useState(false)
  const [search, setSearch] = useState(false)
  const [adjust, setAdjust] = useState<Adjust>(null)
  const [plaus, setPlaus] = useState<Plaus>(null)
  const [effort, setEffort] = useState(false)
  // The demo sheet (3.0.1): a look, not a step. Mounted on the first tap (its code is a lazy chunk), kept after for the close animation.
  const [demo, setDemo] = useState(false)
  const [demoLoaded, setDemoLoaded] = useState(false)
  const sheetOpen = demo || menu || jump || finish || cardio || replace || search || effort || adjust != null || plaus != null

  /* ── screen awake (§3.9): smart = holds, sheets and 10 s after a tap; always; off ── */
  const [tapAt, setTapAt] = useState(0)
  const tapFresh = useFreshUntil(tapAt + TAP_AWAKE_MS)
  const mode = settings.screenAwake ?? 'smart'
  const awake = mode === 'always' || (mode === 'smart' && (s.kind === 'hold' || sheetOpen || tapFresh))
  useEffect(() => {
    if (!awake) return
    return acquireKeepAwake()
  }, [awake])
  const onAnyTap = () => {
    const n = Date.now()
    if (n - tapAt > 1000) setTapAt(n)
  }

  /* ── moments: last 10 haptic, the LOG check, the live region ── */
  const vibrate = settings.restVibration
  const last10Key = s.kind === 'rest' && s.lv.last10 ? `${state.cursor.setId}|${state.cursor.restEndsAt}` : null
  useEffect(() => {
    if (last10Key && vibrate && document.visibilityState === 'visible') tapHaptic()
  }, [last10Key, vibrate])
  const [flashAt, setFlashAt] = useState(0)
  const flashing = useFreshUntil(flashAt + 400)
  const settling = useFreshUntil(s.guardUntil)
  // 3.0.1 (§2.6): the last set's "✓ done" puts DONE's Save under the finger; its bounce does nothing.
  const doneSettling = useFreshUntil(s.kind === 'done' && state.lastLogAt != null ? state.lastLogAt + LOG_GUARD_MS : 0)
  const announce = useAnnouncement(s, t)

  /* ── the shrink order (§3.1): grow the level until the column fits, never scroll ── */
  const col = useRef<HTMLDivElement>(null)
  const heroZone = useRef<HTMLDivElement>(null)
  const topRef = useRef<HTMLDivElement>(null)
  useTopBarInset(topRef)
  const shrinkKey = `${w}x${h}|${s.kind}|${s.lv.nextExercise}|${s.lv.intro}|${s.lv.late}|${s.lv.started}|${!!s.logged}|${live?.watch ?? ''}|${role ?? ''}`
  const shrink = useShrink(col, heroZone, shrinkKey)
  const loopPx = role ? loopSize(role, shrink, narrow) : 0

  /* ── actions ── */
  const openDetails = () => navigate(routes.focusDetails)
  const openDemo = () => {
    setDemoLoaded(true)
    setDemo(true)
  }
  const openFullLog = () => navigate(routes.workout, { replace: true })
  const onPrimary = () => {
    // 3.0.1 (§2.5): outside a set the button starts it, inside it logs it; a hold starts and ends as before.
    const starts = !s.timed && !s.inSet
    const logs = s.timed ? s.kind === 'hold' : s.inSet
    if (!(starts ? c.start() : c.log())) return
    if (vibrate) {
      if (logs) success()
      else tapHaptic()
    }
    if (logs && !reduced) setFlashAt(Date.now())
  }

  const exerciseOf = (set: PlanSet) => plan.exercises[set.exerciseIndex]
  const infoOf = (set: PlanSet) => c.info[set.exerciseIndex]

  /** The plausibility verdict for a weight typed for `set` (§3.7), or null when it is fine. */
  const weightAsk = (set: PlanSet, w: number, logged: boolean): PlausibilityAsk | null => {
    const e = exerciseOf(set)
    if (!e || e.logType !== 'weight_reps' || !(w > 0)) return null
    const rows = new Map(c.sets.filter((x) => x.sessionExerciseId === e.sessionExerciseId).map((x) => [x.id, x]))
    const earlier = e.sets.slice(0, set.setIndex).map((p) => {
      const r = rows.get(p.setId)
      return { kind: p.kind, weightKg: r?.done ? (r.weightKg ?? null) : p.target.weightKg, done: !!r?.done }
    })
    const firstWorking = e.sets.find((p) => p.kind !== 'warmup')
    let lastTopKg: number | null = null
    for (const x of infoOf(set)?.recent[0]?.sets ?? [])
      if (x.done && (x.kind === 'normal' || x.kind === 'failure') && x.weightKg != null && (lastTopKg == null || x.weightKg > lastTopKg)) lastTopKg = x.weightKg
    const plannedKg = logged ? null : set.target.weightKg
    const ref = plausibilityRef({ kind: set.kind, plannedKg, earlier, firstWorkingPlannedKg: firstWorking?.target.weightKg, lastTopKg })
    const v = weightPlausibility(w, ref, set.kind)
    if (!v.suspect) return null
    const fromLog = earlier.some((x) => x.done && (x.kind === 'normal' || x.kind === 'failure') && x.weightKg != null)
    const refKind = !fromLog && ref != null && plannedKg != null && Math.abs(ref - plannedKg) < 1e-6 ? 'planned' : 'last'
    return { kind: 'weight', value: w, suggest: v.suggest, ref, refKind }
  }
  const repsAsk = (set: PlanSet, r: number): PlausibilityAsk | null => {
    const e = exerciseOf(set)
    if (!e || e.logType === 'duration') return null
    const v = repsPlausibility(r, e.repMax)
    if (!v.suspect || v.suggest == null) return null
    return { kind: 'reps', value: r, suggest: v.suggest, target: e.repMin && e.repMin !== e.repMax ? `${e.repMin}–${e.repMax}` : String(e.repMax) }
  }

  /** Commits keypad values for the GO target or the logged set, after the plausibility check. */
  const commitAdjust = (a: NonNullable<Adjust>, values: Partial<FocusValues>) => {
    const set = findSet(plan, a.setId)
    if (!set) return
    const apply = (v: Partial<FocusValues>) => {
      if (a.target === 'go') {
        const next: { reps?: number | null; weightKg?: number | null } = {}
        if (v.reps !== undefined) next.reps = v.reps
        if (v.weightKg !== undefined) next.weightKg = v.weightKg
        if (Object.keys(next).length) c.dispatch({ type: 'SET_NEXT', setId: a.setId, ...next })
        if (v.durationSec !== undefined) c.editSet(a.setId, { durationSec: v.durationSec })
      } else c.editSet(a.setId, v)
    }
    const reopen = (v: Partial<FocusValues>) => () => setAdjust({ ...a, initial: { ...a.initial, ...v } })
    const wAsk = values.weightKg != null ? weightAsk(set, values.weightKg, a.target === 'logged') : null
    if (wAsk) {
      setPlaus({
        ask: wAsk,
        apply: (kg) => {
          const v = { ...values, weightKg: kg }
          const rAsk = v.reps != null ? repsAsk(set, v.reps) : null
          if (rAsk) setTimeout(() => setPlaus({ ask: rAsk, apply: (r) => apply({ ...v, reps: r }), edit: reopen(v) }), 0)
          else apply(v)
        },
        edit: reopen(values),
      })
      return
    }
    const rAsk = values.reps != null ? repsAsk(set, values.reps) : null
    if (rAsk) {
      setPlaus({ ask: rAsk, apply: (r) => apply({ ...values, reps: r }), edit: reopen(values) })
      return
    }
    apply(values)
  }

  // A value from the watch or the card is already applied: a suspect one opens as an edit of the
  // logged set the next time the screen is visible (§3.7).
  const checked = useRef(new Set<string>())
  const topEntry = state.history[state.history.length - 1]
  const nativeLogged = s.logged && topEntry?.source && topEntry.source !== 'app' && topEntry.logged.includes(s.logged.setId) ? s.logged : null
  useEffect(() => {
    if (!nativeLogged || checked.current.has(nativeLogged.setId) || sheetOpen) return
    checked.current.add(nativeLogged.setId)
    const kg = state.cursor.pendingWeight
    const ask = kg != null ? weightAsk(nativeLogged, kg, true) : null
    if (ask)
      setPlaus({
        ask,
        apply: (v) => c.editSet(nativeLogged.setId, { weightKg: v }),
        edit: () => setAdjust({ target: 'logged', setId: nativeLogged.setId, fields: ['weight'], initial: { weightKg: kg, reps: null, durationSec: null }, firstField: 'weight' }),
      })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [nativeLogged?.setId, sheetOpen])

  const openGoAdjust = () => {
    if (!s.set || !ex) return
    const fields: AdjustField[] =
      ex.logType === 'weight_reps' ? ['weight', 'reps'] : ex.logType === 'bodyweight_reps' ? ['reps', 'weight'] : s.go.weightKg != null && s.go.weightKg !== 0 ? ['duration', 'weight'] : ['duration']
    setAdjust({ target: 'go', setId: s.set.setId, fields, initial: s.go })
  }
  const openLoggedWeight = (set: PlanSet, values: FocusValues) => {
    const e = exerciseOf(set)
    const start = values.weightKg ?? set.target.weightKg ?? infoOf(set)?.previous.get(set.setId)?.weightKg ?? null
    setAdjust({
      target: 'logged',
      setId: set.setId,
      fields: e?.logType === 'duration' ? ['weight'] : ['weight', 'reps'],
      initial: { ...values, weightKg: values.weightKg ?? start },
      firstField: 'weight',
    })
  }

  /* ── undo (§3.8) ── */
  const chip = c.undoChip
  const chipLive = chip && (chip.plan || (chip.transition && chip.entry === topEntry))
  const caption = !chipLive ? '' : chip.plan === 'replace' ? t.undoReplaceWhat : chip.plan === 'later' ? t.undoLaterWhat : chip.transition ? undoWhat(chip.transition, plan, t, L.text) : ''
  /** The cool-down offer's Start (row 39): save this workout, then open the cool-down in focus mode. */
  const startCoolDown = (routineId: string) =>
    c.finishThen(async (sessionId) => {
      if (settings.askSessionEffort) queueEffortAsk({ sessionId, startedAt: session.startedAt, at: Date.now() })
      const res = await startStretchSession(routineId, { afterSessionId: sessionId }).catch(() => null)
      if (res?.ok) return hashNavigate(routes.focus, { replace: true })
      hashNavigate(routes.summary(sessionId), { replace: true })
      toastError(stretchRunStrings[locale].coolDownFailed)
    })
  const backToSkipped = () => {
    let k = 0
    for (let i = state.history.length - 1; i >= 0 && state.history[i].logged.length === 0; i--) k++
    if (k) {
      // The newest steps were skips: undo them one by one.
      for (let i = 0; i < k; i++) c.dispatch({ type: 'UNDO' })
      return
    }
    // The newest step was a log (skip some sets, then log the last one): the first skipped set opens again.
    const first = plan.exercises.flatMap((x) => x.sets).find((x) => state.status[x.setId] === 'skipped')
    if (first) c.dispatch({ type: 'REOPEN', setId: first.setId })
    else openFullLog()
  }

  /* ── pieces ── */
  const p = progress(plan, state)
  const done = s.kind === 'done'
  const lastLogged = done ? lastLoggedSet(plan, state) : null
  const lastRow = lastLogged ? c.sets.find((x) => x.id === lastLogged.setId) : undefined
  const prCount = [...c.prSets].filter((id) => state.status[id] === 'done').length
  const stationMemo = ex ? c.memos.get(ex.exerciseId) : undefined
  const firstTime = !!info && info.recent.length === 0
  const station =
    !done && s.set && ex && ((s.kind === 'rest' && s.lv.nextExercise) || (s.kind === 'go' && s.lv.intro && ((stationMemo?.length ?? 0) > 0 || (firstTime && shrink < 7))))
  const tone: LabelTone = s.inSet ? 'set' : s.kind === 'go' ? 'go' : s.kind === 'hold' ? 'hold' : s.lv.last10 ? 'last10' : 'rest'
  const labelExtra = s.kind === 'go' && s.set ? (s.lv.drop ? t.dropSet : s.lv.superset ? tplText(t.superset, { pos: supersetPos(plan, s.set) }) : null) : null

  const logged = s.logged && s.loggedExercise && s.loggedValues ? { set: s.logged, ex: s.loggedExercise, values: s.loggedValues } : null
  const loggedPrev = logged ? infoOf(logged.set)?.previous.get(logged.set.setId) : undefined
  const mo = logged && !c.prSets.has(logged.set.setId) ? lastTimeMoment(logged.values, loggedPrev ? { weightKg: loggedPrev.weightKg, reps: loggedPrev.reps } : null) : null
  const moment = !mo ? undefined : mo.moment === 'moreReps' ? (mo.value === 1 ? t.moreRepsOne : tpl(t.moreReps, { n: <Num value={mo.value} /> })) : tpl(t.moreKg, { value: <LoadText kg={mo.value} reps={null} logType="weight_reps" /> })
  // In GO the logged card is the first thing to yield on a short phone (shrink level 9, screen.ts).
  const showLogged = !!logged && (s.kind === 'rest' || (s.kind === 'go' && shrink < 9))

  const prev = s.set ? info?.previous.get(s.set.setId) : undefined
  const prevNode = prev && ex ? tpl(t.previousLine, { value: <Load values={{ weightKg: prev.weightKg, reps: prev.reps, durationSec: prev.durationSec ?? null }} logType={ex.logType} perHand={ex.perHand} /> }) : null
  const goNode = ex ? <Load values={s.go} logType={ex.logType} perHand={ex.perHand} /> : null

  const heroPx = shrink >= 3 ? 120 : null
  const showSub = shrink < 4
  const showRecovery = shrink < 5
  const primaryH = shrink >= 1 ? '176px' : 'clamp(176px, 26vh, 240px)'

  return (
    <div
      className="fixed inset-0 flex flex-col overflow-hidden bg-bg pb-safe"
      data-focus-state={s.kind}
      data-last10={s.lv.last10 || undefined}
      data-late={s.lv.late || undefined}
      data-started={s.lv.started || undefined}
      data-intro={s.lv.intro || undefined}
      data-next-exercise={s.lv.nextExercise || undefined}
      data-superset={s.lv.superset || undefined}
      data-drop={s.lv.drop || undefined}
      data-shrink={shrink}
      onPointerDownCapture={onAnyTap}
    >
      <LiveRegion text={announce} />
      <div ref={topRef} className="shrink-0 pt-safe">
        <TopBar
          plan={plan}
          narrow={narrow}
          setsDone={p.setsDone}
          setsTotal={p.setsTotal}
          endsAt={done ? null : endsAt}
          shortEnd={w < 380}
          live={live}
          watchChip={shrink >= 6}
          onMinimise={() => goBack(routes.train)}
        />
        {shrink < 6 && <WatchStrip live={live} />}
        <ProgressTicks plan={plan} state={state} label={`${t.progress}: ${p.setsDone}/${p.setsTotal}`} />
      </div>

      <div ref={col} data-focus-column="" className="flex min-h-0 flex-1 flex-col gap-2 overflow-hidden px-4 pt-3 pb-2">
        {done ? (
          <DoneView
            session={session}
            plan={plan}
            state={state}
            sets={c.sets}
            lookup={lookup}
            weekNo={c.weekNo}
            prCount={prCount}
            garmin={<DoneGarmin hr={doneHrFrom(session.metrics, session.bodyweightKg ?? bw ?? FALLBACK_KG, t.kcalSourceActive)} recording={live?.watch === 'recording'} />}
            correction={
              lastLogged && lastRow ? (
                <LoggedCard
                  logType={exerciseOf(lastLogged).logType}
                  perHand={exerciseOf(lastLogged).perHand}
                  number={lastLogged.number}
                  warmup={lastLogged.kind === 'warmup'}
                  values={{ weightKg: lastRow.weightKg, reps: lastRow.reps, durationSec: lastRow.durationSec ?? null }}
                  pr={c.prSets.has(lastLogged.setId)}
                  narrow={narrow}
                  onReps={(reps) => c.editSet(lastLogged.setId, { reps })}
                  onDuration={(durationSec) => c.editSet(lastLogged.setId, { durationSec })}
                  onWeight={() => openLoggedWeight(lastLogged, { weightKg: lastRow.weightKg, reps: lastRow.reps, durationSec: lastRow.durationSec ?? null })}
                />
              ) : null
            }
            coolDown={<CoolDownOffer session={session} sets={c.sets} lookup={lookup} onStart={(id) => doneSettling || startCoolDown(id)} />}
            // With askSessionEffort on, DONE asks the session effort first, like the finish sheet.
            onSave={() => doneSettling || (settings.askSessionEffort ? setEffort(true) : c.dispatch({ type: 'FINISH' }))}
            onBack={backToSkipped}
          />
        ) : s.set && ex ? (
          <>
            {s.kind === 'rest' && s.lv.nextExercise && logged ? (
              <ExerciseDoneLine plan={plan} state={state} exIndex={logged.set.exerciseIndex} name={L.text(logged.ex.name)} sets={c.sets} lookup={lookup} bw={session.bodyweightKg ?? bw} stats={shrink < 7} />
            ) : (
              <ExerciseBlock
                name={L.text(ex.name)}
                set={s.set}
                plan={plan}
                state={state}
                narrow={narrow}
                lastSetPill={s.kind === 'go' && s.lv.lastSet}
                leadBig={role === 'go-intro' && loopPx >= 64}
                lead={role && role !== 'rest-next' ? <LoopButton clipId={clipId} name={L.text(ex.name)} size={loopPx} role={role} onOpen={openDemo} /> : undefined}
              />
            )}
            <div className="flex shrink-0 items-center gap-2">
              <StateLabel tone={tone} extra={labelExtra} />
              {info && hasClip(info.ex.animation) && (
                <DemoButton name={L.text(ex.name)} onOpen={openDemo} />
              )}
            </div>
            {station && (
              <StationCard
                name={L.text(ex.name)}
                set={s.set}
                values={s.go}
                logType={ex.logType}
                perHand={ex.perHand}
                memo={stationMemo}
                firstTime={firstTime}
                showValues={s.kind === 'rest'}
                now={s.kind !== 'rest'}
                compact={narrow || shrink >= 3}
                hint={shrink < 7}
                header={shrink < 8}
                lead={role === 'rest-next' ? <LoopButton clipId={clipId} name={L.text(ex.name)} size={loopPx} role={role} onOpen={openDemo} /> : undefined}
                onDetails={openDetails}
              />
            )}
            <div ref={heroZone} data-hero-zone="" className="flex min-h-0 flex-1 flex-col items-center justify-center gap-2">
              {s.kind === 'rest' && (
                <ClockHero
                  sec={s.restLeftSec}
                  text={restCount.count}
                  total={restCount.total || undefined}
                  px={heroPx}
                  scale={s.lv.nextExercise ? 0.85 : 1}
                  tone={s.lv.last10 ? 'last10' : 'ink'}
                  label={settings.restCountUp ? t.restSince : t.restLeft}
                />
              )}
              {s.kind === 'hold' && <ClockHero sec={s.holdTarget != null && s.holdTarget > 0 ? Math.max(0, s.holdTarget - s.holdSec) : s.holdSec} px={heroPx} tone="ink" label={t.holdTimer} />}
              {s.kind === 'go' && !s.inSet && <LoadHero values={s.go} logType={ex.logType} perHand={ex.perHand} cap={shrink >= 3 ? 90 : 112} onChange={openGoAdjust} />}
              {s.inSet && <ClockHero sec={s.startedSec} px={heroPx} tone="ink" label={t.setTimer} />}
              {s.inSet && <SubLine data-target-line="">{tpl(t.targetLine, { value: goNode })}</SubLine>}
              {s.kind === 'rest' && <TimeBar fill={s.restFill} tone={s.lv.last10 ? 'last10' : 'rest'} />}
              {s.kind === 'hold' && <TimeBar fill={s.holdFill} tone="hold" />}
              {showSub && (
                <SubLine>
                  {s.kind === 'rest' && !s.lv.nextExercise && (
                    <>
                      {tpl(t.nextLine, { value: goNode })}
                      {prevNode && <Dot />}
                      {prevNode}
                    </>
                  )}
                  {s.kind === 'go' && prevNode}
                  {s.kind === 'hold' && s.holdTarget != null && tpl(t.targetLine, { value: <Num value={formatClock(s.holdTarget)} /> })}
                </SubLine>
              )}
              {s.kind === 'go' && s.lv.late && <SubLine data-late-line="">{tpl(t.lateLine, { time: <Overtime sec={s.lateSec} /> })}</SubLine>}
            </div>
            {s.kind === 'rest' && showRecovery && <RecoveryRow live={live} withKcal={narrow} showSpark={shrink < 2} />}
            {s.kind === 'rest' && (
              <RestPills
                narrow={narrow}
                onLess={() => c.dispatch({ type: 'ADJUST_REST', deltaSec: -15, setId: s.set!.setId })}
                onMore={() => c.dispatch({ type: 'ADJUST_REST', deltaSec: 30, setId: s.set!.setId })}
              />
            )}
            {s.kind === 'go' && s.lv.late && <RestPills narrow={narrow} moreOnly onMore={() => c.dispatch({ type: 'ADJUST_REST', deltaSec: 30, setId: s.set!.setId })} />}
            {showLogged && logged && (
              <LoggedCard
                logType={logged.ex.logType}
                perHand={logged.ex.perHand}
                number={logged.set.number}
                warmup={logged.set.kind === 'warmup'}
                values={logged.values}
                exerciseName={logged.set.exerciseIndex !== s.set.exerciseIndex ? L.text(logged.ex.name) : undefined}
                pr={c.prSets.has(logged.set.setId)}
                moment={moment}
                narrow={narrow}
                onReps={(reps) => c.editSet(logged.set.setId, { reps })}
                onDuration={(durationSec) => c.editSet(logged.set.setId, { durationSec })}
                onWeight={() => openLoggedWeight(logged.set, logged.values)}
              />
            )}
          </>
        ) : null}
      </div>

      {!done && s.set && ex && (
        <div className="shrink-0 px-4 pb-2">
          <Primary
            screen={s}
            exercise={ex}
            height={primaryH}
            flashing={flashing}
            settling={settling}
            reduced={!!reduced}
            label={primaryLabel(s, t)}
            sub={s.kind === 'hold' || s.inSet ? null : <Load values={s.go} logType={ex.logType} perHand={ex.perHand} />}
            onPress={onPrimary}
          />
        </div>
      )}
      <UtilityRow canUndo={c.canUndo} caption={caption} stepAt={chipLive ? chip.id || null : null} onUndo={c.undo} onDetails={openDetails} onMore={() => setMenu(true)} haptics={vibrate} />

      {/* ── sheets ── */}
      <FocusMenu
        open={menu}
        onOpenChange={setMenu}
        canSkip={!done && !!s.set}
        canLater={!!s.set && s.set.exerciseIndex < plan.exercises.length - 1 && hasLaterRoom(plan, state, s.set.exerciseIndex)}
        onReplace={() => setReplace(true)}
        onLater={() => s.set && void c.later(s.set.exerciseIndex)}
        onSkipSet={() => c.dispatch({ type: 'SKIP_SET' })}
        onSkipExercise={() => c.dispatch({ type: 'SKIP_EXERCISE' })}
        onExerciseList={() => setJump(true)}
        onFullLog={openFullLog}
        onEnd={() => setFinish(true)}
        onAddCardio={() => setCardio(true)}
      />
      {s.set && info && (
        <ReplaceSheet
          open={replace}
          onOpenChange={setReplace}
          current={info.ex}
          original={(() => {
            const id = c.replacedFrom(s.set.exerciseIndex)
            return id ? lookup(id) : null
          })()}
          all={allExercises}
          excludeIds={new Set(session.exercises.map((e) => e.exerciseId))}
          onPick={(id) => s.set && void c.replaceExercise(s.set.exerciseIndex, id)}
          onSearch={() => setSearch(true)}
        />
      )}
      {s.set && info && (
        <ExercisePickerSheet
          open={search}
          onOpenChange={setSearch}
          title={t.replaceTitle(L.text(info.ex.name))}
          excludeIds={session.exercises.map((e) => e.exerciseId)}
          suggestedIds={info.ex.alternatives}
          onPick={(id) => {
            setSearch(false)
            if (s.set) void c.replaceExercise(s.set.exerciseIndex, id)
          }}
        />
      )}
      <ActivitySheet open={cardio} onOpenChange={setCardio} step="cardio" sessionId={session.id} />
      <JumpSheet open={jump} onOpenChange={setJump} plan={plan} state={state} currentIndex={s.set?.exerciseIndex ?? -1} onPick={(i) => c.dispatch({ type: 'JUMP_TO', exerciseIndex: i })} />
      <FinishSheet
        open={finish}
        onOpenChange={setFinish}
        session={session}
        sets={c.sets}
        lookup={lookup}
        title={session.title}
        onFinish={async () => c.dispatch({ type: 'FINISH' })}
        onDiscard={() => void c.discard()}
      />
      {adjust && (
        <AdjustSheet
          open
          onOpenChange={(o) => !o && setAdjust(null)}
          title={adjust.target === 'go' ? (s.timed ? t.adjustHold : t.adjustTarget) : t.loggedWeightA11y}
          logType={findSet(plan, adjust.setId) ? exerciseOf(findSet(plan, adjust.setId)!).logType : 'weight_reps'}
          perHand={findSet(plan, adjust.setId) ? exerciseOf(findSet(plan, adjust.setId)!).perHand : false}
          stepKg={(() => {
            const set = findSet(plan, adjust.setId)
            return (set && infoOf(set)?.stepKg) || 2.5
          })()}
          initial={adjust.initial}
          placeholder={findSet(plan, adjust.setId)?.target}
          fields={adjust.fields}
          firstField={adjust.firstField}
          saveLabel={t.save}
          onSave={(v) => {
            const a = adjust
            // The sheet closes itself after onSave; the plausibility sheet opens on the next frame.
            setTimeout(() => commitAdjust(a, v), 0)
          }}
        />
      )}
      <EffortSheet
        open={effort}
        onOpenChange={setEffort}
        onSave={async (v) => {
          if (v != null) await setSessionEffort(session.id, v)
          c.dispatch({ type: 'FINISH' })
        }}
      />
      <PlausibilitySheet
        ask={plaus?.ask ?? null}
        onOpenChange={(o) => !o && setPlaus(null)}
        onChoose={(v) => plaus?.apply(v)}
        onEdit={() => plaus?.edit()}
      />
      {demoLoaded && s.set && ex && (
        <Suspense fallback={null}>
          <DemoSheet open={demo && !done} onOpenChange={setDemo} exerciseId={ex.exerciseId} name={L.text(ex.name)} />
        </Suspense>
      )}
      <SamsungTip />
    </div>
  )
}

/* ───────────────────────── Top bar ───────────────────────── */

function TopBar({
  plan,
  narrow,
  setsDone,
  setsTotal,
  endsAt,
  shortEnd,
  live,
  watchChip,
  onMinimise,
}: {
  plan: FocusPlan
  narrow: boolean
  setsDone: number
  setsTotal: number
  /** The estimated end (null when there is none to show). */
  endsAt: number | null
  /** A tight line: "ends 19:52". */
  shortEnd: boolean
  live: FocusLive | null
  watchChip: boolean
  onMinimise: () => void
}) {
  const t = useStrings(focusStrings)
  const now = useAlignedNow(plan.startedAt)
  return (
    <header className="flex h-12 items-center gap-2 ps-4 pe-1">
      <p className="flex min-w-0 flex-1 items-center gap-1.5 text-[16px] leading-tight font-semibold text-ink" aria-label={t.elapsed}>
        {!narrow && plan.title && (
          <>
            <bdi className="truncate">{plan.title}</bdi>
            <span aria-hidden className="text-ink-3">
              ·
            </span>
          </>
        )}
        <span role="timer" aria-live="off">
          <Duration seconds={(now - plan.startedAt) / 1000} />
        </span>
        <span aria-hidden className="text-ink-3">
          ·
        </span>
        <Num value={`${setsDone}/${setsTotal}`} className="text-ink-2" />
        {endsAt != null && (
          <>
            <span aria-hidden className="text-ink-3">
              ·
            </span>
            <EndEstimate at={endsAt} short={shortEnd} className="shrink-0 text-caption font-normal text-ink-3" />
          </>
        )}
      </p>
      {!narrow && <KcalChip live={live} />}
      <HrChip live={live} now={now} />
      {watchChip && <WatchStrip live={live} asChip />}
      <IconButton label={t.minimise} icon={<CaretDownIcon weight="bold" />} onClick={onMinimise} className="size-12" />
    </header>
  )
}

/* ───────────────────────── Exercise done (REST · next exercise) ───────────────────────── */

function ExerciseDoneLine({
  plan,
  state,
  exIndex,
  name,
  sets,
  lookup,
  bw,
  stats,
}: {
  plan: FocusPlan
  state: FocusState
  exIndex: number
  name: string
  sets: FocusController['sets']
  lookup: (id: string) => ReturnType<ReturnType<typeof useExerciseLookup>>
  bw: number | null
  /** The "4/4 · 2,560 ק״ג נפח" line (hidden at shrink level 7). */
  stats: boolean
}) {
  const t = useStrings(focusStrings)
  const e = plan.exercises[exIndex]
  const total = e.sets.filter((x) => state.status[x.setId] !== 'skipped').length
  const doneN = e.sets.filter((x) => state.status[x.setId] === 'done').length
  const vol = liveTotals(
    sets.filter((x) => x.sessionExerciseId === e.sessionExerciseId),
    (id) => traitsOf(lookup(id)),
    bw,
  ).volumeKg
  return (
    <div data-exercise-done="" className="flex shrink-0 flex-col gap-0.5 motion-safe:animate-[focus-slide_240ms_ease-out]">
      <p className="flex min-w-0 items-center gap-1.5 text-[18px] leading-tight font-semibold text-success">
        <CheckCircleIcon aria-hidden size={20} weight="fill" className="shrink-0" />
        <span className="min-w-0 truncate">{tpl(t.exerciseDone, { name })}</span>
      </p>
      {stats && (
        <p className="text-[16px] leading-tight text-ink-2">
          {/* No load logged (bodyweight, holds, a load never typed): the sets alone, never "0 ק״ג נפח". */}
          {vol > 0 ? tpl(t.exerciseDoneStats, { sets: <Num value={`${doneN}/${total}`} />, volume: <VolumeText kg={vol} /> }) : <Num value={`${doneN}/${total}`} />}
        </p>
      )}
    </div>
  )
}

/* ───────────────────────── The primary button ───────────────────────── */

function Primary({
  screen,
  height,
  flashing,
  settling,
  reduced,
  label,
  sub,
  onPress,
}: {
  screen: FocusScreen
  exercise: PlanExercise
  height: string
  flashing: boolean
  /** 3.0.1 (§2.6): the machine ignores the button until the guard passes; it shows dimmed. */
  settling: boolean
  reduced: boolean
  label: string
  sub: React.ReactNode
  onPress: () => void
}) {
  const go = screen.kind === 'go'
  const hold = screen.kind === 'hold'
  // REST: "דילוג על המנוחה · סט 2", a clearly enabled secondary in the rest's sky (not grey on grey).
  const rest = screen.kind === 'rest'
  const starts = screen.timed ? !hold : !screen.inSet
  const icon = hold ? <StopIcon weight="fill" /> : rest ? <SkipForwardIcon weight="fill" /> : starts ? <PlayIcon weight="fill" /> : <CheckIcon weight="bold" />
  return (
    <button
      type="button"
      data-focus-primary={go ? 'go' : 'tonal'}
      data-primary-action={starts ? 'start' : 'log'}
      data-settling={settling || undefined}
      aria-disabled={settling || undefined}
      onClick={onPress}
      style={{ height }}
      className={cn(
        'relative isolate flex w-full select-none flex-col items-center justify-center gap-1.5 overflow-hidden rounded-xl px-6 text-center outline-offset-4',
        'transition-[transform,opacity] duration-fast ease-spring active:opacity-90 motion-safe:active:scale-[0.985]',
        go
          ? 'border border-go-edge text-go-ink'
          : rest
            ? 'border-2 border-rest bg-rest/15 text-ink light:bg-rest/10'
            : 'border border-line bg-raised text-ink light:bg-surface',
        settling && 'opacity-60',
      )}
    >
      {go && (
        // REST → GO: the green sweeps in from the start side (no sweep with reduced motion).
        <span aria-hidden className="absolute inset-0 -z-10 bg-go motion-safe:ltr:animate-[focus-sweep_240ms_ease-out] motion-safe:rtl:animate-[focus-sweep-rtl_240ms_ease-out]" />
      )}
      <span className={cn('flex items-center gap-2.5 leading-tight font-bold [&_svg]:shrink-0', rest ? 'text-[24px] [&_svg]:size-6' : 'text-[28px] [&_svg]:size-7')}>
        {icon}
        <span className="[overflow-wrap:anywhere]">{label}</span>
      </span>
      {/* On the green fill every part of the load takes the button's ink: the units' own ink-2 is a
          light grey in dark mode, unreadable on --go. */}
      {sub && <span className={cn('line-clamp-1 max-w-full text-[18px] font-medium opacity-85', go && '[&_*]:text-inherit')}>{sub}</span>}
      {flashing && !reduced && (
        <span aria-hidden className="absolute inset-0 grid place-items-center bg-inherit">
          <span className="grid size-24 place-items-center rounded-full bg-success text-on-primary motion-safe:animate-[focus-pop_240ms_ease-out]">
            <CheckIcon size={56} weight="bold" />
          </span>
        </span>
      )}
    </button>
  )
}

function primaryLabel(s: FocusScreen, t: T): string {
  if (s.kind === 'hold') return t.primaryHoldEnd
  const set = s.set!
  const warm = set.kind === 'warmup'
  if (s.kind === 'rest') return tplText(warm ? t.primarySkipRestWarmup : t.primarySkipRest, { n: set.number })
  if (s.timed) return t.primaryHoldStart
  if (!s.inSet) return tplText(warm ? t.primaryStartWarmup : t.primaryStart, { n: set.number })
  return tplText(warm ? t.primaryLogWarmup : t.primaryLog, { n: set.number })
}

/* ───────────────────────── helpers ───────────────────────── */

function SubLine({ children, ...rest }: { children: React.ReactNode } & Record<`data-${string}`, string>) {
  return (
    <p {...rest} className="flex min-h-6 max-w-full flex-wrap items-center justify-center gap-x-1.5 text-center text-[18px] leading-tight text-ink-2">
      {children}
    </p>
  )
}

function Dot() {
  return (
    <span aria-hidden className="text-ink-3">
      ·
    </span>
  )
}

const findSet = (plan: FocusPlan, id: string): PlanSet | null => {
  for (const e of plan.exercises) for (const x of e.sets) if (x.setId === id) return x
  return null
}

/** "2/2": the exercise's place in its superset group. */
function supersetPos(plan: FocusPlan, set: PlanSet): string {
  const g = plan.exercises[set.exerciseIndex]?.supersetGroup
  if (!g) return ''
  const members = plan.exercises.map((e, i) => ({ g: e.supersetGroup, i })).filter((x) => x.g === g)
  return `${members.findIndex((x) => x.i === set.exerciseIndex) + 1}/${members.length}`
}

/** Later needs an exercise after this one that still has open sets. */
function hasLaterRoom(plan: FocusPlan, state: FocusState, exIndex: number): boolean {
  const g = plan.exercises[exIndex]?.supersetGroup
  return plan.exercises.some((e, i) => i > exIndex && (!g || e.supersetGroup !== g) && e.sets.some((x) => !state.status[x.setId]))
}

/** The undo caption's "what" (§3.8): "סט 3 נרשם מההתראה". */
export function undoWhat(tr: Transition, plan: FocusPlan, t: T, text: (n: PlanExercise['name']) => string): string {
  switch (tr.kind) {
    case 'logged': {
      const base = tr.warmup ? t.undoLoggedWarmup(tr.number) : t.undoLogged(tr.number)
      const from = undoSourceKey(tr.source)
      return from ? `${base} ${t[from]}` : base
    }
    case 'started':
      return tr.warmup ? t.undoStartedWarmup(tr.number) : t.undoStarted(tr.number)
    case 'skippedSet':
      return t.undoSkippedSet(tr.number)
    case 'skippedExercise':
      return t.undoSkippedExercise(text(plan.exercises[tr.exerciseIndex]?.name))
    case 'jumped':
      return t.undoJumped(text(plan.exercises[tr.exerciseIndex]?.name))
    case 'native':
      return tr.source === 'watch' ? t.undoWatch : tr.source === 'media' ? t.undoMedia : t.undoNotification
  }
}

/** The clock's anchor: its digits change on whole seconds from the rest's end, the hold's start, or the workout's start. */
function clockAnchor(state: FocusState, plan: FocusPlan): number {
  const c = state.cursor
  if (c.phase === 'rest' && c.restEndsAt != null) return c.restEndsAt
  if (c.phase === 'working') return c.phaseStartedAt
  return plan.startedAt
}

/** Date.now() at render, re-rendering on the next whole second counted from `anchor` (1 Hz, on the beat). */
function useAlignedNow(anchor: number): number {
  const [, wake] = useReducer((n: number) => n + 1, 0)
  const now = Date.now()
  useEffect(() => {
    const ms = (((anchor - now) % 1000) + 1000) % 1000 || 1000
    const h = setTimeout(wake, ms + 15)
    return () => clearTimeout(h)
  })
  return now
}

/** True until `until` (epoch ms), re-rendering once when it passes. */
function useFreshUntil(until: number): boolean {
  const [, wake] = useReducer((n: number) => n + 1, 0)
  const left = until - Date.now()
  useEffect(() => {
    if (left <= 0) return
    const h = setTimeout(wake, left + 10)
    return () => clearTimeout(h)
  }, [until]) // eslint-disable-line react-hooks/exhaustive-deps
  return left > 0
}

/**
 * The shrink level (§3.1): 0 = nothing shrunk; each step applies the next item of the order while
 * the column still overflows (1 button 176 · 2 sparkline · 3 hero 120 · 4 sub-line · 5 recovery ·
 * 6 watch strip → chip). Starts over when the viewport or the state's shape changes.
 */
function useShrink(col: React.RefObject<HTMLDivElement | null>, zone: React.RefObject<HTMLDivElement | null>, key: string): number {
  const [level, setLevel] = useState(0)
  const [k, setK] = useState(key)
  if (k !== key) {
    setK(key)
    setLevel(0)
  }
  useLayoutEffect(() => {
    const el = col.current
    if (!el || level >= MAX_SHRINK) return
    if (el.scrollHeight > el.clientHeight + 1 || crowded(zone.current)) setLevel((l) => Math.min(MAX_SHRINK, l + 1))
  })
  return level
}

/** The hero zone is squeezed: its content (centred, so it spills both ways) needs more than the zone minus an 8 px breath. */
function crowded(zone: HTMLDivElement | null): boolean {
  const first = zone?.firstElementChild
  const last = zone?.lastElementChild
  if (!zone || !first || !last) return false
  const content = last.getBoundingClientRect().bottom - first.getBoundingClientRect().top
  return zone.clientHeight < content + 8
}

/** The polite live region's text: one line per state change (§3.12). */
function useAnnouncement(s: FocusScreen, t: T): string {
  const key =
    s.kind === 'done'
      ? 'done'
      : `${s.kind}|${s.set?.setId}|${s.kind === 'rest' && s.lv.last10 ? 'l10' : ''}|${s.inSet ? 'set' : ''}`
  const [text, setText] = useState('')
  const ref = useRef<string | null>(null)
  useEffect(() => {
    if (ref.current === key) return
    const first = ref.current == null
    ref.current = key
    if (first) return
    const set = s.set
    if (s.kind === 'done') setText(t.sayDone)
    else if (s.kind === 'hold') setText(t.sayHold)
    else if (s.kind === 'rest') setText(s.lv.last10 ? t.sayLast10 : t.sayRest(spokenRest(s.restLeftSec, t)))
    else if (s.inSet) setText(t.stateInSet)
    else if (set) setText(set.kind === 'warmup' ? t.sayGoWarmup(set.number) : t.sayGo(set.number))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key])
  return text
}
