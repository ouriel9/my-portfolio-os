/**
 * The focus main screen (spec §5): one exercise, one set, one big button.
 *
 *   top bar      minimise · elapsed + "Exercise 3/8 · 11/32 sets" · ⋯ menu, segmented progress
 *   header       exercise name (auto-fit, 2 lines), "Set 2 of 4" + dots, compact setup line
 *   hero         ready: target · working: set timer · rest: countdown → overtime
 *   rest extras  quick entry for the set just logged, +30 / end rest, next-set preview
 *   bottom       the big button (≥ 30 % of the screen), undo chip, details handle
 *
 * The 3D demo sits behind a solid scrim in the upper part and never takes a touch.
 */
import { useEffect, useReducer, useRef, useState, type PointerEvent } from 'react'
import { useLocation } from 'wouter'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import type { Session } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { SetupCardView } from '@/features/exercises/components/SetupCardView'
import { FinishSheet } from '@/features/workout/components/FinishSheet'
import { useNow } from '@/features/workout/hooks'
import { tpl } from '@/features/workout/tpl'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { Num } from '@/ui/Num'
import { needsWeight } from './controller'
import { AdjustSheet, type AdjustField } from './components/AdjustSheet'
import { DoneView } from './components/DoneView'
import { FocusBackdrop } from './components/FocusBackdrop'
import { FocusMenu, JumpSheet } from './components/FocusMenu'
import { BigClock, BigLoad, FitLine, MetaLine } from './components/Hero'
import { Load, useLoadText } from './components/Load'
import { DetailsHandle, ExerciseName, MainButton, RestBar, SetDots, TopBar, UndoChip } from './components/parts'
import { RestPanel } from './components/RestPanel'
import type { FocusPlan, FocusValues, PlanExercise, PlanSet } from './machine'
import { focusStrings } from './strings'
import type { Transition } from './controller'
import type { FocusController } from './useFocusController'
import { mainView, type MainView } from './view'

type Prompt = { kind: 'finish' } | { kind: 'adjust' } | null

export function FocusMain({ session, c }: { session: Session; c: FocusController }) {
  const t = useStrings(focusStrings)
  const L = useL()
  const lookup = useExerciseLookup()
  const [, navigate] = useLocation()
  const plan = c.plan!
  const state = c.state!
  const now = useNow(1000)
  useWakeAt(state.cursor.phase === 'rest' ? state.cursor.restEndsAt : undefined)
  const view = mainView(plan, state, now)
  const exercise = view.exercise
  const info = c.info[view.exerciseIndex]
  const ex = info?.ex

  const [menu, setMenu] = useState(false)
  const [jump, setJump] = useState(false)
  const [finish, setFinish] = useState(false)
  const [prompt, setPrompt] = useState<Prompt>(null)

  const openDetails = () => navigate(routes.focusDetails)

  // One guard for every big-button press (a double tap must not also open the weight prompt).
  const onMain = () => {
    if (!c.acceptTap()) return
    if (view.phase === 'done') return c.dispatch({ type: 'FINISH' })
    if (view.phase === 'working' && exercise && needsWeight(exercise.logType, state.cursor.pendingWeight)) return setPrompt({ kind: 'finish' })
    c.dispatch({ type: 'TAP' })
  }

  const logType = exercise?.logType ?? 'weight_reps'
  const perHand = !!exercise?.perHand
  const adjustFields: AdjustField[] =
    logType === 'weight_reps' ? ['weight', 'reps'] : logType === 'bodyweight_reps' ? ['reps', 'weight'] : ['weight']
  const cursorValues: FocusValues = { weightKg: state.cursor.pendingWeight, reps: state.cursor.pendingReps, durationSec: null }
  const saveValues = (v: Partial<FocusValues>) => {
    if (v.weightKg !== undefined) c.dispatch({ type: 'SET_WEIGHT', weightKg: v.weightKg })
    if (v.reps !== undefined) c.dispatch({ type: 'SET_REPS', reps: v.reps })
  }

  const label = buttonLabel(view, t)
  const loadText = useLoadText()
  // Rest: the next set's start values (same exercise) or the next exercise's name.
  const sub =
    view.button.kind !== 'startNext' || !exercise
      ? undefined
      : view.button.otherExercise
        ? L.text(exercise.name)
        : view.target
          ? loadText(view.target, exercise.logType, exercise.perHand)
          : undefined
  const restLogged = view.phase === 'rest' ? view.logged : null
  const loggedEx = restLogged ? plan.exercises[restLogged.exerciseIndex] : null
  const loggedInfo = restLogged ? c.info[restLogged.exerciseIndex] : null

  return (
    <div className="fixed inset-0 flex flex-col overflow-hidden bg-bg pt-safe pb-safe" data-focus-phase={view.phase} data-overtime={view.overtime || undefined}>
      <FocusBackdrop clipId={view.phase === 'done' ? null : ex?.animation} playing={view.phase === 'ready' || view.phase === 'working'} />
      <TopBar startedAt={plan.startedAt} progress={view.progress} segments={view.segments} onMinimise={() => goBack(routes.train)} onMenu={() => setMenu(true)} />

      <div className="relative z-10 flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto overscroll-contain px-4 pt-3">
        {view.phase === 'done' || !exercise || !view.set ? (
          <DoneView session={session} sets={c.sets} lookup={lookup} />
        ) : (
          <>
            <Header view={view} exercise={exercise} set={view.set} showSetup={view.phase !== 'rest' || view.nextExercise} />
            <div className="flex flex-1 flex-col items-center justify-center gap-2">
              {view.phase === 'ready' && (
                <ReadyHero
                  exercise={exercise}
                  set={view.set}
                  values={logType === 'duration' ? { ...cursorValues, durationSec: view.set.target.durationSec } : cursorValues}
                  last={lastOf(c, view.exerciseIndex, view.set.setId)}
                  onAdjust={() => setPrompt({ kind: 'adjust' })}
                />
              )}
              {view.phase === 'working' && (
                <WorkingHero
                  exercise={exercise}
                  set={view.set}
                  values={cursorValues}
                  since={state.cursor.phaseStartedAt}
                  last={lastOf(c, view.exerciseIndex, view.set.setId)}
                  onAdjust={() => setPrompt({ kind: 'adjust' })}
                />
              )}
              {view.phase === 'rest' && (
                <RestHero
                  plan={plan}
                  view={view}
                  endsAt={state.cursor.restEndsAt ?? state.cursor.phaseStartedAt}
                  restSec={state.cursor.restSec ?? 0}
                  onAdd={() => c.dispatch({ type: 'ADJUST_REST', deltaSec: 30 })}
                  onEnd={() => c.dispatch({ type: 'END_REST' })}
                />
              )}
            </div>
            {restLogged && loggedEx && loggedInfo && (
              <RestPanel
                logType={loggedEx.logType}
                perHand={loggedEx.perHand}
                number={restLogged.number}
                warmup={restLogged.kind === 'warmup'}
                values={view.pending}
                stepKg={loggedInfo.stepKg}
                exerciseName={view.nextExercise ? L.text(loggedEx.name) : undefined}
                onReps={(reps) => c.editSet(restLogged.setId, { reps })}
                onWeight={(weightKg) => c.editSet(restLogged.setId, { weightKg })}
                onDuration={(durationSec) => c.editSet(restLogged.setId, { durationSec })}
              />
            )}
          </>
        )}
      </div>

      <div className="relative z-10 flex flex-col gap-1 px-4 pt-3">
        {view.phase === 'done' && (
          <Button variant="secondary" size="lg" block onClick={() => navigate(routes.workout)}>
            {t.backToLog}
          </Button>
        )}
        <MainButton className="min-h-[30dvh]" label={label} sub={sub} emphasis={view.overtime} onPress={onMain} />
        <div className="flex min-h-12 items-center justify-between gap-2">
          <div className="min-w-0 flex-1">
            <UndoChip
              id={c.undoChip?.id ?? null}
              text={c.undoChip ? undoText(c.undoChip.transition, plan, t, L.text) : ''}
              onUndo={() => c.dispatch({ type: 'UNDO' })}
              onTimeout={c.dismissUndo}
            />
          </div>
          {view.phase !== 'done' && <SwipeUp onSwipe={openDetails}><DetailsHandle onOpen={openDetails} /></SwipeUp>}
        </div>
      </div>

      <FocusMenu
        open={menu}
        onOpenChange={setMenu}
        canSkip={view.phase !== 'done' && !!view.set}
        canUndo={state.history.length > 0}
        onSkipSet={() => c.dispatch({ type: 'SKIP_SET' })}
        onSkipExercise={() => c.dispatch({ type: 'SKIP_EXERCISE' })}
        onExerciseList={() => setJump(true)}
        onUndo={() => c.dispatch({ type: 'UNDO' })}
        onFullLog={() => navigate(routes.workout)}
        onEnd={() => setFinish(true)}
      />
      <JumpSheet open={jump} onOpenChange={setJump} plan={plan} state={state} currentIndex={view.exerciseIndex} onPick={(i) => c.dispatch({ type: 'JUMP_TO', exerciseIndex: i })} />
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
      {exercise && (
        <AdjustSheet
          open={prompt != null}
          onOpenChange={(o) => !o && setPrompt(null)}
          title={prompt?.kind === 'finish' ? t.weightPromptTitle : t.adjustTarget}
          description={prompt?.kind === 'finish' ? t.weightPromptBody : undefined}
          logType={logType}
          perHand={perHand}
          stepKg={info?.stepKg ?? 2.5}
          initial={cursorValues}
          placeholder={view.set?.target}
          fields={adjustFields}
          firstField={prompt?.kind === 'finish' ? 'weight' : undefined}
          saveLabel={prompt?.kind === 'finish' ? t.saveAndFinish : t.save}
          onSave={(v) => {
            saveValues(v)
            if (prompt?.kind === 'finish') c.dispatch({ type: 'TAP' })
          }}
        />
      )}
    </div>
  )
}

/* ───────────────────────── Header ───────────────────────── */

function Header({ view, exercise, set, showSetup }: { view: MainView; exercise: PlanExercise; set: PlanSet; showSetup: boolean }) {
  const t = useStrings(focusStrings)
  const L = useL()
  const name = L.text(exercise.name)
  return (
    <header className="flex flex-col gap-1.5">
      {view.nextExercise && <p className="text-label text-ink-2">{t.nextExercise}</p>}
      <ExerciseName name={name} />
      <div className="flex min-h-6 items-center gap-3">
        <span className="text-body font-medium text-ink-2">
          {tpl(set.kind === 'warmup' ? t.warmupOf : t.setOf, { n: <Num value={set.number} />, m: <Num value={set.of} /> })}
        </span>
        <SetDots dots={view.dots} />
      </div>
      {showSetup && <SetupCardView exerciseId={exercise.exerciseId} compact editableMemo={false} className="text-body text-ink-2" />}
    </header>
  )
}

/* ───────────────────────── Heroes ───────────────────────── */

const valuesKey = (v: FocusValues) => `${v.weightKg}|${v.reps}|${v.durationSec}`

function ReadyHero({
  exercise,
  set,
  values,
  last,
  onAdjust,
}: {
  exercise: PlanExercise
  set: PlanSet
  values: FocusValues
  last: FocusValues | null
  onAdjust: () => void
}) {
  const t = useStrings(focusStrings)
  const noWeight = needsWeight(exercise.logType, values.weightKg)
  const canAdjust = exercise.logType !== 'duration' || values.weightKg != null
  const heroMax = useHeroMax()
  return (
    <>
      <button
        type="button"
        onClick={canAdjust ? onAdjust : undefined}
        disabled={!canAdjust}
        className="press flex w-full flex-col items-center gap-1 rounded-lg px-2 py-2 active:bg-press disabled:opacity-100"
      >
        <span className="text-label text-ink-2">{noWeight ? t.noWeightHint : t.target}</span>
        {noWeight ? (
          <span className="py-2 text-[2rem] leading-tight font-bold text-ink underline decoration-ink-3 decoration-2 underline-offset-8">
            {t.noWeight}
          </span>
        ) : (
          <FitLine max={Math.min(88, heroMax)} min={40} fitKey={valuesKey(values)}>
            <BigLoad values={values} logType={exercise.logType} perHand={exercise.perHand} />
          </FitLine>
        )}
        {canAdjust && <span className="sr-only">{t.adjustTarget}</span>}
      </button>
      <MetaLine logType={exercise.logType} perHand={exercise.perHand} repMin={exercise.repMin} repMax={exercise.repMax} last={last} />
      {set.kind === 'warmup' && <span className="sr-only">{t.warmupShort(set.number)}</span>}
    </>
  )
}

function WorkingHero({
  exercise,
  values,
  since,
  last,
  onAdjust,
}: {
  exercise: PlanExercise
  set: PlanSet
  values: FocusValues
  since: number
  last: FocusValues | null
  onAdjust: () => void
}) {
  const t = useStrings(focusStrings)
  const now = useNow(250)
  const sec = Math.max(0, Math.floor((now - since) / 1000))
  const hold = exercise.logType === 'duration'
  const noWeight = needsWeight(exercise.logType, values.weightKg)
  const heroMax = useHeroMax()
  return (
    <>
      <span className="text-label text-ink-2">{hold ? t.holdTimer : t.setTimer}</span>
      <div role="timer" aria-live="off" className="w-full">
        <FitLine max={heroMax} min={56} fitKey={String(sec >= 600 ? 5 : 4)}>
          <BigClock seconds={sec} className="text-ink" />
        </FitLine>
      </div>
      {(!hold || values.weightKg != null) && (
        <button type="button" onClick={onAdjust} className="press mt-1 rounded-md px-3 py-1.5 text-[1.375rem] leading-tight font-semibold text-ink active:bg-press">
          {noWeight ? (
            <span className="underline decoration-ink-3 decoration-2 underline-offset-4">{t.noWeight}</span>
          ) : (
            <Load values={values} logType={hold ? 'weight_reps' : exercise.logType} perHand={exercise.perHand} showReps={!hold} />
          )}
          <span className="sr-only">{t.adjustTarget}</span>
        </button>
      )}
      <MetaLine logType={exercise.logType} perHand={exercise.perHand} repMin={exercise.repMin} repMax={exercise.repMax} last={last} />
    </>
  )
}

function RestHero({
  plan,
  view,
  endsAt,
  restSec,
  onAdd,
  onEnd,
}: {
  plan: FocusPlan
  view: MainView
  endsAt: number
  restSec: number
  onAdd: () => void
  onEnd: () => void
}) {
  const t = useStrings(focusStrings)
  const now = useNow(250)
  const leftMs = endsAt - now
  const overtime = leftMs <= 0
  const left = Math.max(0, Math.ceil(leftMs / 1000))
  const over = Math.max(0, Math.floor(-leftMs / 1000))
  const fraction = overtime || restSec <= 0 ? 0 : Math.min(1, leftMs / (restSec * 1000))
  const set = view.set!
  const ex = plan.exercises[set.exerciseIndex]
  const setLabel = set.kind === 'warmup' ? t.warmupShort(set.number) : t.setShort(set.number)
  const heroMax = useHeroMax()
  return (
    <>
      <div role="timer" aria-label={overtime ? t.overtimeLabel : t.restLeft} className="w-full">
        <FitLine max={heroMax} min={56} fitKey={overtime ? `o${String(over).length}` : `r${String(left).length}`}>
          <BigClock seconds={overtime ? over : left} sign={overtime} className="text-ink" />
        </FitLine>
      </div>
      {/* −/+ row: add 30 s · the draining bar (or, once it is over, the "ready" pill) · end rest. */}
      <div className="flex w-full items-center gap-3">
        <Button variant="secondary" size="md" onClick={onAdd} aria-label={t.addRest}>
          <Num value={t.plus30} />
        </Button>
        {overtime ? (
          <span className="min-w-0 flex-1 truncate rounded-full bg-day-b px-3 py-1 text-center text-label text-on-day-b">{t.phaseOvertime}</span>
        ) : (
          <>
            <span className="sr-only">{t.phaseRest}</span>
            <RestBar fraction={fraction} className="min-w-0 flex-1" />
            <Button variant="secondary" size="md" onClick={onEnd}>
              {t.endRest}
            </Button>
          </>
        )}
      </div>
      {/* The next exercise's first set (same exercise: on the big button's second line). */}
      {view.nextExercise && view.target && (
        <p className="pt-1 text-center text-body text-ink-2">
          {setLabel}
          {' · '}
          <Load values={view.target} logType={ex.logType} perHand={ex.perHand} className="font-semibold text-ink" />
        </p>
      )}
    </>
  )
}

/* ───────────────────────── helpers ───────────────────────── */

function lastOf(c: FocusController, exerciseIndex: number, setId: string): FocusValues | null {
  const p = c.info[exerciseIndex]?.previous.get(setId)
  return p ? { weightKg: p.weightKg, reps: p.reps, durationSec: p.durationSec ?? null } : null
}

type T = (typeof focusStrings)['en']

function buttonLabel(view: MainView, t: T): string {
  const b = view.button
  switch (b.kind) {
    case 'start':
      return t.startSet
    case 'finish':
      return b.hold ? t.finishHold : t.finishSet
    case 'startNext':
      return b.warmup ? t.startWarmupN(b.number) : t.startSetN(b.number)
    case 'finishWorkout':
      return t.finishWorkout
  }
}

export function undoText(tr: Transition, plan: FocusPlan, t: T, text: (n: PlanExercise['name']) => string): string {
  switch (tr.kind) {
    case 'logged':
      return tr.warmup ? t.undoLoggedWarmup(tr.number) : t.undoLogged(tr.number)
    case 'started':
      return tr.warmup ? t.undoStartedWarmup(tr.number) : t.undoStarted(tr.number)
    case 'skippedSet':
      return t.undoSkippedSet(tr.number)
    case 'skippedExercise':
      return t.undoSkippedExercise(text(plan.exercises[tr.exerciseIndex]?.name))
    case 'jumped':
      return t.undoJumped(text(plan.exercises[tr.exerciseIndex]?.name))
    case 'native':
      return t.undoWatch
  }
}

/** Hero numeral size: ~10.5 % of the viewport height, 64–104 px (fits a 780 px tall phone with the rest panel). */
function useHeroMax() {
  const [h, setH] = useState(() => (typeof window === 'undefined' ? 844 : window.innerHeight))
  useEffect(() => {
    const on = () => setH(window.innerHeight)
    window.addEventListener('resize', on)
    return () => window.removeEventListener('resize', on)
  }, [])
  return Math.max(64, Math.min(104, Math.round(h * 0.105)))
}

/** Re-renders once at `at` (the rest's end: the button turns to the "ready" accent on time). */
function useWakeAt(at: number | undefined) {
  const [, force] = useReducer((n: number) => n + 1, 0)
  useEffect(() => {
    if (at == null) return
    const ms = at - Date.now()
    if (ms <= 0) return
    const h = setTimeout(force, ms + 20)
    return () => clearTimeout(h)
  }, [at])
}

/** An upward swipe on the wrapped element opens the details (the handle also opens them on tap). */
function SwipeUp({ onSwipe, children }: { onSwipe: () => void; children: React.ReactNode }) {
  const start = useRef<{ x: number; y: number } | null>(null)
  const swiped = useRef(false)
  const down = (e: PointerEvent) => {
    start.current = { x: e.clientX, y: e.clientY }
    swiped.current = false
  }
  const up = (e: PointerEvent) => {
    const s = start.current
    start.current = null
    if (!s) return
    const dy = e.clientY - s.y
    if (dy < -36 && Math.abs(e.clientX - s.x) < Math.abs(dy)) {
      swiped.current = true
      onSwipe()
    }
  }
  return (
    <div
      onPointerDown={down}
      onPointerUp={up}
      onPointerCancel={() => (start.current = null)}
      // The swipe already opened the details: the click that may follow must not open them twice.
      onClickCapture={(e) => {
        if (!swiped.current) return
        swiped.current = false
        e.preventDefault()
        e.stopPropagation()
      }}
      className="touch-none"
    >
      {children}
    </div>
  )
}
