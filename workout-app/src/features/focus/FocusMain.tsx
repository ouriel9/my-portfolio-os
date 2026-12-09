/**
 * The focus main screen (spec §5): one exercise, one set, one big button.
 *
 *   top bar      minimise · elapsed + "Exercise 3/8 · 11/32 sets" · ⋯ menu, segmented progress
 *   header       exercise name (auto-fit, 2 lines), "Set 2 of 4" + dots, compact setup line
 *   hero         ready: target · working: set timer · rest: countdown → overtime
 *   rest extras  +30 / end rest, the next set's range + last time, quick entry for the set just logged
 *   bottom       the big button (the lower ~55–60 % of the screen where it fits), undo chip, details handle
 *
 * The 3D demo sits behind a solid scrim in the upper part and never takes a touch.
 */
import { useEffect, useLayoutEffect, useRef, useState, type PointerEvent, type RefObject } from 'react'
import { useLocation } from 'wouter'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import type { ExerciseDef, Session } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { SetupCardView } from '@/features/exercises/components/SetupCardView'
import { useLargeText } from '@/features/timer/useLargeText'
import { FinishSheet } from '@/features/workout/components/FinishSheet'
import { ActivitySheet } from '@/features/activities/components/ActivitySheet'
import { useNow } from '@/features/workout/hooks'
import { tpl } from '@/features/workout/tpl'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { Num } from '@/ui/Num'
import { useTopBarInset } from '@/ui/useStickyActionInset'
import { needsWeight, startingLoadKg } from './controller'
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
import { lastLoggedSet, mainButtonPx, mainView, type MainView } from './view'

type Prompt = { kind: 'finish' } | { kind: 'adjust' } | null

export function FocusMain({ session, c }: { session: Session; c: FocusController }) {
  const t = useStrings(focusStrings)
  const L = useL()
  const lookup = useExerciseLookup()
  const settings = useSettings()
  const startKg = (def: ExerciseDef | undefined) => (def ? startingLoadKg(def, settings.barKg, settings.units) : 0)
  const [, navigate] = useLocation()
  // v3: "Add cardio" (the type picker, linked to this workout).
  const [cardio, setCardio] = useState(false)
  const plan = c.plan!
  const state = c.state!
  const tick = useNow(1000)
  const woke = useWakeAt(state.cursor.phase === 'rest' ? state.cursor.restEndsAt : undefined)
  // Never older than the state on screen or the rest's end: right after a change (end rest) the
  // button must not wait for the next 1 s tick (the hero, on its own 250 ms clock, already shows it).
  const view = mainView(plan, state, Math.max(tick, woke, state.updatedAt))
  const exercise = view.exercise
  const info = c.info[view.exerciseIndex]
  const ex = info?.ex

  const [menu, setMenu] = useState(false)
  const [jump, setJump] = useState(false)
  const [finish, setFinish] = useState(false)
  const [prompt, setPrompt] = useState<Prompt>(null)

  const openDetails = () => navigate(routes.focusDetails)
  // Focus mode and the full log are two views of one screen: switching replaces the entry, so
  // minimise / back leave the workout instead of bouncing between the two.
  const openFullLog = () => navigate(routes.workout, { replace: true })

  // One guard for every big-button press (a double tap must not also open the weight prompt).
  const onMain = () => {
    if (!c.acceptTap()) return
    if (view.phase === 'done') return c.dispatch({ type: 'FINISH' })
    if (view.phase === 'working' && exercise && needsWeight(exercise.logType, state.cursor.pendingWeight)) return setPrompt({ kind: 'finish' })
    c.dispatch({ type: 'TAP' })
  }

  const logType = exercise?.logType ?? 'weight_reps'
  const perHand = !!exercise?.perHand
  const hold = logType === 'duration'
  const cursorValues: FocusValues = {
    weightKg: state.cursor.pendingWeight,
    reps: state.cursor.pendingReps,
    durationSec: hold ? (view.set?.target.durationSec ?? null) : null,
  }
  const adjustFields: AdjustField[] =
    logType === 'weight_reps'
      ? ['weight', 'reps']
      : logType === 'bodyweight_reps'
        ? ['reps', 'weight']
        : cursorValues.weightKg != null
          ? ['duration', 'weight']
          : ['duration']
  // The cursor set's own values: reps / weight through the reducer, the hold target on the row.
  const saveValues = (v: Partial<FocusValues>) => view.set && c.editSet(view.set.setId, v)

  const label = buttonLabel(view, t)
  const loadText = useLoadText()
  // Rest: what the next set starts with (the header already names a next exercise).
  const sub =
    view.button.kind !== 'startNext' || !exercise
      ? undefined
      : view.target && loadText(view.target, exercise.logType, exercise.perHand)
        ? loadText(view.target, exercise.logType, exercise.perHand)
        : view.button.otherExercise
          ? L.text(exercise.name)
          : undefined
  const restLogged = view.phase === 'rest' ? view.logged : null
  const loggedEx = restLogged ? plan.exercises[restLogged.exerciseIndex] : null
  const loggedInfo = restLogged ? c.info[restLogged.exerciseIndex] : null
  const done = view.phase === 'done' || !exercise || !view.set
  // Done: the set that ended the workout can still be corrected (every other set had its rest).
  const lastLogged = done ? lastLoggedSet(plan, state) : null
  const lastRow = lastLogged ? c.sets.find((x) => x.id === lastLogged.setId) : undefined
  const lastEx = lastLogged ? plan.exercises[lastLogged.exerciseIndex] : null
  // The undo chip stays while there is a step to undo (the full log can cut the history).
  const lastStep = state.history[state.history.length - 1]

  const column = useRef<HTMLDivElement>(null)
  // The top bar (with the status bar above it) publishes its height: top toasts sit below it,
  // never over minimise / options.
  const topBar = useRef<HTMLDivElement>(null)
  useTopBarInset(topBar)
  const hero = useRef<HTMLDivElement>(null)
  const bottom = useRef<HTMLDivElement>(null)
  const heroCap = Math.min(useHeroMax(), view.nextExercise ? 72 : Number.POSITIVE_INFINITY)
  const { size: heroMax, buttonPx } = useHeroFit(column, hero, bottom, heroCap, 48)
  // Narrow in text units (large system text on a small phone): the details handle keeps its
  // caret only, so the undo chip beside it can say what it undoes.
  const largeText = useLargeText(19)

  return (
    <div className="fixed inset-0 flex flex-col overflow-hidden bg-bg pb-safe" data-focus-phase={view.phase} data-overtime={view.overtime || undefined}>
      <FocusBackdrop clipId={view.phase === 'done' ? null : ex?.animation} playing={view.phase === 'ready' || view.phase === 'working'} />
      <div ref={topBar} className="relative z-10 shrink-0 pt-safe">
        <TopBar startedAt={plan.startedAt} progress={view.progress} segments={view.segments} onMinimise={() => goBack(routes.train)} onMenu={() => setMenu(true)} />
      </div>

      <div ref={column} className="relative z-10 flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto overscroll-contain px-4 pt-3">
        {done ? (
          <DoneView
            session={session}
            sets={c.sets}
            lookup={lookup}
            correction={
              lastLogged && lastEx && lastRow ? (
                <RestPanel
                  logType={lastEx.logType}
                  perHand={lastEx.perHand}
                  number={lastLogged.number}
                  warmup={lastLogged.kind === 'warmup'}
                  values={{ weightKg: lastRow.weightKg, reps: lastRow.reps, durationSec: lastRow.durationSec ?? null }}
                  stepKg={c.info[lastLogged.exerciseIndex]?.stepKg ?? 2.5}
                  startKg={startKg(c.info[lastLogged.exerciseIndex]?.ex)}
                  exerciseName={L.text(lastEx.name)}
                  onReps={(reps) => c.editSet(lastLogged.setId, { reps })}
                  onWeight={(weightKg) => c.editSet(lastLogged.setId, { weightKg })}
                  onDuration={(durationSec) => c.editSet(lastLogged.setId, { durationSec })}
                />
              ) : null
            }
          />
        ) : (
          <>
            <Header view={view} exercise={exercise} set={view.set!} showSetup={view.phase !== 'rest' || view.nextExercise} />
            <div ref={hero} className="flex flex-1 flex-col justify-center">
              <div className="flex w-full flex-col items-center gap-2">
                {view.phase === 'ready' && (
                  <ReadyHero
                    exercise={exercise}
                    set={view.set!}
                    values={cursorValues}
                    last={lastOf(c, view.exerciseIndex, view.set!.setId)}
                    heroMax={heroMax}
                    onAdjust={() => setPrompt({ kind: 'adjust' })}
                  />
                )}
                {view.phase === 'working' && (
                  <WorkingHero
                    exercise={exercise}
                    set={view.set!}
                    values={cursorValues}
                    since={state.cursor.phaseStartedAt}
                    last={lastOf(c, view.exerciseIndex, view.set!.setId)}
                    heroMax={heroMax}
                    onAdjust={() => setPrompt({ kind: 'adjust' })}
                  />
                )}
                {view.phase === 'rest' && (
                  <RestHero
                    exercise={exercise}
                    endsAt={state.cursor.restEndsAt ?? state.cursor.phaseStartedAt}
                    restSec={state.cursor.restSec ?? 0}
                    last={lastOf(c, view.exerciseIndex, view.set!.setId)}
                    heroMax={heroMax}
                    onAdd={() => c.dispatch({ type: 'ADJUST_REST', deltaSec: 30 })}
                    onEnd={() => c.dispatch({ type: 'END_REST' })}
                  />
                )}
              </div>
            </div>
            {restLogged && loggedEx && loggedInfo && (
              <RestPanel
                logType={loggedEx.logType}
                perHand={loggedEx.perHand}
                number={restLogged.number}
                warmup={restLogged.kind === 'warmup'}
                values={view.pending}
                stepKg={loggedInfo.stepKg}
                startKg={startKg(loggedInfo.ex)}
                exerciseName={view.nextExercise ? L.text(loggedEx.name) : undefined}
                onReps={(reps) => c.editSet(restLogged.setId, { reps })}
                onWeight={(weightKg) => c.editSet(restLogged.setId, { weightKg })}
                onDuration={(durationSec) => c.editSet(restLogged.setId, { durationSec })}
              />
            )}
          </>
        )}
      </div>

      <div ref={bottom} className="relative z-10 flex flex-col gap-1 px-4 pt-3">
        {view.phase === 'done' && (
          <Button variant="secondary" size="lg" block onClick={openFullLog}>
            {t.backToLog}
          </Button>
        )}
        <MainButton
          // Done (no hero): 30 % of the screen beside the summary. Otherwise useHeroFit sizes it:
          // all the room below the hero, at least ~55 % of the screen where the hero still reads,
          // giving way on short screens / large text down to 120 px before the column scrolls.
          className="min-h-[30dvh]"
          style={buttonPx != null ? { minHeight: `${buttonPx}px` } : undefined}
          label={label}
          sub={sub}
          emphasis={view.overtime}
          onPress={onMain}
        />
        <div className="flex min-h-12 items-center justify-between gap-2">
          <div className="min-w-0 flex-1">
            <UndoChip
              id={lastStep ? (c.undoChip?.id ?? null) : null}
              text={c.undoChip?.transition && c.undoChip.entry === lastStep ? undoText(c.undoChip.transition, plan, t, L.text) : ''}
              onUndo={() => c.dispatch({ type: 'UNDO' })}
            />
          </div>
          <SwipeUp onSwipe={openDetails}>
            <DetailsHandle onOpen={openDetails} compact={largeText} />
          </SwipeUp>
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
        onFullLog={openFullLog}
        onEnd={() => setFinish(true)}
        onAddCardio={() => setCardio(true)}
      />
      <ActivitySheet open={cardio} onOpenChange={setCardio} step="cardio" sessionId={session.id} />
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
          title={prompt?.kind === 'finish' ? t.weightPromptTitle : hold ? t.adjustHold : t.adjustTarget}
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

/** The "ready" accent on a hero numeral: yellow numerals in dark, ink on a yellow tint in light (AA either way). */
const REACHED = 'text-day-b light:rounded-[0.14em] light:bg-day-b/45 light:px-[0.12em] light:text-ink'

function ReadyHero({
  exercise,
  set,
  values,
  last,
  heroMax,
  onAdjust,
}: {
  exercise: PlanExercise
  set: PlanSet
  values: FocusValues
  last: FocusValues | null
  heroMax: number
  onAdjust: () => void
}) {
  const t = useStrings(focusStrings)
  const noWeight = needsWeight(exercise.logType, values.weightKg)
  const hold = exercise.logType === 'duration'
  return (
    <>
      <button type="button" onClick={onAdjust} className="press flex w-full flex-col items-center gap-1 rounded-lg px-2 py-2 active:bg-press">
        <span className="text-label text-ink-2">{noWeight ? t.noWeightHint : t.target}</span>
        {noWeight ? (
          <span className="py-2 text-[2rem] leading-tight font-bold text-ink underline decoration-ink-3 decoration-2 underline-offset-8">
            {t.noWeight}
          </span>
        ) : (
          <FitLine max={Math.min(88, heroMax)} min={40} fitKey={valuesKey(values)} hero>
            <BigLoad values={values} logType={exercise.logType} perHand={exercise.perHand} />
          </FitLine>
        )}
        {hold && values.weightKg != null && values.weightKg !== 0 && (
          <Load values={values} logType="weight_reps" perHand={exercise.perHand} showReps={false} className="text-[1.375rem] leading-tight font-semibold text-ink" />
        )}
        <span className="sr-only">{hold ? t.adjustHold : t.adjustTarget}</span>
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
  heroMax,
  onAdjust,
}: {
  exercise: PlanExercise
  set: PlanSet
  values: FocusValues
  since: number
  last: FocusValues | null
  heroMax: number
  onAdjust: () => void
}) {
  const t = useStrings(focusStrings)
  const now = useNow(250)
  const sec = Math.max(0, Math.floor((now - since) / 1000))
  const hold = exercise.logType === 'duration'
  const noWeight = needsWeight(exercise.logType, values.weightKg)
  const goal = hold ? values.durationSec : null
  const reached = goal != null && goal > 0 && sec >= goal
  return (
    <>
      <span className="text-label text-ink-2">{hold ? t.holdTimer : t.setTimer}</span>
      <div role="timer" aria-live="off" className="w-full">
        <FitLine max={heroMax} min={48} fitKey={`${sec >= 600 ? 5 : 4}${reached ? 'r' : ''}`} hero>
          <BigClock seconds={sec} className={reached ? REACHED : 'text-ink'} />
        </FitLine>
      </div>
      {hold ? (
        // Timed hold: the target to reach (tap = change it), the added load when there is one.
        <button type="button" onClick={onAdjust} className="press mt-1 rounded-md px-3 py-1.5 text-[1.375rem] leading-tight font-semibold text-ink active:bg-press">
          {goal != null ? tpl(t.targetHold, { value: <Load values={values} logType="duration" /> }) : t.adjustHold}
          {values.weightKg != null && values.weightKg !== 0 && (
            <>
              <span aria-hidden className="text-ink-3">{' · '}</span>
              <Load values={values} logType="weight_reps" perHand={exercise.perHand} showReps={false} />
            </>
          )}
          <span className="sr-only">{t.adjustHold}</span>
        </button>
      ) : (
        <button type="button" onClick={onAdjust} className="press mt-1 rounded-md px-3 py-1.5 text-[1.375rem] leading-tight font-semibold text-ink active:bg-press">
          {noWeight ? (
            <span className="underline decoration-ink-3 decoration-2 underline-offset-4">{t.noWeight}</span>
          ) : (
            <Load values={values} logType={exercise.logType} perHand={exercise.perHand} />
          )}
          <span className="sr-only">{t.adjustTarget}</span>
        </button>
      )}
      <MetaLine logType={exercise.logType} perHand={exercise.perHand} repMin={exercise.repMin} repMax={exercise.repMax} last={last} />
    </>
  )
}

/** The countdown, +30 / end rest, then the next set's range and last-time values (its target is on the button). */
function RestHero({
  exercise,
  endsAt,
  restSec,
  last,
  heroMax,
  onAdd,
  onEnd,
}: {
  /** The next set's exercise. */
  exercise: PlanExercise
  endsAt: number
  restSec: number
  /** The next set's values last time. */
  last: FocusValues | null
  heroMax: number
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
  return (
    <>
      <div role="timer" aria-label={overtime ? t.overtimeLabel : t.restLeft} className="w-full">
        <FitLine max={heroMax} min={48} fitKey={overtime ? `o${String(over).length}` : `r${String(left).length}`} hero>
          <BigClock seconds={overtime ? over : left} sign={overtime} className={overtime ? REACHED : 'text-ink'} />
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
      <MetaLine logType={exercise.logType} perHand={exercise.perHand} repMin={exercise.repMin} repMax={exercise.repMax} last={last} />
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
      return tr.source === 'watch' ? t.undoWatch : tr.source === 'media' ? t.undoMedia : t.undoNotification
  }
}

/** Hero numeral cap: ~10.5 % of the viewport height, 64–104 px (useHeroFit shrinks it further when space is short). */
function useHeroMax() {
  const [h, setH] = useState(() => (typeof window === 'undefined' ? 844 : window.innerHeight))
  useEffect(() => {
    const on = () => setH(window.innerHeight)
    window.addEventListener('resize', on)
    return () => window.removeEventListener('resize', on)
  }, [])
  return Math.max(64, Math.min(104, Math.round(h * 0.105)))
}

/**
 * The split between the middle column and the big button (spec §5: the button is the lower
 * ~60 % of the screen). `buttonPx` (view.ts mainButtonPx; null = no hero, the class default): the
 * button takes all the room below the hero, and at least BUTTON_SHARE of the screen while the
 * hero numeral can give way down to HERO_COMFORT_PX; on a short screen or with large text it gives
 * way down to 120 px. `size`: the numeral (its FitLine, marked `data-hero-num`, leading-none) in
 * what the column has left, from `cap` down to `min`; the header, the hero's other lines and the
 * rest panel keep their size. Only then does the column scroll. Re-measured after every render
 * and whenever the column or one of its blocks changes size.
 */
function useHeroFit(
  column: RefObject<HTMLDivElement | null>,
  hero: RefObject<HTMLDivElement | null>,
  bottom: RefObject<HTMLDivElement | null>,
  cap: number,
  min: number,
): { size: number; buttonPx: number | null } {
  const [size, setSize] = useState(cap)
  const [buttonPx, setButtonPx] = useState<number | null>(null)
  const measure = useRef<() => void>(() => undefined)
  measure.current = () => {
    const col = column.current
    const box = hero.current
    const inner = box?.firstElementChild as HTMLElement | null | undefined
    const num = box?.querySelector<HTMLElement>('[data-hero-num]')
    const btn = bottom.current?.querySelector<HTMLElement>('[data-focus-main]')
    if (!col || !box || !inner || !num) {
      // Done (no hero): the summary scrolls; the button keeps its full size.
      setButtonPx(null)
      return
    }
    const fs = parseFloat(num.style.fontSize || getComputedStyle(num).fontSize) || 1
    const ratio = num.offsetHeight / fs || 1
    // Everything in the column but the hero box (padding, gaps, header, rest panel)…
    const others = col.scrollHeight - box.offsetHeight
    // …and the hero's own lines but the numeral.
    const lines = inner.offsetHeight - num.offsetHeight
    const fit = Math.floor((col.clientHeight - others - lines) / ratio)
    const next = Math.max(min, Math.min(cap, fit))
    setSize((s) => (Math.abs(s - next) >= 1 ? next : s))
    if (!btn) return
    // The column and the button share their height (the rest of the screen is fixed).
    const px = mainButtonPx({ avail: btn.offsetHeight + col.clientHeight, fixed: others + lines, ratio, cap, viewportH: window.innerHeight })
    setButtonPx((b) => (b != null && Math.abs(b - px) < 2 ? b : px))
  }
  useLayoutEffect(() => measure.current())
  useEffect(() => {
    const col = column.current
    if (!col || typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(() => measure.current())
    ro.observe(col)
    for (const el of Array.from(col.children)) ro.observe(el)
    const mo = new MutationObserver(() => {
      for (const el of Array.from(col.children)) ro.observe(el)
    })
    mo.observe(col, { childList: true })
    return () => {
      ro.disconnect()
      mo.disconnect()
    }
  }, [column])
  return { size, buttonPx }
}

/**
 * Re-renders once at `at` (the rest's end: the button turns to the "ready" accent on time) and
 * returns the time it woke (0 before), for the view's clock: a bare re-render would still see the
 * last 1 s tick.
 */
function useWakeAt(at: number | undefined): number {
  const [woke, setWoke] = useState(0)
  useEffect(() => {
    if (at == null) return
    const ms = at - Date.now()
    if (ms <= 0) return
    const h = setTimeout(() => setWoke(Date.now()), ms + 20)
    return () => clearTimeout(h)
  }, [at])
  return woke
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
