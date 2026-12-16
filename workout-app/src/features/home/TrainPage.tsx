/**
 * Today tab (route "/"; 3.2, requests §0 and §2: "what do I do today?"). The screen leads with the
 * one thing that matters most today: the strength workout (big plate letter, focus, when it was
 * last done, about how long and when it would end), what it contains and one primary "Start
 * workout A" in the thumb zone, with a quiet "Pick another workout" under it. On a day without a
 * workout left, a planned activity or routine leads instead, with its own primary action.
 * Everything else planned for today follows in plan order, each with its own action
 * (`TodayList`, "Edit today"). While a session runs, the hero becomes "Resume" with elapsed time
 * and set progress. Below: this week with the row into the weekly plan. The header keeps "+"
 * (log or start anything not planned) and Settings; the program, stretching and the tools live in
 * the Library.
 */
import { useCallback, useEffect, useMemo, useState, type ComponentProps, type ReactNode } from 'react'
import { Link, useLocation } from 'wouter'
import { dayKey, weekStreak } from '@/core/dates'
import { startSession } from '@/core/repo'
import type { ActivityTypeId, Program, ProgramWorkout, Session, WeekdayIndex } from '@/core/types'
import { useSettings } from '@/app/settings'
import { useLatestBodyweight } from '@/app/hooks'
import { routes } from '@/app/routes'
import { markFirstScreenReady } from '@/app/launch'
import { liveWorkoutRouteNow, useLiveWorkoutRoute } from '@/app/liveRoute'
import { useExerciseLookup } from '@/data/library'
import { fmtDate, useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { select, tap } from '@/native/haptics'
import { Button, EmptyState, IconButton, Num, PageHeader, Skeleton, SkeletonGroup, SkeletonRow, toastError } from '@/ui'
import { BarbellIcon, CheckIcon, ForwardIcon, GearIcon, MoonIcon, PersonSimpleTaiChiIcon, PlayIcon, PlusIcon, SwapIcon, XIcon } from '@/ui/icons'
import { cn } from '@/ui/cn'
import { useUnits } from '@/ui/units'
import { BidiText } from '@/features/exercises/components/BidiText'
import { metaParts } from '@/features/exercises/text'
import { localizedFocus } from '@/features/history/lib/focus'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Interp } from '@/features/programs/components/Interp'
import { NewProgramSheet } from '@/features/programs/components/NewProgramSheet'
import { isShortName, letterFor, plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { ScheduleStrip } from '@/features/schedule/components/ScheduleStrip'
import { dismissMissed, useMissedDismissed } from '@/features/schedule/dismiss'
import { whenPhrase } from '@/features/schedule/format'
import { activityClause, dayItemStates, isWeekdays, scheduleWeek, weekdayOf, weekProgress, type ScheduledDay, type ScheduleDay } from '@/features/schedule/schedule'
import { leadItem, type DayItemState } from '@/features/schedule/plan'
import { planStrings } from '@/features/schedule/planStrings'
import { usePlanItemName } from '@/features/schedule/components/PlanItemParts'
import { scheduleStrings } from '@/features/schedule/strings'
import { useDayKey } from '@/features/schedule/useDayKey'
import { ActivityClause } from '@/features/activities/components/ActivityMarks'
import { activityIcon } from '@/features/activities/icons'
import { setPendingLabel, setPendingRepeat } from '@/features/activities/pending'
import { useStartNow } from '@/features/activities/useStartNow'
import { useStartStretch } from '@/features/stretching/useStartStretch'
import { dominantSide } from '@/features/stretching/lib/expand'
import { routineMeta } from '@/features/stretching/lib/model'
import { stretchStrings } from '@/features/stretching/strings'
import { plannedEnd } from '@/core/endEstimate'
import { useNow } from '@/features/workout/hooks'
import { ActivitySheet } from '@/features/activities/components/ActivitySheet'
import { ActivityRow } from '@/features/activities/components/ActivityRow'
import { useEnergyContext, useRecentActivities } from '@/features/activities/hooks'
import { useHrEffort } from '@/features/activities/useHrEffort'
import { activityEnergy } from '@/core/activityEnergy'
import { activityTypeOf } from '@/core/kinds'
import { LiveActivityCard } from '@/features/activities/components/LiveActivity'
import { TrainEffortPrompt } from '@/features/imports/components/EffortPrompt'
import { WorkoutEffortPrompt } from '@/features/workout/components/EffortChip'
import { activityTitle } from '@/features/activities/lib/stats'
import { activityStrings } from '@/features/activities/strings'
import type { ActivityRef } from '@/features/schedule/schedule'
import { weekStartFor } from '@/features/progress/lib/weeks'
import {
  DayPlate,
  Elapsed,
  ExercisePreview,
  IconLink,
  PickWorkoutSheet,
  RoutinePreview,
  SessionExerciseList,
  StickyAction,
  useLastDoneLabel,
  titleAction,
  WeekStrip,
} from './components/TrainParts'
import { TodayList } from './components/TodayList'
import { setNextOverride, useNextOverride } from './nextOverride'
import { homeStrings } from './strings'
import {
  breakNote,
  breakRestartKg,
  buildWeek,
  previewSuggestions,
  resolveNext,
  resolveScheduledToday,
  typicalMinutes,
  weekSessionCount,
} from './train'
import { useLastLoads, useTrainSnapshot, useTypicalKcal, type TrainSnapshot } from './useTrain'

export default function TrainPage() {
  // Today's date as state: the screen moves on at midnight and when the app comes back.
  const day = useDayKey()
  const snap = useTrainSnapshot(day)
  // The launch splash leaves once this screen has its content (app/launch).
  useEffect(() => {
    if (snap) markFirstScreenReady()
  }, [snap])
  if (!snap) return <TrainSkeleton />
  if (snap.active) return <ActiveHero snap={snap} session={snap.active} />
  if (!snap.program) return <NoProgram />
  if (isWeekdays(snap.program)) return <ScheduledTrain snap={snap} program={snap.program} day={day} />
  return <NextHero snap={snap} program={snap.program} />
}

type PickProps = ComponentProps<typeof PickWorkoutSheet>

/* ───────────────────────── Header ───────────────────────── */

function HeaderActions() {
  const t = useStrings(homeStrings)
  const a = useStrings(activityStrings)
  const [open, setOpen] = useState(false)
  return (
    <>
      {/* v3 (§10.1 row 1): log an activity or start the phone stopwatch. */}
      <IconButton label={a.addActivity} icon={<PlusIcon />} onClick={() => setOpen(true)} className="[&_svg]:size-6" />
      <IconLink href={routes.settings} label={t.settings} icon={<GearIcon />} />
      <ActivitySheet open={open} onOpenChange={setOpen} />
    </>
  )
}

/**
 * v3 (§10.1 row 5): the live phone-timer activity, under the header of every Train screen; then
 * (§10.2 row 46) the one-tap effort question of the newest Garmin import, when one is open.
 */
function LiveSlot({ snap }: { snap: TrainSnapshot }) {
  return (
    <>
      {snap.live && (
        <div className="mx-4 mt-4">
          <LiveActivityCard live={snap.live} />
        </div>
      )}
      <TrainEffortPrompt />
      {/* v3 (V3-WORKOUT-UX §4.12): a workout saved from the notification asks its effort here. */}
      <WorkoutEffortPrompt />
    </>
  )
}

/* ───────────────────────── Next workout (rotation) ───────────────────────── */

function NextHero({ snap, program }: { snap: TrainSnapshot; program: Program }) {
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const override = useNextOverride()
  const next = useMemo(
    () => resolveNext(program, snap.lastRotation ? [snap.lastRotation] : [], override),
    [program, snap.lastRotation, override],
  )
  if (!next) return <NoWorkouts program={program} />
  return (
    <WorkoutHero
      snap={snap}
      program={program}
      workout={next.workout}
      note={next.overridden ? t.pickedInstead(p.workout(next.rotation.name)) : null}
      pick={{ rotation: next.rotation }}
      after={<WeekSection snap={snap} program={program} />}
    />
  )
}

function NoWorkouts({ program }: { program: Program }) {
  const t = useStrings(homeStrings)
  const c = useStrings(common)
  const [, navigate] = useLocation()
  return (
    <>
      <PageHeader title={c.nav.train} actions={<HeaderActions />} />
      <EmptyState fill title={t.noWorkoutsTitle} description={t.noWorkoutsBody} />
      <StickyAction>
        <Button size="lg" block onClick={() => navigate(routes.program(program.id))}>
          {t.editProgram}
        </Button>
      </StickyAction>
    </>
  )
}

/** Start a workout of the program and open the live screen (focus or classic). */
function useStartWorkout(program: Program) {
  const t = useStrings(homeStrings)
  const [, navigate] = useLocation()
  const [starting, setStarting] = useState(false)
  const start = async (workout: ProgramWorkout) => {
    if (starting) return
    setStarting(true)
    tap()
    try {
      await startSession({ program, workout })
      navigate(await liveWorkoutRouteNow())
    } catch (err) {
      console.error(err)
      toastError(t.startError)
      setStarting(false)
    }
  }
  return { start, starting }
}

/**
 * The workout to train now: title plate, one meta line, what it contains (with the weights the
 * workout will suggest) and one primary "Start workout A" in the thumb zone. Rotation and fixed
 * days share it; `top` (fixed days: the week strip, the missed prompt) sits above the exercises.
 */
function WorkoutHero({
  snap,
  program,
  workout,
  note,
  top,
  pick,
  after,
}: {
  snap: TrainSnapshot
  program: Program
  workout: ProgramWorkout
  note?: string | null
  top?: ReactNode
  pick: Omit<PickProps, 'open' | 'onOpenChange' | 'program' | 'current' | 'lastDoneOf'>
  after?: ReactNode
}) {
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const c = useStrings(common)
  const pt = useStrings(planStrings)
  const [, navigate] = useLocation()
  const lookup = useExerciseLookup()
  const lastDone = useLastDoneLabel()
  const [pickOpen, setPickOpen] = useState(false)
  const { start, starting } = useStartWorkout(program)

  const ids = useMemo(() => workout.exercises.map((e) => e.exerciseId), [workout])
  const loads = useLastLoads(ids)
  const units = useUnits()
  const { barKg } = useSettings()
  // What the workout will suggest for each exercise (the logger's own call), so a break
  // shows the lighter restart weights here too, and the note's day count matches its hints.
  const suggestions = useMemo(
    () => (loads ? previewSuggestions(workout.exercises, lookup, loads, units, Date.now(), barKg) : {}),
    [loads, workout, lookup, units, barKg],
  )
  const restart = useMemo(() => {
    const out: Record<string, number | null> = {}
    for (const s of workout.exercises) out[s.id] = breakRestartKg(suggestions[s.id], loads?.[s.exerciseId]?.load)
    return out
  }, [suggestions, workout, loads])
  const bodyweight = useLatestBodyweight()
  const groupOf = useCallback((id: string) => lookup(id).group, [lookup])
  const typicalKcal = useTypicalKcal(snap.byWorkout[workout.id]?.sessionIds ?? [], groupOf, bodyweight)

  const index = program.workouts.findIndex((w) => w.id === workout.id)
  const heading = p.workout(workout.name)
  const info = snap.byWorkout[workout.id]
  const minutes = typicalMinutes(info?.durations ?? [])
  const endsAt = useEndsAround(minutes)
  const kcal = typicalKcal ?? null
  // Waits for the suggestions (loads) so the note never flips from one count to another.
  const welcome = loads ? breakNote(snap.lastFinishedAt, Object.values(suggestions)) : null
  const firstTime = !info && loads !== undefined && Object.keys(loads).length === 0

  return (
    <>
      <PageHeader
        title={heading}
        compactTitleShort={plateLabel(workout.name, index)}
        leading={<DayPlate index={index} label={plateLabel(workout.name, index)} />}
        subtitle={workout.focus ? <MetaLine>{metaParts(workout.focus)}</MetaLine> : undefined}
        actions={<HeaderActions />}
      />

      <div className="-mt-2 px-4">
        {/* One quiet line; items move to the next line whole and no line starts or ends with "·". */}
        <p className="text-caption text-ink-2">
          <MetaLine>
            {[
              <span key="last">{lastDone(info?.lastEndedAt)}</span>,
              minutes != null && (
                <span key="min">
                  <Interp text={t.aboutMinutes} values={{ n: <Num value={minutes} unit={c.min} /> }} />
                </span>
              ),
              // 3.2 (requests §17): when it would end if started now; moves with the minute.
              endsAt && (
                <span key="end" data-testid="ends-around">
                  <Interp text={pt.endsAround} values={{ time: <Num value={endsAt} /> }} />
                </span>
              ),
              kcal != null && (
                <span key="kcal">
                  <span aria-hidden>
                    <Interp text={t.aboutKcal} values={{ n: <Num value={kcal} unit={t.kcal} /> }} />
                  </span>
                  <span className="sr-only">{t.kcalLabel(kcal)}</span>
                </span>
              ),
            ].filter(Boolean)}
          </MetaLine>
        </p>
        {note && <p className="text-caption text-ink-2">{note}</p>}
      </div>

      <LiveSlot snap={snap} />
      {top}

      {welcome && (
        <div className="mx-4 mt-4 rounded-lg bg-surface px-4 py-3 light:border light:border-line">
          <p className="text-label text-ink">{t.breakTitle}</p>
          <p className="mt-1 text-body text-ink-2">
            {welcome.ofWorkout ? (
              <Interp
                text={t.breakSinceWorkout}
                values={{
                  n: <Num value={welcome.days} />,
                  // "Workout A" / "אימון A" never breaks before its letter.
                  workout: (
                    <span className={cn(isShortName(workout.name) && 'whitespace-nowrap')}>
                      <BidiText text={heading} />
                    </span>
                  ),
                }}
              />
            ) : (
              <Interp text={t.breakSinceAny} values={{ n: <Num value={welcome.days} /> }} />
            )}{' '}
            {!welcome.ofWorkout ? t.breakNoHistory : welcome.lighter ? t.breakLighter : t.breakSame}
          </p>
        </div>
      )}

      {workout.exercises.length === 0 ? (
        <>
          {/* `fill` pushes the screen's one primary action down into the thumb zone (where "Start workout" sits). */}
          <EmptyState fill title={t.emptyWorkoutTitle(heading)} description={t.emptyWorkoutBody} />
          <StickyAction>
            <Button size="lg" block onClick={() => navigate(routes.programWorkout(program.id, workout.id))}>
              {t.addExercises}
            </Button>
          </StickyAction>
        </>
      ) : (
        <>
          <div className="mt-6">
            <ExercisePreview slots={workout.exercises} lookup={lookup} loads={loads} restart={restart} />
            {firstTime && <p className="px-4 pt-2 text-caption text-ink-3">{t.firstTime}</p>}
          </div>
          <StickyAction>
            <Button size="lg" block loading={starting} onClick={() => void start(workout)}>
              {t.start(workout.name)}
            </Button>
          </StickyAction>
        </>
      )}
      {program.workouts.length > 1 && (
        <div className="mt-1 flex justify-center px-4">
          <Button variant="ghost" icon={<SwapIcon />} onClick={() => setPickOpen(true)}>
            {t.pickAnother}
          </Button>
        </div>
      )}
      <TodayRest snap={snap} without={(i) => i.kind === 'lifting'} title={pt.alsoToday} className="mt-6" />

      {after}

      <PickWorkoutSheet
        {...pick}
        open={pickOpen}
        onOpenChange={setPickOpen}
        program={program}
        current={workout}
        lastDoneOf={(wid) => snap.byWorkout[wid]?.lastEndedAt ?? null}
      />
    </>
  )
}

/* ───────────────────────── Fixed training days ───────────────────────── */

/**
 * Fixed-days mode (spec §4): today's workout as the hero with the week strip above its
 * exercises; a rest day (or today done) shows what is next and "Train anyway"; yesterday's
 * missed workout gets a gentle prompt to do it today instead.
 */
function ScheduledTrain({ snap, program, day }: { snap: TrainSnapshot; program: Program; day: string }) {
  const s = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const override = useNextOverride()
  const dismissed = useMissedDismissed()
  const now = Date.now()
  // The strip is a calendar week, like History: the week-start setting (weekStartFor).
  const weekStart = weekStartFor(locale, snap.settings.weekStartsOn)
  // `now` moves every render; the strip only changes with the data or the day (`day`).
  const week = useMemo(
    () => scheduleWeek(program, snap.recent, Date.now(), weekStart, snap.scheduleHistory, snap.activities, snap.plan),
    [program, snap.recent, snap.scheduleHistory, snap.activities, snap.plan, weekStart, day],
  )
  const today = resolveScheduledToday({
    program,
    sessions: snap.recent,
    override,
    lastFinished: snap.lastRotation,
    history: snap.scheduleHistory,
    dismissed,
    now,
    activities: snap.activities,
  })

  if (!program.workouts.length) return <NoWorkouts program={program} />

  const byId = (id: string | null | undefined) => program.workouts.find((w) => w.id === id) ?? null
  const planned = byId(today.planned)
  const missed = byId(today.missed?.workoutId)
  const missedPrompt = missed && (
    <MissedPrompt
      missed={missed}
      instead={planned}
      activities={today.missedActivities}
      day={today.missed!.day}
      onMakeUp={() => {
        select()
        setNextOverride({ programId: program.id, workoutId: missed.id, at: Date.now(), makeUp: today.missed!.day })
      }}
      onDismiss={() => dismissMissed(dayKey(Date.now()))}
    />
  )
  const strip = <WeekSection snap={snap} program={program} days={week} />

  const hero = byId(today.hero?.workoutId)
  if (hero && today.hero) {
    const reason = today.hero.reason
    const note =
      reason === 'makeUp'
        ? planned && planned.id !== hero.id
          ? s.makeUpInstead(p.workout(planned.name))
          : s.makeUpNote
        : reason === 'extra'
          ? s.extraToday
          : reason === 'picked'
            ? planned
              ? s.pickedInstead(p.workout(planned.name))
              : s.pickedOnRest
            : null
    // Picked after today's workout was done: the sheet offers another workout for today (today's
    // own one again too), and a row back to the done screen.
    const pick: ComponentProps<typeof WorkoutHero>['pick'] =
      reason === 'extra'
        ? { rotation: null, description: s.pickDescriptionDone, rest: { label: s.noExtra } }
        : {
            rotation: planned,
            defaultLabel: s.plannedToday,
            description: planned ? s.pickDescriptionDays : s.pickDescriptionRest,
            rest: planned ? undefined : { label: s.restDay },
          }
    return (
      <WorkoutHero
        snap={snap}
        program={program}
        workout={hero}
        note={note}
        top={missedPrompt}
        pick={pick}
        after={strip}
      />
    )
  }
  return <DayOffHero snap={snap} program={program} done={today.doneToday} next={today.next} strip={strip} prompt={missedPrompt} planned={planned} />
}

/** Rest day, or today's workout done: what is next, its exercises, and "Train anyway". */
function DayOffHero({
  snap,
  program,
  done,
  next,
  strip,
  prompt,
  planned,
}: {
  snap: TrainSnapshot
  program: Program
  done: boolean
  next: ScheduledDay | null
  strip: ReactNode
  prompt: ReactNode
  planned: ProgramWorkout | null
}) {
  const s = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  const t = useStrings(homeStrings)
  const pt = useStrings(planStrings)
  const { locale } = useL()
  const [, navigate] = useLocation()
  const lookup = useExerciseLookup()
  const [pickOpen, setPickOpen] = useState(false)
  const { start, starting } = useStartWorkout(program)
  const nextIndex = next ? program.workouts.findIndex((w) => w.id === next.workoutId) : -1
  const workout = nextIndex >= 0 ? program.workouts[nextIndex] : null
  const ids = useMemo(() => workout?.exercises.map((e) => e.exerciseId) ?? [], [workout])
  const loads = useLastLoads(ids)
  const trainedIndex = done ? program.workouts.findIndex((w) => w.id === snap.recent.find((x) => x.endedAt != null && x.programId === program.id && dayKey(x.startedAt) === dayKey(Date.now()))?.workoutId) : -1

  const nextLine = workout && next ? s.next(workout.name.trim(), whenPhrase(next.daysAway, next.weekday, locale, s)) : undefined
  const items = useTodayItems(snap)
  const lead = leadItem(items)
  // Everything planned today is done (and there was more than the workout): say so.
  const allDone = !lead && items.length > 0 && items.every((i) => i.status === 'done') && items.some((i) => i.kind !== 'lifting')

  if (lead) return <PlannedHero snap={snap} program={program} lead={lead} items={items} strip={strip} prompt={prompt} nextLine={nextLine} planned={planned} />

  return (
    <>
      <PageHeader
        title={allDone ? pt.allDoneTitle : done ? s.doneTitle : s.restTitle}
        leading={
          <DayPlate
            index={done ? trainedIndex : -1}
            label={done || allDone ? <CheckIcon size={28} weight="bold" /> : <MoonIcon size={28} weight="bold" />}
          />
        }
        subtitle={nextLine}
        actions={<HeaderActions />}
      />
      <LiveSlot snap={snap} />
      {prompt}
      <TodayRest snap={snap} title={pt.plannedToday} className="mt-6" />
      {workout ? (
        <>
          {workout.exercises.length > 0 && (
            <section aria-labelledby="train-next" className="mt-6">
              <h2 id="train-next" className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
                <MetaLine>{[<BidiText key="w" text={p.workout(workout.name)} />, ...metaParts(workout.focus)]}</MetaLine>
              </h2>
              <ExercisePreview slots={workout.exercises} lookup={lookup} loads={loads} />
            </section>
          )}
          <StickyAction>
            <Button size="lg" variant="secondary" block loading={starting} onClick={() => void start(workout)}>
              {s.trainAnyway}
            </Button>
          </StickyAction>
        </>
      ) : (
        <>
          <EmptyState fill title={s.noDaysTitle} description={s.noDaysBody} />
          <StickyAction>
            <Button size="lg" block onClick={() => navigate(routes.program(program.id))}>
              {s.chooseDays}
            </Button>
          </StickyAction>
        </>
      )}
      {program.workouts.length > 0 && (
        <div className="mt-1 flex justify-center px-4">
          <Button variant="ghost" icon={<SwapIcon />} onClick={() => setPickOpen(true)}>
            {t.pickAnother}
          </Button>
        </div>
      )}
      {strip}
      {/* Done today: any pick (today's own workout too) becomes a second workout for today. */}
      <PickWorkoutSheet
        open={pickOpen}
        onOpenChange={setPickOpen}
        program={program}
        current={null}
        rotation={done ? null : planned}
        defaultLabel={done ? undefined : s.plannedToday}
        description={done ? s.pickDescriptionDone : planned ? s.pickDescriptionDays : s.pickDescriptionRest}
        rest={done ? undefined : { label: s.restDay }}
        lastDoneOf={(wid) => snap.byWorkout[wid]?.lastEndedAt ?? null}
      />
    </>
  )
}

/** "Yesterday's workout is still waiting" — one tap makes it today's workout. */
function MissedPrompt({
  missed,
  instead,
  activities = [],
  day,
  onMakeUp,
  onDismiss,
}: {
  missed: ProgramWorkout
  instead: ProgramWorkout | null
  /** v3 (§10.1 row 7): stand-alone activities on the missed day; the title then names them. */
  activities?: readonly ActivityRef[]
  /** The missed day ('YYYY-MM-DD'). */
  day?: string
  onMakeUp: () => void
  onDismiss: () => void
}) {
  const s = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const heading = p.workout(missed.name)
  // "אימון A" never breaks before its letter (as in the welcome-back note).
  const keep = (w: ProgramWorkout) => (
    <span className={cn(isShortName(w.name) && 'whitespace-nowrap')}>
      <BidiText text={p.workout(w.name)} />
    </span>
  )
  return (
    <section aria-labelledby="train-missed" className="mx-4 mt-4 rounded-lg bg-surface py-3 ps-4 pe-1 light:border light:border-line">
      <div className="flex items-start gap-1">
        <div className="min-w-0 flex-1 pt-0.5">
          <h2 id="train-missed" className="text-label text-ink">
            {activities.length && day ? (
              <Interp
                text={s.missedWithActivity}
                values={{
                  day: fmtDate(new Date(`${day}T12:00`).getTime(), locale, { weekday: 'long' }),
                  // "ריצה וטניס" / "Run and Tennis": each name once, joined as the language does.
                  activity: new Intl.ListFormat(locale, { type: 'conjunction' }).format([...new Set(activities.map((a) => activityTitle(a, locale).name))]),
                  missed: keep(missed),
                }}
              />
            ) : (
              s.missedTitle
            )}
          </h2>
          <p className="mt-1 text-body text-ink-2">
            {instead ? (
              <Interp text={s.missedInstead} values={{ missed: keep(missed), today: keep(instead) }} />
            ) : (
              <Interp text={s.missedRest} values={{ missed: keep(missed) }} />
            )}
          </p>
        </div>
        <IconButton size="sm" label={s.dismiss} icon={<XIcon />} onClick={onDismiss} className="-mt-1.5 shrink-0" />
      </div>
      <div className="pe-3 pt-3">
        <Button variant="secondary" onClick={onMakeUp}>
          {s.makeUp(heading)}
        </Button>
      </div>
    </section>
  )
}

/* ───────────────────────── Session in progress ───────────────────────── */

function ActiveHero({ snap, session }: { snap: TrainSnapshot; session: Session }) {
  const liveRoute = useLiveWorkoutRoute()
  const t = useStrings(homeStrings)
  const pt = useStrings(planStrings)
  const p = useStrings(programStrings)
  const { text, locale } = useL()
  const [, navigate] = useLocation()
  const lookup = useExerciseLookup()
  const focus = localizedFocus(session.focus, locale)
  const program = snap.program && snap.program.id === session.programId ? snap.program : null
  const index = program ? program.workouts.findIndex((w) => w.id === session.workoutId) : -1
  const title = session.title.trim()
  const heading = title ? p.workout(title) : t.workoutGeneric
  const label = isShortName(title) ? title : index >= 0 ? letterFor(index) : <BarbellIcon size={28} weight="bold" />
  const done = snap.progress?.done ?? 0
  const total = snap.progress?.total ?? 0
  const pct = total ? Math.round((done / total) * 100) : 0

  const items = session.exercises.map((e) => ({
    id: e.id,
    exerciseId: e.exerciseId,
    name: text(lookup(e.exerciseId).name),
    done: snap.progress?.byExercise[e.id]?.done ?? 0,
    total: snap.progress?.byExercise[e.id]?.total ?? 0,
  }))

  return (
    <>
      <PageHeader
        title={heading}
        compactTitleShort={typeof label === 'string' ? label : undefined}
        leading={<DayPlate index={index} label={label} />}
        // The focus was copied in the language of the moment the workout started: show a
        // template line in the current language (history/lib/focus), as History does.
        subtitle={focus ? <MetaLine>{metaParts(focus)}</MetaLine> : undefined}
        actions={<HeaderActions />}
      />
      <div className="-mt-2 flex flex-col gap-3 px-4">
        <p className="flex items-center gap-2 text-body text-ink-2">
          <span className="font-semibold text-ink">{t.inProgress}</span>
          <span aria-hidden>·</span>
          <span className="sr-only">{t.elapsed}</span>
          <Elapsed since={session.startedAt} className="text-ink" />
        </p>
        <div className="flex flex-col gap-2">
          <div
            role="progressbar"
            aria-valuemin={0}
            aria-valuemax={total}
            aria-valuenow={done}
            aria-label={t.setsDone.replace('{done}', String(done)).replace('{total}', String(total))}
            className="h-1.5 overflow-hidden rounded-full bg-tonal"
          >
            <div className="h-full rounded-full bg-ink" style={{ width: `${pct}%` }} />
          </div>
          <p className="text-caption text-ink-2" aria-hidden>
            <Interp text={t.setsDone} values={{ done: <Num value={done} />, total: <Num value={total} /> }} />
          </p>
        </div>
      </div>
      <LiveSlot snap={snap} />

      {items.length > 0 && (
        <div className="mt-6">
          <SessionExerciseList items={items} />
        </div>
      )}

      <StickyAction>
        <Button size="lg" block onClick={() => navigate(liveRoute)}>
          {title ? t.resume(title) : t.resumeGeneric}
        </Button>
      </StickyAction>

      <TodayRest snap={snap} without={(i) => i.kind === 'lifting' || i.doneId === session.id} title={pt.alsoToday} busy className="mt-6" />
      <WeekSection snap={snap} program={snap.program} />
    </>
  )
}

/* ───────────────────────── Week + program ───────────────────────── */

function WeekSection({ snap, program, days: given }: { snap: TrainSnapshot; program: Program | null; days?: ScheduleDay[] }) {
  const t = useStrings(homeStrings)
  const s = useStrings(scheduleStrings)
  const { locale } = useL()
  const now = Date.now()
  const fixed = program && isWeekdays(program)
  const ws = weekStartFor(locale, snap.settings.weekStartsOn)
  // Rebuilt when the data changes (the snapshot re-runs on any session change).
  const week = useMemo(() => buildWeek(snap.week, program, Date.now(), ws, snap.activities, snap.plan), [snap.week, program, ws, snap.activities, snap.plan])
  const own = useMemo(
    () => (fixed && program && !given ? scheduleWeek(program, snap.recent, Date.now(), ws, snap.scheduleHistory, snap.activities, snap.plan) : null),
    [fixed, program, given, snap.recent, snap.scheduleHistory, snap.activities, snap.plan, ws],
  )
  const days = fixed ? (given ?? own) : null
  const count = weekSessionCount(week)
  const streak = weekStreak(snap.starts, now, ws)
  const progress = days ? weekProgress(days) : null
  const line = days
    ? [
        // No training day: nothing to count ("0/0" says nothing).
        progress!.planned > 0 && (
          <span key="n">
            <span aria-hidden>
              <Interp text={s.weekProgress} values={{ n: <Num value={`${progress!.done}/${progress!.planned}`} /> }} />
            </span>
            <span className="sr-only">{s.weekProgressAria(progress!.done, progress!.planned)}</span>
          </span>
        ),
        // v3 (§6.3): activities follow the lifting count, never inside it.
        activityClause(days).count > 0 && <ActivityClause key="a" days={days} />,
      ].filter(Boolean)
    : [
        <Interp key="n" text={t.weekCount(count)} values={{ n: <Num value={count} /> }} />,
        // v3 (§6.3): "+ 2 activities (2 h 10 min)"; the streak stays lifting only (§17 decision 5).
        activityClause(week).count > 0 && <ActivityClause key="a" days={week} />,
        streak >= 2 && <Interp key="s" text={t.streak(streak)} values={{ n: <Num value={streak} /> }} />,
      ].filter(Boolean)
  return (
    // One section on every Today: the heading with the row into the weekly plan, the strip, one
    // quiet line. Quiet context under the day, so it never competes with the hero.
    <section aria-labelledby="train-week" className="mt-6 px-4">
      <div className="mb-2 flex min-h-11 items-end justify-between gap-2">
        <h2 id="train-week" className="pb-1 text-label text-ink-2">
          {t.thisWeek}
        </h2>
        <WeekPlanLink className="-mb-2" />
      </div>
      {days && program ? <ScheduleStrip days={days} program={program} /> : <WeekStrip days={week} program={program} />}
      {line.length > 0 && (
        <p className="mt-3 text-caption text-ink-2">
          <MetaLine>{line}</MetaLine>
        </p>
      )}
    </section>
  )
}

/* ───────────────────────── Today's plan ───────────────────────── */

/** Today's planned items with their status (what was done closes them; 3.2, requests §6). */
function useTodayItems(snap: TrainSnapshot): DayItemState[] {
  const day = dayKey(Date.now())
  return useMemo(
    () => dayItemStates(snap.program, day, weekdayOf(Date.now()) as WeekdayIndex, snap.plan, snap.recent, snap.activities),
    [snap.program, snap.plan, snap.recent, snap.activities, day],
  )
}

/** The rest of today's plan under the hero ("Also today"), or the whole day on its own. Nothing planned: nothing. */
function TodayRest({
  snap,
  without,
  title,
  busy,
  className,
}: {
  snap: TrainSnapshot
  /** What the hero already shows. */
  without?: (item: DayItemState) => boolean
  title: string
  busy?: boolean
  className?: string
}) {
  const all = useTodayItems(snap)
  const items = without ? all.filter((i) => !without(i)) : all
  if (!items.length) return null
  return <TodayList items={items} program={snap.program} routines={snap.routines} plan={snap.plan} title={title} busy={busy} className={className} />
}

/** "done around 19:45": now plus the typical length, as a clock time that moves with the minute. */
function useEndsAround(minutes: number | null): string | null {
  const { locale } = useL()
  const now = useNow(60_000, minutes != null)
  const end = plannedEnd(now, minutes)
  return end == null ? null : fmtDate(end, locale, { hour: '2-digit', minute: '2-digit' })
}

/**
 * No strength workout left today but an activity or a routine is planned: it leads, with its own
 * primary action ("Log tennis", "Start <routine>"); the rest of today follows. "Pick another
 * workout" still trains on the day (it becomes today's workout).
 */
function PlannedHero({
  snap,
  program,
  lead,
  items,
  strip,
  prompt,
  nextLine,
  planned,
}: {
  snap: TrainSnapshot
  program: Program
  lead: DayItemState
  items: readonly DayItemState[]
  strip: ReactNode
  prompt: ReactNode
  nextLine: string | undefined
  planned: ProgramWorkout | null
}) {
  const s = useStrings(scheduleStrings)
  const t = useStrings(homeStrings)
  const pt = useStrings(planStrings)
  const st = useStrings(stretchStrings)
  const a = useStrings(activityStrings)
  const settings = useSettings()
  const [, navigate] = useLocation()
  const nameOf = usePlanItemName(program, snap.routines)
  const name = nameOf(lead)
  const [pickOpen, setPickOpen] = useState(false)
  const [sourceOpen, setSourceOpen] = useState(false)
  const [starting, setStarting] = useState(false)
  const stretch = useStartStretch()
  const { needsSource, start } = useStartNow()
  const routine = lead.kind === 'routine' ? snap.routines.find((r) => r.id === lead.routineId) : undefined
  const minutes = routine ? routineMeta(routine, dominantSide(settings.dominantHand), settings.stretchSleeper).min : null
  const type = (lead.type ?? 'other') as ActivityTypeId
  const Icon = lead.kind === 'routine' ? PersonSimpleTaiChiIcon : activityIcon(type)

  const log = () => {
    tap()
    setPendingLabel(lead.label ?? null)
    setPendingRepeat(null)
    navigate(routes.activityNew(type))
  }
  const startNow = async () => {
    tap()
    if (needsSource(type)) return setSourceOpen(true)
    setStarting(true)
    try {
      await start(type, lead.label)
      navigate(routes.activityLive)
    } catch {
      toastError(a.startError)
      setStarting(false)
    }
  }

  return (
    <>
      <PageHeader
        title={name}
        leading={<DayPlate index={-1} label={<Icon size={28} weight="bold" />} />}
        subtitle={
          <MetaLine>
            {[
              <span key="p">{pt.plannedToday}</span>,
              minutes != null && (
                <span key="m">
                  <Interp text={st.min} values={{ n: <Num value={minutes} /> }} />
                </span>
              ),
            ].filter(Boolean)}
          </MetaLine>
        }
        actions={<HeaderActions />}
      />
      {nextLine && <p className="-mt-2 px-4 text-caption text-ink-2">{nextLine}</p>}
      <LiveSlot snap={snap} />
      {prompt}
      {routine ? (
        <div className="mt-6">
          <RoutinePreview routine={routine} sleeper={settings.stretchSleeper} />
        </div>
      ) : (
        <LastOfType type={type} label={lead.label} />
      )}
      <StickyAction>
        {lead.kind === 'routine' ? (
          <Button size="lg" block icon={<PlayIcon weight="fill" />} loading={stretch.starting} onClick={() => routine && stretch.start(routine.id)}>
            {pt.startNamed(name)}
          </Button>
        ) : (
          <Button size="lg" block onClick={log}>
            {pt.logNamed(name)}
          </Button>
        )}
      </StickyAction>
      <div className="mt-1 flex flex-wrap justify-center gap-x-1 px-4">
        {lead.kind === 'activity' && !snap.live && (
          <Button variant="ghost" icon={<PlayIcon weight="fill" />} loading={starting} onClick={() => void startNow()}>
            {pt.startNow}
          </Button>
        )}
        {program.workouts.length > 0 && (
          <Button variant="ghost" icon={<SwapIcon />} onClick={() => setPickOpen(true)}>
            {t.pickAnother}
          </Button>
        )}
      </div>
      <TodayRest snap={snap} without={(i) => i.key === lead.key} title={pt.alsoToday} className="mt-6" />
      {strip}
      {stretch.sheet}
      {lead.kind === 'activity' && (
        <ActivitySheet open={sourceOpen} onOpenChange={setSourceOpen} step="start" startSource={{ type, ...(lead.label ? { label: lead.label } : {}) }} />
      )}
      <PickWorkoutSheet
        open={pickOpen}
        onOpenChange={setPickOpen}
        program={program}
        current={null}
        rotation={items.some((i) => i.kind === 'lifting' && i.status === 'done') ? null : planned}
        defaultLabel={planned ? s.plannedToday : undefined}
        description={planned ? s.pickDescriptionDays : s.pickDescriptionRest}
        rest={{ label: s.restDay }}
        lastDoneOf={(wid) => snap.byWorkout[wid]?.lastEndedAt ?? null}
      />
    </>
  )
}

/**
 * 3.2: an activity that leads Today shows its last entry of the same type ('other' by label), as
 * the lifting hero shows last time's weights: what was done, how long, the score. Nothing the
 * first time.
 */
function LastOfType({ type, label }: { type: ActivityTypeId; label?: string }) {
  const t = useStrings(homeStrings)
  const recent = useRecentActivities(365)
  const ctx = useEnergyContext()
  const key = label?.trim().toLocaleLowerCase()
  const last = useMemo(
    () =>
      (recent ?? [])
        .filter((a) => a.endedAt != null && activityTypeOf(a) === type && (type !== 'other' || !key || a.label?.trim().toLocaleLowerCase() === key))
        .sort((a, b) => b.startedAt - a.startedAt)[0] ?? null,
    [recent, type, key],
  )
  const hr = useHrEffort(last)
  if (!last) return null
  return (
    <section aria-labelledby="train-last" className="mt-6">
      <h2 id="train-last" className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
        {t.lastTimeTitle}
      </h2>
      <div className="border-y border-line">
        <ActivityRow activity={last} kcal={ctx ? activityEnergy(last, ctx(last)).headline : null} hr={hr} />
      </div>
    </section>
  )
}

/** The row into the weekly plan (Today's week shortcut; the plan's home is the Library). */
function WeekPlanLink({ className }: { className?: string }) {
  const pt = useStrings(planStrings)
  return (
    <Link href={routes.schedule} className={cn(titleAction, className)}>
      {pt.weekPlan}
      <ForwardIcon aria-hidden size={16} className="shrink-0" />
    </Link>
  )
}

/* ───────────────────────── Empty + loading ───────────────────────── */

function NoProgram() {
  const t = useStrings(homeStrings)
  const c = useStrings(common)
  const [open, setOpen] = useState(false)
  return (
    <>
      <PageHeader title={c.nav.train} actions={<HeaderActions />} />
      <EmptyState fill title={t.emptyTitle} description={t.emptyBody} />
      {/* Pinned to the bottom of the screen (thumb zone), under the centred message. */}
      <div className="mt-auto px-4 pb-4 pt-6">
        <Button size="lg" block onClick={() => setOpen(true)}>
          {t.choose}
        </Button>
      </div>
      <NewProgramSheet open={open} onOpenChange={setOpen} activate="always" />
    </>
  )
}

function TrainSkeleton() {
  return (
    // Shown only when loading takes a moment: a fast open goes straight to the content.
    <div className="pt-safe" style={{ animation: 'skeleton-late 160ms ease-out 250ms both' }}>
      <div className="h-12" />
      <SkeletonGroup>
        <div className="flex items-center gap-3 px-4 pb-4 pt-1">
          <Skeleton className="size-14 rounded-md" />
          <div className="flex flex-1 flex-col gap-2">
            <Skeleton className="h-7 w-32" />
            <Skeleton className="h-4 w-48" />
          </div>
        </div>
        <div className="mt-6 border-y border-line">
          {Array.from({ length: 5 }, (_, i) => (
            <SkeletonRow key={i} leading={false} />
          ))}
        </div>
        <div className="mt-6 px-4">
          <Skeleton className="h-14 w-full rounded-md" />
        </div>
      </SkeletonGroup>
    </div>
  )
}

