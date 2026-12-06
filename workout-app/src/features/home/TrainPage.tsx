/**
 * Train tab (route "/") — rotation first. The screen title IS the next workout
 * (big plate letter, focus, when it was last done), followed by what it
 * contains, one primary "Start workout A" in the thumb zone and a quiet
 * "Pick another workout". While a session runs, the same hero becomes
 * "Resume" with elapsed time and set progress. Below: this week (inline, no
 * tiles) and the active program.
 */
import { useCallback, useMemo, useState } from 'react'
import { useLocation } from 'wouter'
import { weekStreak } from '@/core/dates'
import { startSession } from '@/core/repo'
import type { Program, Session } from '@/core/types'
import { useSettings } from '@/app/settings'
import { useLatestBodyweight } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useLiveWorkoutRoute } from '@/app/liveRoute'
import { useExerciseLookup } from '@/data/library'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { tap } from '@/native/haptics'
import { Button, EmptyState, ListGroup, ListRow, Num, PageHeader, Skeleton, SkeletonGroup, SkeletonRow, toastError } from '@/ui'
import { BarbellIcon, GearIcon, SwapIcon, WrenchIcon } from '@/ui/icons'
import { cn } from '@/ui/cn'
import { useUnits } from '@/ui/units'
import { BidiText } from '@/features/exercises/components/BidiText'
import { metaParts } from '@/features/exercises/text'
import { localizedFocus } from '@/features/history/lib/focus'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Interp } from '@/features/programs/components/Interp'
import { NewProgramSheet } from '@/features/programs/components/NewProgramSheet'
import { isShortName, letterFor, plateLabel, splitLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import {
  DayPlate,
  Elapsed,
  ExercisePreview,
  IconLink,
  PickWorkoutSheet,
  SessionExerciseList,
  StickyAction,
  useLastDoneLabel,
  WeekStrip,
} from './components/TrainParts'
import { useNextOverride } from './nextOverride'
import { homeStrings } from './strings'
import { breakNote, breakRestartKg, buildWeek, previewSuggestions, resolveNext, typicalMinutes, weekSessionCount } from './train'
import { useLastLoads, useTrainSnapshot, useTypicalKcal, type TrainSnapshot } from './useTrain'

export default function TrainPage() {
  const snap = useTrainSnapshot()
  if (!snap) return <TrainSkeleton />
  if (snap.active) return <ActiveHero snap={snap} session={snap.active} />
  if (!snap.program) return <NoProgram />
  return <NextHero snap={snap} program={snap.program} />
}

/* ───────────────────────── Header ───────────────────────── */

function HeaderActions() {
  const t = useStrings(homeStrings)
  return (
    <>
      <IconLink href={routes.tools()} label={t.tools} icon={<WrenchIcon />} />
      <IconLink href={routes.settings} label={t.settings} icon={<GearIcon />} />
    </>
  )
}

/* ───────────────────────── Next workout ───────────────────────── */

function NextHero({ snap, program }: { snap: TrainSnapshot; program: Program }) {
  const liveRoute = useLiveWorkoutRoute()
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const c = useStrings(common)
  const [, navigate] = useLocation()
  const lookup = useExerciseLookup()
  const override = useNextOverride()
  const lastDone = useLastDoneLabel()
  const [pickOpen, setPickOpen] = useState(false)
  const [starting, setStarting] = useState(false)

  const next = useMemo(
    () => resolveNext(program, snap.lastRotation ? [snap.lastRotation] : [], override),
    [program, snap.lastRotation, override],
  )
  const workout = next?.workout ?? null
  const ids = useMemo(() => workout?.exercises.map((e) => e.exerciseId) ?? [], [workout])
  const loads = useLastLoads(ids)
  const units = useUnits()
  const { barKg } = useSettings()
  // What the workout will suggest for each exercise (the logger's own call), so a break
  // shows the lighter restart weights here too, and the note's day count matches its hints.
  const suggestions = useMemo(
    () => (loads && workout ? previewSuggestions(workout.exercises, lookup, loads, units, Date.now(), barKg) : {}),
    [loads, workout, lookup, units, barKg],
  )
  const restart = useMemo(() => {
    const out: Record<string, number | null> = {}
    for (const s of workout?.exercises ?? []) out[s.id] = breakRestartKg(suggestions[s.id], loads?.[s.exerciseId]?.load)
    return out
  }, [suggestions, workout, loads])
  const bodyweight = useLatestBodyweight()
  const groupOf = useCallback((id: string) => lookup(id).group, [lookup])
  const typicalKcal = useTypicalKcal(workout ? (snap.byWorkout[workout.id]?.sessionIds ?? []) : [], groupOf, bodyweight)

  if (!next || !workout) {
    return (
      <>
        <PageHeader title={c.nav.train} actions={<HeaderActions />} />
        <EmptyState fill title={t.noWorkoutsTitle} description={t.noWorkoutsBody} />
        <StickyAction>
          <Button size="lg" block onClick={() => navigate(routes.program(program.id))}>
            {t.editProgram}
          </Button>
        </StickyAction>
        <ProgramSection program={program} />
      </>
    )
  }

  const index = program.workouts.findIndex((w) => w.id === workout.id)
  const heading = p.workout(workout.name)
  const info = snap.byWorkout[workout.id]
  const minutes = typicalMinutes(info?.durations ?? [])
  const kcal = typicalKcal ?? null
  // Waits for the suggestions (loads) so the note never flips from one count to another.
  const welcome = loads ? breakNote(snap.lastFinishedAt, Object.values(suggestions)) : null
  const firstTime = !info && loads !== undefined && Object.keys(loads).length === 0

  const start = async () => {
    if (starting) return
    setStarting(true)
    tap()
    try {
      await startSession({ program, workout })
      navigate(liveRoute)
    } catch (err) {
      console.error(err)
      toastError(t.startError)
      setStarting(false)
    }
  }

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
              workout.exercises.length > 0 && (
                <span key="ex">
                  <Interp text={t.exercises(workout.exercises.length)} values={{ n: <Num value={workout.exercises.length} /> }} />
                </span>
              ),
              minutes != null && (
                <span key="min">
                  <Interp text={t.aboutMinutes} values={{ n: <Num value={minutes} unit={c.min} /> }} />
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
        {next.overridden && <p className="text-caption text-ink-2">{t.pickedInstead(p.workout(next.rotation.name))}</p>}
      </div>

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
            <Button size="lg" block loading={starting} onClick={() => void start()}>
              {t.start(workout.name)}
            </Button>
          </StickyAction>
        </>
      )}
      {program.workouts.length > 1 && (
        <div className="px-4">
          <Button variant="ghost" block icon={<SwapIcon />} onClick={() => setPickOpen(true)}>
            {t.pickAnother}
          </Button>
        </div>
      )}

      <WeekSection snap={snap} program={program} />
      <ProgramSection program={program} />

      <PickWorkoutSheet
        open={pickOpen}
        onOpenChange={setPickOpen}
        program={program}
        current={workout}
        rotation={next.rotation}
        lastDoneOf={(wid) => snap.byWorkout[wid]?.lastEndedAt ?? null}
      />
    </>
  )
}

/* ───────────────────────── Session in progress ───────────────────────── */

function ActiveHero({ snap, session }: { snap: TrainSnapshot; session: Session }) {
  const liveRoute = useLiveWorkoutRoute()
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const c = useStrings(common)
  const { text, locale } = useL()
  const [, navigate] = useLocation()
  const lookup = useExerciseLookup()
  const focus = localizedFocus(session.focus, locale)
  const program = snap.program && snap.program.id === session.programId ? snap.program : null
  const index = program ? program.workouts.findIndex((w) => w.id === session.workoutId) : -1
  const title = session.title.trim()
  const heading = title ? p.workout(title) : c.nav.train
  const label = isShortName(title) ? title : index >= 0 ? letterFor(index) : <BarbellIcon size={28} weight="bold" />
  const done = snap.progress?.done ?? 0
  const total = snap.progress?.total ?? 0
  const pct = total ? Math.round((done / total) * 100) : 0

  const items = session.exercises.map((e) => ({
    id: e.id,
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

      <WeekSection snap={snap} program={snap.program} />
      {snap.program && <ProgramSection program={snap.program} />}
    </>
  )
}

/* ───────────────────────── Week + program ───────────────────────── */

function WeekSection({ snap, program }: { snap: TrainSnapshot; program: Program | null }) {
  const t = useStrings(homeStrings)
  const now = Date.now()
  // Rebuilt when the data changes (the snapshot re-runs on any session change).
  const week = useMemo(() => buildWeek(snap.week, program, Date.now(), snap.settings.weekStartsOn), [snap.week, program, snap.settings.weekStartsOn])
  const count = weekSessionCount(week)
  const streak = weekStreak(snap.starts, now, snap.settings.weekStartsOn)
  return (
    // Same heading role as the Program group below (the ListGroup label): both are quiet
    // context under the hero, so neither competes with the next workout's title.
    <section aria-labelledby="train-week" className="mt-8 px-4">
      <h2 id="train-week" className="mb-2 flex min-h-11 items-end pb-1 text-label text-ink-2">
        {t.thisWeek}
      </h2>
      <WeekStrip days={week} program={program} />
      <p className="mt-3 text-body text-ink-2">
        <MetaLine>
          {[
            <Interp key="n" text={t.weekCount(count)} values={{ n: <Num value={count} /> }} />,
            streak >= 2 && <Interp key="s" text={t.streak(streak)} values={{ n: <Num value={streak} /> }} />,
          ].filter(Boolean)}
        </MetaLine>
      </p>
    </section>
  )
}

function ProgramSection({ program }: { program: Program }) {
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const exercises = program.workouts.reduce((n, w) => n + w.exercises.length, 0)
  return (
    <ListGroup title={t.program} className="mt-8">
      <ListRow
        label={program.name}
        description={
          <Interp
            text={p.programMeta(exercises)}
            values={{ split: <Num value={splitLabel(program.workouts)} />, n: <Num value={exercises} /> }}
          />
        }
        detail={t.allPrograms}
        href={routes.programs}
      />
    </ListGroup>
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
    <div className="pt-safe">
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

