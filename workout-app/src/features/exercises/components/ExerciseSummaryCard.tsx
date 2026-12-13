/**
 * The exercise page's summary card, always open above the sections: what someone standing at the
 * machine wants first. The last session's sets ("80 × 9 · 80 × 8 · 80 × 7": each set an LTR isolate,
 * weight first, in reading order as in the history list), the best set with the PR colour and the
 * best estimated 1RM, and the setup line (pulley in words + the lifter's own numbers) when there is one. Never logged: a short empty state and one
 * action that logs the exercise.
 *
 *   <ExerciseSummaryCard exercise={ex} snapshot={exerciseSnapshot(sets, traits, timed)} />
 *   <ExerciseSummaryCard exercise={ex} snapshot={undefined} />     // loading: reserves its height
 */
import { Fragment, type ReactNode } from 'react'
import type { ExerciseDef, WorkoutSet } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { PlusIcon, TrophyIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Skeleton, SkeletonGroup } from '@/ui/Skeleton'
import { Interp } from '@/features/programs/components/Interp'
import { useLogExercise } from '@/features/progress/components/ExerciseEmpty'
import { useProgressFormat } from '@/features/progress/format'
import { exStrings } from '../strings'
import { setText, type ExerciseSnapshot } from '../summary'
import { SetupSummary } from './SetupCardView'

/** Sets shown on the card; more are summed up by "…". */
const MAX_SETS = 5

export function ExerciseSummaryCard({
  exercise,
  snapshot,
  className,
}: {
  exercise: ExerciseDef
  snapshot: ExerciseSnapshot | undefined
  className?: string
}) {
  const t = useStrings(exStrings)
  return (
    <section aria-label={t.summary} data-exercise-summary="" className={cn('rounded-lg bg-surface px-4 py-3', className)}>
      {snapshot === undefined ? (
        <SkeletonGroup className="flex min-h-[5.75rem] flex-col gap-2 py-0.5">
          <Skeleton className="h-4 w-28" />
          <Skeleton className="h-5 w-48" />
          <Skeleton className="mt-2 h-9 w-full" />
        </SkeletonGroup>
      ) : snapshot.last ? (
        <Logged exercise={exercise} snapshot={snapshot} last={snapshot.last} />
      ) : (
        <NotLogged exerciseId={exercise.id} />
      )}
      {/* The setup line, under a hairline; nothing (no rule) when there is neither a pulley nor a number. */}
      <div className="mt-2.5 border-t border-line pt-2.5 empty:hidden">
        <SetupSummary exerciseId={exercise.id} bare />
      </div>
    </section>
  )
}

function Logged({
  exercise,
  snapshot,
  last,
}: {
  exercise: ExerciseDef
  snapshot: ExerciseSnapshot
  last: NonNullable<ExerciseSnapshot['last']>
}) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const fmt = useProgressFormat()
  const bw = exercise.logType === 'bodyweight_reps'
  const timed = exercise.logType === 'duration'
  const date = shortDate(last.at, locale)
  const shown = last.sets.slice(0, MAX_SETS)
  const more = last.sets.length > shown.length

  let best: { label: string; value: ReactNode } | null = null
  if (snapshot.longest) best = { label: t.longestHold, value: <Duration seconds={snapshot.longest.durationSec ?? 0} format="seconds" /> }
  else if (snapshot.heaviest) best = { label: t.best, value: <Num value={setText(snapshot.heaviest, fmt.weight, bw)} /> }
  else if (snapshot.mostReps?.reps)
    best = { label: t.mostReps, value: <Interp text={t.repsOnly} values={{ n: <Num value={snapshot.mostReps.reps} /> }} /> }

  return (
    <>
      <p className="flex items-baseline justify-between gap-3 text-caption text-ink-2">
        <span className="min-w-0">
          {t.lastSession}
          {exercise.perHand && !timed ? ` · ${c.perHand}` : ''}
        </span>
        <span className="shrink-0">{date}</span>
      </p>
      <p className="text-body font-semibold text-ink" data-summary-sets="">
        {timed ? (
          shown.map((s, i) => (
            <Fragment key={s.id}>
              {i > 0 && <span className="text-ink-3"> · </span>}
              <Duration seconds={s.durationSec ?? null} format="seconds" />
            </Fragment>
          ))
        ) : (
          <SetsRun sets={shown} more={more} text={(s) => setText(s, fmt.weight, bw)} />
        )}
      </p>
      {best && (
        <div className="mt-2.5 grid grid-cols-2 gap-x-4 border-t border-line pt-2.5">
          <Stat
            label={
              <span className="inline-flex items-center gap-1 text-pr">
                <TrophyIcon aria-hidden weight="fill" size={14} className="shrink-0" />
                {best.label}
              </span>
            }
            value={best.value}
          />
          {snapshot.e1rm != null && (
            <Stat
              label={t.e1rm}
              value={
                <span className="inline-flex items-baseline gap-1">
                  <span className="text-ink-2">≈</span>
                  <Num value={fmt.value('load', fmt.toUnit('load', snapshot.e1rm), { estimate: true })} unit={fmt.unitLabel} />
                </span>
              }
            />
          )}
        </div>
      )}
    </>
  )
}

/**
 * "80 × 9 · 80 × 8 · …" in reading order (the first set at the line's start, as in the history
 * list); each set is an LTR isolate, weight first. A line breaks only between sets.
 */
export function SetsRun({ sets, more, text }: { sets: WorkoutSet[]; more?: boolean; text: (s: WorkoutSet) => string }) {
  return (
    <>
      {sets.map((s, i) => (
        <Fragment key={s.id}>
          {i > 0 && <span className="font-normal text-ink-3"> · </span>}
          <bdi dir="ltr" className="num whitespace-nowrap">
            {text(s)}
          </bdi>
        </Fragment>
      ))}
      {more && <span className="font-normal text-ink-3"> · …</span>}
    </>
  )
}

/** Label and value on one baseline; the value drops under the label when the column is narrow. */
function Stat({ label, value }: { label: ReactNode; value: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-wrap items-baseline gap-x-2">
      <span className="text-caption text-ink-2">{label}</span>
      <span className="text-body font-semibold text-ink">{value}</span>
    </div>
  )
}

function NotLogged({ exerciseId }: { exerciseId: string }) {
  const t = useStrings(exStrings)
  const { log, loading, label, available } = useLogExercise(exerciseId)
  return (
    <div className="flex flex-col items-start">
      <p className="text-body font-semibold text-ink">{t.notLoggedTitle}</p>
      <p className="mt-0.5 text-caption text-ink-2">{t.notLoggedBody}</p>
      {available && (
        <Button variant="secondary" size="md" className="mt-3" icon={<PlusIcon weight="bold" />} loading={loading} onClick={log}>
          {label}
        </Button>
      )}
    </div>
  )
}

/** "יום ג׳, 9 בדצמ׳" (the year only when it is not this one), as the history list dates a session. */
export function shortDate(at: number, locale: ReturnType<typeof useLocale>) {
  const d = new Date(at)
  return fmtDate(at, locale, {
    weekday: 'short',
    day: 'numeric',
    month: 'short',
    ...(d.getFullYear() !== new Date().getFullYear() ? { year: 'numeric' } : {}),
  })
}
