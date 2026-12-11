/**
 * Progress tab (/progress): weekly hard sets per muscle, recent PRs, the trained-exercise
 * list (sparklines → per-exercise charts) and bodyweight. New users get the one empty
 * shape (EmptyScreen): title, one line, one action in the thumb zone. The week and
 * bodyweight render from small queries at once; the PR feed and exercise list wait for
 * the full-history index (see data.ts).
 */
import { useRef } from 'react'
import { useLocation } from 'wouter'
import { useBodyweights, useFinishedSessions, useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useLiveWorkoutRoute } from '@/app/liveRoute'
import { startSession } from '@/core/repo'
import { useStrings } from '@/i18n'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { BodyweightSection } from './components/BodyweightSection'
import { EmptyScreen } from './components/EmptyScreen'
import { RecentPRs } from './components/RecentPRs'
import { TrainedExercises } from './components/TrainedExercises'
import { WeeklyMuscleSets } from './components/WeeklyMuscleSets'
import { useHasFinishedActivity, useTrainingIndex } from './data'
import { progressStrings } from './strings'

export default function ProgressPage() {
  const s = useStrings(progressStrings)
  const sessions = useFinishedSessions()
  const hasActivity = useHasFinishedActivity()
  const bodyweights = useBodyweights()
  const index = useTrainingIndex(!!sessions && !!bodyweights)
  const next = useNextWorkout()
  const [, navigate] = useLocation()
  const liveRoute = useLiveWorkoutRoute()

  // Guard against double taps creating a second session while the first write is pending.
  const starting = useRef(false)
  const startFirst = async () => {
    if (starting.current) return
    starting.current = true
    try {
      if (next) {
        await startSession({ program: next.program, workout: next.workout })
        navigate(liveRoute)
      } else navigate(routes.train)
    } finally {
      starting.current = false
    }
  }

  if (!sessions || hasActivity === undefined) {
    return (
      <>
        <PageHeader title={s.title} />
        <SkeletonGroup className="flex flex-col gap-3 px-4">
          <Skeleton className="h-6 w-40" />
          <Skeleton className="h-4 w-56" />
          {Array.from({ length: 6 }, (_, i) => (
            <Skeleton key={i} className="h-3 w-full" />
          ))}
        </SkeletonGroup>
      </>
    )
  }

  if (!sessions.length && hasActivity) {
    // v3: activities but no workout yet: the week card (activities, kcal, load) and bodyweight.
    return (
      <>
        <PageHeader title={s.title} />
        <WeeklyMuscleSets bodyweights={bodyweights ?? []} />
        {bodyweights && bodyweights.length > 0 && <BodyweightSection entries={bodyweights} />}
      </>
    )
  }

  if (!sessions.length) {
    // One shape for every empty screen: title, one line, the action in the thumb zone.
    // Bodyweight entries logged before any workout (rare) still show, between the two.
    return (
      <>
        <PageHeader title={s.title} />
        <EmptyScreen title={s.emptyTitle} description={s.emptyBody} action={{ label: s.startWorkout, onClick: () => void startFirst() }}>
          {bodyweights && bodyweights.length > 0 && <BodyweightSection entries={bodyweights} />}
        </EmptyScreen>
      </>
    )
  }

  return (
    <>
      <PageHeader title={s.title} />
      <WeeklyMuscleSets bodyweights={bodyweights ?? []} />
      {index ? (
        <RecentPRs index={index} />
      ) : (
        <SkeletonGroup className="mt-8">
          <Skeleton className="mx-4 mb-3 h-6 w-36" />
          <SkeletonRow />
          <SkeletonRow />
          <SkeletonRow />
        </SkeletonGroup>
      )}
      {index ? (
        <TrainedExercises index={index} />
      ) : (
        <SkeletonGroup className="mt-8">
          <Skeleton className="mx-4 mb-3 h-6 w-28" />
          <SkeletonRow leading={false} />
          <SkeletonRow leading={false} />
          <SkeletonRow leading={false} />
        </SkeletonGroup>
      )}
      {bodyweights && <BodyweightSection entries={bodyweights} />}
    </>
  )
}
