import { useRef } from 'react'
/**
 * Progress tab (/progress): weekly hard sets per muscle, recent PRs, the trained-exercise
 * list (sparklines → per-exercise charts) and bodyweight. New users get one line and
 * one action. The week and bodyweight render from small queries at once; the PR feed and
 * exercise list wait for the full-history index (see data.ts).
 */
import { useLocation } from 'wouter'
import { useBodyweights, useFinishedSessions, useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { startSession } from '@/core/repo'
import { useStrings } from '@/i18n'
import { EmptyState } from '@/ui/EmptyState'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { BodyweightSection } from './components/BodyweightSection'
import { RecentPRs } from './components/RecentPRs'
import { TrainedExercises } from './components/TrainedExercises'
import { WeeklyMuscleSets } from './components/WeeklyMuscleSets'
import { useTrainingIndex } from './data'
import { progressStrings } from './strings'

export default function ProgressPage() {
  const s = useStrings(progressStrings)
  const sessions = useFinishedSessions()
  const bodyweights = useBodyweights()
  const index = useTrainingIndex(!!sessions && !!bodyweights)
  const next = useNextWorkout()
  const [, navigate] = useLocation()

  // Guard against double taps creating a second session while the first write is pending.
  const starting = useRef(false)
  const startFirst = async () => {
    if (starting.current) return
    starting.current = true
    try {
      if (next) {
        await startSession({ program: next.program, workout: next.workout })
        navigate(routes.workout)
      } else navigate(routes.train)
    } finally {
      starting.current = false
    }
  }

  if (!sessions) {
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

  if (!sessions.length) {
    return (
      <>
        <PageHeader title={s.title} />
        <EmptyState title={s.emptyTitle} action={{ label: s.startFirst, onClick: () => void startFirst() }} />
        {bodyweights && <BodyweightSection entries={bodyweights} />}
      </>
    )
  }

  return (
    <>
      <PageHeader title={s.title} />
      <WeeklyMuscleSets sessions={sessions} bodyweights={bodyweights ?? []} />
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
