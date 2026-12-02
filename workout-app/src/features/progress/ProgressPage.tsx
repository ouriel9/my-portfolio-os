/**
 * Progress tab (/progress): weekly hard sets per muscle, recent PRs, the trained-exercise
 * list (sparklines → per-exercise charts) and bodyweight. New users get one line and
 * one action.
 */
import { useLocation } from 'wouter'
import { useNextWorkout } from '@/app/hooks'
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
  const index = useTrainingIndex()
  const next = useNextWorkout()
  const [, navigate] = useLocation()

  const startFirst = async () => {
    if (next) {
      await startSession({ program: next.program, workout: next.workout })
      navigate(routes.workout)
    } else navigate(routes.train)
  }

  return (
    <>
      <PageHeader title={s.title} />
      {!index ? (
        <SkeletonGroup className="flex flex-col gap-3 px-4">
          <Skeleton className="h-6 w-40" />
          <Skeleton className="h-4 w-56" />
          {Array.from({ length: 6 }, (_, i) => (
            <Skeleton key={i} className="h-3 w-full" />
          ))}
          <SkeletonRow leading={false} className="-mx-4 mt-6" />
          <SkeletonRow leading={false} className="-mx-4" />
        </SkeletonGroup>
      ) : !index.sessions.length ? (
        <>
          <EmptyState title={s.emptyTitle} action={{ label: s.startFirst, onClick: () => void startFirst() }} />
          <BodyweightSection entries={index.bodyweights} />
        </>
      ) : (
        <div className="flex flex-col">
          <WeeklyMuscleSets index={index} />
          <div className="mt-8">
            <RecentPRs index={index} />
          </div>
          <TrainedExercises index={index} />
          <BodyweightSection entries={index.bodyweights} />
        </div>
      )}
    </>
  )
}
