/**
 * The one empty state of the exercise page's Charts, History and Records tabs: what will
 * appear here, and one action to log the exercise.
 *  - a workout is open → the exercise is added to it (if it is not there yet);
 *  - otherwise the next workout of the active program starts, with this exercise in it;
 *  - no program → the Train tab, where a workout is picked.
 * The workout screen opens either way.
 */
import { useLocation } from 'wouter'
import { useActiveSession, useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { addExerciseToSession, startSession } from '@/core/repo'
import { useExercise } from '@/data/library'
import { useStrings } from '@/i18n'
import { EmptyState } from '@/ui/EmptyState'
import { PlusIcon } from '@/ui/icons'
import { progressStrings } from '../strings'

export function ExerciseEmpty({ exerciseId, title, description }: { exerciseId: string; title: string; description: string }) {
  const s = useStrings(progressStrings)
  const [, navigate] = useLocation()
  const ex = useExercise(exerciseId)
  const active = useActiveSession()
  const next = useNextWorkout()

  const log = async () => {
    if (!ex) return
    const session = active ?? (next ? await startSession({ program: next.program, workout: next.workout }) : null)
    if (!session) return navigate(routes.train)
    if (!session.exercises.some((e) => e.exerciseId === ex.id)) await addExerciseToSession(session.id, ex)
    navigate(routes.workout)
  }

  return (
    <EmptyState
      title={title}
      description={description}
      action={
        ex && !ex.archived
          ? { label: active ? s.addToWorkout : s.logExercise, onClick: () => void log(), variant: 'secondary', icon: <PlusIcon weight="bold" /> }
          : undefined
      }
    />
  )
}
