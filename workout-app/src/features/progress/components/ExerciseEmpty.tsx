/**
 * The one empty state of the exercise page's Charts, History and Records tabs: what will
 * appear here, and one action to log the exercise (EmptyScreen: action in the thumb zone).
 *  - a workout is open → the exercise is added to it (if it is not there yet);
 *  - otherwise the next workout of the active program starts, with this exercise in it;
 *  - no program → the Train tab, where a workout is picked.
 * The workout screen opens either way. A double tap adds the exercise once: taps while the
 * first is in flight are ignored, and membership is re-checked inside the write.
 */
import { useRef, useState } from 'react'
import { useLocation } from 'wouter'
import { useActiveSession, useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { db } from '@/core/db'
import { addExerciseToSession, startSession } from '@/core/repo'
import { useExercise } from '@/data/library'
import { useStrings } from '@/i18n'
import { PlusIcon } from '@/ui/icons'
import { progressStrings } from '../strings'
import { EmptyScreen } from './EmptyScreen'

export function ExerciseEmpty({ exerciseId, title, description }: { exerciseId: string; title: string; description: string }) {
  const s = useStrings(progressStrings)
  const [, navigate] = useLocation()
  const ex = useExercise(exerciseId)
  const active = useActiveSession()
  const next = useNextWorkout()
  const busy = useRef(false)
  const [loading, setLoading] = useState(false)

  const log = async () => {
    if (!ex || busy.current) return
    busy.current = true
    setLoading(true)
    try {
      const session = active ?? (next ? await startSession({ program: next.program, workout: next.workout }) : null)
      if (!session) return navigate(routes.train)
      // Re-read inside the transaction: the session object in hand may be stale.
      await db.transaction('rw', [db.sessions, db.sets, db.exercisePrefs, db.settings], async () => {
        const fresh = await db.sessions.get(session.id)
        if (fresh && !fresh.exercises.some((e) => e.exerciseId === ex.id)) await addExerciseToSession(session.id, ex)
      })
      navigate(routes.workout)
    } finally {
      busy.current = false
      setLoading(false)
    }
  }

  return (
    <EmptyScreen
      embedded
      title={title}
      description={description}
      action={
        ex && !ex.archived
          ? { label: active ? s.addToWorkout : s.logExercise, onClick: () => void log(), icon: <PlusIcon weight="bold" />, loading }
          : undefined
      }
    />
  )
}
