/** Shared list frame + small row helpers for the program and workout editors. */
import type { ReactNode } from 'react'
import type { ProgramWorkout } from '@/core/types'
import { useStrings } from '@/i18n'
import { Num } from '@/ui'
import { cn } from '@/ui/cn'
import { totalSets } from '../model'
import { programStrings } from '../strings'
import { Interp } from './Interp'

/** Hairline under each row, inset 16 px from the start edge (matches ListRow). */
export const rowDivider =
  "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden"

/** "8 exercises · 32 sets" with tabular numerals. */
export function WorkoutCounts({ workout, compact }: { workout: ProgramWorkout; compact?: boolean }) {
  const t = useStrings(programStrings)
  if (!workout.exercises.length) return <>{t.noExercisesYet}</>
  if (compact)
    return <Interp text={t.exerciseCount(workout.exercises.length)} values={{ n: <Num value={workout.exercises.length} /> }} />
  const sets = totalSets(workout)
  return (
    <Interp
      text={t.workoutMeta(workout.exercises.length, sets)}
      values={{ ex: <Num value={workout.exercises.length} />, sets: <Num value={sets} /> }}
    />
  )
}

/** Same frame as ListGroup (title, hairline list, footer) for lists that bring their own <ul>. */
export function ListGroupShell({
  title,
  footer,
  action,
  className,
  children,
}: {
  title?: ReactNode
  footer?: ReactNode
  action?: ReactNode
  className?: string
  children: ReactNode
}) {
  return (
    <section className={cn('flex flex-col', className)}>
      {(title || action) && (
        <div className="flex min-h-11 items-end justify-between gap-3 px-4 pb-1">
          {title && <h2 className="text-label text-ink-2">{title}</h2>}
          {action}
        </div>
      )}
      {children}
      {footer && <p className="px-4 pt-2 text-caption text-ink-3">{footer}</p>}
    </section>
  )
}
