/**
 * One look for a planned item everywhere (3.2): the weekly plan, the day sheet and Today. A lifting
 * workout is its plate (the workout's colour and letter); a routine the stretching figure; an
 * activity its catalog icon. The name is the one the rest of the app uses.
 */
import type { Program, StretchRoutine } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { DayTag } from '@/ui'
import { cn } from '@/ui/cn'
import { PersonSimpleTaiChiIcon } from '@/ui/icons'
import { plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { activityIcon } from '@/features/activities/icons'
import { activityTitle } from '@/features/activities/lib/stats'
import { routineName } from '@/features/stretching/lib/seed'
import type { DayItem } from '../plan'

type ItemLike = Pick<DayItem, 'kind' | 'workoutId' | 'routineId' | 'type' | 'label'>

/** The name of a planned item ("אימון A", "טניס", "מתיחות לכל הגוף"). */
export function usePlanItemName(program: Pick<Program, 'workouts'> | null | undefined, routines: readonly StretchRoutine[] | undefined) {
  const { locale } = useL()
  const p = useStrings(programStrings)
  return (item: ItemLike): string => {
    if (item.kind === 'lifting') {
      const w = program?.workouts.find((x) => x.id === item.workoutId)
      return w ? p.workout(w.name) : ''
    }
    if (item.kind === 'routine') {
      const r = routines?.find((x) => x.id === item.routineId)
      return r ? routineName(r, locale) : ''
    }
    return activityTitle({ type: item.type ?? 'other', label: item.label }, locale).name
  }
}

/** The item's mark: the workout plate, the stretching figure or the activity icon, `size` px. */
export function PlanItemIcon({
  item,
  program,
  size = 24,
  className,
}: {
  item: ItemLike
  program: Pick<Program, 'workouts'> | null | undefined
  size?: 20 | 24 | 28
  className?: string
}) {
  if (item.kind === 'lifting') {
    const index = program?.workouts.findIndex((w) => w.id === item.workoutId) ?? -1
    const w = index >= 0 ? program!.workouts[index] : null
    return w ? <DayTag index={index} label={plateLabel(w.name, index)} size={size === 20 ? 'sm' : 'md'} className={className} /> : null
  }
  const Icon = item.kind === 'routine' ? PersonSimpleTaiChiIcon : activityIcon(item.type ?? 'other')
  return <Icon aria-hidden size={size} className={cn('shrink-0 text-ink-2', className)} />
}
