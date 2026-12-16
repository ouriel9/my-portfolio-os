/**
 * The weekly plan in one line (3.2): "4 strength days · 3 activities a week", "Rotation · 2
 * activities a week" or "Nothing planned yet". The description of every row into the plan.
 */
import { useMemo, type ReactNode } from 'react'
import type { Program } from '@/core/types'
import { useStrings } from '@/i18n'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { useRoutines } from '@/features/stretching/hooks'
import { weekSummary } from '../plan'
import { usePlan } from '../planData'
import { planStrings } from '../planStrings'

/** The line, or undefined while the plan loads. */
export function usePlanSummary(program: Program | null): ReactNode {
  const t = useStrings(planStrings)
  const stored = usePlan()
  const routines = useRoutines()
  const week = useMemo(() => (stored && routines ? weekSummary(program, { ...stored, routines }) : null), [stored, routines, program])
  if (!week) return undefined
  const parts = [
    week.liftingDays != null
      ? week.liftingDays > 0 && <span key="l">{t.planFixed(week.liftingDays)}</span>
      : program && <span key="r">{t.planRotation}</span>,
    week.others > 0 && <span key="o">{t.planMore(week.others)}</span>,
  ].filter(Boolean)
  return parts.length ? <MetaLine>{parts}</MetaLine> : t.planEmpty
}
