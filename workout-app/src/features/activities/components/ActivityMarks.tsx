/**
 * Activities on the Train week strips (V3-SPEC §6.3, §10.1 row 6): a small icon under the day
 * (colour is never the cue: each type has its own icon), the day's accessible name ("טניס, שעה
 * ו־30 דק׳"), and the "+ n" clause after the lifting count ("ועוד 2 פעילויות (2 שע׳ 10 דק׳)").
 * Activities never become workout dots and never change a day's state.
 */
import type { ActivityRef } from '@/features/schedule/schedule'
import type { DayItemState } from '@/features/schedule/plan'
import { activityClause } from '@/features/schedule/schedule'
import { useL, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { hoursMinutesText, spokenDuration } from '../format'
import { activityIcon } from '../icons'
import { activityTitle } from '../lib/stats'
import { activityStrings } from '../strings'

/** At most this many icons per day; more read "+n". */
const MAX_MARKS = 2

/**
 * 3.2: the activities planned on a day and not done yet (open items of the weekly plan or the
 * date's own list). A past day shows none: a planned activity is never "missed".
 */
export const plannedActivities = (items: readonly DayItemState[] | undefined, past: boolean): DayItemState[] =>
  past ? [] : (items ?? []).filter((i) => i.kind === 'activity' && i.status === 'open')

/**
 * The icons of a day (decorative: the cell's accessible name carries them). Done and live
 * activities first, in bold; then what is planned and not done yet, regular and dimmed (as a
 * planned stretch). At most two icons, then "+n".
 */
export function ActivityMarks({
  items,
  planned = [],
  className,
}: {
  items: readonly ActivityRef[]
  planned?: readonly Pick<DayItemState, 'key' | 'type'>[]
  className?: string
}) {
  if (!items.length && !planned.length) return null
  const all = [
    ...items.map((a) => ({ id: a.id, type: a.type, dim: !!a.live, weight: a.live ? ('regular' as const) : ('bold' as const) })),
    ...planned.map((p) => ({ id: `plan:${p.key}`, type: p.type ?? 'other', dim: true, weight: 'regular' as const })),
  ]
  const shown = all.slice(0, MAX_MARKS)
  const more = all.length - shown.length
  return (
    <span aria-hidden className={cn('flex h-3.5 items-center justify-center gap-0.5 text-ink-2', className)}>
      {shown.map((a) => {
        const Icon = activityIcon(a.type)
        return <Icon key={a.id} size={14} weight={a.weight} className={a.dim ? 'opacity-70' : undefined} data-planned={a.id.startsWith('plan:') || undefined} />
      })}
      {more > 0 && (
        <span className="num text-caption leading-none" dir="ltr">
          +{more}
        </span>
      )}
    </span>
  )
}

/** "טניס, שעה ו־30 דק׳; ריצה, 45 דק׳" for a day's accessible name ("" when none). */
export function useActivityDayLabel() {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  return (items: readonly ActivityRef[], planned: readonly Pick<DayItemState, 'type' | 'label'>[] = []) =>
    [
      ...items.map((a) => {
        const name = activityTitle(a, locale).name
        return a.live ? t.dayActivityLive(name) : `${name}, ${spokenDuration(a.durationSec, locale)}`
      }),
      ...planned.map((p) => t.dayActivityPlanned(activityTitle({ type: p.type ?? 'other', label: p.label }, locale).name)),
    ].join('; ')
}

/** "ועוד 2 פעילויות (2 שע׳ 10 דק׳)"; null without finished activities. */
export function ActivityClause({ days }: { days: Parameters<typeof activityClause>[0] }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const { count, totalSec } = activityClause(days)
  if (!count) return null
  return <Interp text={t.plusActivities(count)} values={{ n: <Num value={count} />, time: <bdi>{hoursMinutesText(totalSec, locale)}</bdi> }} />
}
