/**
 * Activities on the Train week strips (V3-SPEC §6.3, §10.1 row 6): a small icon under the day
 * (colour is never the cue: each type has its own icon), the day's accessible name ("טניס, שעה
 * ו־30 דק׳"), and the "+ n" clause after the lifting count ("ועוד 2 פעילויות (2 שע׳ 10 דק׳)").
 * Activities never become workout dots and never change a day's state.
 */
import type { ActivityRef } from '@/features/schedule/schedule'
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

/** The icons of a day (decorative: the cell's accessible name carries them). */
export function ActivityMarks({ items, className }: { items: readonly ActivityRef[]; className?: string }) {
  if (!items.length) return null
  const shown = items.slice(0, MAX_MARKS)
  const more = items.length - shown.length
  return (
    <span aria-hidden className={cn('flex h-3.5 items-center justify-center gap-0.5 text-ink-2', className)}>
      {shown.map((a) => {
        const Icon = activityIcon(a.type)
        return <Icon key={a.id} size={14} weight={a.live ? 'regular' : 'bold'} className={a.live ? 'opacity-70' : undefined} />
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
  return (items: readonly ActivityRef[]) =>
    items
      .map((a) => {
        const name = activityTitle(a, locale).name
        return a.live ? t.dayActivityLive(name) : `${name}, ${spokenDuration(a.durationSec, locale)}`
      })
      .join('; ')
}

/** "ועוד 2 פעילויות (2 שע׳ 10 דק׳)"; null without finished activities. */
export function ActivityClause({ days }: { days: ReadonlyArray<{ activities?: readonly ActivityRef[] }> }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const { count, totalSec } = activityClause(days)
  if (!count) return null
  return <Interp text={t.plusActivities(count)} values={{ n: <Num value={count} />, time: <bdi>{hoursMinutesText(totalSec, locale)}</bdi> }} />
}
