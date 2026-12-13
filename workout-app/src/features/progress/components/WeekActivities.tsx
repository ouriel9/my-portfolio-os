/**
 * v3 week card additions (V3-SPEC §6.4, §10.1 row 13), under the lifting line of "Sets per muscle":
 *  - the activities row: "פעילויות: 2 טניס, ריצה אחת · 3 שע׳", with a link to each family's page;
 *  - the weekly load (session effort × minutes, lifting and activities) as a bar against the
 *    4-week average, only when at least 80 % of the minutes carry a rating; otherwise one line
 *    says some of the week has no rating. 3.1.0 (§18.4): an unrated activity counts its effort from
 *    heart rate, and a line says how much of the week was counted that way. No risk label (the ACWR evidence is contested).
 */
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import { formatNumber } from '@/core/units'
import type { Activity } from '@/core/types'
import { FAMILY_NAMES, type ActivityFamily } from '@/data/activities'
import { useL, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { hoursMinutesText } from '@/features/activities/format'
import { familyOf } from '@/features/activities/lib/stats'
import { activityStrings } from '@/features/activities/strings'
import { hrEffortStrings } from '@/features/activities/hrEffortStrings'
import { ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { weekActivitySummary } from '../lib/activitySeries'
import type { WeekComparison, WeekLoad } from '../lib/load'
import { progressStrings } from '../strings'

const FAMILY_ORDER: readonly ActivityFamily[] = ['running', 'racket', 'conditioning', 'other']

export function WeekActivitiesRow({ activities }: { activities: readonly Activity[] }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const sum = weekActivitySummary([...activities])
  if (!sum.count) return null
  const list = sum.byType.map((x) => t.typeCount(x.type, x.count)).join(locale === 'he' ? ', ' : ', ')
  const families = FAMILY_ORDER.filter((f) => activities.some((a) => a.endedAt != null && !a.sessionId && familyOf(a) === f))
  return (
    <div className="mb-3 flex flex-col gap-1">
      <p className="text-body text-ink-2">
        <Interp text={t.weekActivities} values={{ list, time: <bdi>{hoursMinutesText(sum.totalSec, locale)}</bdi> }} />
      </p>
      <div className="-ms-3 flex flex-wrap">
        {families.map((f) => (
          <Link
            key={f}
            href={routes.activityProgress(f)}
            className="press inline-flex min-h-11 items-center gap-1 rounded-full px-3 text-label text-ink underline decoration-control underline-offset-4 active:bg-press"
          >
            {FAMILY_NAMES[f][locale]}
            <ForwardIcon aria-hidden size={14} className="text-ink-3" />
          </Link>
        ))}
      </div>
    </div>
  )
}

export function WeekLoadBar({ week, comparison }: { week: WeekLoad; comparison: WeekComparison | null }) {
  const s = useStrings(progressStrings)
  const h = useStrings(hrEffortStrings)
  const { locale } = useL()
  if (week.totalSec <= 0) return null
  if (week.load == null) {
    return <p className="mb-3 text-caption text-ink-2">{s.loadMissing}</p>
  }
  const avg = comparison?.average ?? null
  const max = Math.max(week.load, avg ?? 0) * 1.2 || 1
  const pct = (v: number) => `${Math.min(100, (v / max) * 100)}%`
  return (
    <div className="mb-4 flex flex-col gap-1.5">
      <div className="flex items-baseline justify-between gap-3">
        <span className="text-label text-ink">{s.weeklyLoad}</span>
        <Num value={formatNumber(Math.round(week.load), 0)} className="text-label text-ink" />
      </div>
      <span aria-hidden className="relative block h-3 rounded-full bg-tonal">
        <span className="absolute inset-y-0 start-0 rounded-full bg-ink" style={{ width: pct(week.load) }} />
        {avg != null && <span className="absolute -inset-y-1 w-0.5 rounded-full bg-ink-2" style={{ insetInlineStart: pct(avg) }} />}
      </span>
      {avg != null && (
        <p className="text-caption text-ink-2">
          <Interp text={s.vsAverage} values={{ n: <Num value={formatNumber(Math.round(avg), 0)} /> }} />
        </p>
      )}
      {week.hrSec > 0 && (
        <p className="text-caption text-ink-2">
          <Interp text={h.weekHrMinutes} values={{ t: <bdi>{hoursMinutesText(week.hrSec, locale)}</bdi> }} />
        </p>
      )}
      <p className="text-caption text-ink-3">{s.loadHelp}</p>
    </div>
  )
}
