/**
 * One activity in the History timeline (§10.1 row 11): its icon (colour is never the only cue),
 * name with the variant words ("טניס · זוגות"), date, then duration · distance · ≈ kcal in one
 * sentence line, like a workout row (D3). A run or treadmill entry with a distance also shows its
 * average pace and speed (owner answer on decisions 8 and 15: both, wherever a run speed appears).
 * 3.1.0 (§18.3): the effort where a rating would be: from heart rate ("מאמץ לפי דופק 5"), by feel,
 * or both side by side.
 * Tennis (design §5.7): duration · score · result · kcal · effort; the score through `ScoreText`.
 */
import type { ReactNode } from 'react'
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import type { KcalEstimate } from '@/core/activityEnergy'
import type { HrEffortResult } from '@/core/hrEffort'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { ACTIVITY_CATALOG, TENNIS_RESULT_NAMES } from '@/data/activities'
import { fmtDate, useLocale } from '@/i18n'
import { useSettings } from '@/app/settings'
import { cn } from '@/ui/cn'
import { ForwardIcon } from '@/ui/icons'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { ActivityDuration, Distance, Pace, Speed } from '../format'
import { activityIcon } from '../icons'
import { activityChoiceNames, activityDistanceM, activityPaceSecPerKm, activitySpeedKmh, activityTitle } from '../lib/stats'
import { KcalValue } from './CalorieSheet'
import { ListEffort } from './HrEffort'
import { ScoreText } from './ScoreText'

/** "טניס" / "Other · Padel" for an unknown type. */
export function useActivityName() {
  const locale = useLocale()
  return (a: Pick<Activity, 'type' | 'label'>) => {
    const { name, generic } = activityTitle(a, locale)
    return generic && a.type !== 'other' ? `${ACTIVITY_CATALOG.other.name[locale]} · ${name}` : name
  }
}

/** The icon tile (40 px, the size of a workout's day tag). */
export function ActivityGlyph({ activity, className }: { activity: Pick<Activity, 'type'>; className?: string }) {
  const Icon = activityIcon(activity)
  return (
    <span aria-hidden className={cn('inline-flex size-10 shrink-0 items-center justify-center rounded-md bg-tonal text-ink', className)}>
      <Icon size={22} />
    </span>
  )
}

export function ActivityRow({
  activity: a,
  kcal,
  showDate = true,
  note,
  hr,
  className,
}: {
  activity: Activity
  /** The headline estimate (core/activityEnergy), or null when there is none. */
  kcal?: Pick<KcalEstimate, 'kcal' | 'method'> | null
  /** 3.1.0: the effort from heart rate (null or absent: none). */
  hr?: HrEffortResult | null
  showDate?: boolean
  /** One more item for the meta line ("Part of Workout A"). */
  note?: ReactNode
  className?: string
}) {
  const locale = useLocale()
  const { distanceUnit, treadmillSpeedUnit } = useSettings()
  const name = useActivityName()(a)
  const choices = activityChoiceNames(a, locale)
  const result = a.tennis?.result ? TENNIS_RESULT_NAMES[a.tennis.result][locale] : null
  const score = a.tennis?.score?.trim() || null
  const distance = activityDistanceM(a)
  const family = activityTypeOf(a)
  const paced = distance != null && (family === 'run' || family === 'treadmill')
  const pace = paced ? activityPaceSecPerKm(a) : null
  const speed = paced ? activitySpeedKmh(a) : null
  const thisYear = new Date().getFullYear()
  const date = fmtDate(a.startedAt, locale, {
    weekday: 'short',
    day: 'numeric',
    month: 'short',
    ...(new Date(a.startedAt).getFullYear() !== thisYear ? { year: 'numeric' } : {}),
  })
  return (
    <Link
      href={routes.activity(a.id)}
      className={cn('flex min-h-16 items-center gap-3 px-4 py-3 outline-offset-[-2px] transition-colors duration-fast active:bg-press', className)}
    >
      <ActivityGlyph activity={a} className="self-start" />
      <span className="flex min-w-0 flex-1 flex-col gap-0.5">
        <span className="flex flex-wrap items-baseline justify-between gap-x-3">
          <span className="min-w-[50%] flex-1 text-body text-ink [text-align:match-parent]">
            <MetaLine>
              <bdi dir="auto" className="break-words">
                {name}
              </bdi>
              {choices.map((c) => (
                <span key={c}>{c}</span>
              ))}
            </MetaLine>
          </span>
          {showDate && <span className="shrink-0 text-caption text-ink-2">{date}</span>}
        </span>
        <MetaLine className="text-caption text-ink-2">
          <ActivityDuration seconds={a.durationSec} />
          {distance != null && <Distance m={distance} unit={distanceUnit} />}
          {pace != null && <Pace secPerKm={pace} unit={distanceUnit} />}
          {speed != null && <Speed kmh={speed} unit={treadmillSpeedUnit} />}
          {score && <ScoreText score={score} />}
          {result && <span>{result}</span>}
          {kcal && <KcalValue e={kcal} />}
          {(a.effort != null || hr?.status === 'ok') && <ListEffort activity={a} hr={hr} />}
          {note}
        </MetaLine>
      </span>
      <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
    </Link>
  )
}
