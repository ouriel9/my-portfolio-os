/**
 * One finished workout in the History list: plate-colour tag, "Workout A" and the date, the focus
 * muscles as a caption (V3-WORKOUT-UX §3.16), then duration · sets · volume · ≈ kcal · PR count.
 * Numbers in one sentence line, not tiles (D3). A workout without a title shows its focus as the title.
 * An untouched template focus line follows the current language (lib/focus).
 * v3: its linked warm-ups ("Add cardio") are folded in as one more line (icon, name, minutes).
 */
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import type { SessionSummary } from '@/core/stats'
import type { Activity, Session } from '@/core/types'
import { ActivityDuration } from '@/features/activities/format'
import { activityIcon } from '@/features/activities/icons'
import { activityTitle } from '@/features/activities/lib/stats'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { ForwardIcon, HeartIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { useProgressFormat } from '@/features/progress/format'
import { PRDiamond } from '@/features/progress/components/RecentPRs'
import { Kcal } from '@/features/progress/components/Kcal'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { localizedFocus } from '../lib/focus'
import { hrStrings } from '../hrStrings'
import { deviceEnergy } from '../lib/deviceEnergy'
import { historyStrings } from '../strings'

export function SessionRow({
  session,
  summary,
  prs,
  dayIndex,
  kcal,
  warmups = [],
}: {
  session: Session
  summary: SessionSummary
  prs: number
  dayIndex: number
  /** Estimated active kcal (core/energy), or null when it can't be estimated. */
  kcal?: number | null
  /** v3: linked warm-up activities, oldest first. */
  warmups?: readonly Activity[]
}) {
  const s = useStrings(historyStrings)
  const h = useStrings(hrStrings)
  const locale = useLocale()
  // v3 (§10.2 row 21): "♥ 131 · 380 קק״ל" when a device sent them (Garmin's kcal without the resting share).
  const device = deviceEnergy(session, session.bodyweightKg ?? null)
  const fmt = useProgressFormat()
  const thisYear = new Date().getFullYear()
  const focus = localizedFocus(session.focus, locale)
  const focusParts = focus ? focus.split(' · ').filter(Boolean) : []
  const title = session.title.trim()
  const date = fmtDate(session.startedAt, locale, {
    weekday: 'short',
    day: 'numeric',
    month: 'short',
    ...(new Date(session.startedAt).getFullYear() !== thisYear ? { year: 'numeric' } : {}),
  })
  return (
    <Link
      href={routes.session(session.id)}
      className="flex min-h-16 items-center gap-3 px-4 py-3 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
    >
      <DayTag index={dayIndex} label={session.title || '–'} className="self-start" />
      <span className="flex min-w-0 flex-1 flex-col gap-0.5">
        {/* The title keeps at least half the line; at large text sizes the date wraps under it. */}
        <span className="flex flex-wrap items-baseline justify-between gap-x-3">
          <span className="min-w-[50%] flex-1 text-body text-ink [text-align:match-parent]" dir="auto">
            <span className="line-clamp-2 break-words">{title ? s.workout(title) : focus || s.workout('–')}</span>
          </span>
          <span className="shrink-0 text-caption text-ink-2">{date}</span>
        </span>
        {/* The focus muscles: "Chest · Triceps · …" wraps between its parts, never leaving a dot behind. */}
        {title && focusParts.length > 0 && (
          <MetaLine className="text-caption text-ink-2">
            {focusParts.map((part, i) => (
              <span key={i} className="break-words">
                {part}
              </span>
            ))}
          </MetaLine>
        )}
        <MetaLine className="text-caption text-ink-2">
          <Duration seconds={summary.durationMs / 1000} format="minutes" />
          <span>{s.sets(summary.workingSets)}</span>
          {summary.volumeKg > 0 && <Num value={fmt.value('volume', fmt.toUnit('volume', summary.volumeKg))} unit={fmt.unitLabel} />}
          {device?.hrAvg != null && (
            <span role="img" aria-label={h.rowHr(device.hrAvg)} className="inline-flex items-center gap-0.5">
              <HeartIcon aria-hidden size={12} weight="fill" />
              <Num value={device.hrAvg} />
            </span>
          )}
          {device?.active != null ? <Num value={device.active} unit={h.kcal} /> : kcal != null && <Kcal value={kcal} />}
          {prs > 0 && (
            <span className="inline-flex items-center gap-1 font-semibold text-pr">
              <PRDiamond className="size-3" />
              {s.prs(prs)}
            </span>
          )}
        </MetaLine>
        {warmups.length > 0 && (
          <MetaLine className="text-caption text-ink-2">
            {warmups.map((a) => {
              const Icon = activityIcon(a)
              return (
                <span key={a.id} className="inline-flex items-center gap-1">
                  <Icon aria-hidden size={14} className="shrink-0" />
                  <span>
                    {s.warmup}: {activityTitle(a, locale).name}
                  </span>
                  <ActivityDuration seconds={a.durationSec} />
                </span>
              )
            })}
          </MetaLine>
        )}
      </span>
      <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
    </Link>
  )
}
