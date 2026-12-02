/**
 * One finished workout in the History list: plate-colour tag, focus/title, date, then
 * duration · sets · volume · ≈ kcal · PR count. Numbers in one sentence line, not tiles (D3).
 */
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import type { SessionSummary } from '@/core/stats'
import type { Session } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { useProgressFormat } from '@/features/progress/format'
import { PRDiamond } from '@/features/progress/components/RecentPRs'
import { Kcal } from '@/features/progress/components/Kcal'
import { historyStrings } from '../strings'

export function SessionRow({
  session,
  summary,
  prs,
  dayIndex,
  kcal,
}: {
  session: Session
  summary: SessionSummary
  prs: number
  dayIndex: number
  /** Estimated active kcal (core/energy), or null when it can't be estimated. */
  kcal?: number | null
}) {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const fmt = useProgressFormat()
  const thisYear = new Date().getFullYear()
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
        <span className="flex items-baseline justify-between gap-3">
          <span className="truncate text-body text-ink">{session.focus || s.workout(session.title)}</span>
          <span className="shrink-0 text-caption text-ink-2">{date}</span>
        </span>
        <span className="flex flex-wrap items-center gap-x-1.5 text-caption text-ink-2">
          <Duration seconds={summary.durationMs / 1000} format="minutes" />
          <span aria-hidden>·</span>
          <span>{s.sets(summary.workingSets)}</span>
          {summary.volumeKg > 0 && (
            <>
              <span aria-hidden>·</span>
              <Num value={fmt.value('volume', fmt.toUnit('volume', summary.volumeKg))} unit={fmt.unitLabel} />
            </>
          )}
          {kcal != null && (
            <>
              <span aria-hidden>·</span>
              <Kcal value={kcal} />
            </>
          )}
          {prs > 0 && (
            <>
              <span aria-hidden>·</span>
              <span className="inline-flex items-center gap-1 font-semibold text-pr">
                <PRDiamond className="size-3" />
                {s.prs(prs)}
              </span>
            </>
          )}
        </span>
      </span>
      <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
    </Link>
  )
}
