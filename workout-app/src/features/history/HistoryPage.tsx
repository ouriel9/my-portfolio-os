/**
 * History tab (/history): month calendar (workout dots in plate colours, tap a day to
 * filter) and every finished workout, newest first, grouped by month. The list renders
 * in pages of 40 as it scrolls, so 1,000 sessions stay smooth.
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import { useLocation } from 'wouter'
import { useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { dayKey, parseDayKey } from '@/core/dates'
import { startSession } from '@/core/repo'
import type { Session } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { useTrainingIndex } from '@/features/progress/data'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { Button } from '@/ui/Button'
import { EmptyState } from '@/ui/EmptyState'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { MonthCalendar } from './components/MonthCalendar'
import { SessionRow } from './components/SessionRow'
import { addMonths, monthOf } from './lib/calendar'
import { historyStrings } from './strings'

const PAGE = 40

export default function HistoryPage() {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const settings = useSettings()
  const index = useTrainingIndex()
  const next = useNextWorkout()
  const [, navigate] = useLocation()
  const [ym, setYm] = useState(() => monthOf(Date.now()))
  const [day, setDay] = useState<string | null>(null)
  const [shown, setShown] = useState(PAGE)
  const sentinel = useRef<HTMLDivElement>(null)

  const byDay = useMemo(() => {
    const m = new Map<string, Session[]>()
    for (const x of index?.sessions ?? []) {
      const k = dayKey(x.startedAt)
      const arr = m.get(k)
      if (arr) arr.push(x)
      else m.set(k, [x])
    }
    for (const arr of m.values()) arr.sort((a, b) => a.startedAt - b.startedAt)
    return m
  }, [index])

  const list = day ? (byDay.get(day) ?? []) : (index?.sessions ?? [])
  const total = list.length
  const visible = list.slice(0, shown)

  // Render more rows as the end of the list approaches.
  useEffect(() => {
    const el = sentinel.current
    if (!el || shown >= total) return
    const io = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) setShown((n) => n + PAGE)
    }, { rootMargin: '800px 0px' })
    io.observe(el)
    return () => io.disconnect()
  }, [shown, total])

  const now = monthOf(Date.now())
  const canGoNext = ym.year < now.year || (ym.year === now.year && ym.month < now.month)

  const startWorkout = async () => {
    if (next) {
      await startSession({ program: next.program, workout: next.workout })
      navigate(routes.workout)
    } else navigate(routes.train)
  }

  if (!index) {
    return (
      <>
        <PageHeader title={s.title} />
        <SkeletonGroup className="px-4">
          <Skeleton className="h-6 w-32" />
          <Skeleton className="mt-4 h-64 w-full rounded-lg" />
        </SkeletonGroup>
        <SkeletonGroup className="mt-6">
          <SkeletonRow />
          <SkeletonRow />
          <SkeletonRow />
        </SkeletonGroup>
      </>
    )
  }

  if (!index.sessions.length) {
    return (
      <>
        <PageHeader title={s.title} />
        <EmptyState fill title={s.emptyTitle} description={s.emptyBody} action={{ label: s.startWorkout, onClick: () => void startWorkout() }} />
      </>
    )
  }

  // Month headers between rows (sticky under the top bar).
  let lastMonth = ''
  return (
    <>
      <PageHeader title={s.title} />
      <MonthCalendar
        year={ym.year}
        month={ym.month}
        canGoNext={canGoNext}
        onMonthChange={(d) => setYm((v) => addMonths(v, d))}
        byDay={byDay}
        dayIndex={index.dayIndex}
        selected={day}
        onSelect={(k) => {
          setDay(k)
          setShown(PAGE)
        }}
        weekStartsOn={weekStartFor(locale, settings.weekStartsOn)}
      />

      <div className="mt-6">
        {day && (
          <div className="flex min-h-11 items-center justify-between gap-3 px-4 pb-1">
            <p className="text-label text-ink-2">
              {s.dayFilter(fmtDate(parseDayKey(day).getTime(), locale, { weekday: 'long', day: 'numeric', month: 'long' }))}
            </p>
            <Button variant="ghost" className="-me-3" onClick={() => setDay(null)}>
              {s.showAll}
            </Button>
          </div>
        )}
        <ul role="list" className="flex flex-col">
          {visible.map((x) => {
            const month = fmtDate(x.startedAt, locale, { month: 'long', year: 'numeric' })
            const header = !day && month !== lastMonth
            lastMonth = month
            return (
              <li key={x.id}>
                {header && (
                  <h2 className="sticky top-[calc(var(--safe-top)+3rem)] z-[1] border-b border-line bg-bg px-4 pb-1 pt-4 text-label text-ink-2">
                    {month}
                  </h2>
                )}
                <div className="relative after:absolute after:inset-x-0 after:bottom-0 after:ms-14 after:h-px after:bg-line">
                  <SessionRow session={x} summary={index.summary(x)} prs={index.feed.countBySession.get(x.id) ?? 0} dayIndex={index.dayIndex(x)} />
                </div>
              </li>
            )
          })}
        </ul>
        {shown < total && (
          <div ref={sentinel} className="py-2">
            <SkeletonGroup label={s.loadingMore}>
              <SkeletonRow />
            </SkeletonGroup>
          </div>
        )}
      </div>
    </>
  )
}
