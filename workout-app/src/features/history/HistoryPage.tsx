/**
 * History tab (/history): month calendar (workout dots in plate colours, tap a day to
 * filter) and every finished workout, newest first, grouped by month.
 *
 * Long-list friendly: sessions render in chunks of 40 as the list scrolls; each chunk
 * loads only its own sets for the summaries. PR counts come from the full-history index
 * and fill in when it is ready (see progress/data.ts).
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import { useLocation } from 'wouter'
import { useBodyweights, useFinishedSessions, useNextWorkout } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useLiveWorkoutRoute } from '@/app/liveRoute'
import { useSettings } from '@/app/settings'
import { dayKey, parseDayKey } from '@/core/dates'
import { startSession } from '@/core/repo'
import type { Program, Session } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { dayIndexOf, sessionEnergy, sessionSummary, useGroupOf, usePrograms, useSetsOfSessions, useTraitsFor, useTrainingIndex } from '@/features/progress/data'
import { makeBodyweightAt } from '@/features/progress/lib/bodyweight'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { Button } from '@/ui/Button'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { MonthCalendar } from './components/MonthCalendar'
import { SessionRow } from './components/SessionRow'
import { addMonths, monthOf } from './lib/calendar'
import { historyStrings } from './strings'

const CHUNK = 40

export default function HistoryPage() {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const settings = useSettings()
  const sessions = useFinishedSessions()
  const programs = usePrograms()
  const next = useNextWorkout()
  const [, navigate] = useLocation()
  const liveRoute = useLiveWorkoutRoute()
  const [ym, setYm] = useState(() => monthOf(Date.now()))
  const [day, setDay] = useState<string | null>(null)
  const [chunks, setChunks] = useState(1)
  const sentinel = useRef<HTMLDivElement>(null)

  const byDay = useMemo(() => {
    const m = new Map<string, Session[]>()
    for (const x of sessions ?? []) {
      const k = dayKey(x.startedAt)
      const arr = m.get(k)
      if (arr) arr.push(x)
      else m.set(k, [x])
    }
    for (const arr of m.values()) arr.sort((a, b) => a.startedAt - b.startedAt)
    return m
  }, [sessions])

  const list = day ? (byDay.get(day) ?? []) : (sessions ?? [])
  const total = list.length
  const shown = Math.min(total, chunks * CHUNK)

  // Render the next chunk as the end of the list approaches.
  useEffect(() => {
    const el = sentinel.current
    if (!el || shown >= total) return
    const io = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) setChunks((n) => n + 1)
    }, { rootMargin: '800px 0px' })
    io.observe(el)
    return () => io.disconnect()
  }, [shown, total])

  const now = monthOf(Date.now())
  const canGoNext = ym.year < now.year || (ym.year === now.year && ym.month < now.month)

  // Guard against double taps creating a second session while the first write is pending.
  const starting = useRef(false)
  const startWorkout = async () => {
    if (starting.current) return
    starting.current = true
    try {
      if (next) {
        await startSession({ program: next.program, workout: next.workout })
        navigate(liveRoute)
      } else navigate(routes.train)
    } finally {
      starting.current = false
    }
  }

  if (!sessions || !programs) {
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

  if (!sessions.length) {
    return (
      <>
        <PageHeader title={s.title} />
        <EmptyScreen title={s.emptyTitle} description={s.emptyBody} action={{ label: s.startWorkout, onClick: () => void startWorkout() }} />
      </>
    )
  }

  const monthOfSession = (x: Session) => fmtDate(x.startedAt, locale, { month: 'long', year: 'numeric' })

  return (
    <>
      <PageHeader title={s.title} />
      <MonthCalendar
        year={ym.year}
        month={ym.month}
        canGoNext={canGoNext}
        onMonthChange={(d) => setYm((v) => addMonths(v, d))}
        byDay={byDay}
        dayIndex={(x) => dayIndexOf(x, programs)}
        selected={day}
        onSelect={(k) => {
          setDay(k)
          setChunks(1)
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
        {Array.from({ length: Math.ceil(shown / CHUNK) }, (_, c) => {
          const part = list.slice(c * CHUNK, Math.min(shown, (c + 1) * CHUNK))
          const prevMonth = c === 0 ? '' : monthOfSession(list[c * CHUNK - 1])
          return <SessionChunk key={`${day ?? 'all'}-${c}`} sessions={part} programs={programs} prevMonth={prevMonth} showMonths={!day} />
        })}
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

/** One chunk of the list: loads only its own sets for the row summaries. */
function SessionChunk({
  sessions,
  programs,
  prevMonth,
  showMonths,
}: {
  sessions: Session[]
  programs: Map<string, Program>
  prevMonth: string
  showMonths: boolean
}) {
  const locale = useLocale()
  const sets = useSetsOfSessions(sessions.map((x) => x.id))
  const bodyweights = useBodyweights()
  const traitsFor = useTraitsFor()
  const groupOf = useGroupOf()
  const index = useTrainingIndex(!!sets && !!bodyweights)
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights ?? []), [bodyweights])

  if (!sets || !bodyweights) {
    return (
      <SkeletonGroup>
        {sessions.slice(0, 6).map((x) => (
          <SkeletonRow key={x.id} />
        ))}
      </SkeletonGroup>
    )
  }

  let last = prevMonth
  return (
    <ul role="list" className="flex flex-col">
      {sessions.map((x) => {
        const month = fmtDate(x.startedAt, locale, { month: 'long', year: 'numeric' })
        const header = showMonths && month !== last
        last = month
        return (
          <li key={x.id}>
            {header && (
              <h2 className="sticky top-[calc(var(--safe-top)+3rem)] z-[1] border-b border-line bg-bg px-4 pb-1 pt-4 text-label text-ink-2">
                {month}
              </h2>
            )}
            <div className="relative after:absolute after:inset-x-0 after:bottom-0 after:ms-14 after:h-px after:bg-line">
              <SessionRow
                session={x}
                summary={sessionSummary(x, sets.get(x.id) ?? [], traitsFor, bwAt)}
                prs={index?.feed.countBySession.get(x.id) ?? 0}
                dayIndex={dayIndexOf(x, programs)}
                kcal={sessionEnergy(x, sets.get(x.id) ?? [], groupOf, bwAt)?.kcal ?? null}
              />
            </div>
          </li>
        )
      })}
    </ul>
  )
}
