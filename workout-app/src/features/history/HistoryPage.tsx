/**
 * History tab (/history): the calendar, one week by default with "Month" for the grid (workout
 * dots in plate colours, tap a day to filter; V3-WORKOUT-UX §3.16), and every finished workout,
 * newest first, grouped by month.
 * v3 (§10.1 row 11): one timeline of workouts and activities (lib/timeline), filter chips
 * (All · Lifting · Activities · each type present · Singles / Doubles) remembered on this
 * phone, activity rows, warm-ups folded into their workout, and calendar glyphs.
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
import type { Program } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { dayIndexOf, sessionEnergy, sessionSummary, useGroupOf, usePrograms, useSetsOfSessions, useTraitsFor, useTrainingIndex } from '@/features/progress/data'
import { makeBodyweightAt } from '@/features/progress/lib/bodyweight'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { useAllActivities } from '@/features/progress/data'
import { activityEnergy } from '@/core/activityEnergy'
import type { Activity } from '@/core/types'
import { ACTIVITY_CATALOG } from '@/data/activities'
import { Chip, ChipGroup } from '@/ui/Chip'
import { ActivityRow } from '@/features/activities/components/ActivityRow'
import { CoolDownFold, StretchRow } from '@/features/stretching/components/StretchHistory'
import { isStretch } from '@/core/kinds'
import { useEnergyContext } from '@/features/activities/hooks'
import { useHrEfforts } from '@/features/activities/useHrEffort'
import { buildTimeline, calendarMarks, historyFilterChips, historyFilterKey, loadHistoryFilter, saveHistoryFilter, type HistoryFilter, type TimelineItem } from './lib/timeline'
import { Button } from '@/ui/Button'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { MonthCalendar } from './components/MonthCalendar'
import { SessionRow } from './components/SessionRow'
import { addMonths, addWeeks, loadCalendarView, monthOf, saveCalendarView, weekStartOf, type CalendarView } from './lib/calendar'
import { historyStrings } from './strings'
import { ImportInbox } from '@/features/imports/components/ImportInbox'

const CHUNK = 40

export default function HistoryPage() {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const settings = useSettings()
  const sessions = useFinishedSessions()
  const activities = useAllActivities()
  const programs = usePrograms()
  const [filter, setFilterState] = useState<HistoryFilter>(loadHistoryFilter)
  const next = useNextWorkout()
  const [, navigate] = useLocation()
  const liveRoute = useLiveWorkoutRoute()
  const [ym, setYm] = useState(() => monthOf(Date.now()))
  const ws = weekStartFor(locale, settings.weekStartsOn)
  const [view, setViewState] = useState<CalendarView>(loadCalendarView)
  const [wk, setWk] = useState(() => weekStartOf(Date.now(), ws))
  const setView = (v: CalendarView) => {
    setViewState(v)
    saveCalendarView(v)
    // The month of the week shown, or this week (the strip is about now).
    if (v === 'month') setYm(monthOf(wk + 3 * 864e5))
    else setWk(weekStartOf(Date.now(), ws))
  }
  const [day, setDay] = useState<string | null>(null)
  const [chunks, setChunks] = useState(1)
  const sentinel = useRef<HTMLDivElement>(null)

  const marks = useMemo(() => calendarMarks(sessions ?? [], activities ?? []), [sessions, activities])
  const chips = useMemo(() => historyFilterChips(activities ?? []), [activities])
  // A stored filter this history cannot show (its type has no entries any more) reads as "All".
  const active = chips.some((c) => historyFilterKey(c) === historyFilterKey(filter)) ? filter : chips[0]
  const timeline = useMemo(() => buildTimeline(sessions ?? [], activities ?? [], active), [sessions, activities, active])
  const setFilter = (f: HistoryFilter) => {
    setFilterState(f)
    saveHistoryFilter(f)
    setChunks(1)
  }

  const list = day ? timeline.filter((x) => dayKey(x.t) === day) : timeline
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

  if (!sessions || !programs || !activities) {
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

  if (!sessions.length && !activities.some((a) => a.endedAt != null)) {
    return (
      <>
        <PageHeader title={s.title} />
        <ImportInbox />
        <EmptyScreen title={s.emptyTitle} description={s.emptyBody} action={{ label: s.startWorkout, onClick: () => void startWorkout() }} />
      </>
    )
  }

  const monthOfItem = (x: TimelineItem) => fmtDate(x.t, locale, { month: 'long', year: 'numeric' })
  const chipLabel = (f: HistoryFilter) =>
    f.kind === 'type'
      ? f.variant
        ? (ACTIVITY_CATALOG.tennis.variants.find((v) => v.id === f.variant)?.name[locale] ?? f.variant)
        : ACTIVITY_CATALOG[f.type].name[locale]
      : s.filters[f.kind]

  return (
    <>
      <PageHeader title={s.title} />
      {/* v3 (§10.2 rows 24, 46): Garmin imports waiting for an answer, and their effort question. */}
      <ImportInbox />
      <MonthCalendar
        view={view}
        onViewChange={setView}
        weekStart={weekStartOf(wk, ws)}
        onWeekChange={(d) => setWk((v) => addWeeks(v, d))}
        year={ym.year}
        month={ym.month}
        canGoNext={canGoNext}
        onMonthChange={(d) => setYm((v) => addMonths(v, d))}
        marks={marks}
        dayIndex={(x) => dayIndexOf(x, programs)}
        selected={day}
        onSelect={(k) => {
          setDay(k)
          setChunks(1)
        }}
        weekStartsOn={ws}
      />

      {chips.length > 2 && (
        <ChipGroup label={s.filterLabel} single scroll className="mt-5 px-4 pb-1">
          {chips.map((f) => {
            const key = historyFilterKey(f)
            return (
              <Chip key={key} role="radio" selected={key === historyFilterKey(active)} onToggle={() => setFilter(f)}>
                {chipLabel(f)}
              </Chip>
            )
          })}
        </ChipGroup>
      )}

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
        {total === 0 && <p className="px-4 py-6 text-body text-ink-2">{s.filterEmpty}</p>}
        {Array.from({ length: Math.ceil(shown / CHUNK) }, (_, c) => {
          const part = list.slice(c * CHUNK, Math.min(shown, (c + 1) * CHUNK))
          const prevMonth = c === 0 ? '' : monthOfItem(list[c * CHUNK - 1])
          return <TimelineChunk key={`${day ?? 'all'}-${historyFilterKey(active)}-${c}`} items={part} programs={programs} prevMonth={prevMonth} showMonths={!day} />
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

/** One chunk of the list: loads only its own sessions' sets for the row summaries. */
function TimelineChunk({
  items,
  programs,
  prevMonth,
  showMonths,
}: {
  items: TimelineItem[]
  programs: Map<string, Program>
  prevMonth: string
  showMonths: boolean
}) {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const sessionIds = items.flatMap((x) => (x.kind === 'session' ? [x.session.id] : []))
  const sets = useSetsOfSessions(sessionIds)
  const bodyweights = useBodyweights()
  const traitsFor = useTraitsFor()
  const groupOf = useGroupOf()
  const index = useTrainingIndex(!!sets && !!bodyweights)
  const bwAt = useMemo(() => makeBodyweightAt(bodyweights ?? []), [bodyweights])
  const ctx = useEnergyContext()
  // 3.1.0 (§18.3): this chunk's activities' effort from heart rate.
  const hrEfforts = useHrEfforts(useMemo(() => items.flatMap((x) => (x.kind === 'activity' ? [x.activity] : [])), [items]))

  if (!sets || !bodyweights || !ctx || !hrEfforts) {
    return (
      <SkeletonGroup>
        {items.slice(0, 6).map((x) => (
          <SkeletonRow key={x.id} />
        ))}
      </SkeletonGroup>
    )
  }

  const kcalOf = (a: Activity) => activityEnergy(a, ctx(a)).headline
  let last = prevMonth
  return (
    <ul role="list" className="flex flex-col">
      {items.map((x) => {
        const month = fmtDate(x.t, locale, { month: 'long', year: 'numeric' })
        const header = showMonths && month !== last
        last = month
        return (
          <li key={`${x.kind}-${x.id}`}>
            {header && (
              <h2 className="sticky top-[calc(var(--safe-top)+3rem)] z-[1] border-b border-line bg-bg px-4 pb-1 pt-4 text-label text-ink-2">
                {month}
              </h2>
            )}
            <div className="relative after:absolute after:inset-x-0 after:bottom-0 after:ms-14 after:h-px after:bg-line">
              {x.kind === 'session' && isStretch(x.session) ? (
                <StretchRow session={x.session} sets={sets.get(x.session.id) ?? []} bodyweightKg={bwAt(x.session.startedAt)} />
              ) : x.kind === 'session' ? (
                <SessionRow
                  session={x.session}
                  summary={sessionSummary(x.session, sets.get(x.session.id) ?? [], traitsFor, bwAt)}
                  prs={index?.feed.countBySession.get(x.session.id) ?? 0}
                  dayIndex={dayIndexOf(x.session, programs)}
                  kcal={sessionEnergy(x.session, sets.get(x.session.id) ?? [], groupOf, bwAt, x.warmups)?.kcal ?? null}
                  warmups={x.warmups}
                />
              ) : (
                <ActivityRow
                  activity={x.activity}
                  kcal={kcalOf(x.activity)}
                  hr={hrEfforts.get(x.activity.id)}
                  note={x.linkedTo ? <span>{s.partOfWorkout(s.workout(x.linkedTo.title))}</span> : undefined}
                />
              )}
              {x.kind === 'session' && x.coolDowns.length > 0 && <CoolDownFold sessions={x.coolDowns} />}
            </div>
          </li>
        )
      })}
    </ul>
  )
}
