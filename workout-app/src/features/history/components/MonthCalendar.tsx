/**
 * The History calendar (V3-WORKOUT-UX §3.16): one week by default (the week strip, ~130 px), the
 * month grid one tap away (the heading is the disclosure, remembered on this phone). Weeks follow the locale
 * (Sunday-first in Hebrew),
 * the grid follows the reading direction (Hebrew calendars run right to left).
 * Workout days carry one dot per session in its plate colour (A blue, B yellow, C green).
 * Tapping a workout day filters the list to it; tapping it again clears the filter.
 * v3 (§10.1 row 11): stretch sessions and stand-alone activities add a row of glyphs (each type
 * its own icon, at most 3, then "+n"); their names join the day's accessible label.
 */
import { useMemo } from 'react'
import { dayKey } from '@/core/dates'
import type { Session } from '@/core/types'
import { activityIcon } from '@/features/activities/icons'
import { activityTitle } from '@/features/activities/lib/stats'
import type { DayMarks } from '../lib/timeline'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { dayTone } from '@/ui/DayTag'
import { IconButton } from '@/ui/IconButton'
import { BackIcon, CaretDownIcon, ForwardIcon, PersonSimpleTaiChiIcon } from '@/ui/icons'
import { addWeeks, monthGrid, weekdayOrder, weekRow, weekStartOf, type CalendarView } from '../lib/calendar'
import { historyStrings } from '../strings'

const DOT: Record<string, string> = { a: 'bg-day-a', b: 'bg-day-b', c: 'bg-day-c', neutral: 'bg-ink-3' }

export interface MonthCalendarProps {
  view: CalendarView
  onViewChange: (v: CalendarView) => void
  year: number
  month: number
  onMonthChange: (delta: 1 | -1) => void
  canGoNext: boolean
  /** Week view: the first day of the week shown (local midnight). */
  weekStart: number
  onWeekChange: (delta: 1 | -1) => void
  /** Per day: lifting sessions (dots) and glyphs (`calendarMarks`). */
  marks: Map<string, DayMarks<Session>>
  dayIndex: (s: Session) => number
  selected: string | null
  onSelect: (day: string | null) => void
  weekStartsOn: 0 | 1
}

export function MonthCalendar({
  view,
  onViewChange,
  year,
  month,
  onMonthChange,
  canGoNext,
  weekStart,
  onWeekChange,
  marks,
  dayIndex,
  selected,
  onSelect,
  weekStartsOn,
}: MonthCalendarProps) {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const isWeek = view === 'week'
  const weeks = useMemo(
    () => (isWeek ? [weekRow(weekStart, weekStartsOn)] : monthGrid(year, month, weekStartsOn)),
    [isWeek, weekStart, year, month, weekStartsOn],
  )
  const today = dayKey()
  const first = new Date(year, month, 1).getTime()
  const thisWeek = weekStartOf(Date.now(), weekStartsOn)
  const canGoNextWeek = weekStart < thisWeek
  // "This week", else the week's dates ("7–13 Dec"), low to high in both languages.
  const weekTitle =
    weekStart === thisWeek
      ? s.thisWeek
      : new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-GB', { day: 'numeric', month: 'short' }).formatRange(
          new Date(weekStart),
          new Date(addWeeks(weekStart, 1) - 864e5 / 2),
        )
  const heading = isWeek ? weekTitle : fmtDate(first, locale, { month: 'long', year: 'numeric' })
  const count = weeks.flat().reduce((n, d) => n + (d.inMonth ? (marks.get(d.key)?.lifting.length ?? 0) : 0), 0)
  const activityCount = weeks.flat().reduce((n, d) => n + (d.inMonth ? (marks.get(d.key)?.activities.length ?? 0) : 0), 0)
  // A month with glyphs gets their row in every cell, so the day numbers stay on one line.
  const glyphRow = weeks.flat().some((d) => d.inMonth && (marks.get(d.key)?.glyphs.length ?? 0) > 0)
  const wd = new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-GB', { weekday: 'narrow' })
  // 2026-11-29 is a Sunday: weekday n = that date + n days.
  const weekdayName = (n: number) => wd.format(new Date(2026, 10, 29 + n))

  return (
    <section aria-label={heading} className="px-4" data-calendar-view={view}>
      <div className="flex items-center gap-1">
        <div className="min-w-0 flex-1">
          {/* The heading opens the month and folds it back to the week (a disclosure, as in the
              system calendars): the arrows beside it only page, so nothing reads as their label. */}
          <h2 className="text-title text-ink">
            <button
              type="button"
              aria-expanded={!isWeek}
              onClick={() => onViewChange(isWeek ? 'month' : 'week')}
              className="press -ms-1 inline-flex min-h-11 max-w-full items-center gap-1.5 rounded-md px-1 active:bg-press"
            >
              <bdi className="truncate">{heading}</bdi>
              <CaretDownIcon
                size={18}
                weight="bold"
                aria-hidden
                className={cn('shrink-0 text-ink-2 transition-transform duration-moderate motion-reduce:transition-none', !isWeek && 'rotate-180')}
              />
            </button>
          </h2>
          <p className="-mt-1.5 text-caption text-ink-2">
            {s.monthSummary(count)}
            {activityCount > 0 && ` · ${s.monthActivities(activityCount)}`}
          </p>
        </div>
        {isWeek ? (
          <>
            <IconButton label={s.prevWeek} icon={<BackIcon />} onClick={() => onWeekChange(-1)} />
            <IconButton label={s.nextWeek} icon={<ForwardIcon />} disabled={!canGoNextWeek} onClick={() => onWeekChange(1)} />
          </>
        ) : (
          <>
            <IconButton label={s.prevMonth} icon={<BackIcon />} onClick={() => onMonthChange(-1)} />
            <IconButton label={s.nextMonth} icon={<ForwardIcon />} disabled={!canGoNext} onClick={() => onMonthChange(1)} />
          </>
        )}
      </div>

      <div role="grid" className="mt-3 select-none">
        <div role="row" className="grid grid-cols-7">
          {weekdayOrder(weekStartsOn).map((n) => (
            <span key={n} role="columnheader" className="grid h-6 place-items-center text-caption text-ink-3">
              {weekdayName(n)}
            </span>
          ))}
        </div>
        {weeks.map((week) => (
          <div key={week[0].key} role="row" className="grid grid-cols-7">
            {week.map((d) => {
              if (!d.inMonth) return <span key={d.key} role="gridcell" aria-hidden className="h-12" />
              const m = marks.get(d.key)
              const sessions = m?.lifting ?? []
              const glyphs = m?.glyphs ?? []
              const names = (m?.activities ?? []).map((a) => activityTitle(a, locale).name)
              const isToday = d.key === today
              const isSel = d.key === selected
              const future = d.key > today
              const label = fmtDate(d.t, locale, { weekday: 'long', day: 'numeric', month: 'long' })
              const body = (
                <>
                  <span className={cn('num text-body leading-none', isToday && 'font-bold')}>{d.day}</span>
                  <span aria-hidden className="flex h-1.5 items-center gap-[3px]">
                    {sessions.slice(0, 3).map((x) => (
                      <span key={x.id} className={cn('size-1.5 rounded-full', DOT[dayTone(dayIndex(x))])} />
                    ))}
                  </span>
                  {glyphRow && (
                    <span aria-hidden className="flex h-2.5 items-center gap-px text-ink-2">
                      {glyphs.map((g) => {
                        const Icon = g.kind === 'stretch' ? PersonSimpleTaiChiIcon : activityIcon(g.type)
                        return <Icon key={g.kind === 'stretch' ? g.sessionId : g.activityId} size={11} weight="bold" />
                      })}
                      {(m?.more ?? 0) > 0 && (
                        <span className="num text-caption leading-none" dir="ltr">
                          +{m!.more}
                        </span>
                      )}
                    </span>
                  )}
                </>
              )
              const cell = cn(
                'relative mx-auto flex h-11 w-full max-w-11 flex-col items-center justify-center rounded-md',
                glyphRow ? 'gap-1' : 'gap-1.5',
                isToday && !isSel && 'ring-1 ring-inset ring-control',
              )
              return (
                <span key={d.key} role="gridcell" className="grid h-12 place-items-center">
                  {sessions.length || glyphs.length ? (
                    <button
                      type="button"
                      aria-pressed={isSel}
                      aria-label={[sessions.length ? s.dayHasWorkouts(label, sessions.length) : label, ...names].join(', ')}
                      onClick={() => {
                        select()
                        onSelect(isSel ? null : d.key)
                      }}
                      className={cn(cell, 'press outline-offset-0', isSel ? 'bg-pill font-bold text-ink ring-2 ring-inset ring-ink' : 'text-ink active:bg-press')}
                    >
                      {body}
                    </button>
                  ) : (
                    <span className={cn(cell, future ? 'text-ink-3/60' : 'text-ink-3')} aria-label={isToday ? `${s.today}, ${label}` : undefined}>
                      {body}
                    </span>
                  )}
                </span>
              )
            })}
          </div>
        ))}
      </div>
    </section>
  )
}
