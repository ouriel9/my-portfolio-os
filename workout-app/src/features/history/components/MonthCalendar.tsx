/**
 * Month calendar for the History tab. Weeks follow the locale (Sunday-first in Hebrew),
 * the grid follows the reading direction (Hebrew calendars run right to left).
 * Workout days carry one dot per session in its plate colour (A blue, B yellow, C green).
 * Tapping a workout day filters the list to it; tapping it again clears the filter.
 */
import { useMemo } from 'react'
import { dayKey } from '@/core/dates'
import type { Session } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { dayTone } from '@/ui/DayTag'
import { IconButton } from '@/ui/IconButton'
import { BackIcon, ForwardIcon } from '@/ui/icons'
import { monthGrid, weekdayOrder } from '../lib/calendar'
import { historyStrings } from '../strings'

const DOT: Record<string, string> = { a: 'bg-day-a', b: 'bg-day-b', c: 'bg-day-c', neutral: 'bg-ink-3' }

export interface MonthCalendarProps {
  year: number
  month: number
  onMonthChange: (delta: 1 | -1) => void
  canGoNext: boolean
  byDay: Map<string, Session[]>
  dayIndex: (s: Session) => number
  selected: string | null
  onSelect: (day: string | null) => void
  weekStartsOn: 0 | 1
}

export function MonthCalendar({ year, month, onMonthChange, canGoNext, byDay, dayIndex, selected, onSelect, weekStartsOn }: MonthCalendarProps) {
  const s = useStrings(historyStrings)
  const locale = useLocale()
  const weeks = useMemo(() => monthGrid(year, month, weekStartsOn), [year, month, weekStartsOn])
  const today = dayKey()
  const first = new Date(year, month, 1).getTime()
  const count = weeks.flat().reduce((n, d) => n + (d.inMonth ? (byDay.get(d.key)?.length ?? 0) : 0), 0)
  const wd = new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-GB', { weekday: 'narrow' })
  // 2026-11-29 is a Sunday: weekday n = that date + n days.
  const weekdayName = (n: number) => wd.format(new Date(2026, 10, 29 + n))

  return (
    <section aria-label={fmtDate(first, locale, { month: 'long', year: 'numeric' })} className="px-4">
      <div className="flex items-center gap-2">
        <div className="min-w-0 flex-1">
          <h2 className="text-title text-ink">{fmtDate(first, locale, { month: 'long', year: 'numeric' })}</h2>
          <p className="text-caption text-ink-2">{s.monthSummary(count)}</p>
        </div>
        <IconButton label={s.prevMonth} icon={<BackIcon />} onClick={() => onMonthChange(-1)} />
        <IconButton label={s.nextMonth} icon={<ForwardIcon />} disabled={!canGoNext} onClick={() => onMonthChange(1)} />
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
              const sessions = byDay.get(d.key) ?? []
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
                </>
              )
              const cell = cn(
                'relative mx-auto flex h-11 w-full max-w-11 flex-col items-center justify-center gap-1.5 rounded-md',
                isToday && !isSel && 'ring-1 ring-inset ring-control',
              )
              return (
                <span key={d.key} role="gridcell" className="grid h-12 place-items-center">
                  {sessions.length ? (
                    <button
                      type="button"
                      aria-pressed={isSel}
                      aria-label={s.dayHasWorkouts(label, sessions.length)}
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
