/**
 * /schedule — the weekly plan (3.2, requests §0 and §6), the one home for "what is planned when".
 * Seven days of a calendar week (this week first; the arrows walk ahead for a one-off change), each
 * with what is planned on it in order: the strength workout, activities and stretch routines, a
 * check on what was done (and, after them, what was done without a plan: a workout on a rest day),
 * and "This date only" on a date with its own list. A day opens the day
 * sheet (`DaySheet`). Below: how strength workouts are scheduled (rotation or fixed days), the
 * quick fill and the reminder (`ScheduleSection` without its day chips).
 * Reached from Today's week ("Weekly plan") and from the Library.
 */
import { useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { addDays, dayKey, startOfDay, startOfWeek } from '@/core/dates'
import { activitiesInRange } from '@/core/activities'
import type { Program, Session } from '@/core/types'
import { useActiveProgram } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { fmtDate, useL, useStrings } from '@/i18n'
import { IconButton, Num, PageHeader, SkeletonGroup, SkeletonRow } from '@/ui'
import { cn } from '@/ui/cn'
import { BackIcon, CheckIcon, ForwardIcon } from '@/ui/icons'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { useRoutines } from '@/features/stretching/hooks'
import { DaySheet } from './components/DaySheet'
import { PlanItemIcon, usePlanItemName } from './components/PlanItemParts'
import { ScheduleSection } from './components/ScheduleSection'
import { weekdayName } from './format'
import { dayPlanStates, isWeekdays, weekdayOf } from './schedule'
import { usePlan } from './planData'
import type { DayItem, ExtraDone, PlanSource } from './plan'
import { planStrings } from './planStrings'

/** How many weeks ahead the arrows go (a one-off change is rarely planned further out). */
const WEEKS_AHEAD = 8

export default function SchedulePage() {
  const t = useStrings(planStrings)
  const { locale } = useL()
  const settings = useSettings()
  const program = useActiveProgram()
  const routines = useRoutines()
  const stored = usePlan()
  const [offset, setOffset] = useState(0)
  const [open, setOpen] = useState<number | null>(null)
  const [sheetOpen, setSheetOpen] = useState(false)

  const ws = weekStartFor(locale, settings.weekStartsOn)
  const first = addDays(startOfWeek(Date.now(), ws), offset * 7)
  const end = addDays(first, 7)
  // This week's sessions and activities close the planned items (a check on what was done).
  const done = useLiveQuery(
    async () => ({
      sessions: await db.sessions.where('startedAt').between(first, end, true, false).toArray(),
      activities: await activitiesInRange(first, end),
    }),
    [first, end],
  )
  const plan: PlanSource | undefined = useMemo(() => (stored && routines ? { ...stored, routines } : undefined), [stored, routines])

  const ready = plan && program !== undefined && done
  const days = Array.from({ length: 7 }, (_, i) => addDays(first, i))
  const rangeLabel =
    offset === 0
      ? t.thisWeek
      : offset === 1
        ? t.nextWeek
        : `${fmtDate(first, locale, { day: 'numeric', month: 'short' })} – ${fmtDate(addDays(first, 6), locale, { day: 'numeric', month: 'short' })}`

  return (
    <>
      <PageHeader title={t.title} back />
      <div className="flex items-center justify-between gap-2 px-2 pb-1">
        <IconButton
          label={t.prevWeekLabel}
          icon={<BackIcon />}
          disabled={offset === 0}
          onClick={() => setOffset((o) => Math.max(0, o - 1))}
        />
        <h2 className="text-label text-ink" aria-live="polite">
          {rangeLabel}
        </h2>
        <IconButton
          label={t.nextWeekLabel}
          icon={<ForwardIcon />}
          disabled={offset >= WEEKS_AHEAD}
          onClick={() => setOffset((o) => Math.min(WEEKS_AHEAD, o + 1))}
        />
      </div>

      {!ready ? (
        <SkeletonGroup className="flex flex-col border-y border-line">
          {Array.from({ length: 7 }, (_, i) => (
            <SkeletonRow key={i} />
          ))}
        </SkeletonGroup>
      ) : (
        <WeekList
          days={days}
          program={program}
          routines={routines!}
          plan={plan}
          sessions={done.sessions}
          activities={done.activities}
          onOpen={(d) => {
            setOpen(d)
            setSheetOpen(true)
          }}
        />
      )}

      {program && <ScheduleSection program={program} chips={false} title={t.lifting} className="mt-8" />}

      {open != null && plan && (
        <DaySheet open={sheetOpen} onOpenChange={setSheetOpen} date={open} program={program ?? null} routines={routines ?? []} plan={plan} />
      )}
    </>
  )
}

function WeekList({
  days,
  program,
  routines,
  plan,
  sessions,
  activities,
  onOpen,
}: {
  days: number[]
  program: Program | null | undefined
  routines: NonNullable<ReturnType<typeof useRoutines>>
  plan: PlanSource
  sessions: readonly Session[]
  activities: Parameters<typeof dayPlanStates>[5]
  onOpen: (day: number) => void
}) {
  const t = useStrings(planStrings)
  const { locale } = useL()
  const nameOf = usePlanItemName(program, routines)
  const today = startOfDay(Date.now())
  const fixed = isWeekdays(program)
  const empty = fixed ? t.rest : t.nothingPlanned
  return (
    <>
      <ol role="list" className="border-y border-line" data-testid="week-plan">
        {days.map((start) => {
          const day = dayKey(start)
          const weekday = weekdayOf(start)
          const { items, extra } = dayPlanStates(program, day, weekday, plan, sessions, activities)
          const extras = extra.filter((e) => !e.active).map((e) => extraItem(e, sessions))
          const changed = !!plan.dates?.[day]
          const isToday = start === today
          const past = start < today
          const extraName = (e: DayItem) => nameOf(e) || (e.kind === 'lifting' ? (sessions.find((s) => s.id === e.key)?.title ?? t.pickLifting) : e.kind === 'routine' ? t.pickStretch : '')
          const names = [...items.map(nameOf), ...extras.map(extraName)].join(', ')
          const long = fmtDate(start, locale, { weekday: 'long', day: 'numeric', month: 'short' })
          return (
            <li
              key={start}
              aria-current={isToday ? 'date' : undefined}
              className="relative after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-16 after:h-px after:bg-line after:content-[''] last:after:hidden"
            >
              <button
                type="button"
                onClick={() => onOpen(start)}
                aria-label={t.dayRow(long, names || empty) + (changed ? `. ${t.changedMark}` : '')}
                className="flex min-h-14 w-full select-none items-start gap-3 py-2 pe-4 ps-2 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
              >
                <span
                  aria-hidden
                  className={cn('flex w-12 shrink-0 flex-col items-center rounded-md py-1', isToday && 'bg-tonal')}
                >
                  <span className={cn('text-caption', isToday ? 'font-semibold text-ink' : 'text-ink-2')}>{weekdayName(weekday, locale, 'short')}</span>
                  <Num value={new Date(start).getDate()} className={cn('text-label', past ? 'text-ink-3' : 'text-ink')} />
                </span>
                <span aria-hidden className="flex min-w-0 flex-1 flex-col gap-1 pt-2.5">
                  {items.length + extras.length === 0 ? (
                    // A rest day in fixed-days mode; in the rotation no day is a rest day (the next
                    // workout waits on Today every day, and Today's strip marks none): a quiet dash.
                    fixed ? <span className="text-body text-ink-3">{t.rest}</span> : <span className="text-body text-ink-3">—</span>
                  ) : (
                    <span className="flex min-w-0 flex-wrap items-center gap-x-4 gap-y-2">
                      {items.map((item) => {
                        const isDone = item.status === 'done'
                        return (
                          <span key={item.key} className={cn('inline-flex min-w-0 items-center gap-1.5 text-body', isDone ? 'text-ink-3' : past ? 'text-ink-2' : 'text-ink')}>
                            <PlanItemIcon item={item} program={program} size={20} className={isDone ? 'opacity-60' : undefined} />
                            <bdi className="min-w-0 truncate">{nameOf(item)}</bdi>
                            {isDone && <CheckIcon size={16} weight="bold" className="shrink-0 text-success" />}
                          </span>
                        )
                      })}
                      {extras.map((e) => (
                        <span key={e.key} className="inline-flex min-w-0 items-center gap-1.5 text-body text-ink-3">
                          <PlanItemIcon item={e} program={program} size={20} className="opacity-60" />
                          <bdi className="min-w-0 truncate">{extraName(e)}</bdi>
                          <CheckIcon size={16} weight="bold" className="shrink-0 text-success" />
                        </span>
                      ))}
                    </span>
                  )}
                  {changed && <span className="text-caption text-ink-2">{t.changedMark}</span>}
                </span>
              </button>
            </li>
          )
        })}
      </ol>
      {/* One hint for both modes; the strength section below says what the rotation does. */}
      <p className="px-4 pt-2 text-caption text-ink-3">{t.liftingDaysNote}</p>
    </>
  )
}

/** Something done that day that closed no planned item, as a day item (a lifting session names its workout). */
function extraItem(e: ExtraDone, sessions: readonly Session[]): DayItem {
  if (e.kind === 'lifting') {
    const s = sessions.find((x) => x.id === e.id)
    return { key: e.id, kind: 'lifting', ...(s?.workoutId ? { workoutId: s.workoutId } : {}) }
  }
  if (e.kind === 'routine') return { key: e.id, kind: 'routine', ...(e.routineId ? { routineId: e.routineId } : {}) }
  return { key: e.id, kind: 'activity', type: e.type ?? 'other', ...(e.label ? { label: e.label } : {}) }
}
