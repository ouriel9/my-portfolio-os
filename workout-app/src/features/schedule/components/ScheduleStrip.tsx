/**
 * Train tab, fixed-days mode: the week as planned and as trained. Seven cells (weekday, date,
 * the day's plate), today on a tonal fill. Plate states, readable without colour:
 *   done     — the trained workout's filled plate (a check for a session of another program)
 *   today    — today's workout, strong outline
 *   upcoming — later this week, quiet outline
 *   missed   — a planned day that passed without training: dashed outline, faint letter
 *   past     — planned before the plan existed (no "missed"): quiet outline, faint letter
 *   rest     — a short dash
 * A done day opens its session, like the rotation strip.
 * v3: a day's stand-alone activities add an icon row under the plate and their names to the day's
 * accessible name (§10.1 row 6); they never change the plate.
 */
import { Link } from 'wouter'
import type { Program } from '@/core/types'
import { routes } from '@/app/routes'
import { fmtDate, useL, useStrings } from '@/i18n'
import { DayTag, Num } from '@/ui'
import { cn } from '@/ui/cn'
import { CheckIcon } from '@/ui/icons'
import { plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { ActivityMarks, plannedActivities, useActivityDayLabel } from '@/features/activities/components/ActivityMarks'
import { StretchMark, useStretchDayLabel } from '@/features/stretching/components/StretchMark'
import { trainedWorkout, type ScheduleDay } from '../schedule'
import { scheduleStrings } from '../strings'
import { CELL, NARROW_PLATE } from './plates'

export function ScheduleStrip({ days, program, className }: { days: ScheduleDay[]; program: Program; className?: string }) {
  const t = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const indexOf = (id: string | null) => (id ? program.workouts.findIndex((w) => w.id === id) : -1)
  const heading = (i: number) => (i >= 0 ? p.workout(program.workouts[i].name) : '')
  // v3: activity icons under the plate (one row for the whole week, so the plates stay aligned).
  const activityLabel = useActivityDayLabel()
  const stretchLabel = useStretchDayLabel()
  // 3.2: today's and later days' planned activities too (dimmed), as a planned stretch.
  const marks = days.some((d) => d.activities?.length || d.stretch || plannedActivities(d.items, d.start < Date.now() && !d.isToday).length)

  return (
    // No gaps: each full-width cell is the target (47 px at 360); today's fill insets them.
    <ol role="list" className={cn('-mx-2 grid grid-cols-7', className)}>
      {days.map((d) => {
        const planned = indexOf(d.planned)
        const trained = indexOf(trainedWorkout(d, program))
        const finished = d.sessions.find((s) => !s.active)
        const long = fmtDate(d.start, locale, { weekday: 'long', day: 'numeric', month: 'short' })
        const what =
          d.state === 'done'
            ? [trained >= 0 ? heading(trained) : finished?.title ? p.workout(finished.title) : '', t.state.done].filter(Boolean).join(', ')
            : d.state === 'rest'
              ? t.state.rest
              : d.state === 'today'
                ? heading(planned)
                : `${heading(planned)}, ${t.state[d.state]}`
        const acts = d.activities ?? []
        const past = d.start < Date.now() && !d.isToday
        const plannedActs = plannedActivities(d.items, past)
        const mobility = stretchLabel(d.stretch, past)
        const label = `${d.isToday ? `${t.todayPrefix}, ` : ''}${long}: ${what}${acts.length || plannedActs.length ? `. ${activityLabel(acts, plannedActs)}` : ''}${mobility ? `. ${mobility}` : ''}`
        // A day with only one finished activity opens it (a trained day opens its workout).
        const onlyActivity = !finished && acts.length === 1 && !acts[0].live ? acts[0] : null
        const body = (
          <>
            <span aria-hidden className={cn('text-caption', d.isToday ? 'font-semibold text-ink' : 'text-ink-3')}>
              {fmtDate(d.start, locale, { weekday: 'narrow' })}
            </span>
            <span aria-hidden>
              <Num
                value={new Date(d.start).getDate()}
                className={cn('text-label', d.isToday ? 'text-ink' : d.start > Date.now() ? 'text-ink-3' : 'text-ink-2')}
              />
            </span>
            <span aria-hidden className="grid h-7 place-items-center">
              <DayPlateMark state={d.state} planned={planned} trained={trained} program={program} />
            </span>
            {marks &&
              (acts.length || plannedActs.length || mobility ? (
                <span aria-hidden className="flex items-center justify-center gap-1">
                  <ActivityMarks items={acts} planned={plannedActs} />
                  <StretchMark stretch={d.stretch} isPast={past} />
                </span>
              ) : (
                <span aria-hidden className="h-3.5" />
              ))}
          </>
        )
        const cell = cn('flex min-h-[5.5rem] flex-col items-center justify-center gap-1 rounded-md py-2', d.isToday && 'bg-tonal')
        return (
          <li key={d.start} aria-current={d.isToday ? 'date' : undefined} data-state={d.state} className={CELL}>
            {finished || onlyActivity ? (
              <Link
                href={finished ? routes.session(finished.id) : routes.activity(onlyActivity!.id)}
                aria-label={label}
                className={cn(cell, 'press select-none outline-offset-[-2px] active:bg-press')}
              >
                {body}
              </Link>
            ) : (
              <div className={cell} aria-label={label} role="group">
                {body}
              </div>
            )}
          </li>
        )
      })}
    </ol>
  )
}

const OUTLINE = cn('inline-grid h-7 min-w-7 place-items-center rounded-sm px-1.5 font-condensed text-label font-bold leading-none', NARROW_PLATE)

function DayPlateMark({
  state,
  planned,
  trained,
  program,
}: {
  state: ScheduleDay['state']
  planned: number
  trained: number
  program: Program
}) {
  const label = (i: number) => plateLabel(program.workouts[i].name, i)
  if (state === 'done') {
    return trained >= 0 ? (
      <DayTag index={trained} label={label(trained)} className={NARROW_PLATE} />
    ) : (
      <span className={cn(OUTLINE, 'bg-tonal text-ink')}>
        <CheckIcon size={16} weight="bold" />
      </span>
    )
  }
  if (state === 'rest' || planned < 0) return <span className="block h-0.5 w-3 rounded-full bg-ink-3" />
  const letter = <bdi>{label(planned)}</bdi>
  if (state === 'today') return <span className={cn(OUTLINE, 'border-2 border-ink text-ink')}>{letter}</span>
  if (state === 'missed') return <span className={cn(OUTLINE, 'border-[1.5px] border-dashed border-control text-ink-3')}>{letter}</span>
  if (state === 'past') return <span className={cn(OUTLINE, 'border-[1.5px] border-line text-ink-3')}>{letter}</span>
  return <span className={cn(OUTLINE, 'border-[1.5px] border-control text-ink-2')}>{letter}</span>
}
