/**
 * Building blocks of the Train tab: the day plate, header links, the exercise
 * preview, the week strip, the elapsed clock and the "pick another workout" sheet.
 */
import { useEffect, useRef, useState, type ReactNode } from 'react'
import { Link } from 'wouter'
import type { ExerciseDef, Program, ProgramExercise, ProgramWorkout, StretchRoutine } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { snapForeignLoadKg } from '@/core/units'
import { useUnits } from '@/ui/units'
import { routes } from '@/app/routes'
import { fmtDate, fmtRelativeDays, useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { SchemeText } from '@/ui/SchemeText'
import { select } from '@/native/haptics'
import { DayTag, dayTone, Duration, Num, Sheet, Weight } from '@/ui'
import { cn } from '@/ui/cn'
import { useStickyActionInset } from '@/ui/useStickyActionInset'
import { CheckIcon, ForwardIcon } from '@/ui/icons'
import { BidiText } from '@/features/exercises/components/BidiText'
import { Interp } from '@/features/programs/components/Interp'
import { plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { setNextOverride } from '../nextOverride'
import { homeStrings } from '../strings'
import type { WeekDay } from '../train'
import type { LastLoad } from '../useTrain'
import { ActivityMarks, plannedActivities, useActivityDayLabel } from '@/features/activities/components/ActivityMarks'
import { StretchMark, useStretchDayLabel } from '@/features/stretching/components/StretchMark'
import { DoseText, Thumb } from '@/features/stretching/components/shared'
import { slotDose, visibleSlots } from '@/features/stretching/lib/model'

/* ───────────────────────── Plate ───────────────────────── */

const PLATE: Record<ReturnType<typeof dayTone>, string> = {
  a: 'bg-day-a text-on-day-a',
  b: 'bg-day-b text-on-day-b',
  c: 'bg-day-c text-on-day-c',
  neutral: 'bg-tonal text-ink',
}
const DOT: Record<ReturnType<typeof dayTone>, string> = {
  a: 'bg-day-a',
  b: 'bg-day-b',
  c: 'bg-day-c',
  neutral: 'bg-ink-3',
}

/** The hero's big day letter: a 56 px plate in the workout's plate colour (A blue, B yellow, C green). */
export function DayPlate({ index, label }: { index: number; label: ReactNode }) {
  return (
    <span
      aria-hidden
      className={cn(
        'grid size-14 shrink-0 place-items-center rounded-md font-condensed text-num font-bold leading-none',
        PLATE[dayTone(index)],
      )}
    >
      <bdi>{label}</bdi>
    </span>
  )
}

/**
 * A quiet text action on a group's title line ("Edit today", "Weekly plan ›"): 44 px tall to tap.
 * On a title line that aligns its items to the bottom, pull it down so its text sits on the title's
 * line (`-mb-3` beside a ListGroup title).
 */
export const titleAction =
  'inline-flex min-h-11 shrink-0 select-none items-center gap-1 rounded-md px-2 -me-2 text-label text-ink-2 outline-offset-2 transition-colors duration-fast active:bg-press'

/** Icon-only navigation link with the IconButton look (44 px, labelled). */
export function IconLink({ href, label, icon }: { href: string; label: string; icon: ReactNode }) {
  return (
    <Link
      href={href}
      aria-label={label}
      title={label}
      className="press inline-grid size-11 shrink-0 place-items-center rounded-full text-ink active:bg-press [&_svg]:size-6"
    >
      {icon}
    </Link>
  )
}

/* ───────────────────────── Bottom-zone action ───────────────────────── */

/**
 * Keeps the screen's one primary action in the thumb zone: it sits in the flow
 * after the content, and when that spot is below the fold it sticks just above
 * the tab bar (solid background + hairline, no blur, no shadow).
 */
export function StickyAction({ children }: { children: ReactNode }) {
  const sentinel = useRef<HTMLDivElement>(null)
  const bar = useRef<HTMLDivElement>(null)
  useStickyActionInset(bar)
  const [stuck, setStuck] = useState(false)
  useEffect(() => {
    const el = sentinel.current
    if (!el || typeof IntersectionObserver === 'undefined') return
    const shell = parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--shell-bottom')) || 0
    const io = new IntersectionObserver(
      ([e]) => setStuck(!e.isIntersecting && e.boundingClientRect.top > 0),
      { rootMargin: `0px 0px -${Math.round(shell)}px 0px` },
    )
    io.observe(el)
    return () => io.disconnect()
  }, [])
  return (
    <>
      <div
        ref={bar}
        data-stuck={stuck || undefined}
        className={cn(
          'sticky bottom-[var(--shell-bottom)] z-sticky mt-6 border-t border-transparent bg-bg px-4 py-2',
          'transition-colors duration-moderate data-stuck:border-line',
        )}
      >
        {children}
      </div>
      <div ref={sentinel} aria-hidden className="-mt-px h-px" />
    </>
  )
}

/* ───────────────────────── Relative "last done" ───────────────────────── */

/** "Last done 3 days ago" within a week, "Last done on 12 Nov" after (D7). */
export function useLastDoneLabel() {
  const t = useStrings(homeStrings)
  const { locale } = useL()
  return (at: number | null | undefined, now = Date.now()) => {
    if (at == null) return t.notDoneYet
    const days = Math.round((new Date(now).setHours(0, 0, 0, 0) - new Date(at).setHours(0, 0, 0, 0)) / 864e5)
    return days <= 7 ? t.lastDoneRelative(fmtRelativeDays(at, locale, now)) : t.lastDoneDate(fmtDate(at, locale))
  }
}

/* ───────────────────────── Exercise preview ───────────────────────── */

const PREVIEW = 5

export function ExercisePreview({
  slots,
  lookup,
  loads,
  restart,
}: {
  slots: ProgramExercise[]
  lookup: (id: string) => ExerciseDef
  loads: Record<string, LastLoad> | undefined
  /** Per slot id: the lighter weight the workout suggests after a break (kg), shown instead of last time's. */
  restart?: Record<string, number | null>
}) {
  const { text } = useL()
  return (
    <CollapsibleList
      items={slots}
      // One tap from the plan to the exercise's page: its last session, best set and technique.
      href={(s) => routes.exercise(s.exerciseId)}
      render={(s) => {
        const ex = lookup(s.exerciseId)
        return (
          <>
            <div className={NAME_COLUMN}>
              {/* Wraps before it cuts: the end of a name often tells similar cable exercises apart. */}
              <span className="line-clamp-3 text-pretty text-body text-ink [overflow-wrap:anywhere]">
                <BidiText text={text(ex.name)} />
              </span>
              <span className="text-caption text-ink-2">
                <Scheme slot={s} duration={ex.logType === 'duration'} />
              </span>
            </div>
            <LastValue ex={ex} last={loads?.[s.exerciseId]} restartKg={restart?.[s.id] ?? null} />
          </>
        )
      }}
    />
  )
}

/**
 * 3.2: a routine that leads Today, as the lifting hero shows its exercises: the first items with
 * their dose and still, each opening the item's page.
 */
export function RoutinePreview({ routine, sleeper }: { routine: StretchRoutine; sleeper: boolean }) {
  const { text } = useL()
  const t = useStrings(homeStrings)
  const slots = visibleSlots(routine, sleeper).filter((s) => getStretchItem(s.exerciseId))
  return (
    <CollapsibleList
      items={slots}
      more={t.moreItems}
      href={(s) => routes.stretchItem(s.exerciseId)}
      render={(s) => {
        const item = getStretchItem(s.exerciseId)!
        return (
          <>
            <div className={NAME_COLUMN}>
              <span className="line-clamp-3 text-pretty text-body text-ink [overflow-wrap:anywhere]">
                <BidiText text={text(item.name)} />
              </span>
              <span className="text-caption text-ink-2">
                <DoseText dose={slotDose(s, item)} />
              </span>
            </div>
            <Thumb item={s.exerciseId} label={text(item.name)} size={44} />
          </>
        )
      }}
    />
  )
}

/**
 * Name column of a preview row: it keeps at least 10rem (rem grows with the text size),
 * so at large text the trailing value wraps under the name instead of squeezing it.
 */
const NAME_COLUMN = 'flex min-w-[min(10rem,100%)] flex-1 basis-0 flex-col'

/** A preview row's own layout: name column, then the value (wraps under the name at large text). */
const ROW = 'flex min-h-14 flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2'

/**
 * Hairline rows showing the first 5 items, with an inline "+N more" / "Show fewer" toggle. With
 * `href` each row is a link (the whole row, a chevron at its end).
 */
function CollapsibleList<T extends { id: string }>({
  items,
  render,
  href,
  more,
}: {
  items: T[]
  render: (item: T) => ReactNode
  href?: (item: T) => string
  /** "+N more …" (default: exercises). */
  more?: (n: number) => string
}) {
  const t = useStrings(homeStrings)
  const [expanded, setExpanded] = useState(false)
  // Show everything when only one row would be hidden ("+1 more" wastes a row).
  const limit = items.length <= PREVIEW + 1 ? items.length : PREVIEW
  const shown = expanded ? items : items.slice(0, limit)
  const hidden = items.length - limit
  return (
    <div>
      <ul role="list" className="flex flex-col border-y border-line">
        {shown.map((it) => (
          <li
            key={it.id}
            className={cn(
              "relative after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden",
              !href && ROW,
            )}
          >
            {href ? (
              <Link
                href={href(it)}
                className="flex min-h-14 items-center gap-2 pe-3 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
              >
                <span className={cn(ROW, 'min-w-0 flex-1 pe-0')}>{render(it)}</span>
                <ForwardIcon aria-hidden size={16} className="shrink-0 text-ink-3" />
              </Link>
            ) : (
              render(it)
            )}
          </li>
        ))}
      </ul>
      {hidden > 0 && (
        <button
          type="button"
          aria-expanded={expanded}
          onClick={() => setExpanded((e) => !e)}
          className="flex min-h-11 w-full select-none items-center px-4 text-start text-label text-ink-2 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
        >
          <span>{expanded ? t.showLess : <Interp text={(more ?? t.moreExercises)(hidden)} values={{ n: <Num value={hidden} /> }} />}</span>
        </button>
      )}
    </div>
  )
}

/** "10–15 × 4": reps first, then the sets (core/setText), one LTR formula. */
function Scheme({ slot, duration }: { slot: Pick<ProgramExercise, 'sets' | 'repMin' | 'repMax'>; duration?: boolean }) {
  return <SchemeText sets={slot.sets} repMin={slot.repMin} repMax={slot.repMax} duration={duration} />
}

function LastValue({ ex, last, restartKg }: { ex: ExerciseDef; last: LastLoad | undefined; restartKg: number | null }) {
  const c = useStrings(common)
  const t = useStrings(homeStrings)
  const units = useUnits()
  if (!last) return null
  const cls = 'ms-auto shrink-0 text-label text-ink'
  if (restartKg != null && last.load != null && ex.logType !== 'duration') {
    // After a break: the lighter weight the workout will suggest, with last time's under it.
    const bw = ex.logType === 'bodyweight_reps'
    return (
      <span className="ms-auto flex shrink-0 flex-col items-end text-end">
        {bw && restartKg === 0 ? (
          <span className="text-label text-ink">{c.bodyweight}</span>
        ) : (
          <Weight kg={restartKg} sign={bw} className="text-label text-ink" />
        )}
        {/* One fact per line (end-aligned), so nothing dangles when it wraps. */}
        {ex.perHand && <span className="text-caption text-ink-2">{c.perHand}</span>}
        <span className="text-caption text-ink-2">
          <Interp text={t.wasWeight} values={{ w: <Weight kg={last.load} sign={bw} showUnit={false} /> }} />
        </span>
      </span>
    )
  }
  if (ex.logType === 'duration') {
    if (last.durationSec == null) return null
    return <Duration seconds={last.durationSec} format="seconds" className={cls} />
  }
  if (last.load == null) return null
  // The working weight the workout will put in its sets: a load logged in the other unit reads
  // as a loadable one here too (152.5 lb, not 154.3), as in the logger's ghosts.
  const load = snapForeignLoadKg(last.load, units, ex.incrementKg)
  if (ex.logType === 'bodyweight_reps') {
    if (load === 0) return <span className="ms-auto shrink-0 text-caption text-ink-2">{c.bodyweight}</span>
    return <Weight kg={load} sign className={cls} />
  }
  if (ex.perHand)
    return (
      // Dumbbells are logged per hand (as in the workout logger), so say so next to the number.
      <span className="ms-auto flex shrink-0 flex-col items-end text-end">
        <Weight kg={load} className="text-label text-ink" />
        <span className="text-caption text-ink-2">{c.perHand}</span>
      </span>
    )
  return <Weight kg={load} className={cls} />
}

/* ───────────────────────── Session progress ───────────────────────── */

export function SessionExerciseList({
  items,
}: {
  items: Array<{ id: string; exerciseId?: string; name: string; done: number; total: number }>
}) {
  const t = useStrings(homeStrings)
  return (
    <CollapsibleList
      items={items}
      href={items.every((it) => it.exerciseId) ? (it) => routes.exercise(it.exerciseId!) : undefined}
      render={(it) => {
        const complete = it.total > 0 && it.done >= it.total
        return (
          <>
            <span className={NAME_COLUMN}>
              <span
                className={cn(
                  'line-clamp-3 text-pretty text-body [overflow-wrap:anywhere]',
                  complete ? 'text-ink-2' : 'text-ink',
                )}
              >
                <BidiText text={it.name} />
              </span>
            </span>
            <span className="ms-auto flex shrink-0 items-center gap-1.5 text-label text-ink-2">
              {complete && <CheckIcon size={18} weight="bold" className="text-ink" aria-label={t.done} />}
              <Num value={`${it.done}/${it.total}`} />
            </span>
          </>
        )
      }}
    />
  )
}

/** m:ss / h:mm:ss since `since`, ticking once a second. Not announced (it would be noisy). */
export function Elapsed({ since, className }: { since: number; className?: string }) {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(id)
  }, [])
  return <Duration seconds={Math.max(0, (now - since) / 1000)} className={className} />
}

/* ───────────────────────── Week strip ───────────────────────── */

export function WeekStrip({ days, program }: { days: WeekDay[]; program: Program | null }) {
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const titleOf = (title: string, colorIndex: number) =>
    colorIndex >= 0 && program ? p.workout(program.workouts[colorIndex].name) : title ? p.workout(title) : ''
  // v3: activity icons under the dots (one row for the whole week, so the cells stay aligned).
  const activityLabel = useActivityDayLabel()
  const stretchLabel = useStretchDayLabel()
  // 3.2: today's and later days' planned activities too (dimmed), as a planned stretch.
  const marks = days.some((d) => d.activities?.length || d.stretch || plannedActivities(d.items, !d.isToday && !d.isFuture).length)

  return (
    // No gaps: each full-width day cell is the tap target (47 px at 360), the today pill's inset separates them.
    <ol role="list" className="-mx-2 grid grid-cols-7">
      {days.map((d) => {
        const weekday = fmtDate(d.start, locale, { weekday: 'narrow' })
        const long = fmtDate(d.start, locale, { weekday: 'long', day: 'numeric', month: 'short' })
        const finished = d.dots.find((x) => !x.active)
        const acts = d.activities ?? []
        const base = d.dots.length
          ? t.daySession(long, d.dots.map((x) => titleOf(x.title, x.colorIndex)).join(', '))
          : d.isToday
            ? `${t.today}, ${long}`
            : long
        const plannedActs = plannedActivities(d.items, !d.isToday && !d.isFuture)
        const mobility = stretchLabel(d.stretch, !d.isToday && !d.isFuture)
        const anyActs = acts.length + plannedActs.length > 0
        const withActs = anyActs ? (d.dots.length ? `${base}. ${activityLabel(acts, plannedActs)}` : `${base}: ${activityLabel(acts, plannedActs)}`) : base
        const label = mobility ? `${withActs}${anyActs || d.dots.length ? '. ' : ': '}${mobility}` : withActs
        const onlyActivity = !finished && acts.length === 1 && !acts[0].live ? acts[0] : null
        const body = (
          <>
            <span className={cn('text-caption', d.isToday ? 'font-semibold text-ink' : 'text-ink-3')}>{weekday}</span>
            <Num
              value={new Date(d.start).getDate()}
              className={cn('text-label', d.isToday ? 'text-ink' : d.isFuture ? 'text-ink-3' : 'text-ink-2')}
            />
            <span className="flex h-2.5 items-center gap-1" aria-hidden>
              {d.dots.slice(0, 3).map((x) => (
                <span
                  key={x.sessionId}
                  className={cn('size-2 rounded-full', DOT[dayTone(x.colorIndex)], x.active && 'opacity-60')}
                />
              ))}
            </span>
            {marks &&
              (anyActs || mobility ? (
                <span aria-hidden className="flex items-center justify-center gap-1">
                  <ActivityMarks items={acts} planned={plannedActs} />
                  <StretchMark stretch={d.stretch} isPast={!d.isToday && !d.isFuture} />
                </span>
              ) : (
                <span aria-hidden className="h-3.5" />
              ))}
          </>
        )
        const cell = cn(
          'flex min-h-16 flex-col items-center justify-center gap-1 rounded-md py-2',
          d.isToday && 'bg-tonal',
        )
        return (
          <li key={d.start} aria-current={d.isToday ? 'date' : undefined}>
            {finished || onlyActivity ? (
              <Link
                href={finished ? routes.session(finished.sessionId) : routes.activity(onlyActivity!.id)}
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

/* ───────────────────────── Pick another workout ───────────────────────── */

export function PickWorkoutSheet({
  open,
  onOpenChange,
  program,
  current,
  rotation,
  lastDoneOf,
  defaultLabel,
  description,
  rest,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  program: Program
  /** The workout offered now (null: a rest / done day in fixed-days mode). */
  current: ProgramWorkout | null
  /** The default choice: next in the rotation, or today's planned workout (fixed days; null on a rest day). */
  rotation: ProgramWorkout | null
  lastDoneOf: (wid: string) => number | null
  /** Tag next to the default choice (default "Next in rotation"). */
  defaultLabel?: string
  description?: string
  /** Fixed days, on a rest day: a "Rest day" row that drops the pick. */
  rest?: { label: string }
}) {
  const t = useStrings(homeStrings)
  const p = useStrings(programStrings)
  const lastDone = useLastDoneLabel()

  const pick = (w: ProgramWorkout | null) => {
    select()
    setNextOverride(!w || w.id === rotation?.id ? null : { programId: program.id, workoutId: w.id, at: Date.now() })
    onOpenChange(false)
  }

  const row =
    "relative after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden"
  const button =
    'flex min-h-14 w-full select-none items-center gap-3 px-4 py-2 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press'

  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.pickTitle} description={description ?? t.pickDescription}>
      <ul role="list" className="-mx-4 flex flex-col border-y border-line">
        {program.workouts.map((w, i) => {
          const selected = w.id === current?.id
          return (
            <li key={w.id} className={row}>
              <button type="button" aria-pressed={selected} onClick={() => pick(w)} className={button}>
                <DayTag index={i} label={plateLabel(w.name, i)} />
                <span className="flex min-w-0 flex-1 flex-col">
                  <span className="flex min-w-0 items-baseline gap-2">
                    <span className="truncate text-body font-medium text-ink">{p.workout(w.name)}</span>
                    {w.id === rotation?.id && <span className="shrink-0 text-caption text-ink-2">{defaultLabel ?? t.nextInRotation}</span>}
                  </span>
                  {w.focus && <span className="truncate text-caption text-ink-2">{w.focus}</span>}
                  <span className="truncate text-caption text-ink-3">{lastDone(lastDoneOf(w.id))}</span>
                </span>
                <CheckIcon aria-hidden weight="bold" className={cn('size-5 shrink-0 text-ink', !selected && 'invisible')} />
              </button>
            </li>
          )
        })}
        {rest && (
          <li className={row}>
            <button type="button" aria-pressed={!current} onClick={() => pick(null)} className={button}>
              <span aria-hidden className="block size-7 shrink-0 rounded-sm border-[1.5px] border-dashed border-control" />
              <span className="min-w-0 flex-1 truncate text-body font-medium text-ink">{rest.label}</span>
              <CheckIcon aria-hidden weight="bold" className={cn('size-5 shrink-0 text-ink', current && 'invisible')} />
            </button>
          </li>
        )}
      </ul>
    </Sheet>
  )
}
