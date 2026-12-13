/**
 * One set in the grid: SET | PREVIOUS | KG | REPS | ✓ (mirrors in RTL, numbers stay LTR islands).
 * Empty cells show the ghost (suggestion / last time) in ink-3; ✓ on an empty row commits the ghost.
 * Swipe toward the inline-start edge to delete (the set sheet offers the same without a gesture).
 *
 * Large text (the exercise block is a size container): when the block is narrower than 22 rem
 * the PREVIOUS column would be squeezed to nothing, so it moves to a second line under KG and
 * REPS ("Previous 70 × 10") and the row keeps four columns.
 */
import { memo, type ReactNode } from 'react'
import type { PRKind } from '@/core/stats'
import { loadRepsText } from '@/core/setText'
import type { LogType, WorkoutSet } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { CheckIcon, StopCircleIcon, TimerIcon, TrashIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { PRMark } from '@/ui/PRMark'
import { SetKindBadge } from '@/ui/SetKindBadge'
import { uiStrings } from '@/ui/strings'
import { useUnitLabel } from '@/ui/units'
import { useWorkout, type PadField } from '../context'
import { useNow } from '../hooks'
import type { Values } from '../logic'
import { workoutStrings } from '../strings'
import { useSwipeAction } from '../useSwipeAction'

/**
 * Shared with the column header so both line up. Fixed columns may shrink (px minimums) and
 * PREVIOUS takes the rest; below 22 rem (large text) the grid drops to four columns.
 * Hit areas are 8 px apart (gap-2).
 */
export const GRID =
  'grid grid-cols-[minmax(32px,2.25rem)_minmax(0,1fr)_minmax(56px,4.25rem)_minmax(44px,3.5rem)_minmax(48px,3.5rem)] items-center gap-2 ' +
  '@max-[22rem]:grid-cols-[minmax(28px,2rem)_minmax(0,1fr)_minmax(0,1fr)_minmax(48px,56px)] @max-[22rem]:gap-x-[8px]'

/** Narrow-block (large text) visibility helpers, paired with GRID. */
export const WIDE_ONLY = '@max-[22rem]:hidden'
export const NARROW_ONLY = 'hidden @max-[22rem]:flex'

export interface SetRowProps {
  set: WorkoutSet
  ghost: Values | undefined
  previous: WorkoutSet | undefined
  number: number
  logType: LogType
  /** Dumbbell exercises log the weight of one dumbbell. */
  perHand?: boolean
  prKinds: PRKind[] | undefined
}

export const SetRow = memo(function SetRow({ set, ghost, previous, number, logType, perHand, prKinds }: SetRowProps) {
  const t = useStrings(workoutStrings)
  const ui = useStrings(uiStrings)
  const c = useStrings(common)
  const unit = useUnitLabel()
  const { units, rtl, pad, nextUpId, freshPrId, showRpe, stopwatch, actions } = useWorkout()
  const swipe = useSwipeAction(() => actions.deleteSet(set.id), rtl)
  const activeField: PadField | null = pad?.setId === set.id ? pad.field : null
  const bw = logType === 'bodyweight_reps'
  const duration = logType === 'duration'
  const running = stopwatch?.setId === set.id ? stopwatch.startedAt : null
  const isPR = !!prKinds?.length && set.done
  // The mark sits under the cell that set the record: reps for a rep record, the load otherwise.
  const repPR = isPR && prKinds!.every((k) => k === 'reps')
  const loadPR = isPR && !repPR
  const done = set.done
  const ref = set.kind === 'warmup' ? t.warmupLabel(number) : t.setLabel(number)

  const weight = set.weightKg ?? ghost?.weightKg ?? null
  const weightGhost = set.weightKg == null
  const reps = set.reps ?? ghost?.reps ?? null
  const repsGhost = set.reps == null
  const secs = set.durationSec ?? ghost?.durationSec ?? null
  const secsGhost = set.durationSec == null

  const fmtW = (kg: number) => formatWeight(Math.abs(kg), units)
  const bwOnly = bw && weight === 0
  const weightText =
    weight == null ? null : bwOnly ? t.bwShort : bw ? (weight < 0 ? `−${fmtW(weight)}` : `+${fmtW(weight)}`) : fmtW(weight)

  // Accessible names carry the value (visible text is part of the name, WCAG 2.5.3) and say
  // whether it is a suggestion (ghost) or what was entered.
  const spoken = (value: string | null, ghost: boolean) =>
    value == null ? t.cellEmpty : ghost ? `${t.suggested} ${value}` : value
  const prSpoken = isPR ? `, ${ui.prLong}` : ''
  const weightSpoken = spoken(
    weight == null
      ? null
      : bwOnly
        ? t.bodyweightOnly
        : `${weightText} ${unit}${perHand ? ` ${t.perHand}` : ''}${bw && weight < 0 ? ` ${t.assist}` : ''}`,
    weightGhost,
  )
  const prevSpoken = previous ? prevSpokenText(previous, logType, fmtW, perHand ? `${unit} ${t.perHand}` : unit, t, c.sec) : null
  const prWord = isPR ? <span className="font-bold text-pr">{ui.pr}</span> : null

  const prevValue = previous ? <PrevValue p={previous} logType={logType} fmtW={fmtW} repUnit={t.repUnit} /> : null

  return (
    <div data-set-id={set.id} className="relative overflow-hidden">
      {/* Revealed on the trailing side while swiping. */}
      <div aria-hidden className="absolute inset-0 flex items-center justify-end gap-2 bg-sunk px-6 text-danger">
        <TrashIcon size={22} />
        <span className="text-label">{t.swipeDelete}</span>
      </div>
      <div
        {...swipe.handlers}
        style={{ transform: swipe.offset ? `translateX(${swipe.offset}px)` : undefined }}
        className={cn(
          GRID,
          'relative touch-pan-y px-4 py-1',
          !swipe.dragging && 'transition-[transform,background-color] duration-moderate ease-spring',
          done ? 'bg-surface' : 'bg-bg',
        )}
      >
        {/* SET */}
        <button
          type="button"
          onClick={() => actions.openSetSheet(set.id)}
          className="press hit-44 flex h-14 min-w-0 flex-col items-center justify-center rounded-md"
          aria-label={t.setTypeOf(ref)}
        >
          <SetKindBadge kind={set.kind} number={number} done={done} />
          {showRpe && set.rpe != null && (
            <span className="text-caption leading-4 text-ink-2">
              <Num value={`@${set.rpe}`} />
            </span>
          )}
        </button>

        {/* PREVIOUS (column; last session's values only) */}
        <button
          type="button"
          disabled={!previous}
          onClick={() => actions.copyPrevious(set.id)}
          aria-label={prevSpoken ? `${t.copyPrevious}: ${prevSpoken}` : t.noPrevious}
          className={cn(
            'press flex h-14 min-w-0 items-center justify-center overflow-hidden rounded-md text-label font-medium text-ink-3 disabled:opacity-100',
            WIDE_ONLY,
          )}
        >
          {prevValue ?? <span aria-hidden>–</span>}
        </button>

        {/* KG / +KG / SEC */}
        {duration ? (
          <Cell
            field="duration"
            label={`${t.timeOf(ref)}: ${running != null ? t.stopwatchRunning : spoken(secs == null ? null : `${secs} ${c.sec}`, secsGhost)}${prSpoken}`}
            active={activeField === 'duration' || running != null}
            done={done}
            ghost={secsGhost && running == null}
            onClick={() => actions.openPad(set.id, 'duration')}
            sub={prWord}
          >
            {running != null ? (
              <LiveSeconds since={running} />
            ) : isPR ? (
              <PRMark hideLabel animate={freshPrId === set.id}>
                <Num value={secs} />
              </PRMark>
            ) : (
              <Num value={secs} />
            )}
          </Cell>
        ) : (
          <Cell
            field="weight"
            label={`${t.weightOf(ref)}: ${weightSpoken}${loadPR ? prSpoken : ''}`}
            active={activeField === 'weight'}
            done={done}
            ghost={weightGhost}
            onClick={() => actions.openPad(set.id, 'weight')}
            sub={
              bw && weight != null && weight < 0 ? (
                <>
                  {t.assist}
                  {loadPR && <> {prWord}</>}
                </>
              ) : loadPR ? (
                prWord
              ) : null
            }
          >
            {bwOnly ? (
              // A word, not a number: "גוף" / "BW" (never "מ״ג", which reads as milligram).
              <span>{t.bwShort}</span>
            ) : loadPR ? (
              <PRMark hideLabel animate={freshPrId === set.id}>
                <Num value={weightText} />
              </PRMark>
            ) : (
              <Num value={weightText} />
            )}
          </Cell>
        )}

        {/* REPS / stopwatch */}
        {duration ? (
          <button
            type="button"
            onClick={() => actions.toggleStopwatch(set.id)}
            aria-label={running != null ? t.stopwatchStop : t.stopwatchStart}
            aria-pressed={running != null}
            disabled={done}
            className={cn(
              'press grid h-14 min-w-0 place-items-center rounded-md disabled:opacity-40',
              running != null ? 'bg-primary text-on-primary' : 'bg-tonal text-ink',
            )}
          >
            {running != null ? <StopCircleIcon size={26} weight="fill" /> : <TimerIcon size={24} />}
          </button>
        ) : (
          <Cell
            field="reps"
            label={`${t.repsOf(ref)}: ${spoken(reps == null ? null : String(reps), repsGhost)}${repPR ? prSpoken : ''}`}
            active={activeField === 'reps'}
            done={done}
            ghost={repsGhost}
            onClick={() => actions.openPad(set.id, 'reps')}
            sub={repPR ? prWord : null}
          >
            {repPR ? (
              <PRMark hideLabel animate={freshPrId === set.id}>
                <Num value={reps} />
              </PRMark>
            ) : (
              <Num value={reps} />
            )}
          </Cell>
        )}

        {/* ✓ */}
        <button
          type="button"
          aria-pressed={done}
          aria-label={done ? t.markUndone(ref) : t.markDone(ref)}
          onClick={() => actions.toggle(set.id)}
          className={cn(
            'press grid h-14 w-full min-w-0 place-items-center rounded-md border-2',
            done
              ? 'border-primary bg-primary text-on-primary'
              : nextUpId === set.id
                ? 'border-ink text-ink'
                : 'border-control text-ink-3',
          )}
        >
          <CheckIcon size={28} weight="bold" />
        </button>

        {/* PREVIOUS (second line, narrow blocks only) */}
        {previous && (
          <button
            type="button"
            onClick={() => actions.copyPrevious(set.id)}
            aria-label={`${t.copyPrevious}: ${prevSpoken}`}
            className={cn(
              'press col-span-2 col-start-2 min-h-[44px] min-w-0 items-center justify-center gap-2 rounded-md text-caption text-ink-3',
              NARROW_ONLY,
            )}
          >
            <span aria-hidden>{t.colPrevious}</span>
            <span className="min-w-0 font-medium">{prevValue}</span>
          </button>
        )}
      </div>
    </div>
  )
})

/**
 * Last time's values, written the one way the app writes a set (core/setText): weight first,
 * "80 × 9", as one LTR formula in both languages (History and the exercise page read the same).
 * Weight and reps sit on either side of a centred "×", so the "×" lines up from row to row.
 * Bodyweight sets with no added load read just the reps ("12 reps" / "12 חזרות"), weighted
 * ones "+5 × 8", assisted ones "−15 × 8".
 */
function PrevValue({
  p,
  logType,
  fmtW,
  repUnit,
}: {
  p: WorkoutSet
  logType: LogType
  fmtW: (kg: number) => string
  repUnit: (n: number) => string
}) {
  if (logType === 'duration') return <Num value={formatClock(p.durationSec ?? 0)} />
  const w = p.weightKg ?? 0
  if (logType === 'bodyweight_reps' && w === 0) return <Num value={p.reps ?? 0} unit={repUnit(p.reps ?? 0)} />
  const [load, reps] = loadRepsText(w, p.reps, fmtW, logType === 'bodyweight_reps').split(' × ')
  return (
    <bdi dir="ltr" className="grid w-full grid-cols-[minmax(max-content,1fr)_auto_minmax(max-content,1fr)] items-baseline gap-x-1">
      <span className="text-end">
        <Num value={load} />
      </span>
      <span aria-hidden>×</span>
      <span className="text-start">
        <Num value={reps} />
      </span>
    </bdi>
  )
}

function prevSpokenText(
  p: WorkoutSet,
  logType: LogType,
  fmtW: (kg: number) => string,
  unit: string,
  t: { bodyweightOnly: string; repUnit: (n: number) => string },
  sec: string,
): string {
  if (logType === 'duration') return `${p.durationSec ?? 0} ${sec}`
  const w = p.weightKg ?? 0
  const reps = `${p.reps ?? 0} ${t.repUnit(p.reps ?? 0)}`
  if (logType === 'bodyweight_reps') {
    if (w === 0) return `${t.bodyweightOnly}, ${reps}`
    return `${w < 0 ? '−' : '+'}${fmtW(w)} ${unit} × ${reps}`
  }
  return `${fmtW(w)} ${unit} × ${reps}`
}

/**
 * A value cell. The cell being edited (`active`) has the focus-coloured border and a light fill
 * of the same colour, so it never looks like the keyboard focus ring (a 2 px ring outside the
 * cell, with a gap) when typing with a hardware keyboard.
 */
function Cell({
  children,
  field,
  label,
  active,
  done,
  ghost,
  sub,
  onClick,
}: {
  children: ReactNode
  field: PadField
  label: string
  active: boolean
  done: boolean
  ghost: boolean
  sub?: ReactNode
  onClick: () => void
}) {
  return (
    <button
      type="button"
      aria-label={label}
      data-field={field}
      data-active={active || undefined}
      onClick={onClick}
      className={cn(
        'press flex h-14 min-w-0 flex-col items-center justify-center rounded-md border-2',
        active ? 'border-focus bg-focus/15' : cn('border-transparent', done ? 'bg-transparent' : 'bg-surface'),
      )}
    >
      <span
        className={cn(
          // Narrow block (large text): the value scales with the block width instead of the text size.
          'max-w-full truncate text-screen-title font-bold leading-none num-condensed @max-[22rem]:text-[min(1.25rem,8cqw)] @max-[22rem]:leading-none',
          ghost ? 'text-ink-3' : 'text-ink',
        )}
      >
        {children}
      </span>
      {sub && <span className="mt-0.5 max-w-full truncate text-caption leading-none text-ink-2">{sub}</span>}
    </button>
  )
}

function LiveSeconds({ since }: { since: number }) {
  const now = useNow(250)
  return <Num value={Math.max(0, Math.floor((now - since) / 1000))} />
}
