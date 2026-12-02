/**
 * One set in the grid: SET | PREVIOUS | KG | REPS | ✓ (mirrors in RTL, numbers stay LTR islands).
 * Empty cells show the ghost (suggestion / last time) in ink-3; ✓ on an empty row commits the ghost.
 * Swipe toward the inline-start edge to delete (the set sheet offers the same without a gesture).
 */
import { memo } from 'react'
import type { PRKind } from '@/core/stats'
import type { LogType, WorkoutSet } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { CheckIcon, StopCircleIcon, TimerIcon, TrashIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { PRMark } from '@/ui/PRMark'
import { SetKindBadge } from '@/ui/SetKindBadge'
import { useWorkout, type PadField } from '../context'
import { useNow } from '../hooks'
import type { Values } from '../logic'
import { workoutStrings } from '../strings'
import { useSwipeAction } from '../useSwipeAction'

/** Shared with the column header so both line up. */
// Fixed columns may shrink (px minimums) so 200 % text never scrolls sideways; PREVIOUS gives way first.
export const GRID =
  'grid grid-cols-[minmax(32px,2.5rem)_minmax(0,1fr)_minmax(56px,4.75rem)_minmax(44px,4rem)_minmax(48px,3.5rem)] items-center gap-1.5'

export interface SetRowProps {
  set: WorkoutSet
  ghost: Values | undefined
  previous: WorkoutSet | undefined
  number: number
  logType: LogType
  prKinds: PRKind[] | undefined
}

export const SetRow = memo(function SetRow({ set, ghost, previous, number, logType, prKinds }: SetRowProps) {
  const t = useStrings(workoutStrings)
  const { units, rtl, pad, nextUpId, freshPrId, showRpe, stopwatch, actions } = useWorkout()
  const swipe = useSwipeAction(() => actions.deleteSet(set.id), rtl)
  const activeField: PadField | null = pad?.setId === set.id ? pad.field : null
  const bw = logType === 'bodyweight_reps'
  const duration = logType === 'duration'
  const running = stopwatch?.setId === set.id ? stopwatch.startedAt : null
  const isPR = !!prKinds?.length && set.done
  const done = set.done
  const ref = set.kind === 'warmup' ? t.warmupLabel(number) : t.setLabel(number)

  const weight = set.weightKg ?? ghost?.weightKg ?? null
  const weightGhost = set.weightKg == null
  const reps = set.reps ?? ghost?.reps ?? null
  const repsGhost = set.reps == null
  const secs = set.durationSec ?? ghost?.durationSec ?? null
  const secsGhost = set.durationSec == null

  const fmtW = (kg: number) => formatWeight(Math.abs(kg), units)
  const weightText =
    weight == null || (bw && weight === 0) ? null : bw ? (weight < 0 ? fmtW(weight) : `+${fmtW(weight)}`) : fmtW(weight)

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
          className="press hit-44 flex h-14 flex-col items-center justify-center rounded-md"
          aria-label={t.setTypeOf(ref)}
        >
          <SetKindBadge kind={set.kind} number={number} done={done} />
          {showRpe && set.rpe != null && (
            <span className="text-caption leading-4 text-ink-2">
              <Num value={`@${set.rpe}`} />
            </span>
          )}
        </button>

        {/* PREVIOUS */}
        <button
          type="button"
          disabled={!previous}
          onClick={() => actions.copyPrevious(set.id)}
          aria-label={previous ? `${t.copyPrevious}: ${prevText(previous, logType, fmtW)}` : t.noPrevious}
          className="press flex h-14 min-w-0 flex-col items-center justify-center rounded-md text-label text-ink-3 disabled:opacity-100"
        >
          {isPR && <PRMark className="mb-0.5" />}
          <span className="max-w-full truncate font-medium">
            {previous ? <Num value={prevText(previous, logType, fmtW)} /> : <span aria-hidden>–</span>}
          </span>
        </button>

        {/* KG / +KG / SEC */}
        {duration ? (
          <Cell
            label={t.timeOf(ref)}
            active={activeField === 'duration' || running != null}
            done={done}
            ghost={secsGhost && running == null}
            onClick={() => actions.openPad(set.id, 'duration')}
          >
            {running != null ? <LiveSeconds since={running} /> : <Num value={secs} />}
          </Cell>
        ) : (
          <Cell
            label={t.weightOf(ref)}
            active={activeField === 'weight'}
            done={done}
            ghost={weightGhost}
            onClick={() => actions.openPad(set.id, 'weight')}
            sub={bw && weight != null && weight < 0 ? t.assist : undefined}
          >
            {isPR ? (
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
              'press grid h-14 place-items-center rounded-md disabled:opacity-40',
              running != null ? 'bg-primary text-on-primary' : 'bg-tonal text-ink',
            )}
          >
            {running != null ? <StopCircleIcon size={26} weight="fill" /> : <TimerIcon size={24} />}
          </button>
        ) : (
          <Cell
            label={t.repsOf(ref)}
            active={activeField === 'reps'}
            done={done}
            ghost={repsGhost}
            onClick={() => actions.openPad(set.id, 'reps')}
          >
            <Num value={reps} />
          </Cell>
        )}

        {/* ✓ */}
        <button
          type="button"
          aria-pressed={done}
          aria-label={done ? t.markUndone(ref) : t.markDone(ref)}
          onClick={() => actions.toggle(set.id)}
          className={cn(
            'press grid h-14 w-full place-items-center rounded-md border-2',
            done
              ? 'border-primary bg-primary text-on-primary'
              : nextUpId === set.id
                ? 'border-ink text-ink'
                : 'border-control text-ink-3',
          )}
        >
          <CheckIcon size={28} weight="bold" />
        </button>
      </div>
    </div>
  )
})

function prevText(p: WorkoutSet, logType: LogType, fmtW: (kg: number) => string): string {
  if (logType === 'duration') return formatClock(p.durationSec ?? 0)
  const w = p.weightKg ?? 0
  if (logType === 'bodyweight_reps') {
    if (w === 0) return `× ${p.reps ?? 0}`
    return `${w < 0 ? '−' : '+'}${fmtW(w)} × ${p.reps ?? 0}`
  }
  return `${fmtW(w)} × ${p.reps ?? 0}`
}

function Cell({
  children,
  label,
  active,
  done,
  ghost,
  sub,
  onClick,
}: {
  children: React.ReactNode
  label: string
  active: boolean
  done: boolean
  ghost: boolean
  sub?: string
  onClick: () => void
}) {
  return (
    <button
      type="button"
      aria-label={label}
      data-active={active || undefined}
      onClick={onClick}
      className={cn(
        'press flex h-14 min-w-0 flex-col items-center justify-center rounded-md border-2',
        active ? 'border-focus' : 'border-transparent',
        done ? 'bg-transparent' : 'bg-surface',
      )}
    >
      <span
        className={cn(
          'max-w-full truncate text-screen-title font-bold leading-none num-condensed',
          ghost ? 'text-ink-3' : 'text-ink',
        )}
      >
        {children}
      </span>
      {sub && <span className="mt-0.5 text-caption leading-none text-ink-2">{sub}</span>}
    </button>
  )
}

function LiveSeconds({ since }: { since: number }) {
  const now = useNow(250)
  return <Num value={Math.max(0, Math.floor((now - since) / 1000))} />
}
