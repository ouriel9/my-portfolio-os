/**
 * The logged card (V3-WORKOUT-UX §3.1, §3.6, §3.8): the set just logged stays on screen for the whole
 * rest (and in GO after a 0 s transition), so it can be corrected without leaving the screen.
 *
 *   ✓ סט 2 נרשם · 80 ק״ג × [−] 8 [+]
 *
 * The reps (or a hold's seconds) step inline (56 px buttons); tapping the load opens the keypad for
 * THAT set (SET_WEIGHT). A record gives it the `--pr` border and "שיא חדש · …"; beating last time
 * adds one line. A loaded set logged without a load reads "משקל לסט 2?" with a + that opens the keypad.
 */
import type { ReactNode } from 'react'
import type { LogType } from '@/core/types'
import { formatWeight } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { select } from '@/native/haptics'
import { tpl } from '@/features/workout/tpl'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { CheckIcon, MinusIcon, PlusIcon, TrophyIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { uiStrings } from '@/ui/strings'
import { useAutoRepeat } from '@/ui/useAutoRepeat'
import { useUnitLabel, useUnits } from '@/ui/units'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'
import { Load } from './Load'

export interface LoggedCardProps {
  logType: LogType
  perHand: boolean
  number: number
  warmup: boolean
  values: FocusValues
  /** The logged set's exercise, named when the screen already shows the next one. */
  exerciseName?: string
  pr: boolean
  /** "חזרה אחת יותר מהפעם הקודמת" and the like (§3.6), when it beats last time. */
  moment?: ReactNode
  narrow: boolean
  onReps: (reps: number) => void
  onDuration: (sec: number) => void
  /** Opens the keypad for this set's load. */
  onWeight: () => void
}

export function LoggedCard({ logType, perHand, number, warmup, values, exerciseName, pr, moment, narrow, onReps, onDuration, onWeight }: LoggedCardProps) {
  const t = useStrings(focusStrings)
  const timed = logType === 'duration'
  const kg = values.weightKg
  const unknownWeight = logType === 'weight_reps' && kg == null
  const showLoad = logType !== 'duration' || (kg != null && kg !== 0)
  // 360 px: "✓ סט 2" (the wireframe drops "נרשם" so the stepper keeps its 56 px buttons).
  // REST · next exercise: the card names the OLD exercise on its own line, so the name is readable
  // and the stepper keeps its width.
  const other = exerciseName ? tpl(t.loggedCardOther, { name: <span className="min-w-0 truncate">{exerciseName}</span>, n: <Num value={number} /> }) : null
  const title = narrow
      ? warmup
        ? t.warmupShort(number)
        : t.setShort(number)
      : tpl(warmup ? t.loggedCardWarmup : t.loggedCard, { n: <Num value={number} /> })
  // "משקל לסט 2?" already names the set: no title beside it, so the row keeps the stepper whole.
  const showTitle = !other && !unknownWeight
  return (
    <section
      data-logged-card=""
      data-pr={pr || undefined}
      aria-label={t.sayLogged(number)}
      className={cn(
        'flex w-full shrink-0 flex-col justify-center gap-1 rounded-lg bg-surface py-1.5 light:border light:border-line',
        narrow ? 'min-h-14 px-2' : 'min-h-16 px-3',
        pr && 'border-2 border-pr light:border-2 light:border-pr',
      )}
    >
      {(pr || moment) && (
        <p className={cn('flex items-center gap-1.5 text-[15px] leading-tight font-semibold', pr ? 'text-pr' : 'text-success')}>
          {pr && <TrophyIcon aria-hidden size={16} weight="fill" className="shrink-0 motion-safe:animate-[focus-pop_360ms_ease-out]" />}
          {pr ? tpl(t.record, { value: <Load values={values} logType={logType} perHand={perHand} /> }) : moment}
        </p>
      )}
      {other && (
        <p className="flex min-w-0 items-center gap-2 pt-1 text-[16px] leading-tight font-medium text-ink-2">
          <CheckIcon aria-hidden size={20} weight="bold" className="shrink-0 text-success" />
          <span className="flex min-w-0 items-center gap-1 whitespace-nowrap">{other}</span>
        </p>
      )}
      <div className={cn('flex min-w-0 items-center', narrow ? 'gap-1.5' : 'gap-2')}>
        {!other && <CheckIcon aria-hidden size={20} weight="bold" className="shrink-0 text-success" />}
        {showTitle && (
          <>
            {/* One inline run (not a flex row: its gap would split "סט 2 נרשם" into spaced pieces). */}
            <span className="min-w-0 shrink truncate text-[16px] leading-tight font-medium text-ink-2">{title}</span>
            {!narrow && (
              <span aria-hidden className="shrink-0 text-ink-3">
                ·
              </span>
            )}
          </>
        )}
        {showLoad && (
          <>
            {/* The load may wrap onto a second line ("12.5 ק״ג / לכל יד", "משקל / לסט 2?") but never
                pushes the stepper past the card's edge (360 px, a long unit, English). */}
            <button
              type="button"
              onClick={onWeight}
              aria-label={unknownWeight ? undefined : t.loggedWeightA11y}
              data-logged-weight=""
              className={cn(
                'press inline-flex min-h-12 min-w-0 shrink items-center gap-1 rounded-md py-0.5 text-start leading-tight font-semibold active:bg-press',
                narrow ? 'px-1 text-[17px]' : 'px-2 text-[18px]',
                unknownWeight ? 'border-2 border-dashed border-ink/50 text-ink' : 'text-ink underline decoration-ink-3 decoration-1 underline-offset-4',
              )}
            >
              {unknownWeight ? (
                <>
                  <PlusIcon aria-hidden size={18} weight="bold" className="shrink-0" />
                  <span className="min-w-0">{tpl(t.weightUnknown, { n: <Num value={number} /> })}</span>
                </>
              ) : (
                <Load values={values} logType={logType === 'duration' ? 'weight_reps' : logType} perHand={perHand} showReps={false} className="min-w-0 whitespace-normal!" />
              )}
            </button>
            {!unknownWeight && (
              <span aria-hidden className="shrink-0 text-[18px] text-ink-3">
                ×
              </span>
            )}
          </>
        )}
        <span className="ms-auto shrink-0">
          {timed ? (
            <InlineStepper
              label={t.hold}
              value={values.durationSec ?? 0}
              step={5}
              max={3600}
              format={(v) => formatClock(v)}
              onChange={onDuration}
              narrow={narrow}
            />
          ) : (
            <InlineStepper label={t.reps} value={values.reps ?? 0} step={1} max={200} onChange={onReps} narrow={narrow} />
          )}
        </span>
      </div>
    </section>
  )
}

/** [−] n [+] in reading order, 56 px wide buttons (48 tall at 360), press-and-hold repeats, a selection haptic per step. */
function InlineStepper({
  label,
  value,
  step,
  max,
  format,
  onChange,
  narrow,
}: {
  label: string
  value: number
  step: number
  max: number
  format?: (v: number) => string
  onChange: (v: number) => void
  narrow: boolean
}) {
  const u = useStrings(uiStrings)
  const ref = { current: value }
  const change = (d: number) => {
    const next = Math.min(max, Math.max(0, ref.current + d))
    if (next === ref.current) return
    select()
    ref.current = next
    onChange(next)
  }
  const dec = useAutoRepeat(() => change(-step), { disabled: value <= 0 })
  const inc = useAutoRepeat(() => change(step), { disabled: value >= max })
  const btn = cn('press grid w-14 shrink-0 place-items-center rounded-md bg-tonal text-ink active:bg-press disabled:opacity-40 [&_svg]:size-6', narrow ? 'h-12' : 'h-14')
  const text = format ? format(value) : String(value)
  return (
    <span role="group" aria-label={label} className="flex items-center gap-1">
      <button type="button" aria-label={`${u.decrease} ${label}`} disabled={value <= 0} className={btn} {...dec}>
        <MinusIcon weight="bold" />
      </button>
      <span
        role="spinbutton"
        tabIndex={0}
        aria-label={label}
        aria-valuenow={value}
        aria-valuemin={0}
        aria-valuemax={max}
        aria-valuetext={text}
        data-logged-value=""
        onKeyDown={(e) => {
          const k = e.key === 'ArrowUp' ? step : e.key === 'ArrowDown' ? -step : 0
          if (!k) return
          e.preventDefault()
          change(k)
        }}
        className="min-w-[2ch] text-center text-[26px] leading-none font-bold text-ink"
      >
        <Num value={text} />
      </span>
      <button type="button" aria-label={`${u.increase} ${label}`} disabled={value >= max} className={btn} {...inc}>
        <PlusIcon weight="bold" />
      </button>
    </span>
  )
}

/** The weight shown in a plain string ("72.5 kg"): for sheet titles. */
export function useKgText() {
  const units = useUnits()
  const unit = useUnitLabel()
  const c = useStrings(common)
  return (kg: number, perHand?: boolean) => `${formatWeight(kg, units)} ${unit}${perHand ? ` ${c.perHand}` : ''}`
}
