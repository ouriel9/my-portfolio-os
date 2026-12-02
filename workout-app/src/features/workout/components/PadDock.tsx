/**
 * The NumberPad docked at the bottom of the workout screen (stacked above the
 * rest dock when a rest is running). Edits one cell at a time; every key is
 * written to the DB immediately. The draft starts as the ghost so ± steps from
 * what the lifter sees, while the first digit replaces it (NumberPad editKey).
 *
 * Screen readers hear the value as it is typed (polite live readout). At large text the
 * dock is capped below the screen height with its header pinned, the keys shrink with the
 * viewport, the header shows the value being typed, and the rest countdown folds into the
 * header (the page hides the rest dock meanwhile), so nothing the lifter needs is off-screen.
 */
import { useState } from 'react'
import { useOverlay } from '@/app/overlays'
import { updateSet } from '@/core/repo'
import type { ExerciseDef, Units, WorkoutSet } from '@/core/types'
import { formatWeight, fromDisplay, parseDecimal, stepFor } from '@/core/units'
import { useLargeText, useRestClock } from '@/features/timer/api'
import { useStrings } from '@/i18n'
import { formatClock } from '@/ui/Duration'
import { CalculatorIcon, TimerIcon, XIcon } from '@/ui/icons'
import { IconButton } from '@/ui/IconButton'
import { m, spring } from '@/ui/motion'
import { NumberPad } from '@/ui/NumberPad'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { useUnitLabel } from '@/ui/units'
import type { PadField } from '../context'
import type { Values } from '../logic'
import { workoutStrings } from '../strings'
import { tpl } from '../tpl'

const BARBELLS: ExerciseDef['equipment'][] = ['barbell', 'ez-bar', 'smith']
/**
 * Large text: header buttons stay at the 44 px touch minimum instead of growing with the text
 * (important: IconButton's own size-11 would otherwise win on source order).
 */
const SMALL_ICON_BUTTON = 'size-[44px]! [&_svg]:size-6!'

export interface PadDockProps {
  set: WorkoutSet
  field: PadField
  ex: ExerciseDef
  exerciseName: string
  number: number
  ghost: Values | undefined
  incrementKg: number
  units: Units
  /** Move to the next field/set; null on the very last field (shows "Done"). */
  onNext: (() => void) | null
  onClose: () => void
  onPlates: (targetKg: number | null) => void
  /** Pause hardware-keyboard capture while another layer (plates sheet) is on top. */
  captureKeyboard: boolean
}

function initialDraft(set: WorkoutSet, field: PadField, ghost: Values | undefined, units: Units): string {
  if (field === 'weight') {
    const kg = set.weightKg ?? ghost?.weightKg ?? null
    return kg == null || kg === 0 ? '' : formatWeight(Math.abs(kg), units)
  }
  if (field === 'reps') {
    const r = set.reps ?? ghost?.reps ?? null
    return r == null ? '' : String(r)
  }
  const d = set.durationSec ?? ghost?.durationSec ?? null
  return d == null ? '' : String(d)
}

export function PadDock(props: PadDockProps) {
  const { set, field, ex, exerciseName, number, ghost, incrementKg, units, onNext, onClose, onPlates, captureKeyboard } = props
  const t = useStrings(workoutStrings)
  const unit = useUnitLabel()
  const compact = useLargeText()
  const key = `${set.id}:${field}`
  const bw = ex.logType === 'bodyweight_reps'

  // Reset the draft whenever the target cell changes (derived-state pattern).
  const [draftKey, setDraftKey] = useState(key)
  const [draft, setDraft] = useState(() => initialDraft(set, field, ghost, units))
  const [assist, setAssist] = useState(() => (set.weightKg ?? ghost?.weightKg ?? 0) < 0)
  if (draftKey !== key) {
    setDraftKey(key)
    setDraft(initialDraft(set, field, ghost, units))
    setAssist((set.weightKg ?? ghost?.weightKg ?? 0) < 0)
  }

  useOverlay(true, onClose)

  const persistWeight = (str: string, negative: boolean) => {
    const v = parseDecimal(str)
    const kg = v == null ? null : Number((fromDisplay(v, units) * (negative ? -1 : 1)).toFixed(4))
    void updateSet(set.id, { weightKg: kg })
  }

  const change = (str: string) => {
    setDraft(str)
    if (field === 'weight') persistWeight(str, bw && assist)
    else if (field === 'reps') {
      const v = parseDecimal(str)
      void updateSet(set.id, { reps: v == null ? null : Math.round(v) })
    } else {
      const v = parseDecimal(str)
      void updateSet(set.id, { durationSec: v == null ? null : Math.round(v) })
    }
  }

  const setMode = (negative: boolean) => {
    if (negative === assist) return
    setAssist(negative)
    if (draft !== '') persistWeight(draft, negative)
  }

  const fieldLabel =
    field === 'weight'
      ? bw
        ? assist
          ? t.padAssisted
          : t.padAdded
        : ex.perHand
          ? t.padWeightPerHand
          : t.padWeight
      : field === 'reps'
        ? t.padReps
        : t.padTime
  const valueUnit = field === 'weight' ? unit : field === 'duration' ? t.colTime : undefined
  const signedDraft = draft && field === 'weight' && bw ? `${assist ? '−' : '+'}${draft}` : draft
  const readout = `${fieldLabel}: ${signedDraft ? `${signedDraft}${valueUnit ? ` ${valueUnit}` : ''}` : t.cellEmpty}`
  const step = field === 'weight' ? stepFor(units, incrementKg) : field === 'reps' ? 1 : 5
  const showPlates = field === 'weight' && BARBELLS.includes(ex.equipment)

  return (
    <m.div
      role="region"
      aria-label={`${exerciseName}, ${fieldLabel}`}
      initial={{ y: '100%' }}
      animate={{ y: 0 }}
      transition={spring.moderate}
      className="fixed inset-x-0 z-timer flex max-h-[calc(100dvh-var(--rest-dock-h,0px)-var(--safe-top)-8rem)] flex-col border-t border-line bg-raised shadow-overlay light:border-t-0"
      style={{ bottom: 'var(--rest-dock-h, 0px)' }}
    >
      <span className="sr-only" aria-live="polite">
        {readout}
      </span>
      <div className="mx-auto flex min-h-0 w-full max-w-xl flex-col px-2 pb-[calc(0.5rem+var(--safe-bottom))]">
        <div className="flex min-h-12 shrink-0 items-center gap-2 ps-2">
          {compact ? (
            // Large text: the edited cell may be scrolled away, so the value being typed is shown
            // here; the set number and the folded rest countdown go on a caption line.
            <div className="min-w-0 flex-1">
              <p className="truncate text-label text-ink">
                {fieldLabel} <Num value={signedDraft || null} className="font-bold" />
              </p>
              <p className="flex min-w-0 items-center gap-2 text-caption text-ink-2">
                <span className="truncate">{tpl(t.setLabelTpl, { n: <Num value={number} /> })}</span>
                <MiniRest />
              </p>
            </div>
          ) : (
            <p className="min-w-0 flex-1 truncate text-label text-ink">
              {tpl(t.padContext, { n: <Num value={number} />, field: fieldLabel })}
              <span className="font-normal text-ink-2"> · {exerciseName}</span>
            </p>
          )}
          {field === 'weight' && bw && (
            <SegmentedControl
              label={t.loadMode}
              block={false}
              value={assist ? 'assist' : 'added'}
              onValueChange={(v) => setMode(v === 'assist')}
              options={[
                { value: 'added', label: `+ ${t.padAdded}` },
                { value: 'assist', label: `− ${t.padAssisted}` },
              ]}
            />
          )}
          {showPlates && (
            <IconButton
              label={t.plates}
              icon={<CalculatorIcon />}
              className={compact ? SMALL_ICON_BUTTON : undefined}
              onClick={() => {
                const v = parseDecimal(draft)
                onPlates(v == null ? null : fromDisplay(v, units))
              }}
            />
          )}
          <IconButton
            label={t.padClose}
            icon={<XIcon />}
            onClick={onClose}
            className={compact ? SMALL_ICON_BUTTON : undefined}
          />
        </div>
        <NumberPad
          // Keys follow the viewport height (56 px on normal phones, shorter at large text) so the
          // dock never grows taller than the screen.
          className="min-h-0 shrink overflow-y-auto auto-rows-[min(3.5rem,max(44px,9dvh))] [&>*]:h-auto"
          value={draft}
          onValueChange={change}
          editKey={key}
          step={step}
          allowDecimal={field === 'weight'}
          maxDecimals={field === 'weight' ? 2 : 0}
          maxIntegerDigits={field === 'weight' ? 4 : 3}
          onNext={onNext ?? undefined}
          onDone={onNext ? undefined : onClose}
          nextLabel={t.padNext}
          doneLabel={t.padDone}
          captureKeyboard={captureKeyboard}
        />
      </div>
    </m.div>
  )
}

/** The rest countdown, folded into the keypad header while the rest dock is hidden (large text). */
function MiniRest() {
  const clock = useRestClock()
  const t = useStrings(workoutStrings)
  if (!clock.active) return null
  return (
    <span
      role="timer"
      aria-label={`${t.restLabel} ${formatClock(clock.remainingSec)}`}
      className="inline-flex shrink-0 items-center gap-1"
    >
      <TimerIcon size={16} aria-hidden />
      <Num value={formatClock(clock.remainingSec)} />
    </span>
  )
}
