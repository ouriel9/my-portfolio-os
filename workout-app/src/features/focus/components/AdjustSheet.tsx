/**
 * Weight / reps (or hold seconds) editor in a Sheet: the app's standard entry (NumberPadDisplay
 * fields + NumberPad with ± step keys), used for
 *  - the target of the set being prepared / performed (tap the target line),
 *  - the weight prompt when a set is finished without any known load,
 *  - editing any set from the details screen.
 * Drafts are local until Save; the caller gets only the fields that changed.
 */
import { useState, type ReactNode } from 'react'
import type { LogType } from '@/core/types'
import { formatNumber, fromDisplayClean, parseDecimal, stepFor, toDisplay } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel, useUnits } from '@/ui/units'
import type { FocusValues } from '../machine'
import { focusStrings } from '../strings'

export type AdjustField = 'weight' | 'reps' | 'duration'

export interface AdjustSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: ReactNode
  description?: ReactNode
  logType: LogType
  perHand?: boolean
  /** Weight step, kg (the exercise's). */
  stepKg: number
  /** Values the fields start with (null = empty, the placeholder shows). */
  initial: FocusValues
  /** Placeholders (target / ghost). */
  placeholder?: Partial<FocusValues>
  fields: AdjustField[]
  firstField?: AdjustField
  saveLabel: string
  onSave: (values: Partial<FocusValues>) => void
  /** Shown above the fields (e.g. "No target weight yet"). */
  note?: ReactNode
}

const kgText = (kg: number | null | undefined, units: 'kg' | 'lb') => (kg == null ? '' : formatNumber(toDisplay(kg, units)))

export function AdjustSheet(props: AdjustSheetProps) {
  return (
    <Sheet
      open={props.open}
      onOpenChange={props.onOpenChange}
      title={props.title}
      description={props.description}
      footer={null}
    >
      {props.open && <AdjustBody {...props} />}
    </Sheet>
  )
}

function AdjustBody({ logType, perHand, stepKg, initial, placeholder, fields, firstField, saveLabel, onSave, onOpenChange, note }: AdjustSheetProps) {
  const t = useStrings(focusStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const [active, setActive] = useState<AdjustField>(firstField ?? fields[0])
  // Bodyweight work: the pad holds the load's size; "added" / "assisted" is its sign (like the
  // classic keypad), so pull-ups with a band read "10 kg assisted" and save as −10 kg.
  const [assist, setAssist] = useState(() => logType === 'bodyweight_reps' && (initial.weightKg ?? placeholder?.weightKg ?? 0) < 0)
  const [weight, setWeight] = useState(() => kgText(initial.weightKg == null ? null : Math.abs(initial.weightKg), units))
  const [reps, setReps] = useState(() => (initial.reps == null ? '' : String(initial.reps)))
  const [dur, setDur] = useState(() => (initial.durationSec == null ? '' : String(initial.durationSec)))
  const [editKey, setEditKey] = useState(0)

  const bw = logType === 'bodyweight_reps'
  const weightUnit = perHand ? `${unit} ${c.perHand}` : unit
  const go = (f: AdjustField) => {
    setActive(f)
    setEditKey((k) => k + 1)
  }

  const save = () => {
    const out: Partial<FocusValues> = {}
    if (fields.includes('weight')) {
      const v = weight === '' ? null : parseDecimal(weight)
      // `|| 0` keeps 0 from turning −0.
      const kg = v == null ? null : fromDisplayClean(v, units) * (bw && assist ? -1 : 1) || 0
      if (kg !== initial.weightKg && !(kg == null && initial.weightKg == null)) out.weightKg = kg
    }
    if (fields.includes('reps')) {
      const v = reps === '' ? null : Math.round(Number(reps))
      if (v !== initial.reps) out.reps = v
    }
    if (fields.includes('duration')) {
      const v = dur === '' ? null : Math.round(Number(dur))
      if (v !== initial.durationSec) out.durationSec = v
    }
    onSave(out)
    onOpenChange(false)
  }

  const idx = fields.indexOf(active)
  const nextField = fields[idx + 1]
  const pad =
    active === 'weight' ? (
      <NumberPad
        value={weight}
        onValueChange={setWeight}
        step={stepFor(units, stepKg)}
        min={0}
        editKey={`w${editKey}`}
        onNext={nextField ? () => go(nextField) : undefined}
        onDone={nextField ? undefined : save}
        doneLabel={t.save}
        captureKeyboard
        compact
      />
    ) : active === 'reps' ? (
      <NumberPad
        value={reps}
        onValueChange={setReps}
        allowDecimal={false}
        maxIntegerDigits={3}
        step={1}
        min={0}
        editKey={`r${editKey}`}
        onNext={nextField ? () => go(nextField) : undefined}
        onDone={nextField ? undefined : save}
        doneLabel={t.save}
        captureKeyboard
        compact
      />
    ) : (
      <NumberPad
        value={dur}
        onValueChange={setDur}
        allowDecimal={false}
        maxIntegerDigits={4}
        step={5}
        min={0}
        editKey={`d${editKey}`}
        onDone={save}
        doneLabel={t.save}
        captureKeyboard
        compact
      />
    )

  return (
    <div className="flex flex-col gap-4 pb-2">
      {note && <p className="text-body text-ink-2">{note}</p>}
      {bw && fields.includes('weight') && (
        <SegmentedControl
          label={t.loadMode}
          value={assist ? 'assist' : 'added'}
          onValueChange={(v) => setAssist(v === 'assist')}
          options={[
            { value: 'added', label: `+ ${t.added}` },
            { value: 'assist', label: `− ${t.assistMode}` },
          ]}
        />
      )}
      <div className="flex gap-3">
        {fields.includes('weight') && (
          <NumberPadDisplay
            className="min-w-0 flex-1"
            label={bw ? (assist ? t.assistedLoad : t.addedWeight) : t.weight}
            value={weight}
            placeholder={kgText(placeholder?.weightKg == null ? null : Math.abs(placeholder.weightKg), units)}
            unit={weightUnit}
            active={active === 'weight'}
            onClick={() => go('weight')}
          />
        )}
        {fields.includes('reps') && (
          <NumberPadDisplay
            className="min-w-0 flex-1"
            label={t.reps}
            value={reps}
            placeholder={placeholder?.reps == null ? '' : String(placeholder.reps)}
            unit={c.reps}
            active={active === 'reps'}
            onClick={() => go('reps')}
          />
        )}
        {fields.includes('duration') && (
          <NumberPadDisplay
            className="min-w-0 flex-1"
            label={t.seconds}
            value={dur}
            placeholder={placeholder?.durationSec == null ? '' : String(placeholder.durationSec)}
            unit={c.sec}
            active={active === 'duration'}
            onClick={() => go('duration')}
          />
        )}
      </div>
      {pad}
      <Button size="lg" block onClick={save}>
        {saveLabel}
      </Button>
    </div>
  )
}
