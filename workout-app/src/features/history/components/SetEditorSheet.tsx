/**
 * Edit one logged set of a past workout: weight and reps on the NumberPad, set type,
 * and (bodyweight exercises) added load vs assistance. The pad's action key saves;
 * deleting offers undo. Weights are entered in the user's unit and stored in kg.
 */
import { useState } from 'react'
import type { LoadTraits } from '@/core/stats'
import type { SetKind, WorkoutSet } from '@/core/types'
import { formatWeight, fromDisplay, parseDecimal, stepFor } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { warning } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { TrashIcon } from '@/ui/icons'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel, useUnits } from '@/ui/units'
import { historyStrings } from '../strings'

export interface SetEditorSheetProps {
  set: WorkoutSet | null
  /** 1-based number shown in the title. */
  number: number
  exerciseName: string
  traits: LoadTraits
  incrementKg: number
  open: boolean
  onOpenChange: (open: boolean) => void
  onSave: (patch: Pick<WorkoutSet, 'weightKg' | 'reps' | 'kind'>) => void
  onDelete: () => void
}

type Field = 'weight' | 'reps'

export function SetEditorSheet({ set, number, exerciseName, traits, incrementKg, open, onOpenChange, onSave, onDelete }: SetEditorSheetProps) {
  const s = useStrings(historyStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const bw = !!traits.bodyweight

  const [weight, setWeight] = useState('')
  const [reps, setReps] = useState('')
  const [kind, setKind] = useState<SetKind>('normal')
  const [sign, setSign] = useState<1 | -1>(1)
  const [field, setField] = useState<Field>('weight')
  const [error, setError] = useState<{ field: Field; text: string } | null>(null)
  const [loaded, setLoaded] = useState<string | null>(null)
  const [editKey, setEditKey] = useState(0)

  // Load the set's values each time the sheet opens on a (new) set.
  const key = open && set ? set.id : null
  if (key !== loaded) {
    setLoaded(key)
    if (set) {
      const kg = set.weightKg
      setWeight(kg == null ? '' : formatWeight(Math.abs(kg), units))
      setReps(set.reps == null ? '' : String(set.reps))
      setKind(set.kind)
      setSign(kg != null && kg < 0 ? -1 : 1)
      setField(bw && !kg ? 'reps' : 'weight')
      setError(null)
      setEditKey((k) => k + 1)
    }
  }

  const focus = (f: Field) => {
    setField(f)
    setEditKey((k) => k + 1)
  }

  const save = () => {
    const w = parseDecimal(weight)
    const r = parseDecimal(reps)
    if (r == null || r < 1 || !Number.isInteger(r)) {
      setError({ field: 'reps', text: s.invalidReps })
      setField('reps')
      warning()
      return
    }
    if (w != null && w < 0) {
      setError({ field: 'weight', text: s.invalidWeight })
      setField('weight')
      warning()
      return
    }
    const kg = w == null ? (bw ? 0 : null) : Math.round(fromDisplay(w, units) * 1000) / 1000
    onSave({ weightKg: kg == null ? null : kg === 0 ? 0 : kg * (bw ? sign : 1), reps: r, kind })
    onOpenChange(false)
  }

  const step = field === 'weight' ? stepFor(units, incrementKg) : 1

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={s.editSet(number, exerciseName)}
      footer={
        <Button variant="destructive" block icon={<TrashIcon />} onClick={onDelete}>
          {s.deleteSet}
        </Button>
      }
    >
      <SegmentedControl
        label={s.kind}
        value={kind}
        onValueChange={setKind}
        options={(['normal', 'warmup', 'drop', 'failure'] as const).map((k) => ({ value: k, label: s.kinds[k] }))}
      />
      {bw && (
        <SegmentedControl
          className="mt-2"
          label={s.loadDirection}
          value={sign === 1 ? 'added' : 'assisted'}
          onValueChange={(v) => setSign(v === 'added' ? 1 : -1)}
          options={[
            { value: 'added', label: s.added },
            { value: 'assisted', label: s.assisted },
          ]}
        />
      )}
      <div className="mt-3 grid grid-cols-2 gap-2">
        <div className="flex min-w-0 flex-col gap-1">
          <span className="text-caption text-ink-2">
            {bw ? (sign === 1 ? s.added : s.assisted) : s.weight}
            {traits.perHand ? ` · ${s.perHand}` : ''}
          </span>
          <NumberPadDisplay
            value={weight}
            placeholder={bw ? '0' : undefined}
            unit={unit}
            label={s.weight}
            active={field === 'weight'}
            invalid={error?.field === 'weight'}
            error={error?.field === 'weight' ? error.text : undefined}
            onClick={() => focus('weight')}
          />
        </div>
        <div className="flex min-w-0 flex-col gap-1">
          <span className="text-caption text-ink-2">{s.reps}</span>
          <NumberPadDisplay
            value={reps}
            label={s.reps}
            active={field === 'reps'}
            invalid={error?.field === 'reps'}
            error={error?.field === 'reps' ? error.text : undefined}
            onClick={() => focus('reps')}
          />
        </div>
      </div>
      <NumberPad
        className="mt-3"
        value={field === 'weight' ? weight : reps}
        onValueChange={(v) => {
          setError(null)
          if (field === 'weight') setWeight(v)
          else setReps(v)
        }}
        allowDecimal={field === 'weight'}
        maxIntegerDigits={field === 'weight' ? 4 : 3}
        step={step}
        editKey={`${field}-${editKey}`}
        onDone={save}
        doneLabel={c.save}
        captureKeyboard={open}
      />
    </Sheet>
  )
}
