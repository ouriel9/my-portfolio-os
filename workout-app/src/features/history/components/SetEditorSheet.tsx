/**
 * Edit one logged set of a past workout, or log a new one: weight and reps (seconds for
 * timed exercises such as the plank) on the NumberPad, set type, and (bodyweight
 * exercises) added load vs assistance. The pad's action key saves; nothing is written
 * before that, so dismissing the sheet always means cancel. A new set shows the previous
 * set's numbers as ghosts, and saving with an empty field logs the ghost (one tap logs
 * "same as shown"). Weights are entered in the user's unit and stored in kg.
 * A ghost may arrive after the sheet opens (a forgotten exercise's last session is read
 * then): until the user picks Added/Assisted or types a weight, the mode follows it, so an
 * assisted ghost (−20) is saved as assistance. A weight × reps set is never saved without
 * a weight (as in live logging); only bodyweight exercises fall back to bodyweight alone.
 */
import { useState } from 'react'
import type { LoadTraits } from '@/core/stats'
import type { LogType, SetKind, WorkoutSet } from '@/core/types'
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
import type { PastSetValues } from '../data'
import { historyStrings } from '../strings'

/** What the sheet edits: a logged set, or a set that does not exist until it is saved. */
export type SetEditorTarget =
  | { mode: 'edit'; set: WorkoutSet; number: number }
  | {
      mode: 'new'
      /** Identifies this draft (a new key reloads the fields). */
      key: string
      number: number
      /** The previous set's numbers, shown as ghosts. */
      ghost: PastSetValues | null
    }

export interface SetEditorSheetProps {
  target: SetEditorTarget | null
  exerciseName: string
  logType: LogType
  traits: LoadTraits
  incrementKg: number
  open: boolean
  onOpenChange: (open: boolean) => void
  onSave: (values: PastSetValues) => void
  /** Edit mode only. */
  onDelete?: () => void
}

type Field = 'weight' | 'reps' | 'time'

const weightText = (kg: number | null | undefined, units: 'kg' | 'lb') => (kg == null || kg === 0 ? '' : formatWeight(Math.abs(kg), units))

export function SetEditorSheet({ target, exerciseName, logType, traits, incrementKg, open, onOpenChange, onSave, onDelete }: SetEditorSheetProps) {
  const s = useStrings(historyStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const bw = !!traits.bodyweight
  const timed = logType === 'duration'
  const isNew = target?.mode === 'new'
  const ghost = target?.mode === 'new' ? target.ghost : null

  const [weight, setWeight] = useState('')
  const [reps, setReps] = useState('')
  const [secs, setSecs] = useState('')
  const [kind, setKind] = useState<SetKind>('normal')
  const [sign, setSign] = useState<1 | -1>(1)
  const [field, setField] = useState<Field>('weight')
  const [error, setError] = useState<{ field: Field; text: string } | null>(null)
  const [loaded, setLoaded] = useState<string | null>(null)
  const [editKey, setEditKey] = useState(0)
  // The user's own choices, which a late ghost must not override.
  const [signTouched, setSignTouched] = useState(false)
  const [pristine, setPristine] = useState(true)
  const ghostKg = ghost?.weightKg ?? null
  const [seenGhostKg, setSeenGhostKg] = useState<number | null>(null)

  // Load the values each time the sheet opens on a (new) target.
  const key = open && target ? (target.mode === 'edit' ? target.set.id : target.key) : null
  if (key !== loaded) {
    setLoaded(key)
    if (target) {
      const src = target.mode === 'edit' ? target.set : null
      const kg = src ? src.weightKg : (ghost?.weightKg ?? null)
      setWeight(src ? (src.weightKg == null ? '' : formatWeight(Math.abs(src.weightKg), units)) : '')
      setReps(src?.reps == null ? '' : String(src.reps))
      setSecs(src?.durationSec == null ? '' : String(src.durationSec))
      setKind(src?.kind ?? 'normal')
      setSign(kg != null && kg < 0 ? -1 : 1)
      setField(timed ? 'time' : bw && !kg ? 'reps' : 'weight')
      setError(null)
      setEditKey((k) => k + 1)
      setSignTouched(false)
      setPristine(true)
      setSeenGhostKg(ghostKg)
    }
  } else if (key != null && isNew && ghostKg !== seenGhostKg) {
    // The ghost arrived (or changed) after the sheet opened on this draft.
    setSeenGhostKg(ghostKg)
    if (!signTouched && weight === '') setSign(ghostKg != null && ghostKg < 0 ? -1 : 1)
    if (pristine && !timed) {
      setField(bw && !ghostKg ? 'reps' : 'weight')
      setEditKey((k) => k + 1)
    }
  }

  const focus = (f: Field) => {
    setPristine(false)
    setField(f)
    setEditKey((k) => k + 1)
  }

  const fail = (f: Field, text: string) => {
    setError({ field: f, text })
    setField(f)
    warning()
  }

  const save = () => {
    // Empty fields of a new set log the ghost shown in them.
    if (timed) {
      const t = parseDecimal(secs) ?? (isNew ? (ghost?.durationSec ?? null) : null)
      if (t == null || t < 1 || !Number.isInteger(t)) return fail('time', s.invalidSeconds)
      const prev = target?.mode === 'edit' ? target.set : null
      onSave({ kind, durationSec: t, reps: prev?.reps ?? null, weightKg: prev?.weightKg ?? null })
      onOpenChange(false)
      return
    }
    const r = parseDecimal(reps) ?? (isNew ? (ghost?.reps ?? null) : null)
    if (r == null || r < 1 || !Number.isInteger(r)) return fail('reps', s.invalidReps)
    const w = parseDecimal(weight)
    if (w != null && w < 0) return fail('weight', s.invalidWeight)
    // Magnitude in kg: typed (display unit → kg), else a new set's ghost (already kg).
    const abs =
      w != null ? Math.round(fromDisplay(w, units) * 1000) / 1000 : isNew && ghost?.weightKg != null ? Math.abs(ghost.weightKg) : bw ? 0 : null
    // Live logging refuses a weight × reps set with no weight; so does this editor.
    if (abs == null) return fail('weight', s.invalidWeight)
    onSave({
      weightKg: abs === 0 ? 0 : abs * (bw ? sign : 1),
      reps: r,
      kind,
      durationSec: target?.mode === 'edit' ? (target.set.durationSec ?? null) : null,
    })
    onOpenChange(false)
  }

  const step = field === 'weight' ? stepFor(units, incrementKg) : field === 'time' ? 5 : 1
  const value = field === 'weight' ? weight : field === 'reps' ? reps : secs
  const number = target?.number ?? 1

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={isNew ? s.newSet(number, exerciseName) : s.editSet(number, exerciseName)}
      footer={
        !isNew && onDelete ? (
          <Button variant="destructive" block icon={<TrashIcon />} onClick={onDelete}>
            {s.deleteSet}
          </Button>
        ) : undefined
      }
    >
      <SegmentedControl
        label={s.kind}
        value={kind}
        onValueChange={setKind}
        options={(['normal', 'warmup', 'drop', 'failure'] as const).map((k) => ({ value: k, label: c.setKindsCompact[k] }))}
      />
      {bw && !timed && (
        <SegmentedControl
          className="mt-2"
          label={s.loadDirection}
          value={sign === 1 ? 'added' : 'assisted'}
          onValueChange={(v) => {
            setSignTouched(true)
            setSign(v === 'added' ? 1 : -1)
          }}
          options={[
            { value: 'added', label: s.added },
            { value: 'assisted', label: s.assisted },
          ]}
        />
      )}
      {timed ? (
        <div className="mt-3 flex min-w-0 flex-col gap-1">
          <span className="text-caption text-ink-2">{s.holdTime}</span>
          <NumberPadDisplay
            value={secs}
            placeholder={ghost?.durationSec != null ? String(ghost.durationSec) : undefined}
            unit={c.sec}
            label={s.holdTime}
            active
            invalid={error?.field === 'time'}
            error={error?.field === 'time' ? error.text : undefined}
            onClick={() => focus('time')}
          />
        </div>
      ) : (
        <div className="mt-3 grid grid-cols-2 gap-2">
          <div className="flex min-w-0 flex-col gap-1">
            <span className="text-caption text-ink-2">
              {bw ? (sign === 1 ? s.added : s.assisted) : s.weight}
              {traits.perHand ? ` · ${s.perHand}` : ''}
            </span>
            <NumberPadDisplay
              value={weight}
              placeholder={ghost ? weightText(ghost.weightKg, units) || (bw ? '0' : undefined) : bw ? '0' : undefined}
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
              placeholder={ghost?.reps != null ? String(ghost.reps) : undefined}
              label={s.reps}
              active={field === 'reps'}
              invalid={error?.field === 'reps'}
              error={error?.field === 'reps' ? error.text : undefined}
              onClick={() => focus('reps')}
            />
          </div>
        </div>
      )}
      <NumberPad
        className="mt-3"
        value={value}
        onValueChange={(v) => {
          setError(null)
          setPristine(false)
          if (field === 'weight') setWeight(v)
          else if (field === 'reps') setReps(v)
          else setSecs(v)
        }}
        allowDecimal={field === 'weight'}
        maxIntegerDigits={field === 'weight' ? 4 : field === 'time' ? 4 : 3}
        step={step}
        editKey={`${field}-${editKey}`}
        onDone={save}
        doneLabel={c.save}
        captureKeyboard={open}
      />
    </Sheet>
  )
}
