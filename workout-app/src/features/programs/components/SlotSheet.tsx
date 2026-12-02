/**
 * Slot editor sheet for one exercise of a workout: sets, rep range, rest
 * (15 s steps), optional target weight (NumberPad), notes, superset with the
 * next exercise, and a non-gesture "remove" (the row also swipes away).
 * Every change is saved as it happens (whole program document); the sheet
 * keeps a local draft so steppers never lag behind the database.
 */
import { useEffect, useRef, useState } from 'react'
import type { ExerciseDef, ProgramExercise, ProgramWorkout } from '@/core/types'
import { formatWeight, fromDisplay, parseDecimal, stepFor } from '@/core/units'
import { useOverlay } from '@/app/overlays'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import {
  Button,
  formatClock,
  ListGroup,
  ListRow,
  NumberPad,
  NumberPadDisplay,
  Sheet,
  Stepper,
  useUnitLabel,
  useUnits,
} from '@/ui'
import { TrashIcon } from '@/ui/icons'
import { updateProgram } from '../data'
import { clampSlot, linkedWithNext, setSupersetWithNext, updateSlot, updateWorkout } from '../model'
import { programStrings } from '../strings'
import { TextArea } from './TextField'

export interface SlotSheetProps {
  programId: string
  workout: ProgramWorkout
  slotId: string | null
  open: boolean
  onOpenChange: (open: boolean) => void
  lookup: (id: string) => ExerciseDef
  onRemove: (slot: ProgramExercise) => void
}

export function SlotSheet({ programId, workout, slotId, open, onOpenChange, lookup, onRemove }: SlotSheetProps) {
  const t = useStrings(programStrings)
  const c = useStrings(common)
  const { text } = useL()
  const index = workout.exercises.findIndex((e) => e.id === slotId)
  const live = index >= 0 ? workout.exercises[index] : null
  // Keep showing the last slot while the sheet animates out after a removal.
  const lastSlot = useRef(live)
  if (live) lastSlot.current = live
  const slot = live ?? (lastSlot.current?.id === slotId ? lastSlot.current : null)
  const ex = slot ? lookup(slot.exerciseId) : null

  return (
    <Sheet
      open={open && !!live}
      onOpenChange={onOpenChange}
      title={ex ? text(ex.name) : ''}
      description={ex ? `${c.equipment[ex.equipment]} · ${c.groups[ex.group]}` : undefined}
      keyboardAware
      footer={
        <Button size="lg" block onClick={() => onOpenChange(false)}>
          {t.done}
        </Button>
      }
    >
      {slot && ex && (
        <SlotForm
          key={slot.id}
          programId={programId}
          workout={workout}
          slot={slot}
          index={index}
          ex={ex}
          nextName={workout.exercises[index + 1] ? text(lookup(workout.exercises[index + 1].exerciseId).name) : null}
          onRemove={() => {
            onOpenChange(false)
            onRemove(slot)
          }}
        />
      )}
    </Sheet>
  )
}

function SlotForm({
  programId,
  workout,
  slot,
  index,
  ex,
  nextName,
  onRemove,
}: {
  programId: string
  workout: ProgramWorkout
  slot: ProgramExercise
  index: number
  ex: ExerciseDef
  nextName: string | null
  onRemove: () => void
}) {
  const t = useStrings(programStrings)
  const units = useUnits()
  const unitLabel = useUnitLabel()
  const [draft, setDraft] = useState(slot)
  const isDuration = ex.logType === 'duration'

  const save = (patch: Partial<Omit<ProgramExercise, 'id'>>) => {
    const next = clampSlot({ ...draft, ...patch })
    setDraft(next)
    // Write only the numeric fields (notes have their own debounced writer).
    const { sets, repMin, repMax, restSec, targetKg } = next
    const write = { sets, repMin, repMax, restSec, ...('targetKg' in patch ? { targetKg } : {}) }
    void updateProgram(programId, (p) => updateWorkout(p, workout.id, (w) => updateSlot(w, slot.id, write)))
  }

  /* ── target weight (display units in the pad, kg in storage) ── */
  const [padOpen, setPadOpen] = useState(false)
  const [weight, setWeight] = useState(draft.targetKg != null ? formatWeight(draft.targetKg, units) : '')
  useOverlay(padOpen, () => setPadOpen(false))
  const padRef = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (padOpen) padRef.current?.scrollIntoView({
        block: 'nearest',
        behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth',
      })
  }, [padOpen])
  const commitWeight = (v: string) => {
    setWeight(v)
    const n = parseDecimal(v)
    save({ targetKg: n == null ? null : Number(fromDisplay(n, units).toFixed(3)) })
  }

  /* ── notes: debounced, flushed on unmount ── */
  const [notes, setNotes] = useState(draft.notes ?? '')
  const notesTimer = useRef<ReturnType<typeof setTimeout> | null>(null)
  const pendingNotes = useRef<string | null>(null)
  const flushNotes = () => {
    if (notesTimer.current) clearTimeout(notesTimer.current)
    notesTimer.current = null
    const v = pendingNotes.current
    pendingNotes.current = null
    if (v == null) return
    void updateProgram(programId, (p) =>
      updateWorkout(p, workout.id, (w) => updateSlot(w, slot.id, { notes: v.trim() ? v : undefined })),
    )
  }
  const flushRef = useRef(flushNotes)
  flushRef.current = flushNotes
  useEffect(() => () => flushRef.current(), [])

  const linked = linkedWithNext(workout.exercises, index)
  const isLast = index >= workout.exercises.length - 1

  return (
    <div className="flex flex-col gap-6 pt-1">
      <Field label={t.sets}>
        <Stepper label={t.sets} value={draft.sets} onValueChange={(v) => save({ sets: v })} min={1} max={20} size="md" />
      </Field>

      <Field label={isDuration ? t.secRange : t.repRange}>
        <div className="grid grid-cols-2 gap-3">
          <div className="flex flex-col gap-1">
            <span className="text-center text-caption text-ink-3" aria-hidden>
              {t.minimum}
            </span>
            <Stepper
              label={isDuration ? t.secMin : t.repMin}
              value={draft.repMin}
              step={isDuration ? 5 : 1}
              min={1}
              max={isDuration ? 600 : 100}
              onValueChange={(v) => save({ repMin: v, repMax: Math.max(v, draft.repMax) })}
              size="md"
            />
          </div>
          <div className="flex flex-col gap-1">
            <span className="text-center text-caption text-ink-3" aria-hidden>
              {t.maximum}
            </span>
            <Stepper
              label={isDuration ? t.secMax : t.repMax}
              value={draft.repMax}
              step={isDuration ? 5 : 1}
              min={1}
              max={isDuration ? 600 : 100}
              onValueChange={(v) => save({ repMax: v, repMin: Math.min(v, draft.repMin) })}
              size="md"
            />
          </div>
        </div>
      </Field>

      <Field label={t.rest}>
        <Stepper
          label={t.rest}
          value={draft.restSec}
          step={15}
          min={0}
          max={600}
          format={(v) => (v === 0 ? t.restOff : formatClock(v))}
          onValueChange={(v) => save({ restSec: v })}
          size="md"
        />
      </Field>

      <Field label={ex.logType === 'bodyweight_reps' ? t.addedWeight : t.targetWeight} hint={t.targetHint}>
        <div className="flex items-center gap-2">
          <div className="min-w-0 flex-1">
            <NumberPadDisplay
              // Light theme: surface == raised (the sheet), so give the idle field a visible edge.
              className="light:[&>button:not([data-active])]:border-line"
              label={ex.logType === 'bodyweight_reps' ? t.addedWeight : t.targetWeight}
              value={weight}
              placeholder={t.noTarget}
              unit={weight ? unitLabel : undefined}
              active={padOpen}
              onClick={() => setPadOpen((o) => !o)}
              size="md"
            />
          </div>
          {weight !== '' && (
            <Button
              variant="ghost"
              onClick={() => {
                setPadOpen(false)
                commitWeight('')
              }}
            >
              {t.clearTarget}
            </Button>
          )}
        </div>
        {padOpen && (
          <div ref={padRef} className="mt-2 scroll-mb-4">
            <NumberPad
              value={weight}
              onValueChange={commitWeight}
              step={stepFor(units, ex.incrementKg)}
              maxDecimals={units === 'kg' ? 2 : 1}
              onDone={() => setPadOpen(false)}
              doneLabel={t.save}
              editKey={slot.id}
              captureKeyboard
            />
          </div>
        )}
      </Field>

      <TextArea
        label={t.notes}
        placeholder={t.notesPlaceholder}
        value={notes}
        maxLength={300}
        onChange={(e) => {
          setNotes(e.target.value)
          pendingNotes.current = e.target.value
          if (notesTimer.current) clearTimeout(notesTimer.current)
          notesTimer.current = setTimeout(flushNotes, 400)
        }}
        onBlur={flushNotes}
      />

      <ListGroup insetDividers={false} className="-mx-4">
        <ListRow
          label={t.supersetWithNext}
          description={isLast ? t.supersetLastReason : nextName ? t.supersetNext(nextName) : undefined}
          disabled={isLast}
          switch={{
            checked: linked,
            onCheckedChange: (on) =>
              void updateProgram(programId, (p) => updateWorkout(p, workout.id, (w) => setSupersetWithNext(w, slot.id, on))),
          }}
        />
      </ListGroup>

      <Button variant="destructive" className="self-start -ms-4" icon={<TrashIcon />} onClick={onRemove}>
        {t.removeExercise}
      </Button>
    </div>
  )
}

function Field({ label, hint, children }: { label: string; hint?: string; children: React.ReactNode }) {
  return (
    <div className="flex flex-col gap-2">
      <span className="text-label text-ink-2" aria-hidden>
        {label}
      </span>
      {children}
      {hint && <p className="text-caption text-ink-3">{hint}</p>}
    </div>
  )
}
