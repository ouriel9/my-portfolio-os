/**
 * Small editor sheets: rename a program, and a workout's name + focus line.
 * The draft is local; "Save" writes once through updateProgram.
 */
import { useState } from 'react'
import type { Program, ProgramWorkout } from '@/core/types'
import { useStrings } from '@/i18n'
import { Button, Sheet } from '@/ui'
import { updateProgram } from '../data'
import { renameWorkout } from '../model'
import { programStrings } from '../strings'
import { TextField } from './TextField'

export function ProgramNameSheet({
  program,
  open,
  onOpenChange,
}: {
  program: Program
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const t = useStrings(programStrings)
  const [name, setName] = useState(program.name)
  const [lastOpen, setLastOpen] = useState(open)
  if (open !== lastOpen) {
    setLastOpen(open)
    if (open) setName(program.name)
  }
  const clean = name.trim()
  const save = () => {
    if (!clean) return
    void updateProgram(program.id, (p) => (p.name === clean ? p : { ...p, name: clean }))
    onOpenChange(false)
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.rename}
      keyboardAware
      footer={
        <Button size="lg" block disabled={!clean} onClick={save}>
          {t.save}
        </Button>
      }
    >
      <form
        className="pt-1"
        onSubmit={(e) => {
          e.preventDefault()
          save()
        }}
      >
        <TextField label={t.programName} value={name} maxLength={40} enterKeyHint="done" onChange={(e) => setName(e.target.value)} />
      </form>
    </Sheet>
  )
}

export function WorkoutNameSheet({
  programId,
  workout,
  open,
  onOpenChange,
}: {
  programId: string
  workout: ProgramWorkout
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const t = useStrings(programStrings)
  const [name, setName] = useState(workout.name)
  const [focus, setFocus] = useState(workout.focus ?? '')
  const [lastOpen, setLastOpen] = useState(open)
  if (open !== lastOpen) {
    setLastOpen(open)
    if (open) {
      setName(workout.name)
      setFocus(workout.focus ?? '')
    }
  }
  const clean = name.trim()
  const save = () => {
    if (!clean) return
    void updateProgram(programId, (p) => renameWorkout(p, workout.id, clean, focus))
    onOpenChange(false)
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.editWorkout}
      keyboardAware
      footer={
        <Button size="lg" block disabled={!clean} onClick={save}>
          {t.save}
        </Button>
      }
    >
      <form
        className="flex flex-col gap-4 pt-1"
        onSubmit={(e) => {
          e.preventDefault()
          save()
        }}
      >
        <TextField
          label={t.workoutName}
          hint={t.workoutNameHint}
          value={name}
          maxLength={24}
          enterKeyHint="next"
          onChange={(e) => setName(e.target.value)}
        />
        <TextField
          label={t.focus}
          placeholder={t.focusPlaceholder}
          value={focus}
          maxLength={80}
          enterKeyHint="done"
          onChange={(e) => setFocus(e.target.value)}
        />
        <button type="submit" hidden />
      </form>
    </Sheet>
  )
}
