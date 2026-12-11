/**
 * "New program" sheet: start from a template (TEMPLATES, built in the current
 * language) or from a blank rotation of 1–6 workouts named A, B, C…
 * Used by the Programs list and by the Train tab's first-use empty state.
 */
import { useState } from 'react'
import type { Program } from '@/core/types'
import { installTemplate } from '@/app/seed'
import { useSettings } from '@/app/settings'
import { TEMPLATES } from '@/data/programs'
import { useL, useStrings } from '@/i18n'
import { success } from '@/native/haptics'
import { Button, DayTag, ListGroup, ListRow, Num, Sheet, Stepper, TextField } from '@/ui'
import { BackIcon, PlusIcon } from '@/ui/icons'
import { createBlankProgram, setActiveProgram } from '../data'
import { letterFor } from '../model'
import { programStrings } from '../strings'

export interface NewProgramSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** 'always' (Train tab) or only when no program is active yet (Programs list). */
  activate: 'always' | 'if-none'
  onCreated?: (program: Program) => void
}

export function NewProgramSheet({ open, onOpenChange, activate, onCreated }: NewProgramSheetProps) {
  const t = useStrings(programStrings)
  const { text } = useL()
  const settings = useSettings()
  const [view, setView] = useState<'pick' | 'blank'>('pick')
  const [name, setName] = useState('')
  const [count, setCount] = useState(2)
  const [busy, setBusy] = useState(false)

  const makeActive = activate === 'always' || !settings.activeProgramId

  const finish = (p: Program | null) => {
    setBusy(false)
    if (!p) return
    success()
    onOpenChange(false)
    onCreated?.(p)
  }

  const fromTemplate = async (id: string) => {
    if (busy) return
    setBusy(true)
    // Made active through setActiveProgram, which records since when (the Train tab judges no
    // earlier day against this program's fixed days).
    const p = await installTemplate(id, false)
    if (p && makeActive) await setActiveProgram(p.id)
    finish(p)
  }

  const blank = async () => {
    if (busy) return
    setBusy(true)
    const p = await createBlankProgram(name, count)
    if (makeActive) await setActiveProgram(p.id)
    finish(p)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      onOpenChangeComplete={(o) => {
        if (!o) {
          setView('pick')
          setName('')
          setCount(2)
        }
      }}
      title={view === 'pick' ? t.newProgram : t.blank}
      description={view === 'blank' ? t.blankDesc : undefined}
      keyboardAware={view === 'blank'}
      footer={
        view === 'blank' ? (
          <Button size="lg" block loading={busy} onClick={blank}>
            {t.create}
          </Button>
        ) : undefined
      }
    >
      {view === 'pick' ? (
        <>
          <ListGroup title={t.fromTemplate} insetDividers={false}>
            {TEMPLATES.map((tpl) => (
              <ListRow
                key={tpl.id}
                label={text(tpl.name)}
                description={text(tpl.description)}
                detail={<Num value={tpl.split} className="text-label text-ink-2" />}
                onClick={() => void fromTemplate(tpl.id)}
                disabled={busy}
              />
            ))}
          </ListGroup>
          <ListGroup insetDividers={false} className="mt-6">
            <ListRow
              icon={<PlusIcon />}
              label={t.blank}
              description={t.blankDesc}
              chevron
              onClick={() => setView('blank')}
            />
          </ListGroup>
        </>
      ) : (
        <div className="flex flex-col gap-6 pt-1">
          <TextField
            label={t.programName}
            placeholder={t.defaultProgramName}
            value={name}
            maxLength={40}
            enterKeyHint="done"
            onChange={(e) => setName(e.target.value)}
          />
          <div className="flex flex-col gap-3">
            <span className="text-label text-ink-2">{t.workoutsInRotation}</span>
            <Stepper label={t.workoutsInRotation} value={count} onValueChange={setCount} min={1} max={6} size="md" />
            <div className="flex flex-wrap items-center justify-center gap-2" aria-hidden>
              {Array.from({ length: count }, (_, i) => (
                <DayTag key={i} index={i} label={letterFor(i)} />
              ))}
            </div>
          </div>
          <Button variant="ghost" className="self-start -ms-2" icon={<BackIcon />} onClick={() => setView('pick')}>
            {t.backToTemplates}
          </Button>
        </div>
      )}
    </Sheet>
  )
}
