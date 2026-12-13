/**
 * The user's own layer on an exercise: a sticky note + machine/cable setup
 * memory ("Seat 4 · Pin 7 · Pulley 12"), stored in `exercisePrefs`.
 * Since v2 the setup values are "my numbers" in <SetupCardView> (exerciseMemos, mirrored into
 * `exercisePrefs.setup`), so the exercise page's personal section shows the note only.
 *
 *   <PersonalSection exercise={ex} />                       // note heading + text + editor (technique sheet)
 *   <PersonalNote exercise={ex} />                          // text + editor, no heading (exercise page section)
 *   <ExercisePrefsSummary exerciseId={id} onEdit={open} />   // just the values (e.g. the workout card)
 *   <ExercisePrefsSheet exerciseId={id} open={o} onOpenChange={setO} />            // note + setup rows
 *   <ExercisePrefsSheet exerciseId={id} noteOnly open={o} onOpenChange={setO} />   // the note alone
 */
import { useEffect, useRef, useState } from 'react'
import { saveExercisePrefs } from '@/core/repo'
import type { ExerciseDef, ExercisePrefs } from '@/core/types'
import { useExercisePrefs } from '@/app/hooks'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { IconButton } from '@/ui/IconButton'
import { NotePencilIcon, PlusIcon, XIcon } from '@/ui/icons'
import { Sheet } from '@/ui/Sheet'
import { fieldClass, TextArea } from '@/ui/TextField'
import { toastError } from '@/ui/Toaster'
import { success } from '@/native/haptics'
import { exStrings } from '../strings'
import { Chip } from './Chip'

/* ───────────────────────── summary ───────────────────────── */

export function ExercisePrefsSummary({ prefs, className }: { prefs: ExercisePrefs; className?: string }) {
  const setup = (prefs.setup ?? []).filter((s) => s.value.trim())
  return (
    <div className={cn('flex flex-col gap-3', className)}>
      {setup.length > 0 && (
        <dl className="flex flex-wrap gap-x-6 gap-y-3">
          {setup.map((s, i) => (
            <div key={`${s.label}-${i}`} className="flex min-w-0 flex-col">
              <dt className="truncate text-caption text-ink-2">{s.label}</dt>
              <dd className="truncate text-title text-ink">
                <bdi>{s.value}</bdi>
              </dd>
            </div>
          ))}
        </dl>
      )}
      {prefs.note?.trim() && <p className="whitespace-pre-line text-body text-ink">{prefs.note.trim()}</p>}
    </div>
  )
}

/* ───────────────────────── section (page + technique sheet) ───────────────────────── */

export function PersonalSection({ exercise, className }: { exercise: ExerciseDef; className?: string }) {
  const t = useStrings(exStrings)
  const prefs = useExercisePrefs(exercise.id)
  const [open, setOpen] = useState(false)
  const L = useL()

  if (prefs === undefined) return <div className={cn('min-h-[7.5rem]', className)} aria-hidden />
  const note = prefs?.note?.trim()

  return (
    <section aria-label={t.myNote} className={className}>
      <div className="flex min-h-11 items-end justify-between gap-3 px-4 pb-1">
        <h2 className="text-label text-ink-2">{t.myNote}</h2>
        {note && (
          <Button variant="ghost" className="-me-3 -mb-1.5" icon={<NotePencilIcon />} onClick={() => setOpen(true)}>
            {t.edit}
          </Button>
        )}
      </div>
      {note ? (
        <div className="border-y border-line px-4 py-4">
          <p className="whitespace-pre-line text-body text-ink">{note}</p>
        </div>
      ) : (
        <button
          type="button"
          onClick={() => setOpen(true)}
          className="flex w-full items-center gap-3 border-y border-line px-4 py-3 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
        >
          <PlusIcon aria-hidden className="size-6 shrink-0 text-ink-2" />
          <span className="flex min-w-0 flex-col">
            <span className="text-body text-ink">{t.addNote}</span>
            <span className="text-caption text-ink-2">{t.addNoteHint}</span>
          </span>
        </button>
      )}
      <ExercisePrefsSheet
        exerciseId={exercise.id}
        exerciseName={L.text(exercise.name)}
        prefs={prefs}
        noteOnly
        open={open}
        onOpenChange={setOpen}
      />
    </section>
  )
}

/** The note alone, in a section the caller titles (the exercise page's collapsible "My note"). */
export function PersonalNote({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  const prefs = useExercisePrefs(exercise.id)
  const [open, setOpen] = useState(false)
  const L = useL()
  if (prefs === undefined) return <div className="min-h-14" aria-hidden />
  const note = prefs?.note?.trim()
  return (
    <>
      {note ? (
        <div className="flex flex-col items-start gap-1 px-4">
          <p className="whitespace-pre-line text-body text-ink">{note}</p>
          <Button variant="ghost" className="-ms-4" icon={<NotePencilIcon />} onClick={() => setOpen(true)}>
            {t.edit}
          </Button>
        </div>
      ) : (
        <button
          type="button"
          onClick={() => setOpen(true)}
          className="flex w-full items-center gap-3 px-4 py-2 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
        >
          <PlusIcon aria-hidden className="size-6 shrink-0 text-ink-2" />
          <span className="flex min-w-0 flex-col">
            <span className="text-body text-ink">{t.addNote}</span>
            <span className="text-caption text-ink-2">{t.addNoteHint}</span>
          </span>
        </button>
      )}
      <ExercisePrefsSheet exerciseId={exercise.id} exerciseName={L.text(exercise.name)} prefs={prefs} noteOnly open={open} onOpenChange={setOpen} />
    </>
  )
}

/* ───────────────────────── editor ───────────────────────── */

interface Row {
  key: number
  label: string
  value: string
}

let rowSeq = 0

export function ExercisePrefsSheet({
  exerciseId,
  exerciseName,
  prefs,
  noteOnly,
  open,
  onOpenChange,
}: {
  exerciseId: string
  exerciseName?: string
  /** Pass when already loaded; otherwise it is read live. */
  prefs?: ExercisePrefs | null
  /** Edit the note alone (the setup values live in SetupCardView's "my numbers"). */
  noteOnly?: boolean
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const t = useStrings(exStrings)
  const live = useExercisePrefs(prefs === undefined ? exerciseId : undefined)
  const current = prefs === undefined ? live : prefs
  const [note, setNote] = useState('')
  const [rows, setRows] = useState<Row[]>([])
  const [saving, setSaving] = useState(false)
  const focusKey = useRef<{ key: number; field: 'label' | 'value' } | null>(null)
  const inputs = useRef(new Map<string, HTMLInputElement>())

  // (Re)load the draft every time the sheet opens.
  useEffect(() => {
    if (!open) return
    setNote(current?.note ?? '')
    setRows((current?.setup ?? []).map((s) => ({ key: ++rowSeq, label: s.label, value: s.value })))
  }, [open]) // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    const f = focusKey.current
    if (!f) return
    focusKey.current = null
    inputs.current.get(`${f.key}:${f.field}`)?.focus()
  }, [rows])

  const used = new Set(rows.map((r) => r.label.trim()))
  const presets = t.setupPresets.filter((p) => !used.has(p))

  const add = (label: string) => {
    const key = ++rowSeq
    focusKey.current = { key, field: label ? 'value' : 'label' }
    setRows((r) => [...r, { key, label, value: '' }])
  }

  const save = async () => {
    setSaving(true)
    try {
      const setup = rows
        .map((r) => ({ label: r.label.trim() || t.customSetting, value: r.value.trim() }))
        .filter((r) => r.value)
      await saveExercisePrefs(exerciseId, noteOnly ? { note: note.trim() || undefined } : { note: note.trim() || undefined, setup })
      success()
      onOpenChange(false)
    } catch {
      toastError(t.saveFailed)
    } finally {
      setSaving(false)
    }
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={noteOnly ? t.myNote : t.personal}
      description={exerciseName}
      keyboardAware
      footer={
        <Button size="lg" block loading={saving} onClick={save}>
          {t.savePrefs}
        </Button>
      }
    >
      <div className="flex flex-col gap-6 pb-2">
        {!noteOnly && <section aria-label={t.machineSettings} className="flex flex-col gap-3">
          <h3 className="text-label text-ink-2">{t.machineSettings}</h3>
          {rows.length > 0 && (
            <ul className="flex flex-col gap-2">
              {rows.map((r) => (
                <li key={r.key} className="flex items-center gap-2">
                  <input
                    ref={(el) => {
                      if (el) inputs.current.set(`${r.key}:label`, el)
                      else inputs.current.delete(`${r.key}:label`)
                    }}
                    aria-label={t.settingName}
                    placeholder={t.settingName}
                    value={r.label}
                    onChange={(e) => setRows((rs) => rs.map((x) => (x.key === r.key ? { ...x, label: e.target.value } : x)))}
                    className={cn(fieldClass, 'min-h-11 flex-1 px-3')}
                  />
                  <input
                    ref={(el) => {
                      if (el) inputs.current.set(`${r.key}:value`, el)
                      else inputs.current.delete(`${r.key}:value`)
                    }}
                    aria-label={r.label ? `${r.label}: ${t.settingValue}` : t.settingValue}
                    placeholder={t.settingValuePlaceholder}
                    value={r.value}
                    enterKeyHint="done"
                    onChange={(e) => setRows((rs) => rs.map((x) => (x.key === r.key ? { ...x, value: e.target.value } : x)))}
                    className={cn(fieldClass, 'min-h-11 shrink-0 basis-28 px-3')}
                  />
                  <IconButton
                    label={t.removeSetting(r.label || t.settingName)}
                    icon={<XIcon />}
                    className="-me-2 text-ink-2"
                    onClick={() => setRows((rs) => rs.filter((x) => x.key !== r.key))}
                  />
                </li>
              ))}
            </ul>
          )}
          <div role="group" aria-label={t.addSetting} className="flex flex-wrap gap-2">
            {presets.map((p) => (
              <Chip key={p} selected={false} onToggle={() => add(p)}>
                <span className="inline-flex items-center gap-1.5">
                  <PlusIcon aria-hidden weight="bold" className="size-4" />
                  {p}
                </span>
              </Chip>
            ))}
            <Chip selected={false} onToggle={() => add('')}>
              <span className="inline-flex items-center gap-1.5">
                <PlusIcon aria-hidden weight="bold" className="size-4" />
                {t.customSetting}
              </span>
            </Chip>
          </div>
        </section>}

        <TextArea label={t.note} value={note} onValueChange={setNote} placeholder={t.notePlaceholder} rows={3} />
      </div>
    </Sheet>
  )
}
