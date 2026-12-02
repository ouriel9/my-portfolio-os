/**
 * Editors for a past session's details: date + start time (moves every set with it)
 * and notes. Duration and bodyweight use the progress module's NumberSheet.
 */
import { useRef, useState } from 'react'
import { dayKey } from '@/core/dates'
import { Button } from '@/ui/Button'
import { Sheet } from '@/ui/Sheet'
import { useStrings } from '@/i18n'
import { historyStrings } from '../strings'

const pad = (n: number) => String(n).padStart(2, '0')
const fieldClass =
  'h-14 w-full min-w-0 rounded-md border border-control bg-surface px-3 text-body text-ink outline-none focus-visible:border-focus [color-scheme:inherit]'

export function DateTimeSheet({
  open,
  onOpenChange,
  startedAt,
  onSave,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  startedAt: number
  onSave: (startedAt: number) => void
}) {
  const s = useStrings(historyStrings)
  const d = new Date(startedAt)
  const [date, setDate] = useState(dayKey(startedAt))
  const [time, setTime] = useState(`${pad(d.getHours())}:${pad(d.getMinutes())}`)
  const [wasOpen, setWasOpen] = useState(open)
  if (wasOpen !== open) {
    setWasOpen(open)
    if (open) {
      setDate(dayKey(startedAt))
      setTime(`${pad(d.getHours())}:${pad(d.getMinutes())}`)
    }
  }
  const parsed = (() => {
    const [y, m, day] = date.split('-').map(Number)
    const [hh, mm] = time.split(':').map(Number)
    if (!y || !m || !day || Number.isNaN(hh) || Number.isNaN(mm)) return null
    return new Date(y, m - 1, day, hh, mm, d.getSeconds()).getTime()
  })()
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={s.dateTime}
      keyboardAware
      footer={
        <Button
          size="lg"
          block
          disabled={parsed == null}
          onClick={() => {
            if (parsed == null) return
            onSave(parsed)
            onOpenChange(false)
          }}
        >
          {s.saveDate}
        </Button>
      }
    >
      <div className="grid grid-cols-[3fr_2fr] gap-3">
        <label className="flex min-w-0 flex-col gap-1">
          <span className="text-caption text-ink-2">{s.date}</span>
          <input type="date" dir="ltr" required value={date} max={dayKey()} onChange={(e) => setDate(e.target.value)} className={fieldClass} />
        </label>
        <label className="flex min-w-0 flex-col gap-1">
          <span className="text-caption text-ink-2">{s.time}</span>
          <input type="time" dir="ltr" required value={time} onChange={(e) => setTime(e.target.value)} className={fieldClass} />
        </label>
      </div>
    </Sheet>
  )
}

export function NotesSheet({
  open,
  onOpenChange,
  notes,
  onSave,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  notes: string
  onSave: (notes: string) => void
}) {
  const s = useStrings(historyStrings)
  const [text, setText] = useState(notes)
  const [wasOpen, setWasOpen] = useState(open)
  const ref = useRef<HTMLTextAreaElement>(null)
  if (wasOpen !== open) {
    setWasOpen(open)
    if (open) setText(notes)
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={s.notes}
      keyboardAware
      initialFocus={ref}
      footer={
        <Button
          size="lg"
          block
          onClick={() => {
            onSave(text.trim())
            onOpenChange(false)
          }}
        >
          {s.saveNotes}
        </Button>
      }
    >
      <textarea
        ref={ref}
        dir="auto"
        value={text}
        rows={5}
        placeholder={s.notesPlaceholder}
        onChange={(e) => setText(e.target.value)}
        className="w-full resize-none rounded-md border border-control bg-surface p-3 text-body text-ink outline-none focus-visible:border-focus"
      />
    </Sheet>
  )
}
