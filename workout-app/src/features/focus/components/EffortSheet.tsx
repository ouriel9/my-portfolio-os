/**
 * DONE's "שמירה וסיום" with Settings › askSessionEffort on: the same "How hard was the session?"
 * question as the finish sheet (0–10, the CR-10 words; session effort, never the set RPE). One tap on
 * the scale rates, saves and opens the summary (which needs no "Done"), so DONE is two taps; "סיום
 * בלי דירוג" saves without a rating. Closing the sheet saves nothing.
 */
import { useState } from 'react'
import { EffortScale } from '@/features/activities/components/fields'
import { workoutStrings } from '@/features/workout/strings'
import { useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { Sheet } from '@/ui/Sheet'

export function EffortSheet({
  open,
  onOpenChange,
  onSave,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** Saves the workout with this rating (null = skipped). */
  onSave: (effort: number | null) => Promise<void>
}) {
  const t = useStrings(workoutStrings)
  const [value, setValue] = useState<number | null>(null)
  const [busy, setBusy] = useState(false)
  const save = async (v: number | null) => {
    if (busy) return
    setBusy(true)
    try {
      await onSave(v)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Sheet
      open={open}
      onOpenChange={(o) => {
        if (!o) setValue(null)
        onOpenChange(o)
      }}
      title={t.effortTitle}
      description={t.effortHelp}
      footer={
        <Button size="lg" block variant="secondary" disabled={busy} onClick={() => void save(null)}>
          {t.finishNoRating}
        </Button>
      }
    >
      <EffortScale
        value={value}
        label={t.effortTitle}
        onChange={(v) => {
          setValue(v)
          void save(v)
        }}
      />
    </Sheet>
  )
}
