/**
 * The effort question for a workout saved without Spotter on screen (V3-WORKOUT-UX §4.12 step 4):
 * "כמה קשה היה האימון ביום רביעי?" with the 0–10 scale and "דילוג", on Train under the header,
 * the same one-tap shape as the imports' question. Never blocking; dropped after 7 days, once
 * answered or skipped (effortAsk.ts). Only when Settings asks for session effort at all.
 */
import { useId, useState } from 'react'
import { useSettings } from '@/app/settings'
import { setSessionEffort } from '@/core/effort'
import { EffortScale } from '@/features/activities/components/fields'
import { focusStrings } from '@/features/focus/strings'
import { tplText } from '@/features/workout/tpl'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { toast } from '@/ui/Toaster'
import { clearEffortAsk, peekEffortAsk } from '../effortAsk'

export function WorkoutEffortPrompt() {
  const t = useStrings(focusStrings)
  const locale = useLocale()
  const settings = useSettings()
  const [ask, setAsk] = useState(() => peekEffortAsk())
  const qid = useId()
  if (!ask || !settings.askSessionEffort) return null
  // Hebrew weekdays read "יום רביעי"; the copy already says "ביום".
  const day = fmtDate(ask.startedAt, locale, { weekday: 'long' }).replace(/^יום\s+/u, '')
  const question = tplText(t.effortChip, { day })
  const done = () => {
    clearEffortAsk()
    setAsk(null)
  }
  return (
    <section data-effort-ask="" className="mx-4 mt-4 flex flex-col gap-3 rounded-lg bg-surface px-4 pt-3 pb-1 light:border light:border-line">
      <p id={qid} className="text-body text-ink">
        {question}
      </p>
      <EffortScale
        value={null}
        onChange={(v) => {
          done()
          void setSessionEffort(ask.sessionId, v).then(() => toast(t.effortSaved))
        }}
        label={question}
        labelId={qid}
        size="md"
      />
      <div className="flex justify-end">
        <Button variant="ghost" className="-me-3" onClick={done}>
          {t.effortSkip}
        </Button>
      </div>
    </section>
  )
}
