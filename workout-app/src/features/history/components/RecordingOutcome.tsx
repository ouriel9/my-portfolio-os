/**
 * v3 (Garmin 2b, V3 row 19): one line on how the watch's recording ended ("נשמר ב-Garmin Connect",
 * "נשמר בשני חלקים", "ההקלטה בשעון נכשלה", "לא הוקלט בשעון"). Draws nothing without an outcome.
 */
import { useSettings } from '@/app/settings'
import type { Session } from '@/core/types'
import { useStrings } from '@/i18n'
import { CloudCheckIcon, WarningCircleIcon, WatchIcon } from '@/ui/icons'
import { hrStrings } from '../hrStrings'
import { recordingOutcome } from '../lib/recordingOutcome'

export function RecordingOutcomeLine({ session, className }: { session: Pick<Session, 'metrics'>; className?: string }) {
  const t = useStrings(hrStrings)
  const settings = useSettings()
  const o = recordingOutcome(session, settings)
  if (!o) return null
  const Icon = o.kind === 'failed' ? WarningCircleIcon : o.kind === 'notRecorded' ? WatchIcon : CloudCheckIcon
  const text = o.kind === 'saved' ? t.outcomeSaved : o.kind === 'parts' ? t.outcomeParts(o.n) : o.kind === 'failed' ? t.outcomeFailed : t.outcomeNone
  return (
    <p data-recording-outcome={o.kind} className={`flex items-center gap-2 text-body ${o.kind === 'failed' ? 'text-ink' : 'text-ink-2'} ${className ?? ''}`}>
      <Icon aria-hidden size={20} className="shrink-0" />
      <span>{text}</span>
    </p>
  )
}
