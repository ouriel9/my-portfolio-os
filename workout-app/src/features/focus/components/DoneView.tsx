/**
 * Every set is logged or skipped: a calm summary (working sets, duration, volume) above the big
 * "Finish workout" button, with the full log one tap away for a last check. `correction` is the
 * quick entry for the set that ended the workout (it had no rest to be corrected in).
 */
import type { ReactNode } from 'react'
import { useLatestBodyweight } from '@/app/hooks'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { useStrings } from '@/i18n'
import { Num } from '@/ui/Num'
import { tpl } from '@/features/workout/tpl'
import { MinutesText, VolumeText } from '@/features/workout/components/LoadText'
import { useNow } from '@/features/workout/hooks'
import { liveTotals } from '@/features/workout/logic'
import { CheckCircleIcon } from '@/ui/icons'
import { focusStrings } from '../strings'

export function DoneView({
  session,
  sets,
  lookup,
  correction,
}: {
  session: Session
  sets: WorkoutSet[]
  lookup: (id: string) => ExerciseDef
  correction?: ReactNode
}) {
  const t = useStrings(focusStrings)
  const now = useNow(15_000)
  const bw = useLatestBodyweight() ?? null
  const totals = liveTotals(sets, (id) => traitsOf(lookup(id)), session.bodyweightKg ?? bw)
  // Every set is logged or skipped here: the open ones were skipped (finishing leaves them out).
  const skipped = sets.filter((s) => !s.done).length
  const title = skipped === 0 ? t.doneTitle : skipped === 1 ? t.doneSkippedOne : tpl(t.doneSkippedMany, { count: <Num value={skipped} /> })
  return (
    <section aria-labelledby="focus-done-title" className={correction ? 'flex flex-1 flex-col justify-center gap-5' : 'flex flex-1 flex-col justify-center gap-6'}>
      {correction ? (
        // With the last set's quick entry: a one-line heading, so all of it fits a small phone.
        <div className="flex items-center gap-2">
          <CheckCircleIcon aria-hidden size={30} weight="fill" className="shrink-0 text-success" />
          <h1 id="focus-done-title" className="font-condensed text-[1.75rem] leading-tight font-bold text-ink">
            {title}
          </h1>
        </div>
      ) : (
        <div className="flex flex-col gap-2">
          <CheckCircleIcon aria-hidden size={40} weight="fill" className="text-success" />
          <h1 id="focus-done-title" className="font-condensed text-[2rem] leading-tight font-bold text-ink">
            {title}
          </h1>
          <p className="text-body text-ink-2">{skipped ? t.doneSkippedBody : t.doneBody}</p>
        </div>
      )}
      {correction}
      <dl className="grid grid-cols-3 gap-3">
        <Stat label={t.doneSets} value={<Num value={totals.done} condensed />} />
        <Stat label={t.doneDuration} value={<MinutesText seconds={(now - session.startedAt) / 1000} />} />
        <Stat label={t.doneVolume} value={<VolumeText kg={totals.volumeKg} />} />
      </dl>
    </section>
  )
}

function Stat({ label, value }: { label: string; value: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-1 rounded-lg bg-surface px-3 py-3">
      <dt className="text-caption text-ink-2">{label}</dt>
      <dd className="text-[1.25rem] leading-tight font-bold break-words text-ink">{value}</dd>
    </div>
  )
}
