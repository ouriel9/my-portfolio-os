/**
 * The "walk to the station" card (V3-WORKOUT-UX §3.2): REST · next exercise, and GO · intro until
 * the first set of the exercise is logged.
 *
 *   ┌─ הבא ─────────────────────────┐
 *   │               פרפר הפוך בפולי │  24 px semibold
 *   │    סט 1 מתוך 4 · 15 ק״ג × 12  │  18 px
 *   │ [ מושב 3 ]   [ גובה פולי 14 ]  │  memo chips, 20 px, raised
 *
 * No memo: the name and the set line only. No memo and the exercise was never done before: the
 * "how to set up the machine? Details" link. GO · intro (`now`): the exercise block right above
 * already names the exercise and the set, so the card keeps only the memo chips or the link.
 */
import type { ReactNode } from 'react'
import type { ExerciseMemoItem, LogType } from '@/core/types'
import { useStrings } from '@/i18n'
import { tpl } from '@/features/workout/tpl'
import { cn } from '@/ui/cn'
import { CaretUpIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import type { FocusValues, PlanSet } from '../machine'
import { focusStrings } from '../strings'
import { Load } from './Load'

export function StationCard({
  name,
  set,
  values,
  logType,
  perHand,
  memo,
  firstTime,
  showValues,
  compact,
  now = false,
  hint = true,
  header = true,
  lead,
  onDetails,
}: {
  name: string
  set: PlanSet
  values: FocusValues
  logType: LogType
  perHand: boolean
  memo: readonly ExerciseMemoItem[] | undefined
  firstTime: boolean
  /** REST: the set line names the load; GO shows it in the hero instead. */
  showValues: boolean
  compact: boolean
  /** GO · intro: no "next" header, no name and set lines. */
  now?: boolean
  /** The "How to set up the machine?" link of a first time (off when the screen is crowded). */
  hint?: boolean
  /** The "הבא" header line (off when the screen is crowded; the a11y label keeps it). */
  header?: boolean
  /** The next exercise's loop (§3.13), at the start side of the name and the set line (REST · next exercise). */
  lead?: ReactNode
  onDetails: () => void
}) {
  const t = useStrings(focusStrings)
  const items = (memo ?? []).filter((i) => i.key.trim() || i.value.trim())
  const setText = tpl(set.kind === 'warmup' ? t.warmupOf : t.setOf, { n: <Num value={set.number} />, m: <Num value={set.of} /> })
  return (
    <section
      data-station-card={now ? 'now' : 'next'}
      aria-label={now ? t.setup : `${t.stationNext}: ${name}`}
      className={cn('flex w-full shrink-0 flex-col gap-1.5 rounded-lg border border-line bg-surface px-4', now ? 'py-2' : lead ? 'py-2.5' : 'py-3')}
    >
      {!now && (
        <div className={cn(lead && 'flex items-center gap-3')}>
          {lead}
          <div className={cn('flex flex-col gap-1.5', lead && 'min-w-0 flex-1')}>
            {header && <p className="text-[15px] leading-tight font-medium text-ink-3">{t.stationNext}</p>}
            <h2
              className={cn(
                'font-semibold text-ink [overflow-wrap:anywhere]',
                compact ? (lead ? 'line-clamp-2 text-[20px] leading-tight' : 'truncate text-[20px] leading-tight') : 'line-clamp-2 text-[24px] leading-[1.2]',
              )}
            >
              {name}
            </h2>
            <p className="text-[18px] leading-tight text-ink-2">
              {setText}
              {showValues && (
                <>
                  <span aria-hidden className="text-ink-3">
                    {' · '}
                  </span>
                  <Load values={values} logType={logType} perHand={perHand} />
                </>
              )}
            </p>
          </div>
        </div>
      )}
      {items.length > 0 ? (
        <ul className="mt-0.5 flex flex-wrap gap-2" aria-label={t.setup}>
          {items.map((i, k) => (
            <li key={k} className="rounded-md bg-raised px-3 py-1 text-[20px] leading-tight font-semibold text-ink light:bg-tonal">
              {[i.key.trim(), i.value.trim()].filter(Boolean).join(' ')}
            </li>
          ))}
        </ul>
      ) : firstTime && hint ? (
        <button type="button" onClick={onDetails} className="press -ms-2 inline-flex min-h-12 items-center gap-1.5 self-start rounded-md px-2 text-[16px] font-medium text-ink underline decoration-ink-3 underline-offset-4 active:bg-press">
          {t.stationSetup}
          <CaretUpIcon aria-hidden size={16} weight="bold" />
        </button>
      ) : null}
    </section>
  )
}
