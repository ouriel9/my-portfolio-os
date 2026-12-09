/**
 * Phase 2b watch data on the focus screen (V3-WORKOUT-UX §3.1): the heart-rate chip and the live
 * kcal in the top bar, and the watch strip under it. Everything here is fed by props and draws
 * nothing without data: no watch, no recording expected, no samples → no chips, no strip.
 */
import { useState } from 'react'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { HeartIcon, WatchIcon, WarningCircleIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { focusStrings } from '../strings'

/** Live watch data for the workout screen (filled by the watch bridge; null fields are unknown). */
export interface FocusLive {
  /** Heart rate, bpm, and when it was measured (epoch ms). */
  hr?: number | null
  hrAt?: number | null
  /** Heart-rate zone 1–5. */
  zone?: number | null
  /** Calories so far, kcal. */
  kcal?: number | null
  /** REST: heart rate at the set's end and now (the recovery line). */
  recovery?: { from: number; to: number } | null
  /** The last 3 minutes of heart rate (one sample every few seconds), for the sparkline. */
  spark?: readonly number[] | null
  /**
   * The watch recording: `waiting` = expected (garminRecord) but no `hello` yet; `recording`;
   * `failed` after `rec failed`. Null = no recording expected.
   */
  watch?: 'waiting' | 'recording' | 'failed' | null
}

/** A sample older than this shows the chip dim with "–". */
export const HR_STALE_MS = 15_000

const ZONE_FILL: Record<number, string> = {
  1: 'bg-ink/15 text-ink',
  2: 'bg-day-a text-on-day-a',
  3: 'bg-go text-go-ink',
  4: 'bg-day-b text-on-day-b',
  5: 'bg-danger text-on-primary',
}

/** "♥ 128" in the zone's colour, 32 px tall; dim "♥ –" when stale; nothing without a sample. */
export function HrChip({ live, now }: { live: FocusLive | null | undefined; now: number }) {
  const t = useStrings(focusStrings)
  if (!live || live.hr == null || live.hrAt == null) return null
  const stale = now - live.hrAt > HR_STALE_MS
  const zone = Math.min(5, Math.max(1, Math.round(live.zone ?? 1)))
  return (
    <span
      role="img"
      aria-label={stale ? t.hrStaleA11y : t.hrChipA11y(live.hr, zone)}
      data-hr-chip=""
      className={cn('inline-flex h-8 shrink-0 items-center gap-1 rounded-full px-2.5 text-[16px] font-bold', stale ? 'bg-ink/10 text-ink-3' : ZONE_FILL[zone])}
    >
      <HeartIcon aria-hidden size={16} weight="fill" />
      {stale ? '–' : <Num value={live.hr} />}
    </span>
  )
}

/** "212 קק״ל" (hidden until a value arrives). */
export function KcalChip({ live }: { live: FocusLive | null | undefined }) {
  const t = useStrings(focusStrings)
  if (!live || live.kcal == null) return null
  return <Num value={Math.round(live.kcal)} unit={t.kcalUnit} className="shrink-0 text-[16px] font-semibold text-ink" />
}

/** The 32 px strip while a recording is expected and the watch app is not open, or after it failed. */
export function WatchStrip({ live, asChip }: { live: FocusLive | null | undefined; asChip?: boolean }) {
  const t = useStrings(focusStrings)
  const [help, setHelp] = useState(false)
  const w = live?.watch
  if (w !== 'waiting' && w !== 'failed') return null
  const text = w === 'failed' ? t.watchFailed : t.watchStrip
  return (
    <>
      {asChip ? (
        <button type="button" onClick={() => setHelp(true)} aria-label={text} className="press inline-flex h-8 shrink-0 items-center gap-0.5 rounded-full bg-day-b px-2 text-on-day-b">
          <WatchIcon aria-hidden size={18} weight="bold" />!
        </button>
      ) : (
        <button
          type="button"
          onClick={() => setHelp(true)}
          data-watch-strip={w}
          className={cn('press flex h-8 w-full shrink-0 items-center justify-center gap-2 px-4 text-[15px] font-semibold', w === 'failed' ? 'bg-danger/15 text-ink' : 'bg-day-b text-on-day-b')}
        >
          {w === 'failed' ? <WarningCircleIcon aria-hidden size={18} weight="bold" /> : <WatchIcon aria-hidden size={18} weight="bold" />}
          <span className="truncate">{text}</span>
        </button>
      )}
      <Sheet open={help} onOpenChange={setHelp} title={t.watchHelpTitle}>
        <p className="pb-4 text-body text-ink-2">{t.watchHelpBody}</p>
      </Sheet>
    </>
  )
}

/** Live watch data for the screen. The watch lane feeds it; until then there is none and nothing draws. */
export function useFocusLive(): FocusLive | null {
  return null
}
