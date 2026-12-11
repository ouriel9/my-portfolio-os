/**
 * Phase 2b watch data on the focus screen (V3-WORKOUT-UX §3.1): the heart-rate chip and the live
 * kcal in the top bar, and the watch strip under it. Everything here is fed by props and draws
 * nothing without data: no watch, no recording expected, no samples → no chips, no strip.
 */
import { useState } from 'react'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import type { OpenWatchStatus, WatchAppStatus } from '@/native/watchMetrics'
import { Button } from '@/ui/Button'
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
  /** The last request to open Spotter on the watch (automatic after 20 s, or from the strip's sheet). */
  openRequest?: WatchAppStatus['openRequest']
  /** Asks the watch to open Spotter now. */
  askWatch?: () => Promise<OpenWatchStatus>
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

/**
 * "♥ 128 ③" in the zone's colour, 32 px tall: the ringed digit names the zone, so colour is never
 * the only cue. Without zones (no watch zones, no profile maximum) a neutral chip and no digit; dim
 * "♥ –" when stale; nothing without a sample.
 */
export function HrChip({ live, now }: { live: FocusLive | null | undefined; now: number }) {
  const t = useStrings(focusStrings)
  if (!live || live.hr == null || live.hrAt == null) return null
  const stale = now - live.hrAt > HR_STALE_MS
  const zone = live.zone != null && live.zone >= 1 ? Math.min(5, Math.round(live.zone)) : null
  return (
    <span
      role="img"
      aria-label={stale ? t.hrStaleA11y : zone ? t.hrChipA11y(live.hr, zone) : t.hrChipNoZoneA11y(live.hr)}
      data-hr-chip=""
      data-zone={stale ? undefined : (zone ?? 0)}
      className={cn(
        'inline-flex h-8 shrink-0 items-center gap-1 rounded-full px-2.5 text-[16px] font-bold',
        stale ? 'bg-ink/10 text-ink-3' : zone ? ZONE_FILL[zone] : 'bg-ink/10 text-ink',
      )}
    >
      <HeartIcon aria-hidden size={16} weight="fill" />
      {stale ? '–' : <Num value={live.hr} />}
      {!stale && zone != null && (
        <span aria-hidden className="grid size-[18px] place-items-center rounded-full border-[1.5px] border-current text-[11px] leading-none font-bold tabular-nums">
          {zone}
        </span>
      )}
    </span>
  )
}

/** "212 קק״ל": Garmin's kcal without the resting share (decision 17); hidden until a value arrives. */
export function KcalChip({ live }: { live: FocusLive | null | undefined }) {
  const t = useStrings(focusStrings)
  if (!live || live.kcal == null) return null
  const kcal = Math.round(live.kcal)
  return (
    <span role="img" aria-label={t.kcalChipA11y(kcal)} data-kcal-chip="" className="shrink-0">
      <Num value={kcal} unit={t.kcalUnit} className="text-[16px] font-semibold text-ink" />
    </span>
  )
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
      <Sheet open={help} onOpenChange={setHelp} title={w === 'failed' ? t.watchFailed : t.watchHelpTitle}>
        <WatchHelp live={live!} failed={w === 'failed'} />
      </Sheet>
    </>
  )
}

/** The strip's sheet: what to do, the last open request and a button that asks the watch again. */
function WatchHelp({ live, failed }: { live: FocusLive; failed: boolean }) {
  const t = useStrings(focusStrings)
  const locale = useLocale()
  const [asking, setAsking] = useState(false)
  const [answer, setAnswer] = useState<{ status: OpenWatchStatus; at: number } | null>(null)
  const req = answer ?? live.openRequest ?? null
  const ask = live.askWatch
  return (
    <div className="flex flex-col gap-3 pb-4">
      <p className="text-body text-ink-2">{failed ? t.watchFailedBody : t.watchHelpBody}</p>
      <p className="text-caption text-ink-3">{t.watchHelpSettings}</p>
      {req && (
        <p role="status" data-watch-ask={req.status} className="text-caption text-ink-2">
          {t.watchLastAsk
            .replace('{time}', `⁨${fmtDate(req.at, locale, { hour: '2-digit', minute: '2-digit' })}⁩`)
            .replace('{status}', t.watchAskStatus[req.status])}
        </p>
      )}
      {ask && (
        <Button
          size="lg"
          variant="secondary"
          block
          loading={asking}
          icon={<WatchIcon aria-hidden weight="bold" />}
          onClick={() => {
            setAsking(true)
            void ask()
              .then((status) => setAnswer({ status, at: Date.now() }))
              .finally(() => setAsking(false))
          }}
        >
          {asking ? t.watchAsking : t.watchAsk}
        </Button>
      )}
    </div>
  )
}
