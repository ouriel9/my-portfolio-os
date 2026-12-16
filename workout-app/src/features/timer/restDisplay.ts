/**
 * How the rest count reads (3.2.0, requests §9, DECISIONS D57): two settings in the "Rest timer"
 * group, `Settings.restCountUp` and `Settings.restShowTotal`, for the phone and the watch alike.
 *
 *  - direction: the time left (default, as before) or the time since the rest began;
 *  - total: the time alone (default) or with the rest's length, "1:22 / 2:00".
 *
 * What does not change: the ring, the drain bar and the colours keep showing the time left, and
 * past the end every count reads the overtime, "+0:26", in both directions and without a total.
 *
 * The watch gets both as `rd` (bit 1 counts up, bit 2 shows the total; absent = 0) with the
 * workout state and draws its rest screen with them (MainView.restCount). The phone's screens (the
 * workout screen, the rest bar, focus mode, the notification card) are a later lane: they format
 * the count with `restClock` below.
 */
import type { Settings } from '@/core/types'

export const RD_UP = 1
export const RD_TOTAL = 2

export type RestDisplay = Pick<Settings, 'restCountUp' | 'restShowTotal'>

/** `rd` for the watch: 0 for the default (then not sent). */
export const restDisplayBits = (s: Partial<RestDisplay>): number => (s.restCountUp ? RD_UP : 0) | (s.restShowTotal ? RD_TOTAL : 0)

/** Seconds as m:ss, or h:mm:ss from an hour on (the watch's Ui.clock). */
export function clock(secs: number): string {
  const t = Math.abs(Math.trunc(secs))
  const h = Math.floor(t / 3600)
  const m = Math.floor((t % 3600) / 60)
  const s = t % 60
  const ss = String(s).padStart(2, '0')
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${ss}` : `${m}:${ss}`
}

/**
 * The rest count as the owner chose it. `leftSec` is the time left (below 0: overtime), `totalSec`
 * the rest's length. Returns the count and the total apart, so a screen can draw the total smaller
 * (or on a line below when it does not fit); `total` is '' when not shown.
 */
export function restClock(leftSec: number, totalSec: number, d: Partial<RestDisplay>): { count: string; total: string } {
  if (leftSec < 0) return { count: `+${clock(-leftSec)}`, total: '' }
  const shown = d.restCountUp ? Math.max(0, totalSec - leftSec) : leftSec
  return { count: clock(shown), total: d.restShowTotal && totalSec > 0 ? clock(totalSec) : '' }
}
