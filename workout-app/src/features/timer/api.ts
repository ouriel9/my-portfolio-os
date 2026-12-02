/**
 * Public rest-timer API for other features (workout logging calls these).
 * The timer module owns the implementation details (native notification sync,
 * sound/vibration, keep-awake). Remaining time is derived from `endsAt`.
 */
import { useTimer, type RestMeta } from './timerStore'

export type { RestMeta }

/** Start (or restart) a rest of `seconds`. */
export function startRest(seconds: number, meta: RestMeta) {
  useTimer.getState().start(seconds, meta)
}

export function adjustRest(deltaSec: number) {
  useTimer.getState().adjust(deltaSec)
}

export function skipRest() {
  useTimer.getState().skip()
}
