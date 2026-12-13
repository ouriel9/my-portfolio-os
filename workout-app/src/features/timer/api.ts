/**
 * Public rest-timer API for other features (workout logging calls these).
 * The timer module owns the implementation details (native notification sync,
 * sound/vibration, keep-awake). Remaining time is derived from `endsAt`.
 *
 *   startRest(120, { label: 'לחיצת חזה', next: 'הבא: סט 3 · 80 ק״ג × 8' })   // after a set is ticked
 *   adjustRest(+15) · skipRest() · pauseRest() · resumeRest() · updateRestMeta({ next })
 *   const clock = useRestClock()        // { active, paused, remainingSec, fraction, … } ticking once per second
 *   useKeepAwake(sessionInProgress)     // on the workout screen (honours settings.keepScreenOn)
 *   <RestDock />                        // from './RestDock', bottom of the workout screen
 *
 * App start (main.tsx, lead): `initRestTimerSync()` from './sync'.
 */
import { ensureRestTimerPermissions } from '@/native/restTimer'
import { timerPlatform } from './platform'
import { initRestTimerSync } from './sync'
import { useTimerPrefs } from './timerPrefs'
import { isTimerActive, useTimer, type RestMeta } from './timerStore'

export type { RestMeta }
export { initRestTimerSync } from './sync'
export { useRestClock, type RestClock } from './useRestClock'
export { useKeepAwake } from './useKeepAwake'
export { useLargeText } from './useLargeText'
export { useTimerPermissions } from './useTimerPermissions'

/** Start (or restart) a rest of `seconds`. */
export function startRest(seconds: number, meta: RestMeta) {
  initRestTimerSync() // idempotent safety net; main.tsx normally did it already
  useTimer.getState().start(seconds, meta)
  void askPermissionInContext()
}

export function adjustRest(deltaSec: number) {
  useTimer.getState().adjust(deltaSec)
}

export function skipRest() {
  useTimer.getState().skip()
}

/**
 * v3: the next set was ticked, so the dock's green "rest is over" state (it names that set) goes.
 * No-op while a rest is running or paused.
 */
export function dismissRestOver() {
  const s = useTimer.getState()
  if (s.endsAt == null && s.pausedLeftSec == null && s.meta != null) s.skip()
}

export function pauseRest() {
  useTimer.getState().pause()
}

export function resumeRest() {
  useTimer.getState().resume()
}

/**
 * Refresh the running rest's text (dock, scoreboard, Android notification), e.g. when the set
 * named in `next` is edited during the rest. Ignored when no rest is running.
 */
export function updateRestMeta(patch: Partial<RestMeta>) {
  useTimer.getState().updateMeta(patch)
}

/** The running (or paused) rest's meta; null when no rest is running. */
export function getRestMeta(): RestMeta | null {
  const s = useTimer.getState()
  return isTimerActive(s) ? s.meta : null
}

export function isRestActive(): boolean {
  return isTimerActive(useTimer.getState())
}

/**
 * Bidi helpers for plain strings such as `RestMeta.next`: `ltrRun("80 ק״ג × 8")` keeps one run in
 * order inside Hebrew text; `bidiSafe(sentence)` does it for every number run. The timer applies
 * `bidiSafe` to `meta.next` itself, so passing the plain localized sentence is fine.
 */
export { bidiSafe, ltrRun } from './bidi'

/**
 * The first rest is the moment the notification permission makes sense (docs: request in context,
 * not at launch). Asked once; later changes happen in Settings.
 */
async function askPermissionInContext() {
  const prefs = useTimerPrefs.getState()
  if (prefs.permissionAsked) return
  const platform = timerPlatform()
  if (platform === 'web') return // browsers: only from the explicit button in Settings
  prefs.markPermissionAsked()
  try {
    if (platform === 'android') await ensureRestTimerPermissions()
    else {
      const { LocalNotifications } = await import('@capacitor/local-notifications')
      const st = await LocalNotifications.checkPermissions()
      if (st.display === 'prompt' || st.display === 'prompt-with-rationale') await LocalNotifications.requestPermissions()
    }
  } catch {
    /* the in-app timer works regardless */
  }
}
