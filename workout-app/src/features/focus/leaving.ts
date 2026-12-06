/**
 * Finishing or discarding ends the active session before the screen navigates away (summary /
 * Train). For that short moment the route must not treat "no active session" as "nothing to show
 * here" and redirect to Train on its own.
 */
let until = 0

export function markLeaving(ms = 4000) {
  until = Date.now() + ms
}

export function isLeaving(now = Date.now()) {
  return now < until
}

/** When the current leaving window ends (epoch ms; 0 = none). */
export function leavingUntil() {
  return until
}

/** The screen is gone (navigation done): a later visit without a workout redirects at once. */
export function clearLeaving() {
  until = 0
}
