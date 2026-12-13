/**
 * The effort question for a workout that was saved without Spotter on screen (V3-WORKOUT-UX §4.12
 * step 4): the DONE card's Save, its dismissal, 10 minutes in DONE or the stale alarm. JS finishes
 * that session on the next start and asks "כמה קשה היה האימון ביום רביעי?" later, as a one-tap
 * chip that never blocks (like the imports' effort chip). Dropped after 7 days or once answered.
 *
 * A per-device convenience: if the browser storage is gone, the question is simply not asked.
 */
const KEY = 'spotter.effortAsk'
export const EFFORT_ASK_MAX_MS = 7 * 24 * 3600_000

export interface EffortAsk {
  sessionId: string
  /** When the workout started (the chip names its day). */
  startedAt: number
  /** When the question was queued. */
  at: number
}

export function queueEffortAsk(ask: EffortAsk) {
  try {
    localStorage.setItem(KEY, JSON.stringify(ask))
  } catch {
    /* no storage: no question */
  }
}

export function peekEffortAsk(now = Date.now()): EffortAsk | null {
  try {
    const raw = localStorage.getItem(KEY)
    if (!raw) return null
    const v = JSON.parse(raw) as Partial<EffortAsk>
    if (typeof v.sessionId !== 'string' || typeof v.at !== 'number' || typeof v.startedAt !== 'number' || now - v.at > EFFORT_ASK_MAX_MS) {
      localStorage.removeItem(KEY)
      return null
    }
    return v as EffortAsk
  } catch {
    return null
  }
}

export function clearEffortAsk() {
  try {
    localStorage.removeItem(KEY)
  } catch {
    /* nothing to clear */
  }
}
