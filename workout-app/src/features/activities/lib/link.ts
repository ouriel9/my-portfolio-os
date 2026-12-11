/**
 * v3 warm-ups linked to a lifting session (§6.1 "Part of today's workout", §6.5 "Add cardio").
 * The toggle is offered while a lifting session is live or ended in the last 2 h. A linked
 * activity is folded into its session in History, gets no mark of its own on the week strip, and
 * its minutes inside the session are removed from the lifting energy estimate
 * (core/energy `linkedWarmupSec`).
 */
import { db, type FormaDB } from '@/core/db'
import { isLifting } from '@/core/kinds'
import { getActiveSession } from '@/core/repo'
import type { Session } from '@/core/types'

export const LINK_WINDOW_MS = 2 * 60 * 60_000

/**
 * The lifting session an activity logged at `now` can be part of: the live one, else the newest
 * that ended within the last 2 h. Null when none.
 */
export function linkableSession<T extends Pick<Session, 'id' | 'kind' | 'startedAt' | 'endedAt'>>(sessions: readonly T[], now: number): T | null {
  const lifting = sessions.filter((s) => isLifting(s) && s.startedAt <= now)
  const live = lifting.filter((s) => s.endedAt == null).sort((a, b) => b.startedAt - a.startedAt)[0]
  if (live) return live
  const recent = lifting
    .filter((s) => s.endedAt != null && s.endedAt <= now && now - s.endedAt <= LINK_WINDOW_MS)
    .sort((a, b) => b.endedAt! - a.endedAt!)
  return recent[0] ?? null
}

/**
 * When the answer of `linkableSession` next changes by the clock alone: the end of a finished
 * session's 2-hour window. Null for a live session (its end is a database change, which the live
 * query sees) or for none (a new session is a database change too).
 */
export function linkWindowEndsAt(s: Pick<Session, 'endedAt'> | null | undefined): number | null {
  return s && s.endedAt != null ? s.endedAt + LINK_WINDOW_MS : null
}

/** How far back `findLinkableSession` reads finished sessions by start time. */
export const LINK_LOOKBACK_MS = 24 * 60 * 60_000

/** `linkableSession` over the database: the live session (by scan) and those started in the last day. */
export async function findLinkableSession(d: FormaDB = db, now = Date.now()): Promise<Session | null> {
  const [live, recent] = await Promise.all([getActiveSession(d), d.sessions.where('startedAt').between(now - LINK_LOOKBACK_MS, now, true, true).toArray()])
  return linkableSession(live ? [live, ...recent.filter((s) => s.id !== live.id)] : recent, now)
}
