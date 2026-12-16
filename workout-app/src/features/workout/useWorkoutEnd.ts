/**
 * The estimated end of the live lifting workout (3.2, requests §17), for the focus top line and the
 * classic header. Reads the session's sets live (a set logged, added or deleted moves it at once),
 * the lifter's recent set lengths (the fallback before this workout has two timed sets) and the
 * clock every 15 s (a rest that runs long moves it later). What it returns is quiet: a whole minute
 * that changes only when the estimate moves a minute or more (`stableEnd`). Null for a stretch
 * session and when nothing is left.
 */
import { useMemo, useRef } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { estimateEnd, historySetSec, stableEnd, type EtaSet } from '@/core/endEstimate'
import { isLifting } from '@/core/kinds'
import type { Session } from '@/core/types'
import { etaSets } from './eta'
import { useNow } from './hooks'

/** Recent finished lifting sessions read for the history fallback. */
const HISTORY_SESSIONS = 3

export interface WorkoutEndLive {
  /** Sets skipped in focus mode. */
  skipped?: readonly string[]
  /** The set being worked now (focus mode's working phase) and its start. */
  current?: { setId: string; startedAt: number } | null
  /** When the rest running now ends (epoch ms), or its seconds left while paused. */
  restEndsAt?: number | null
  restPausedLeftSec?: number | null
}

export function useWorkoutEnd(session: Pick<Session, 'id' | 'kind' | 'exercises' | 'endedAt'> | null | undefined, live: WorkoutEndLive = {}): number | null {
  const id = session && session.endedAt == null && isLifting(session) ? session.id : null
  const sets = useLiveQuery(() => (id ? db.sets.where('sessionId').equals(id).toArray() : []), [id])
  const history = useLiveQuery(async () => {
    if (!id) return null
    const recent: string[] = []
    await db.sessions
      .orderBy('startedAt')
      .reverse()
      .until(() => recent.length >= HISTORY_SESSIONS)
      .each((s) => {
        if (s.id !== id && s.endedAt != null && isLifting(s)) recent.push(s.id)
      })
    if (!recent.length) return null
    const rows = await db.sets.where('sessionId').anyOf(recent).toArray()
    return historySetSec(rows.map((s): EtaSet => ({ done: s.done, restSec: 0, startedAt: s.startedAt ?? null, completedAt: s.completedAt })))
  }, [id])
  const now = useNow(15_000, id != null)
  const skippedKey = (live.skipped ?? []).join(',')
  const currentId = live.current?.setId ?? null
  const currentAt = live.current?.startedAt ?? null
  const { restEndsAt = null, restPausedLeftSec = null } = live

  const raw = useMemo(() => {
    if (!id || !session || !sets) return null
    const restLeftSec = restPausedLeftSec ?? (restEndsAt != null ? Math.max(0, (restEndsAt - now) / 1000) : 0)
    return estimateEnd({
      now,
      sets: etaSets(session, sets, {
        skipped: skippedKey ? skippedKey.split(',') : [],
        current: currentId && currentAt != null ? { setId: currentId, startedAt: currentAt } : null,
      }),
      restLeftSec,
      historySetSec: history ?? null,
    })
  }, [id, session, sets, history, now, skippedKey, currentId, currentAt, restEndsAt, restPausedLeftSec])

  // The minute on screen moves only when the estimate is a full minute away (idempotent per render).
  const shown = useRef<number | null>(null)
  shown.current = stableEnd(shown.current, raw)
  return shown.current
}
