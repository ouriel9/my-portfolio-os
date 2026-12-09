/**
 * v3 (b, phase 2a): React hooks of the import screens: the Health Connect status (refreshed on
 * visibility), the import cursor and inbox rows (live), and the effort chips.
 */
import { useCallback, useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { IMPORT_HC_KEY, readCursor, type HcImportCursor } from '@/core/importCursor'
import type { Activity } from '@/core/types'
import { getHealthConnect, webHealthConnect, type HcStatus } from '@/native/healthConnect'
import { effortPrompts, EFFORT_PROMPT_MS, IMPORT_INBOX_KEY, readInbox, type ImportInbox } from './inbox'

/** Health Connect's status; null while the first read runs. `refresh` reads it again. */
export function useHcStatus(): { status: HcStatus | null; refresh: () => Promise<HcStatus> } {
  const [status, setStatus] = useState<HcStatus | null>(null)
  const refresh = useCallback(async () => {
    const next = await getHealthConnect()
      .getStatus()
      .catch(() => webHealthConnect.getStatus())
    setStatus(next)
    return next
  }, [])
  useEffect(() => {
    let alive = true
    const load = () => {
      if (document.visibilityState !== 'visible') return
      void getHealthConnect()
        .getStatus()
        .then((s) => alive && setStatus(s))
        .catch(async () => alive && setStatus(await webHealthConnect.getStatus()))
    }
    load()
    document.addEventListener('visibilitychange', load)
    return () => {
      alive = false
      document.removeEventListener('visibilitychange', load)
    }
  }, [])
  return { status, refresh }
}

/** The import cursor (`import.hc`), live. */
export function useImportCursor(): HcImportCursor | undefined {
  return useLiveQuery(async () => readCursor((await db.meta.get(IMPORT_HC_KEY))?.value), [])
}

/** The inbox (`import.inbox`), live. */
export function useInbox(): ImportInbox | undefined {
  return useLiveQuery(async () => readInbox((await db.meta.get(IMPORT_INBOX_KEY))?.value), [])
}

/** Imported activities of the last 8 days (the effort chips and the removed prompts read them). */
export function useRecentImported(now = Date.now()): Activity[] | undefined {
  const from = now - EFFORT_PROMPT_MS - 24 * 60 * 60_000
  // Rounded to the minute so the query is not rebuilt on every render.
  const key = Math.floor(from / 60_000)
  return useLiveQuery(() => db.activities.where('startedAt').above(key * 60_000).toArray(), [key])
}

/** The effort chips to show now, newest first. */
export function useEffortPrompts(): Activity[] | undefined {
  const inbox = useInbox()
  const recent = useRecentImported()
  return useMemo(() => (inbox && recent ? effortPrompts(recent, inbox) : undefined), [inbox, recent])
}

/** The activities "removed in Garmin Connect" (still present here), in the inbox's order. */
export function useRemovedActivities(): Activity[] | undefined {
  const inbox = useInbox()
  const ids = inbox?.removed ?? []
  const idsKey = ids.join(',')
  return useLiveQuery(async () => {
    if (!ids.length) return []
    const rows = await db.activities.bulkGet(ids)
    return rows.filter((a): a is Activity => !!a)
  }, [idsKey])
}

/** "5 min ago" style relative time for the status lines. */
export function agoParts(at: number, now = Date.now()): { unit: 'now' | 'min' | 'hours' | 'days'; n: number } {
  const min = Math.max(0, Math.floor((now - at) / 60_000))
  if (min < 1) return { unit: 'now', n: 0 }
  if (min < 60) return { unit: 'min', n: min }
  const h = Math.floor(min / 60)
  if (h < 24) return { unit: 'hours', n: h }
  return { unit: 'days', n: Math.floor(h / 24) }
}
