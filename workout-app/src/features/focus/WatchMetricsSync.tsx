/**
 * Garmin 2b, app-wide (Android, or the e2e stand-in): drains the watch's heart rate, calories and
 * recording status into Dexie (`watchSync.ts`), on start, on resume and on every 'metrics' event
 * (at most one drain per session every 2 s), and feeds the newest event to the workout screen
 * (`watchLive.ts`). Mounted on every route: the watch's `rec saved` arrives after the workout was
 * saved and the screen closed. Renders nothing.
 */
import { useEffect } from 'react'
import { db } from '@/core/db'
import { getWatchMetrics } from '@/native/watchMetrics'
import { noteWatchRead, noteWatchUpdate } from './watchLive'
import { createWatchDrainer, drainWatchMetrics, recentWatchSessions } from './watchSync'

export function WatchMetricsSync() {
  useEffect(() => {
    const bridge = getWatchMetrics()
    if (!bridge.available) return
    let alive = true
    const drainer = createWatchDrainer((sid) =>
      drainWatchMetrics(sid, {
        bridge: {
          ...bridge,
          get: async (s) => {
            const r = await bridge.get(s)
            noteWatchRead(r)
            return r
          },
        },
      }),
    )
    const all = () =>
      void Promise.all([recentWatchSessions(), import('@/features/activities/tennisWatchDrain').then((m) => m.recentWatchTennis(db))])
        .then(([sessions, matches]) => [...sessions, ...matches])
        .then((ids) => {
          if (alive) for (const id of ids) void drainer.now(id)
        })
        .catch(() => undefined)
    all()

    let listener: { remove(): Promise<void> } | null = null
    void bridge
      .addListener((u) => {
        noteWatchUpdate(u)
        void drainer.drain(u.sid)
      })
      .then((h) => {
        if (alive) listener = h
        else void h.remove()
      })

    let app: { remove(): Promise<void> } | null = null
    void import('@capacitor/app')
      .then(({ App }) => App.addListener('resume', all))
      .then((h) => {
        if (alive) app = h
        else void h.remove()
      })
      .catch(() => undefined)
    const onVisible = () => document.visibilityState === 'visible' && all()
    document.addEventListener('visibilitychange', onVisible)

    return () => {
      alive = false
      drainer.dispose()
      void listener?.remove()
      void app?.remove()
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [])
  return null
}
