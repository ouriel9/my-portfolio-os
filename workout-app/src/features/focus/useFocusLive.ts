/**
 * The workout screen's live watch data (V3-WORKOUT-UX §3.1): the session's stored heart rate (a live
 * query, kept current by `WatchMetricsSync`'s drains), the newest 'metrics' event, and the watch-app
 * status, polled every 5 s while a recording is expected. Nothing runs where there is no native
 * watch bridge or the Garmin companion is off.
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { useCallback, useEffect, useMemo, useState } from 'react'
import { useSettings } from '@/app/settings'
import { ownerSeries, zoneProfile, FALLBACK_KG } from '@/core/heartRate'
import { getHeartRate } from '@/core/heartRateStore'
import type { Session } from '@/core/types'
import { getWatchMetrics, type WatchAppStatus } from '@/native/watchMetrics'
import type { FocusLive } from './components/GarminChips'
import { focusLiveFrom, useWatchLiveValue } from './watchLive'

const POLL_MS = 5000

/** getGarminStatus every 5 s while `on` and the screen is visible. */
export function useWatchAppStatus(on: boolean): [WatchAppStatus | null, () => void] {
  const bridge = getWatchMetrics()
  const [status, setStatus] = useState<WatchAppStatus | null>(null)
  const [tick, setTick] = useState(0)
  useEffect(() => {
    if (!on || !bridge.available) {
      setStatus(null)
      return
    }
    let alive = true
    const load = () => {
      if (document.visibilityState !== 'visible') return
      void bridge.appStatus().then((s) => alive && setStatus(s))
    }
    load()
    const h = setInterval(load, POLL_MS)
    document.addEventListener('visibilitychange', load)
    return () => {
      alive = false
      clearInterval(h)
      document.removeEventListener('visibilitychange', load)
    }
  }, [bridge, on, tick])
  return [status, useCallback(() => setTick((n) => n + 1), [])]
}

export function useFocusLive(
  session: Session,
  opts: { now: number; kg: number | null; restSet: { startedAt?: number | null; completedAt: number } | null },
): FocusLive | null {
  const settings = useSettings()
  const bridge = getWatchMetrics()
  const on = bridge.available && settings.garminEnabled
  const expectRecording = on && settings.garminRecord
  const rows = useLiveQuery(() => (on ? getHeartRate(session.id) : []), [session.id, on])
  const series = useMemo(() => ownerSeries(rows), [rows])
  const event = useWatchLiveValue(on ? session.id : null)
  const [app, reload] = useWatchAppStatus(expectRecording)
  const { maxHr, restingHr } = zoneProfile(settings.profile ?? {})
  const askWatch = useCallback(async () => {
    const r = await bridge.openWatchApp()
    reload()
    return r
  }, [bridge, reload])

  if (!on) return null
  const live = focusLiveFrom({
    now: opts.now,
    series,
    event,
    metrics: session.metrics,
    maxHr,
    restingHr,
    kg: opts.kg ?? FALLBACK_KG,
    restSet: opts.restSet,
    expectRecording,
    app,
  })
  if (!live) return null
  return { ...live, openRequest: app?.openRequest ?? null, askWatch }
}
