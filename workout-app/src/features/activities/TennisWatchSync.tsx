/**
 * Tennis on the watch, app-wide (Android, or the e2e stand-in): the watch's match summaries into the
 * log (`tennisWatchSyncer.ts`) on start, on resume and on the plugin's 'tennis' event. Mounted on every
 * route; renders nothing.
 */
import { useEffect } from 'react'
import { getTennisWatch } from '@/native/tennisWatch'
import { createTennisWatchSyncer } from './tennisWatchSyncer'

export function TennisWatchSync() {
  useEffect(() => {
    const bridge = getTennisWatch()
    if (!bridge.available) return
    let alive = true
    const { sync } = createTennisWatchSyncer()
    const run = () => {
      if (alive) void sync()
    }
    run()

    let listener: { remove(): Promise<void> } | null = null
    void bridge
      .addListener(run)
      .then((h) => {
        if (alive) listener = h
        else void h.remove()
      })

    let app: { remove(): Promise<void> } | null = null
    void import('@capacitor/app')
      .then(({ App }) => App.addListener('resume', run))
      .then((h) => {
        if (alive) app = h
        else void h.remove()
      })
      .catch(() => undefined)
    const onVisible = () => document.visibilityState === 'visible' && run()
    document.addEventListener('visibilitychange', onVisible)

    return () => {
      alive = false
      void listener?.remove()
      void app?.remove()
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [])
  return null
}
