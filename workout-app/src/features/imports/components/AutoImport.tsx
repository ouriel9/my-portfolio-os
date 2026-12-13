/**
 * v3 (b, phase 2a): the Health Connect import on open and resume (V3-SPEC §7.5 "Flow"): when the
 * import is on, a run starts when the app comes to the front, at most every 15 minutes (the run
 * checks the spacing itself). Nothing runs in the background. The pipeline loads as its own chunk,
 * and only when the import is on. A run that added or queued something says so with "View".
 * Renders nothing; mounted once inside the router (App.tsx).
 */
import { useEffect, useRef } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useLocation } from 'wouter'
import { db } from '@/core/db'
import { routes } from '@/app/routes'
import { useAnnounce } from './announce'

export function AutoImport() {
  const enabled = useLiveQuery(async () => (await db.settings.get('app'))?.healthConnectImport?.enabled === true, [])
  const [location] = useLocation()
  const announce = useAnnounce()
  const announceRef = useRef(announce)
  announceRef.current = announce
  const onboarding = location.startsWith(routes.onboarding)

  useEffect(() => {
    if (!enabled || onboarding) return
    let alive = true
    const go = () => {
      if (document.visibilityState !== 'visible') return
      void import('../healthConnectRun')
        .then(({ runHealthConnectImport }) => runHealthConnectImport())
        .then((o) => {
          if (alive && o.status === 'done') announceRef.current(o.result, true)
        })
        .catch(() => undefined)
    }
    go()
    document.addEventListener('visibilitychange', go)
    return () => {
      alive = false
      document.removeEventListener('visibilitychange', go)
    }
  }, [enabled, onboarding])

  return null
}
