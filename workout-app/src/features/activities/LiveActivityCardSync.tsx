/**
 * The live activity's notification card, app-wide (Android, or the e2e stand-in; V3-WORKOUT-UX
 * §4.16). Dexie holds the activity and its pauses; this keeps native's cache in step with it:
 * `start` when one goes live, `update` on every pause, resume or edit, `stop(sid)` once it ended,
 * was discarded or a restored backup took it away. The card's Pause / Resume presses are drained on
 * start, on resume and on every 'activity' event, and applied at the time they were pressed.
 * Renders nothing.
 */
import { useEffect, useRef } from 'react'
import { useSettings } from '@/app/settings'
import { useLocale } from '@/i18n'
import { getLiveActivity } from '@/native/liveActivity'
import { useLiveActivity, useRecentActivities } from './hooks'
import { applyLiveCommands, liveCardArgs } from './lib/liveCard'

export function LiveActivityCardSync() {
  const live = useLiveActivity()
  const history = useRecentActivities()
  const locale = useLocale()
  const { notificationStyle } = useSettings()
  const last = useRef<{ sid: string; key: string } | null>(null)

  /* ── Dexie → the card ── */
  useEffect(() => {
    if (live === undefined || history === undefined) return
    const bridge = getLiveActivity()
    if (!live) {
      if (last.current) void bridge.stop(last.current.sid)
      last.current = null
      return
    }
    const args = liveCardArgs(live.activity, live.state, history, locale, notificationStyle)
    const key = JSON.stringify(args)
    const prev = last.current
    if (prev?.sid === args.sid && prev.key === key) return
    if (prev && prev.sid !== args.sid) void bridge.stop(prev.sid)
    void (prev?.sid === args.sid ? bridge.update(args) : bridge.start(args))
    last.current = { sid: args.sid, key }
  }, [live, history, locale, notificationStyle])

  /* ── the card's presses → Dexie ── */
  useEffect(() => {
    const bridge = getLiveActivity()
    if (!bridge.available) return
    let alive = true
    let running = Promise.resolve()
    const drain = () => {
      running = running.then(async () => {
        if (!alive) return
        const cmds = await bridge.drain()
        if (cmds.length) await applyLiveCommands(cmds).catch(() => 0)
      })
    }
    drain()
    let listener: { remove(): Promise<void> } | null = null
    void bridge
      .addListener(() => drain())
      .then((h) => {
        if (alive) listener = h
        else void h.remove()
      })
    let app: { remove(): Promise<void> } | null = null
    void import('@capacitor/app')
      .then(({ App }) => App.addListener('resume', drain))
      .then((h) => {
        if (alive) app = h
        else void h.remove()
      })
      .catch(() => undefined)
    const onVisible = () => document.visibilityState === 'visible' && drain()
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
