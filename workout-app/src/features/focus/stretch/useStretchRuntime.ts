/**
 * The guided session's runtime around the focus controller (V3-SPEC §9.4–9.6):
 *  - the get-ready: `ready` at auto pace starts its countdown by itself (PREPARE) while the screen is up;
 *  - screen-off and interruptions (§9.6): with the watch app open the session goes on (the watch
 *    counts and sends ae / as); without it the session PAUSES when the app is hidden, and on return
 *    the resume sheet offers "Continue from …" (the default) or "Jump to where the plan would be now";
 *    leaving the screen inside the app pauses it the same way (no sheet);
 *  - keep-awake while the session runs (unless Settings › screen awake is off);
 *  - the cues of §9.5 on every transition, fresh ones only (a jump to now plays nothing).
 *
 * The app's foreground is `document.visibilityState` on the web and Capacitor's appStateChange on
 * Android (the WebView keeps reporting "visible" in the background).
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { useSettings } from '@/app/settings'
import { acquireKeepAwake } from '@/native/keepAwake'
import { getWatchMetrics } from '@/native/watchMetrics'
import { isAutoNow, type FocusPlan, type FocusState } from '../machine'
import type { FocusController } from '../useFocusController'
import { useWatchAppStatus } from '../useFocusLive'
import { playStretchCue, type CuePrefs } from './cues'
import { transitionCue, type StretchScreen } from './model'

/** A transition this recent (ms) still plays its cue; older ones (a catch-up) stay silent. */
export const CUE_FRESH_MS = 1500

const hiddenKey = (sessionId: string) => `forma.stretch.hiddenPause.${sessionId}`
const readHidden = (sessionId: string): number | null => {
  try {
    const v = Number(localStorage.getItem(hiddenKey(sessionId)))
    return Number.isFinite(v) && v > 0 ? v : null
  } catch {
    return null
  }
}
const writeHidden = (sessionId: string, at: number | null) => {
  try {
    if (at == null) localStorage.removeItem(hiddenKey(sessionId))
    else localStorage.setItem(hiddenKey(sessionId), String(at))
  } catch {
    /* storage blocked: the sheet just does not come back after a reload */
  }
}

/** The app is in the foreground: visible on the web, active on Android. */
export function useAppActive(): boolean {
  const [visible, setVisible] = useState(() => typeof document === 'undefined' || document.visibilityState === 'visible')
  const [native, setNative] = useState(true)
  useEffect(() => {
    const on = () => setVisible(document.visibilityState === 'visible')
    document.addEventListener('visibilitychange', on)
    let alive = true
    let handle: { remove(): Promise<void> } | null = null
    void import('@capacitor/core')
      .then(({ Capacitor }) => (Capacitor.isNativePlatform() ? import('@capacitor/app') : null))
      .then((m) => m?.App.addListener('appStateChange', ({ isActive }) => setNative(isActive)))
      .then((h) => {
        if (!h) return
        if (alive) handle = h
        else void h.remove()
      })
      .catch(() => undefined)
    return () => {
      alive = false
      document.removeEventListener('visibilitychange', on)
      void handle?.remove()
    }
  }, [])
  return visible && native
}

export interface StretchRuntime {
  /** The app is in the foreground. */
  active: boolean
  /** The watch app is open (it keeps the session going while the phone is away). */
  watchOpen: boolean
  /** The resume sheet after a pause on hide: the pause time, or null. */
  resumeFrom: number | null
  /** Continue from where it paused (RESUME now). */
  resumeContinue: () => void
  /** Jump to where the plan would be now (RESUME at the pause: the edges catch up). */
  resumeJump: () => void
  /** Close the sheet and stay paused. */
  resumeDismiss: () => void
}

export function useStretchRuntime(c: FocusController, opts: { sheetOpen: boolean }): StretchRuntime {
  const settings = useSettings()
  const plan = c.plan
  const state = c.state
  const active = useAppActive()
  const watchOn = getWatchMetrics().available && settings.garminEnabled
  const [watch] = useWatchAppStatus(watchOn)
  const watchOpen = watch?.appOpen === true
  const sessionId = plan?.sessionId ?? ''

  const latest = useRef({ plan, state, watchOpen, c })
  latest.current = { plan, state, watchOpen, c }

  /** Pause a running auto-paced hold or countdown now (null: nothing to pause). */
  const pauseNow = useCallback((at: number): boolean => {
    const { plan: p, state: s, c: ctl } = latest.current
    if (!p || !s || s.cursor.pausedAt != null || (s.cursor.phase !== 'working' && s.cursor.phase !== 'rest') || !isAutoNow(p, s)) return false
    ctl.send({ type: 'PAUSE', at })
    return true
  }, [])

  /* ── §9.6: hidden without the watch app → pause; back → the sheet ── */
  const [resumeFrom, setResumeFrom] = useState<number | null>(() => (sessionId ? readHidden(sessionId) : null))
  const wasActive = useRef(active)
  useEffect(() => {
    const before = wasActive.current
    wasActive.current = active
    if (before && !active) {
      if (latest.current.watchOpen) return
      const at = Date.now()
      if (pauseNow(at)) writeHidden(sessionId, at)
    } else if (!before && active) {
      const s = latest.current.state
      const hid = readHidden(sessionId)
      if (hid != null && s?.cursor.pausedAt === hid) setResumeFrom(hid)
      else if (hid != null) writeHidden(sessionId, null)
    }
  }, [active, pauseNow, sessionId])

  // The sheet only stands for the pause it names: any other change (a press on the card or the
  // watch, a resume elsewhere) closes it.
  const pausedAt = state?.cursor.pausedAt ?? null
  useEffect(() => {
    if (resumeFrom != null && pausedAt !== resumeFrom) {
      setResumeFrom(null)
      writeHidden(sessionId, null)
    }
  }, [pausedAt, resumeFrom, sessionId])

  const clearSheet = useCallback(() => {
    setResumeFrom(null)
    writeHidden(sessionId, null)
  }, [sessionId])
  const resumeContinue = useCallback(() => {
    clearSheet()
    latest.current.c.send({ type: 'RESUME', at: Date.now() })
  }, [clearSheet])
  const resumeJump = useCallback(() => {
    const at = latest.current.state?.cursor.pausedAt
    clearSheet()
    if (at != null) latest.current.c.send({ type: 'RESUME', at })
  }, [clearSheet])

  /* ── leaving the screen (minimise, another tab) pauses it the same way, without the sheet ── */
  useEffect(
    () => () => {
      if (!latest.current.watchOpen) pauseNow(Date.now())
    },
    [pauseNow],
  )

  /* ── the get-ready starts by itself ── */
  const readyKey = state && plan && state.cursor.phase === 'ready' && isAutoNow(plan, state) ? `${state.cursor.setId}|${state.rev}` : null
  const blocked = !active || opts.sheetOpen || resumeFrom != null
  useEffect(() => {
    if (!readyKey || blocked) return
    c.dispatch({ type: 'PREPARE' })
  }, [readyKey, blocked, c])

  /* ── keep-awake ── */
  const mode = settings.screenAwake ?? 'smart'
  const running = !!state && state.cursor.phase !== 'done'
  useEffect(() => {
    if (!running || mode === 'off') return
    return acquireKeepAwake()
  }, [running, mode])

  /* ── transition cues ── */
  const prev = useRef<FocusState | null>(state)
  const prefs = {
    sound: settings.restSound,
    vibration: settings.restVibration,
  }
  const prefsRef = useRef(prefs)
  prefsRef.current = prefs
  useEffect(() => {
    const was = prev.current
    prev.current = state
    if (!plan || !state || !was || was === state || !active) return
    if (Date.now() - state.updatedAt > CUE_FRESH_MS) return
    const cue = transitionCue(plan as FocusPlan, was, state)
    if (cue) playStretchCue(cue, prefsRef.current)
  }, [plan, state, active])

  return {
    active,
    watchOpen,
    resumeFrom,
    resumeContinue,
    resumeJump,
    resumeDismiss: clearSheet,
  }
}

/**
 * The cues inside a second (V3-SPEC §9.5): the PNF push → relax and drill segment sub-cues, and the
 * optional 3-2-1 ticks (Settings › 3-2-1 ticks, off by default) before a hold or a countdown ends.
 * Only a step of one second (or two, a late frame) plays: a reload, a jump or a resume stays quiet.
 */
export function useSecondCues(s: StretchScreen, on: boolean, prefs: CuePrefs, ticks: boolean): void {
  const prev = useRef<{
    id: string
    kind: string
    elapsed: number
    left: number
  } | null>(null)
  const id = s.set?.setId ?? ''
  const running = on && !s.paused && s.auto && s.kind !== 'done' && s.kind !== 'ready'
  useEffect(() => {
    const was = prev.current
    prev.current = { id, kind: s.kind, elapsed: s.elapsedSec, left: s.leftSec }
    if (!running || !was || was.id !== id || was.kind !== s.kind) return
    if (s.kind === 'hold') {
      const step = s.elapsedSec - was.elapsed
      const cues = s.set?.cueAt ?? []
      if (step >= 1 && step <= 2 && cues.some((x) => x > was.elapsed && x <= s.elapsedSec)) {
        playStretchCue('sub', prefs)
        return
      }
    }
    if (ticks && s.totalSec > 0 && s.leftSec >= 1 && s.leftSec <= 3 && was.left === s.leftSec + 1) playStretchCue('tick', prefs)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id, s.kind, s.elapsedSec, s.leftSec, running])
}
