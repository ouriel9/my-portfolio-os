/**
 * initRestTimerBridge() against a fake RestTimer plugin: store → native pushes, native → store
 * adoption (no echo loops), and startup reconciliation.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { initRestTimerBridge, type RestTimerActionEvent, type RestTimerState } from '@/native/restTimer'
import { useTimer } from './timerStore'

const T0 = new Date(2026, 0, 1, 10, 0, 0).getTime()

function base(): RestTimerState {
  return {
    active: false,
    running: false,
    paused: false,
    endsAt: null,
    remainingMs: null,
    pausedLeftSec: null,
    totalSec: 0,
    title: '',
    body: '',
    alertMode: 'standard',
    vibrate: true,
    stepSec: 15,
    sessionId: 0,
    version: 0,
    lastAction: null,
    lastActionSource: null,
    lastActionAt: null,
    finishedAt: null,
    dismissed: false,
    exactAlarm: true,
    notificationsEnabled: true,
  }
}

function fakePlugin(initial: Partial<RestTimerState> = {}) {
  let state: RestTimerState = { ...base(), ...initial }
  let listener: ((e: RestTimerActionEvent) => void) | null = null
  const bump = (patch: Partial<RestTimerState>, action: RestTimerState['lastAction'], source: 'js' | 'native') => {
    state = { ...state, ...patch, version: state.version + 1, lastAction: action, lastActionSource: source }
    return state
  }
  const plugin = {
    start: vi.fn(async (o: { endsAt: number; totalSec: number }) =>
      bump(
        { active: true, running: true, paused: false, endsAt: o.endsAt, totalSec: o.totalSec, sessionId: state.sessionId + 1, finishedAt: null },
        'start',
        'js',
      ),
    ),
    update: vi.fn(async (o: { endsAt?: number; pausedLeftSec?: number | null; totalSec?: number }) => {
      const paused = o.pausedLeftSec != null
      return bump(
        {
          paused,
          running: !paused,
          pausedLeftSec: paused ? o.pausedLeftSec! : null,
          endsAt: paused ? null : (o.endsAt ?? state.endsAt),
          totalSec: o.totalSec ?? state.totalSec,
        },
        'update',
        'js',
      )
    }),
    stop: vi.fn(async (o?: { finished?: boolean; finishedAt?: number }) =>
      bump({ active: false, running: false, paused: false, endsAt: null, pausedLeftSec: null, ...(o?.finished ? { finishedAt: o.finishedAt ?? Date.now() } : {}) }, o?.finished ? 'finished' : 'stop', 'js'),
    ),
    getState: vi.fn(async () => state),
    dismissFinished: vi.fn(async () => {}),
    addListener: vi.fn(async (_e: 'action', cb: (e: RestTimerActionEvent) => void) => {
      listener = cb
      return { remove: async () => {} }
    }),
    /** A notification button / the alarm, while the bridge is alive. */
    nativeAction(action: RestTimerState['lastAction'], patch: Partial<RestTimerState>) {
      const st = bump(patch, action, 'native')
      listener?.({ action: action!, state: st })
    },
    get state() {
      return state
    },
  }
  return plugin
}

const flush = async () => {
  for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0))
}

let resume: (() => void) | null = null
const opts = {
  title: (m: { label: string } | null) => `Rest · ${m?.label ?? ''}`,
  body: (m: { next?: string } | null, paused: boolean) => (paused ? 'Paused' : (m?.next ?? '')),
  alert: () => ({ alertMode: 'alarm' as const, vibrate: false }),
  strings: () => ({ minus: '−15 s', plus: '+15 s', skip: 'Skip', finishedTitle: 'Rest over' }),
}

function setup(initial?: Partial<RestTimerState>, extra: Partial<Parameters<typeof initRestTimerBridge>[0]> = {}) {
  const plugin = fakePlugin(initial)
  const dispose = initRestTimerBridge(
    { ...opts, ...extra },
    {
      plugin: plugin as never,
      onResume: (cb) => {
        resume = cb
        return { remove: async () => {} }
      },
    },
  )
  return { plugin, dispose }
}

describe('rest timer bridge (store ⇄ native)', () => {
  let dispose: (() => void) | null = null

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(T0)
    localStorage.clear()
    useTimer.setState({ endsAt: null, pausedLeftSec: null, totalSec: 0, meta: null, finishedAt: null, startedAt: null })
  })
  afterEach(() => {
    dispose?.()
    dispose = null
    vi.useRealTimers()
  })

  it('pushes start with localized strings and the resolved alert mode, then remembers the session', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    useTimer.getState().start(90, { label: 'Bench press', next: 'Next: set 3' })
    await flush()
    expect(s.plugin.start).toHaveBeenCalledTimes(1)
    expect(s.plugin.start.mock.calls[0][0]).toMatchObject({
      endsAt: T0 + 90_000,
      totalSec: 90,
      title: 'Rest · Bench press',
      body: 'Next: set 3',
      alertMode: 'alarm',
      vibrate: false,
      strings: { skip: 'Skip' },
    })
    expect(localStorage.getItem('forma.restTimer.nativeSession')).toBe('1')
  })

  it('pushes ±15, pause, resume as updates and skip / finish as stop', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    const st = useTimer.getState()
    st.start(60, { label: 'Row' })
    await flush()
    useTimer.getState().adjust(15)
    await flush()
    expect(s.plugin.update).toHaveBeenLastCalledWith(expect.objectContaining({ endsAt: T0 + 75_000, pausedLeftSec: null, totalSec: 75 }))

    vi.setSystemTime(T0 + 10_000)
    useTimer.getState().pause()
    await flush()
    expect(s.plugin.update).toHaveBeenLastCalledWith(expect.objectContaining({ pausedLeftSec: 65, body: 'Paused' }))

    useTimer.getState().resume()
    await flush()
    expect(s.plugin.update).toHaveBeenLastCalledWith(expect.objectContaining({ endsAt: T0 + 75_000, pausedLeftSec: null }))

    useTimer.getState().skip()
    await flush()
    expect(s.plugin.stop).toHaveBeenLastCalledWith({ finished: false })

    useTimer.getState().start(30, { label: 'Row' })
    await flush()
    useTimer.getState().markFinished(T0 + 40_000)
    await flush()
    expect(s.plugin.stop).toHaveBeenLastCalledWith({ finished: true, finishedAt: T0 + 40_000 })
  })

  it('adopts a native +15 without echoing it back', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    useTimer.getState().start(60, { label: 'Row' })
    await flush()
    const updates = s.plugin.update.mock.calls.length
    s.plugin.nativeAction('plus', { endsAt: T0 + 75_000, totalSec: 75 })
    await flush()
    expect(useTimer.getState().endsAt).toBe(T0 + 75_000)
    expect(useTimer.getState().totalSec).toBe(75)
    expect(s.plugin.update.mock.calls.length).toBe(updates)
  })

  it('adopts native skip and a native finish (keeping meta + the native finish time)', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    useTimer.getState().start(60, { label: 'Row', next: 'Next: set 2' })
    await flush()
    s.plugin.nativeAction('finished', { active: false, running: false, endsAt: null, finishedAt: T0 + 61_000 })
    await flush()
    expect(useTimer.getState()).toMatchObject({ endsAt: null, finishedAt: T0 + 61_000, meta: { label: 'Row' } })
    expect(s.plugin.stop).not.toHaveBeenCalled()

    useTimer.getState().start(60, { label: 'Row' })
    await flush()
    s.plugin.nativeAction('skip', { active: false, running: false, endsAt: null })
    await flush()
    expect(useTimer.getState()).toMatchObject({ endsAt: null, pausedLeftSec: null, meta: null })
  })

  it('ignores native actions of another session', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    useTimer.getState().start(60, { label: 'Row' })
    await flush()
    s.plugin.nativeAction('skip', { active: false, sessionId: 99 })
    await flush()
    expect(useTimer.getState().endsAt).toBe(T0 + 60_000)
  })

  it('reports a late native alert for the battery tip', async () => {
    const onLateAlert = vi.fn()
    const s = setup(undefined, { onLateAlert })
    dispose = s.dispose
    await flush()
    useTimer.getState().start(60, { label: 'Row' })
    await flush()
    s.plugin.nativeAction('finished', { active: false, endsAt: null, finishedAt: T0 + 60_000 + 50_000 })
    await flush()
    expect(onLateAlert).toHaveBeenCalledWith(50)
  })

  it('re-starts native at startup when the store has a rest native no longer knows', async () => {
    useTimer.getState().start(120, { label: 'Row' })
    localStorage.setItem('forma.restTimer.nativeSession', '3')
    const s = setup({ sessionId: 3, version: 8, active: false })
    dispose = s.dispose
    await flush()
    expect(s.plugin.start).toHaveBeenCalledWith(expect.objectContaining({ endsAt: T0 + 120_000, totalSec: 120 }))
  })

  it('leaves a force-stopped rest to native: its prefs still say active, and load() re-arms it', async () => {
    // A force-stop removes the alarm and the countdown but keeps the prefs, so getState() reports
    // the same session and endsAt. JS cannot tell, so RestTimerPlugin.load() re-arms natively.
    useTimer.getState().start(120, { label: 'Row' })
    localStorage.setItem('forma.restTimer.nativeSession', '3')
    const endsAt = useTimer.getState().endsAt
    const s = setup({ sessionId: 3, version: 8, active: true, running: true, endsAt, totalSec: 120, lastAction: 'start', lastActionSource: 'js' })
    dispose = s.dispose
    await flush()
    expect(s.plugin.start).not.toHaveBeenCalled()
    expect(s.plugin.update).not.toHaveBeenCalled()
    expect(s.plugin.stop).not.toHaveBeenCalled()
  })

  it('re-sends the running rest when the alert settings or the language change, and not while idle', async () => {
    let alert = { alertMode: 'standard' as 'standard' | 'vibrate', vibrate: true }
    let skip = 'Skip'
    let changed: (() => void) | null = null
    const unwatch = vi.fn()
    const s = setup(undefined, {
      alert: () => alert,
      strings: () => ({ skip }),
      watch: (cb) => {
        changed = cb
        return unwatch
      },
    })
    dispose = s.dispose
    await flush()
    useTimer.getState().start(90, { label: 'Row', next: 'Next: set 2' })
    await flush()

    alert = { alertMode: 'vibrate', vibrate: true } // Sound switched off in Settings mid-rest
    changed!()
    await flush()
    expect(s.plugin.update).toHaveBeenCalledTimes(1)
    expect(s.plugin.update).toHaveBeenLastCalledWith(
      expect.objectContaining({ endsAt: T0 + 90_000, pausedLeftSec: null, totalSec: 90, alertMode: 'vibrate', body: 'Next: set 2' }),
    )

    useTimer.getState().pause()
    await flush()
    skip = 'דילוג' // language switched while paused
    changed!()
    await flush()
    expect(s.plugin.update).toHaveBeenLastCalledWith(expect.objectContaining({ pausedLeftSec: 90, body: 'Paused', strings: { skip: 'דילוג' } }))

    useTimer.getState().skip()
    await flush()
    const calls = s.plugin.update.mock.calls.length + s.plugin.stop.mock.calls.length + s.plugin.start.mock.calls.length
    changed!()
    await flush()
    expect(s.plugin.update.mock.calls.length + s.plugin.stop.mock.calls.length + s.plugin.start.mock.calls.length).toBe(calls)

    s.dispose()
    dispose = null
    expect(unwatch).toHaveBeenCalledTimes(1)
  })

  it('holds a settings re-send at startup until getState() is adopted, so a +15 from the shade survives', async () => {
    // The app died mid-rest and the user tapped +15 in the shade; the settings liveQuery answers
    // (sound off) before getState() does. Sending the store's stale endsAt then would undo the +15.
    useTimer.getState().start(60, { label: 'Row' })
    localStorage.setItem('forma.restTimer.nativeSession', '3')
    const plugin = fakePlugin({
      sessionId: 3,
      version: 9,
      active: true,
      running: true,
      endsAt: T0 + 75_000,
      totalSec: 75,
      lastAction: 'plus',
      lastActionSource: 'native',
    })
    let release!: () => void
    const gate = new Promise<void>((r) => (release = r))
    plugin.getState.mockImplementationOnce(async () => {
      const snap = plugin.state
      await gate
      return snap
    })
    let alert = { alertMode: 'standard' as 'standard' | 'vibrate', vibrate: true }
    let changed: (() => void) | null = null
    dispose = initRestTimerBridge(
      {
        ...opts,
        alert: () => alert,
        watch: (cb) => {
          changed = cb
          return () => {}
        },
      },
      { plugin: plugin as never, onResume: () => ({ remove: async () => {} }) },
    )
    alert = { alertMode: 'vibrate', vibrate: true }
    changed!()
    await flush()
    expect(plugin.update).not.toHaveBeenCalled()

    release()
    await flush()
    expect(useTimer.getState().endsAt).toBe(T0 + 75_000)
    expect(plugin.update).toHaveBeenCalledTimes(1)
    expect(plugin.update).toHaveBeenLastCalledWith(expect.objectContaining({ endsAt: T0 + 75_000, totalSec: 75, alertMode: 'vibrate' }))
    expect(plugin.state.endsAt).toBe(T0 + 75_000)
  })

  it('stops a native rest the store no longer has, and clears a stale "rest over" on resume', async () => {
    localStorage.setItem('forma.restTimer.nativeSession', '4')
    const s = setup({ sessionId: 4, version: 5, active: true, running: true, endsAt: T0 + 30_000, lastActionSource: 'js', lastAction: 'start' })
    dispose = s.dispose
    await flush()
    expect(s.plugin.stop).toHaveBeenCalledTimes(1)
    expect(s.plugin.dismissFinished).toHaveBeenCalled()
    resume?.()
    await flush()
    expect(s.plugin.getState).toHaveBeenCalledTimes(2)
  })

  it('adopts changes made in the shade while the app was in the background (on resume)', async () => {
    const s = setup()
    dispose = s.dispose
    await flush()
    useTimer.getState().start(60, { label: 'Row' })
    await flush()
    // Bridge not alive: the receiver changed native state without an event.
    const st = s.plugin.state
    Object.assign(st, { endsAt: T0 + 90_000, totalSec: 90, version: st.version + 1, lastAction: 'plus', lastActionSource: 'native' })
    resume?.()
    await flush()
    expect(useTimer.getState().endsAt).toBe(T0 + 90_000)
    expect(s.plugin.update).not.toHaveBeenCalled()
  })
})
