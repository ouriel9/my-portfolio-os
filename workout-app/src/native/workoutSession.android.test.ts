/**
 * The Android WorkoutSession bridge with a mocked Capacitor plugin, plus source checks that keep
 * the JS ↔ Java contract in step (there is no Android SDK or Java test runner here; the Java
 * logic itself is covered by JUnit tests in android/app/src/test).
 */
import { afterEach, describe, expect, it, vi } from 'vitest'
import mirrorJava from '../../android/app/src/main/java/app/forma/training/WorkoutMirror.java?raw'
import pluginJava from '../../android/app/src/main/java/app/forma/training/WorkoutSessionPlugin.java?raw'
import garminJava from '../../android/app/src/main/java/app/forma/training/GarminLink.java?raw'
import watchJava from '../../android/app/src/main/java/app/forma/training/WorkoutWatch.java?raw'
import watchSyncJava from '../../android/app/src/main/java/app/forma/training/WatchSync.java?raw'
import sessionJsonJava from '../../android/app/src/main/java/app/forma/training/WorkoutSessionJson.java?raw'
import watchSessionMc from '../../garmin/source/Session.mc?raw'
import activityJava from '../../android/app/src/main/java/app/forma/training/MainActivity.java?raw'
import manifestXml from '../../android/app/src/main/AndroidManifest.xml?raw'
import stringsEn from '../../android/app/src/main/res/values/workout_session.xml?raw'
import stringsHe from '../../android/app/src/main/res/values-iw/workout_session.xml?raw'
import colorsXml from '../../android/app/src/main/res/values/workout_session_colors.xml?raw'
import colorsNightXml from '../../android/app/src/main/res/values-night/workout_session_colors.xml?raw'
import expandedXml from '../../android/app/src/main/res/layout/notif_workout_expanded.xml?raw'
import timerSyncTs from '../features/timer/sync.ts?raw'
import type { NativeCommandName } from '@/features/focus/machine'
import {
  CONNECT_IQ_APP_ID,
  getWorkoutSession,
  setWorkoutSession,
  webWorkoutSession,
  type SessionPlan,
  type SessionSnapshot,
  type WatchNextPreview,
  type WatchStateMessage,
  type WatchStateV4,
  WATCH_V4_KEYS,
} from './workoutSession'
import {
  createAndroidWorkoutSession,
  detectAndroidWorkoutSession,
  parseCommands,
  parseGarminStatus,
  parsePermissions,
  parseRestored,
  type WorkoutSessionPlugin,
} from './workoutSession.android'

const plan = { v: 1, sessionId: 's', steps: [] } as unknown as SessionPlan
const snap = { rev: 1, nativeSeq: 0, phase: 'ready' } as unknown as SessionSnapshot

function mockPlugin(over: Partial<WorkoutSessionPlugin> = {}) {
  const listeners: Array<(d: { commands?: unknown }) => void> = []
  const cardListeners: Array<(d: { liveCard?: unknown }) => void> = []
  const remove = vi.fn(async () => {})
  const plugin: WorkoutSessionPlugin = {
    start: vi.fn(async () => ({ accepted: true })),
    update: vi.fn(async () => ({ accepted: true })),
    stop: vi.fn(async () => {}),
    drainEvents: vi.fn(async () => ({ commands: [] })),
    setMediaControl: vi.fn(async () => {}),
    setGarminEnabled: vi.fn(async () => {}),
    getGarminStatus: vi.fn(async () => ({ state: 'searching' })),
    openGarminApp: vi.fn(async () => {}),
    checkPermissions: vi.fn(async () => ({ notifications: 'granted', promoted: 'unsupported' })),
    requestPermissions: vi.fn(async () => ({ notifications: 'granted', promoted: 'denied', exactAlarm: 'granted' })),
    addListener: vi.fn(async (e: string, cb: (d: never) => void) => {
      if (e === 'card') cardListeners.push(cb as (d: { liveCard?: unknown }) => void)
      else listeners.push(cb as (d: { commands?: unknown }) => void)
      return { remove }
    }) as unknown as WorkoutSessionPlugin['addListener'],
    refreshCard: vi.fn(async () => ({ liveCard: 'classic' })),
    openPromotionSettings: vi.fn(async () => ({ opened: true })),
    openSettings: vi.fn(async () => ({ opened: true })),
    restore: vi.fn(async () => ({ active: false, pendingSave: false })),
    ...over,
  }
  return { plugin, listeners, cardListeners, remove }
}

describe('parseCommands', () => {
  it('keeps valid commands in seq order and drops the rest', () => {
    const out = parseCommands([
      { c: 'finish', at: 20, seq: 2, source: 'watch' },
      { c: 'reps', v: 9, at: 30, seq: 3, source: 'media' },
      { c: 'start', at: 10, seq: 1, source: 'notification' },
      { c: 'start', at: 11, seq: 1, source: 'watch' }, // duplicate seq
      { c: 'jump', at: 1, seq: 4, source: 'watch' }, // unknown command
      { c: 'start', at: 1, seq: 0 }, // seq must be > 0
      { c: 'start', seq: 5 }, // no time
      { c: 'adjustRest', v: Number.NaN, at: 40, seq: 6, source: 'bogus' },
      null,
      'start',
    ])
    expect(out).toEqual([
      { c: 'start', at: 10, seq: 1, source: 'notification' },
      { c: 'finish', at: 20, seq: 2, source: 'watch' },
      { c: 'reps', v: 9, at: 30, seq: 3, source: 'media' },
      { c: 'adjustRest', at: 40, seq: 6, source: 'notification' },
    ])
  })

  it('reads the v3 set id, reps and load, and drops a log / next that names no set', () => {
    const out = parseCommands([
      { c: 'log', id: 'set-3', at: 10, seq: 1, source: 'notification' },
      { c: 'log', id: 'set-3', r: 7, at: 11, seq: 2, source: 'watch' },
      { c: 'next', id: 'set-4', r: 9, w: 82.5, at: 12, seq: 3, source: 'notification' },
      { c: 'next', id: 'set-4', w: null, at: 13, seq: 4, source: 'notification' }, // bodyweight
      { c: 'undo', id: 'set-3', at: 14, seq: 5, source: 'notification' },
      { c: 'reps', v: 8, id: 'set-3', at: 15, seq: 6, source: 'watch' },
      { c: 'log', at: 16, seq: 7, source: 'watch' }, // no id: dropped
      { c: 'next', id: 'set-4', at: 17, seq: 8, source: 'watch' }, // nothing to set: dropped
      { c: 'next', r: 9, at: 18, seq: 9, source: 'watch' }, // no id: dropped
      { c: 'log', id: '', at: 19, seq: 10, source: 'watch' }, // empty id: dropped
      { c: 'next', id: 'set-4', r: Number.NaN, w: 'x', at: 20, seq: 11, source: 'watch' }, // bad values: dropped
    ])
    expect(out).toEqual([
      { c: 'log', id: 'set-3', at: 10, seq: 1, source: 'notification' },
      { c: 'log', id: 'set-3', r: 7, at: 11, seq: 2, source: 'watch' },
      { c: 'next', id: 'set-4', r: 9, w: 82.5, at: 12, seq: 3, source: 'notification' },
      { c: 'next', id: 'set-4', w: null, at: 13, seq: 4, source: 'notification' },
      { c: 'undo', id: 'set-3', at: 14, seq: 5, source: 'notification' },
      { c: 'reps', v: 8, id: 'set-3', at: 15, seq: 6, source: 'watch' },
    ])
  })

  it('keeps the watch hold’s phase key (w / r) and drops any other', () => {
    const out = parseCommands([
      { c: 'setHold', id: 'a2', v: 20, ph: 'r', at: 10, seq: 1, source: 'watch' },
      { c: 'setHold', id: 'a2', v: 40, ph: 'w', at: 11, seq: 2, source: 'watch' },
      { c: 'setHold', id: 'a2', v: 50, ph: 'working', at: 12, seq: 3, source: 'watch' },
    ])
    expect(out.map((c) => c.ph)).toEqual(['r', 'w', undefined])
    expect('ph' in out[2]).toBe(false)
  })

  it('keeps the D38 marks of a watch command: wg (the watch met the guards) and uk (Cancel set)', () => {
    // WorkoutSessionJson.command writes them into the queue; dropping them here would make JS
    // replay the watch's press with the phone's guards, or Cancel set as an undo of a log.
    expect(sessionJsonJava).toContain('if (c.wg) o.put("wg", 1);')
    expect(sessionJsonJava).toContain('if (c.uk != null) o.put("uk", c.uk);')
    const out = parseCommands([
      { c: 'log', id: 'b2', wg: 1, at: 10, seq: 1, source: 'watch' },
      { c: 'undo', id: 'b3', uk: 'start', wg: 1, at: 11, seq: 2, source: 'watch' },
      { c: 'start', id: 'b3', wg: true, at: 12, seq: 3, source: 'watch' }, // not 1: dropped
      { c: 'undo', id: 'b3', uk: 'log', at: 13, seq: 4, source: 'watch' }, // not 'start': dropped
    ])
    expect(out).toEqual([
      { c: 'log', id: 'b2', wg: 1, at: 10, seq: 1, source: 'watch' },
      { c: 'undo', id: 'b3', uk: 'start', wg: 1, at: 11, seq: 2, source: 'watch' },
      { c: 'start', id: 'b3', at: 12, seq: 3, source: 'watch' },
      { c: 'undo', id: 'b3', at: 13, seq: 4, source: 'watch' },
    ])
  })

  it('anything that is not an array is no commands', () => {
    expect(parseCommands(undefined)).toEqual([])
    expect(parseCommands({ c: 'start' })).toEqual([])
  })
})

describe('parseGarminStatus / parsePermissions', () => {
  it('maps the native status', () => {
    expect(parseGarminStatus({ state: 'connected', device: ' epix Pro ' })).toEqual({ state: 'connected', device: 'epix Pro' })
    expect(parseGarminStatus({ state: 'app-missing' })).toEqual({ state: 'app-missing', device: 'Garmin' })
    expect(parseGarminStatus({ state: 'disabled' })).toEqual({ state: 'disabled' })
    expect(parseGarminStatus({ state: 'searching' })).toEqual({ state: 'searching' })
    expect(parseGarminStatus({ state: 'weird' })).toEqual({ state: 'unavailable' })
    expect(parseGarminStatus(null)).toEqual({ state: 'unavailable' })
  })

  it('maps permissions', () => {
    expect(parsePermissions({ notifications: 'granted', promoted: 'granted', exactAlarm: 'denied', liveCard: 'promoted' })).toEqual({
      notifications: 'granted',
      promoted: 'granted',
      liveCard: 'promoted',
    })
    expect(parsePermissions({ notifications: 'prompt-with-rationale', promoted: 'denied', liveCard: 'classic' })).toEqual({
      notifications: 'prompt',
      promoted: 'denied',
      liveCard: 'classic',
    })
    expect(parsePermissions({ notifications: 'denied', liveCard: 'bogus' })).toEqual({ notifications: 'denied', promoted: 'unsupported', liveCard: 'none' })
    expect(parsePermissions(undefined)).toEqual({ notifications: 'denied', promoted: 'unsupported', liveCard: 'none' })
  })
})

describe('parseRestored', () => {
  const held = { v: 1, sessionId: 's1', steps: [] }
  const heldSnap = { rev: 4, nativeSeq: 2, phase: 'rest', stepIndex: 0 }

  it('keeps what native holds and parses its commands', () => {
    const r = parseRestored({
      active: false,
      pendingSave: true,
      sessionId: 's1',
      plan: held,
      snapshot: heldSnap,
      commands: [{ c: 'log', id: 'a', at: 5, seq: 3, source: 'notification' }, { c: 'bogus' }],
      savedAt: 99,
    })
    expect(r).toEqual({
      active: false,
      pendingSave: true,
      sessionId: 's1',
      plan: held,
      snapshot: heldSnap,
      commands: [{ c: 'log', id: 'a', at: 5, seq: 3, source: 'notification' }],
      savedAt: 99,
    })
  })

  it('reads anything malformed as nothing held', () => {
    const none = { active: false, pendingSave: false, sessionId: null, plan: null, snapshot: null, commands: [], savedAt: null }
    expect(parseRestored(null)).toEqual(none)
    expect(parseRestored('x')).toEqual(none)
    // a pending save without a session id, an active flag without a plan: nothing to act on
    expect(parseRestored({ pendingSave: true, active: true, plan: { v: 2 }, snapshot: { rev: 'x' } })).toEqual(none)
    // the session id falls back to the plan's
    expect(parseRestored({ active: true, plan: held }).sessionId).toBe('s1')
  })
})

describe('createAndroidWorkoutSession', () => {
  it('forwards the session calls with the plugin option names', async () => {
    const { plugin } = mockPlugin()
    const b = createAndroidWorkoutSession(plugin)
    expect(b.available).toBe(true)
    await b.start(plan, snap)
    await b.update(snap)
    await b.setMediaControl(true)
    await b.setGarminEnabled(false)
    await b.openGarminApp?.()
    await b.stop()
    await b.stop({ reason: 'save', nativeSeq: 12 })
    await b.stop({ reason: 'discard' })
    expect(plugin.start).toHaveBeenCalledWith({ plan, snapshot: snap })
    expect(plugin.update).toHaveBeenCalledWith({ snapshot: snap })
    expect(plugin.setMediaControl).toHaveBeenCalledWith({ enabled: true })
    expect(plugin.setGarminEnabled).toHaveBeenCalledWith({ enabled: false })
    expect(plugin.openGarminApp).toHaveBeenCalled()
    expect(plugin.stop).toHaveBeenNthCalledWith(1, undefined)
    expect(plugin.stop).toHaveBeenNthCalledWith(2, { reason: 'save', nativeSeq: 12 })
    expect(plugin.stop).toHaveBeenNthCalledWith(3, { reason: 'discard' })
  })

  it('forwards the v3 card calls and never rejects on an older native build', async () => {
    const { plugin, cardListeners, remove } = mockPlugin({
      restore: vi.fn(async () => ({ active: true, pendingSave: false, sessionId: 's', plan, snapshot: { ...snap, stepIndex: 0 }, commands: [] })),
    })
    const b = createAndroidWorkoutSession(plugin)
    expect(await b.refreshCard()).toEqual({ liveCard: 'classic' })
    expect(await b.openPromotionSettings()).toEqual({ opened: true })
    expect(await b.openSettings()).toEqual({ opened: true })
    expect((await b.restore()).active).toBe(true)
    const seen: unknown[] = []
    const h = await b.addCardListener((e) => seen.push(e))
    cardListeners[0]({ liveCard: 'promoted' })
    cardListeners[0]({ liveCard: 7 })
    expect(seen).toEqual([{ liveCard: 'promoted' }, { liveCard: 'none' }])
    await h.remove()
    expect(remove).toHaveBeenCalled()

    const gone = () => vi.fn(async () => Promise.reject(new Error('UNIMPLEMENTED')))
    const old = createAndroidWorkoutSession(
      mockPlugin({ refreshCard: gone(), openPromotionSettings: gone(), openSettings: gone(), restore: gone() }).plugin,
    )
    expect(await old.refreshCard()).toEqual({ liveCard: 'none' })
    expect(await old.openPromotionSettings()).toEqual({ opened: false })
    expect(await old.openSettings()).toEqual({ opened: false })
    expect(await old.restore()).toEqual({ active: false, pendingSave: false, sessionId: null, plan: null, snapshot: null, commands: [], savedAt: null })
  })

  it('starts the session again when native has none to update (dropped after 3 h untouched)', async () => {
    const update = vi.fn(async () => ({ accepted: false, needsStart: true }))
    const { plugin } = mockPlugin({ update })
    const b = createAndroidWorkoutSession(plugin)
    const later = { ...snap, rev: 9 } as SessionSnapshot
    await b.update(later) // nothing started in this JS context yet: nothing to start
    expect(plugin.start).not.toHaveBeenCalled()
    await b.start(plan, snap)
    await b.update(later)
    expect(plugin.start).toHaveBeenCalledTimes(2)
    expect(plugin.start).toHaveBeenLastCalledWith({ plan, snapshot: later })
  })

  it('does not start again for an ignored (older) snapshot, an accepted one, or after stop()', async () => {
    const answers: Array<{ accepted?: boolean; needsStart?: boolean }> = [{ accepted: false, needsStart: false }, { accepted: true }, {}]
    const { plugin } = mockPlugin({ update: vi.fn(async () => answers.shift() ?? { accepted: false, needsStart: true }) })
    const b = createAndroidWorkoutSession(plugin)
    await b.start(plan, snap)
    await b.update(snap)
    await b.update(snap)
    await b.update(snap)
    expect(plugin.start).toHaveBeenCalledTimes(1)
    // the workout ended while an update was in flight: it must not come back
    let release!: (v: { accepted?: boolean; needsStart?: boolean }) => void
    const slow = mockPlugin({ update: vi.fn(() => new Promise<{ accepted?: boolean; needsStart?: boolean }>((r) => (release = r))) })
    const c = createAndroidWorkoutSession(slow.plugin)
    await c.start(plan, snap)
    const inFlight = c.update(snap)
    await c.stop()
    release({ accepted: false, needsStart: true })
    await inFlight
    expect(slow.plugin.start).toHaveBeenCalledTimes(1)
  })

  it('lets start / update failures reach the caller (the controller swallows them)', async () => {
    const { plugin } = mockPlugin({ start: vi.fn(async () => Promise.reject(new Error('INVALID_ARGUMENT'))) })
    await expect(createAndroidWorkoutSession(plugin).start(plan, snap)).rejects.toThrow('INVALID_ARGUMENT')
  })

  it('drains parsed commands and never rejects', async () => {
    const { plugin } = mockPlugin({ drainEvents: vi.fn(async () => ({ commands: [{ c: 'finish', at: 5, seq: 7, source: 'watch' }, { c: 'x' }] })) })
    expect(await createAndroidWorkoutSession(plugin).drainEvents()).toEqual([{ c: 'finish', at: 5, seq: 7, source: 'watch' }])
    const failing = mockPlugin({ drainEvents: vi.fn(async () => Promise.reject(new Error('gone'))) })
    expect(await createAndroidWorkoutSession(failing.plugin).drainEvents()).toEqual([])
    const odd = mockPlugin({ drainEvents: vi.fn(async () => null as unknown as { commands?: unknown }) })
    expect(await createAndroidWorkoutSession(odd.plugin).drainEvents()).toEqual([])
  })

  it("passes 'event' payloads through the parser and removes the native listener", async () => {
    const { plugin, listeners, remove } = mockPlugin()
    const seen: unknown[] = []
    const h = await createAndroidWorkoutSession(plugin).addListener('event', (p) => seen.push(p))
    listeners[0]({ commands: [{ c: 'endRest', at: 1, seq: 3, source: 'notification' }, { bad: true }] })
    listeners[0]({})
    expect(seen).toEqual([{ commands: [{ c: 'endRest', at: 1, seq: 3, source: 'notification' }] }, { commands: [] }])
    await h.remove()
    expect(remove).toHaveBeenCalled()
  })

  it('reports status / permissions defensively', async () => {
    const { plugin } = mockPlugin()
    const b = createAndroidWorkoutSession(plugin)
    expect(await b.getGarminStatus()).toEqual({ state: 'searching' })
    expect(await b.requestPermissions()).toEqual({ notifications: 'granted', promoted: 'denied', liveCard: 'none' })
    const failing = mockPlugin({
      getGarminStatus: vi.fn(async () => Promise.reject(new Error('x'))),
      requestPermissions: vi.fn(async () => Promise.reject(new Error('x'))),
    })
    const f = createAndroidWorkoutSession(failing.plugin)
    expect(await f.getGarminStatus()).toEqual({ state: 'unavailable' })
    expect(await f.requestPermissions()).toEqual({ notifications: 'denied', promoted: 'unsupported', liveCard: 'none' })
  })
})

describe('installation', () => {
  afterEach(() => setWorkoutSession(webWorkoutSession))

  it('stays on the web no-op outside the Android app', () => {
    expect(detectAndroidWorkoutSession()).toBeNull()
    expect(getWorkoutSession().available).toBe(false)
  })
})

/* ───────── JS ↔ Java contract (source checks) ───────── */

/** Removes comments (keeps string literals), so a comment never satisfies a check. */
const code = (src: string) => src.replace(/"(?:\\.|[^"\\])*"|\/\/[^\n]*|\/\*[\s\S]*?\*\//g, (m) => (m.startsWith('"') ? m : ''))

describe('WorkoutSessionPlugin.java', () => {
  const plugin = code(pluginJava)

  it('is the registered "WorkoutSession" plugin with every bridge method', () => {
    expect(plugin).toMatch(/@CapacitorPlugin\(\s*name = "WorkoutSession"/)
    expect(code(activityJava)).toMatch(/registerPlugin\(WorkoutSessionPlugin\.class\);[\s\S]*super\.onCreate/)
    const methods = ['start', 'update', 'stop', 'drainEvents', 'setMediaControl', 'setGarminEnabled', 'getGarminStatus', 'openGarminApp', 'requestPermissions', 'checkPermissions'] as const satisfies readonly Exclude<
      keyof WorkoutSessionPlugin,
      'addListener'
    >[]
    for (const m of methods) expect(plugin, m).toMatch(new RegExp(`@PluginMethod\\s+public void ${m}\\(PluginCall call\\)`))
    for (const key of ['"plan"', '"snapshot"', '"accepted"', '"needsStart"', '"enabled"', '"commands"', '"state"', '"device"', '"notifications"', '"promoted"', '"event"'])
      expect(plugin, key).toContain(key)
  })

  it('has every v3 card method (contract §10.3)', () => {
    const v3 = ['refreshCard', 'openPromotionSettings', 'openSettings', 'restore'] as const satisfies readonly Exclude<keyof WorkoutSessionPlugin, 'addListener'>[]
    for (const m of v3) expect(plugin, m).toMatch(new RegExp(`@PluginMethod\\s+public void ${m}\\(PluginCall call\\)`))
    for (const key of ['"liveCard"', '"card"', '"pendingSave"', '"nativeSeq"', '"reason"']) expect(plugin, key).toContain(key)
  })

  it('knows every native command name and source of the reducer', () => {
    const mirror = code(mirrorJava)
    const names: NativeCommandName[] = ['start', 'finish', 'undo', 'reps', 'weight', 'adjustRest', 'endRest', 'skipSet', 'skipExercise', 'end', 'log', 'next']
    for (const n of names) expect(mirror, n).toContain(`= "${n}";`)
    for (const s of ['notification', 'media', 'watch']) expect(mirror, s).toContain(`= "${s}";`)
  })

  it('uses the same Connect IQ app id as the watch contract', () => {
    expect(garminJava).toContain(`APP_ID = "${CONNECT_IQ_APP_ID}"`)
  })

  it('declares the service, receiver and permissions the session needs', () => {
    expect(manifestXml).toMatch(/<service[\s\S]*?android:name="\.WorkoutSessionService"[\s\S]*?android:foregroundServiceType="specialUse"/)
    expect(manifestXml).toContain('android.app.PROPERTY_SPECIAL_USE_FGS_SUBTYPE')
    expect(manifestXml).toMatch(/<receiver\s+android:name="\.WorkoutSessionReceiver"\s+android:exported="false"/)
    for (const p of ['FOREGROUND_SERVICE', 'FOREGROUND_SERVICE_SPECIAL_USE', 'POST_NOTIFICATIONS', 'POST_PROMOTED_NOTIFICATIONS'])
      expect(manifestXml, p).toContain(`android.permission.${p}"`)
    expect(manifestXml).toContain('<package android:name="com.garmin.android.apps.connectmobile" />')
  })

  it('redelivers unacknowledged commands after a reload in the same bridge', () => {
    expect(plugin).toMatch(/public void onPageStarted\(WebView webView\)\s*\{[^}]*WorkoutSession\.onPageStarted\(/)
  })

  it('colourises with ink that stays readable on the rest timer accent', () => {
    const hex = (name: string) => {
      const m = colorsXml.match(new RegExp(`<color name="${name}">#([0-9A-Fa-f]{6})</color>`))
      if (!m) throw new Error(`no colour ${name}`)
      return m[1]
    }
    const accent = timerSyncTs.match(/const ACCENT_HEX = '#([0-9a-fA-F]{6})'/)?.[1]
    expect(accent).toBeDefined()
    const lum = (h: string) => {
      const [r, g, b] = [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16) / 255).map((c) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4))
      return 0.2126 * r + 0.7152 * g + 0.0722 * b
    }
    const contrast = (a: string, b: string) => (Math.max(lum(a), lum(b)) + 0.05) / (Math.min(lum(a), lum(b)) + 0.05)
    expect(contrast(hex('ws_ink'), accent!), 'ws_ink').toBeGreaterThanOrEqual(8)
    expect(contrast(hex('ws_ink_secondary'), accent!), 'ws_ink_secondary').toBeGreaterThanOrEqual(7)
    // REST sky blue (3.0.1): the card colour is the notification accent, and it is clearly lighter than GO green.
    expect(hex('ws_card_rest').toLowerCase()).toBe(accent!.toLowerCase())
    expect(contrast(hex('ws_card_rest'), hex('ws_card_go'))).toBeGreaterThanOrEqual(1.25)
    // the LIVE chip: ink on the light shade's accent, and the night accent is the card's sky
    expect(contrast(hex('ws_on_accent'), hex('ws_accent'))).toBeGreaterThanOrEqual(4.5)
    const nightAccent = colorsNightXml.match(/<color name="ws_accent">#([0-9A-Fa-f]{6})<\/color>/)?.[1]
    expect(nightAccent?.toLowerCase()).toBe(accent!.toLowerCase())
    expect(expandedXml).toContain('android:id="@+id/ws_progress_ink"')
  })

  it('has every notification string in English and Hebrew, without second-person Hebrew', () => {
    const names = (xml: string) => [...xml.matchAll(/<string name="(\w+)">/g)].map((m) => m[1]).sort()
    expect(names(stringsHe)).toEqual(names(stringsEn))
    expect(stringsHe).not.toMatch(/(^|[\s>])(אתה|שלך|לך)(?=[\s<.,:]|$)/m)
  })
})

describe('watch protocol keys (contract §7)', () => {
  /** Every key of the phone → watch 'state' message (the type check below keeps the list complete). */
  const STATE_KEYS = ['t', 'p', 'ts', 'ph', 'ex', 'sn', 'sc', 'en', 'ec', 'w', 'r', 'k', 'd', 'el', 'rl', 'nx', 'sd', 'st', 'wt', 'rv'] as const

  /** v3 keys: optional; the companion and the watch app land them in their own lanes. One group per feature. */
  const V3_GROUPS = {
    oneTap: ['ot', 'mm', 'pr', 'nr', 'gn', 'sk'], // V3-WORKOUT-UX §2.8
    idleAfterSave: ['ls', 'le'], // contract §10.6
    garmin2b: ['sid', 'rec', 'hs', 'ak', 'wkg', 'hg', 'hn'], // contract §13.1 (hg / hn: the store's acknowledgement, native only)
    autoPace: ['au', 'pz'], // contract §14.3
    watchDisplay: ['rd', 'wf', 'lg'], // contract §13.1, 3.2.0 (D56, D57), 3.2 (D76)
  } as const
  /** Auto-pace details the companion sends; the watch reads what its screens need (contract §14.3). */
  const AUTO_DETAIL = ['lr', 'cu', 'sw', 'nlr', 'nrs', 'nd'] as const
  const V3_STATE_KEYS = [...V3_GROUPS.oneTap, ...V3_GROUPS.idleAfterSave, ...V3_GROUPS.garmin2b, ...V3_GROUPS.autoPace, ...V3_GROUPS.watchDisplay, ...AUTO_DETAIL] as const
  type Unlisted = Exclude<keyof WatchStateMessage, (typeof STATE_KEYS)[number] | (typeof V3_STATE_KEYS)[number]>
  const complete: [Unlisted] extends [never] ? true : false = true

  it('the Java companion sends every key and the watch app reads every key', () => {
    expect(complete).toBe(true)
    const java = code(watchJava)
    for (const k of STATE_KEYS) expect(java, k).toContain(`m.put("${k}",`)
    const mc = code(watchSessionMc)
    for (const k of STATE_KEYS) expect(mc, k).toMatch(new RegExp(`\\b(?:d|data)\\["${k}"\\]`))
  })

  it('both sides handle every key of every v3 group', () => {
    // The companion sends each group and the watch app reads it: `ot` without `sk` would make the
    // watch send `log` commands the phone drops; `au` without `pz` would count through a pause.
    const java = code(watchJava)
    const mc = code(watchSessionMc)
    for (const [name, keys] of Object.entries(V3_GROUPS)) {
      for (const k of keys) {
        expect(java, `${name}: companion sends ${k}`).toContain(`m.put("${k}",`)
        expect(mc, `${name}: watch reads ${k}`).toMatch(new RegExp(`\\b(?:d|data)\\["${k}"\\]`))
      }
    }
    for (const k of AUTO_DETAIL) expect(java, `companion sends ${k}`).toContain(`m.put("${k}",`)
  })

  it('counts the watch app as open across two of its keepalive hellos', () => {
    // GarminLink skips the phone's rest-end alert while the watch app is open (it buzzes itself).
    const alive = Number(code(watchSessionMc).match(/const ALIVE_MS = (\d+);/)?.[1])
    const open = Number(code(garminJava).match(/WATCH_APP_OPEN_MS = ([\d_]+)L;/)?.[1].replace(/_/g, ''))
    expect(alive).toBeGreaterThan(0)
    expect(open).toBeGreaterThanOrEqual(2 * alive)
    // Every valid message marks it open, except 'bye' (the watch app closing), which ends it at once,
    // and tennis traffic (tennis design §5.4): during a match the watch shows tennis, not the workout.
    expect(code(garminJava)).toMatch(
      /WorkoutWatch\.parse\(raw\);\s*if \(m == null\) return;\s*if \(m\.isBye\(\)\) \{\s*watchHeardAt = 0L;\s*return;\s*\}\s*if \(showsWorkout\(m\)\) watchHeardAt = SystemClock/,
    )
    expect(code(garminJava)).toMatch(/static boolean showsWorkout\(WorkoutWatch\.Message m\) \{\s*if \(m == null \|\| m\.isTennis\(\) \|\| m\.tennisOnTop\) return false;/)
  })

  it('reads the held time of a timed set from the snapshot', () => {
    expect(code(sessionJsonJava)).toMatch(/integer\(lg, "durationSec"\)/)
    expect(code(watchJava)).toContain('K_TIME = "time"')
  })

  /**
   * D38, sync v4 (design §5.3): the keys only a device at level ≥ 4 receives. WorkoutWatch.state
   * builds the first group (and `nd` in manual pace); GarminLink.outgoing adds the second at send
   * (WatchSync.put) and strips them all for an older watch (WorkoutWatch.stripV4). The watch app's
   * side (Session.mc reading each key) joins this group with the watch lane.
   */
  const V4_GROUPS = {
    state: ['cy', 'ps', 're', 'pu', 'nn', 'mv'], // WorkoutWatch.state (toWatchState)
    send: ['tp', 'aw', 'aq', 'ad', 'tw', 'tr'], // WatchSync.put (withWatchSync)
  } as const
  type V4Unlisted = Exclude<keyof WatchStateV4, keyof WatchStateMessage | (typeof V4_GROUPS)[keyof typeof V4_GROUPS][number]>
  const v4Complete: [V4Unlisted] extends [never] ? true : false = true
  /** The keys of `nn` (PREVIEW_KEYS in sessionPlan.ts and WorkoutWatch.java). */
  const PREVIEW = ['sk', 'ex', 'sn', 'sc', 'en', 'w', 'nr', 'nx', 'mm', 'rl', 'nd', 'mv'] as const
  type PreviewUnlisted = Exclude<keyof Extract<WatchNextPreview, { sk: number }>, (typeof PREVIEW)[number]>
  const previewComplete: [PreviewUnlisted] extends [never] ? true : false = true
  /** A Java string list: `NAME = Collections.unmodifiableList(Arrays.asList("a", "b"))`. */
  const javaList = (src: string, name: string) =>
    [...(src.match(new RegExp(`${name} = Collections\\.unmodifiableList\\(Arrays\\.asList\\(([^)]*)\\)\\)`))?.[1] ?? '').matchAll(/"([^"]+)"/g)].map((x) => x[1])

  it('the Java companion sends every sync v4 key and strips them for an older watch', () => {
    expect(v4Complete).toBe(true)
    expect(previewComplete).toBe(true)
    const watch = code(watchJava)
    const sync = code(watchSyncJava)
    for (const k of V4_GROUPS.state) expect(watch, `state: ${k}`).toContain(`m.put("${k}",`)
    for (const k of V4_GROUPS.send) expect(sync, `send: ${k}`).toContain(`m.put("${k}",`)
    expect(watch).toContain('m.put("nd",')
    expect([...javaList(watch, 'V4_KEYS')].sort()).toEqual([...WATCH_V4_KEYS].sort())
    expect([...javaList(watch, 'V4_KEYS')].sort()).toEqual([...V4_GROUPS.state, ...V4_GROUPS.send].sort())
    expect(javaList(watch, 'PREVIEW_KEYS')).toEqual([...PREVIEW])
    expect(watch).toContain('static final int SYNC_LEVEL = 4;')
    // Below level 4 (or a level not known yet) the watch gets the v3 state.
    expect(code(garminJava)).toMatch(/if \(level == null \|\| level < WorkoutWatch\.SYNC_LEVEL\) \{\s*WorkoutWatch\.stripV4\(m\);/)
  })
})
