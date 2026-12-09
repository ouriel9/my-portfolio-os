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
import sessionJsonJava from '../../android/app/src/main/java/app/forma/training/WorkoutSessionJson.java?raw'
import watchSessionMc from '../../garmin/source/Session.mc?raw'
import activityJava from '../../android/app/src/main/java/app/forma/training/MainActivity.java?raw'
import manifestXml from '../../android/app/src/main/AndroidManifest.xml?raw'
import stringsEn from '../../android/app/src/main/res/values/workout_session.xml?raw'
import stringsHe from '../../android/app/src/main/res/values-iw/workout_session.xml?raw'
import colorsXml from '../../android/app/src/main/res/values/workout_session_colors.xml?raw'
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
  type WatchStateMessage,
} from './workoutSession'
import {
  createAndroidWorkoutSession,
  detectAndroidWorkoutSession,
  parseCommands,
  parseGarminStatus,
  parsePermissions,
  type WorkoutSessionPlugin,
} from './workoutSession.android'

const plan = { v: 1, sessionId: 's', steps: [] } as unknown as SessionPlan
const snap = { rev: 1, nativeSeq: 0, phase: 'ready' } as unknown as SessionSnapshot

function mockPlugin(over: Partial<WorkoutSessionPlugin> = {}) {
  const listeners: Array<(d: { commands?: unknown }) => void> = []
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
    addListener: vi.fn(async (_e: 'event', cb: (d: { commands?: unknown }) => void) => {
      listeners.push(cb)
      return { remove }
    }),
    ...over,
  }
  return { plugin, listeners, remove }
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
    expect(parsePermissions({ notifications: 'granted', promoted: 'granted', exactAlarm: 'denied' })).toEqual({ notifications: 'granted', promoted: 'granted' })
    expect(parsePermissions({ notifications: 'prompt-with-rationale', promoted: 'denied' })).toEqual({ notifications: 'prompt', promoted: 'denied' })
    expect(parsePermissions({ notifications: 'denied' })).toEqual({ notifications: 'denied', promoted: 'unsupported' })
    expect(parsePermissions(undefined)).toEqual({ notifications: 'denied', promoted: 'unsupported' })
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
    expect(plugin.start).toHaveBeenCalledWith({ plan, snapshot: snap })
    expect(plugin.update).toHaveBeenCalledWith({ snapshot: snap })
    expect(plugin.setMediaControl).toHaveBeenCalledWith({ enabled: true })
    expect(plugin.setGarminEnabled).toHaveBeenCalledWith({ enabled: false })
    expect(plugin.openGarminApp).toHaveBeenCalled()
    expect(plugin.stop).toHaveBeenCalled()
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
    expect(await b.requestPermissions()).toEqual({ notifications: 'granted', promoted: 'denied' })
    const failing = mockPlugin({
      getGarminStatus: vi.fn(async () => Promise.reject(new Error('x'))),
      requestPermissions: vi.fn(async () => Promise.reject(new Error('x'))),
    })
    const f = createAndroidWorkoutSession(failing.plugin)
    expect(await f.getGarminStatus()).toEqual({ state: 'unavailable' })
    expect(await f.requestPermissions()).toEqual({ notifications: 'denied', promoted: 'unsupported' })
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

  it('knows every native command name and source of the reducer', () => {
    const mirror = code(mirrorJava)
    const names: NativeCommandName[] = ['start', 'finish', 'undo', 'reps', 'weight', 'adjustRest', 'endRest', 'skipSet', 'skipExercise', 'end']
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
    for (const ink of ['ws_ink', 'ws_ink_secondary']) expect(contrast(hex(ink), accent!), ink).toBeGreaterThanOrEqual(4.5)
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
  type Unlisted = Exclude<keyof WatchStateMessage, (typeof STATE_KEYS)[number]>
  const complete: [Unlisted] extends [never] ? true : false = true

  it('the Java companion sends every key and the watch app reads every key', () => {
    expect(complete).toBe(true)
    const java = code(watchJava)
    for (const k of STATE_KEYS) expect(java, k).toContain(`m.put("${k}",`)
    const mc = code(watchSessionMc)
    for (const k of STATE_KEYS) expect(mc, k).toMatch(new RegExp(`\\b(?:d|data)\\["${k}"\\]`))
  })

  it('counts the watch app as open across two of its keepalive hellos', () => {
    // GarminLink skips the phone's rest-end alert while the watch app is open (it buzzes itself).
    const alive = Number(code(watchSessionMc).match(/const ALIVE_MS = (\d+);/)?.[1])
    const open = Number(code(garminJava).match(/WATCH_APP_OPEN_MS = ([\d_]+)L;/)?.[1].replace(/_/g, ''))
    expect(alive).toBeGreaterThan(0)
    expect(open).toBeGreaterThanOrEqual(2 * alive)
    // Every valid message marks it open, except 'bye' (the watch app closing), which ends it at once.
    expect(code(garminJava)).toMatch(
      /WorkoutWatch\.parse\(raw\);\s*if \(m == null\) return;\s*if \(m\.isBye\(\)\) \{\s*watchHeardAt = 0L;\s*return;\s*\}\s*watchHeardAt = SystemClock/,
    )
  })

  it('reads the held time of a timed set from the snapshot', () => {
    expect(code(sessionJsonJava)).toMatch(/integer\(lg, "durationSec"\)/)
    expect(code(watchJava)).toContain('K_TIME = "time"')
  })
})
