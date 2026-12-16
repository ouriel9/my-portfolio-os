/**
 * Source checks of the Android RestTimer plugin (there is no Android SDK or Java test runner here).
 * 1. The JS ↔ Java contract: every plugin method, option and state field the bridge uses exists.
 * 2. Guards for native fixes that no JS test can see (force-stop re-arm, the first rest's countdown
 *    after the permission prompt, one visibility signal, paused timeout, named sound, Android 7 banner).
 */
import { describe, expect, it } from 'vitest'
import notificationsJava from '../../android/app/src/main/java/app/forma/training/RestTimerNotifications.java?raw'
import pluginJava from '../../android/app/src/main/java/app/forma/training/RestTimerPlugin.java?raw'
import type { RestTimerPlugin, RestTimerStartOptions, RestTimerState, RestTimerStopOptions, RestTimerUpdateOptions } from './restTimer'

/** Removes comments (keeps string literals), so a comment never satisfies or breaks a check. */
const code = (src: string) => src.replace(/"(?:\\.|[^"\\])*"|\/\/[^\n]*|\/\*[\s\S]*?\*\//g, (m) => (m.startsWith('"') ? m : ''))
const plugin = code(pluginJava)
const notif = code(notificationsJava)

/** The brace-balanced block that follows the first match of `header`. */
function block(src: string, header: RegExp): string {
  const m = header.exec(src)
  if (!m) throw new Error(`not found: ${header}`)
  const open = src.indexOf('{', m.index + m[0].length)
  let depth = 0
  for (let i = open; i < src.length; i++) {
    if (src[i] === '{') depth++
    else if (src[i] === '}' && --depth === 0) return src.slice(open + 1, i)
  }
  throw new Error(`unbalanced: ${header}`)
}

type Method = Exclude<keyof RestTimerPlugin, 'addListener' | 'removeAllListeners'>
const METHODS = [
  'start',
  'update',
  'stop',
  'getState',
  'dismissFinished',
  'checkPermissions',
  'requestPermissions',
  'openExactAlarmSettings',
  'openNotificationSettings',
  'openBatterySettings',
] as const satisfies readonly Method[]
const STATE_KEYS = [
  'active',
  'running',
  'paused',
  'endsAt',
  'remainingMs',
  'pausedLeftSec',
  'totalSec',
  'title',
  'body',
  'alertMode',
  'vibrate',
  'stepSec',
  'sessionId',
  'version',
  'lastAction',
  'lastActionSource',
  'lastActionAt',
  'finishedAt',
  'dismissed',
  'exactAlarm',
  'notificationsEnabled',
] as const satisfies readonly (keyof RestTimerState)[]
type OptionKey = keyof RestTimerStartOptions | keyof RestTimerUpdateOptions | keyof RestTimerStopOptions
const OPTION_KEYS = [
  'endsAt',
  'totalSec',
  'title',
  'body',
  'alertMode',
  'vibrate',
  'stepSec',
  'accentColor',
  'strings',
  'locale',
  'notificationStyle',
  'debugForceLive',
  'restDisplay',
  'pausedLeftSec',
  'finished',
  'finishedAt',
  'clearFinished',
] as const satisfies readonly OptionKey[]
// Compile-time: the lists above name every member, so a new TS method/field must be checked here too.
type Unlisted = [
  Exclude<Method, (typeof METHODS)[number]>,
  Exclude<keyof RestTimerState, (typeof STATE_KEYS)[number]>,
  Exclude<OptionKey, (typeof OPTION_KEYS)[number]>,
]
const exhaustive: Unlisted extends [never, never, never] ? true : false = true

describe('Android RestTimer plugin source', () => {
  it('implements every method, option and state field the TS bridge uses', () => {
    expect(exhaustive).toBe(true)
    expect(plugin).toMatch(/@CapacitorPlugin\(\s*name = "RestTimer"/)
    for (const m of METHODS) expect(plugin).toMatch(new RegExp(`@PluginMethod\\s+public void ${m}\\(PluginCall call\\)`))
    for (const k of OPTION_KEYS) expect(plugin, k).toContain(`"${k}"`)
    expect(plugin).toContain('"promoted"') // openNotificationSettings({ promoted })
    expect(plugin).toContain('notifyListeners("action"')
    const toJs = block(notif, /JSObject toJs\(Context ctx\)/)
    for (const k of STATE_KEYS) expect(toJs, k).toContain(`o.put("${k}"`)
  })

  it('re-arms a force-stopped rest once per process when the plugin loads', () => {
    expect(block(plugin, /public void load\(\)/)).toContain('RestTimerNotifications.restoreOnce(getContext())')
    const restore = block(notif, /static void restoreOnce\(Context ctx\)/)
    expect(restore).toMatch(/if \(restoredThisProcess\) return;\s*restoredThisProcess = true;\s*refresh\(ctx\);/)
    const refresh = block(notif, /static void refresh\(Context ctx\)/)
    expect(refresh).toMatch(/synchronized \(LOCK\)/)
    expect(refresh).toMatch(/!s\.active \|\| \(s\.running\(\) && System\.currentTimeMillis\(\) >= s\.endsAt\)\) return;/) // overdue: snapshot() finalizes it
    expect(refresh).toMatch(/render\(ctx, s\);\s*save\(ctx, s\);/)
  })

  it('posts the running countdown once notifications are allowed (prompt or settings screen)', () => {
    for (const cb of [/void onNotificationPermission\(PluginCall call\)/, /void onSettingsResult\(PluginCall call, ActivityResult result\)/]) {
      const b = block(plugin, cb)
      expect(b).toContain('RestTimerNotifications.refresh(getContext())')
      expect(b.indexOf('RestTimerNotifications.refresh(')).toBeLessThan(b.indexOf('call.resolve('))
    }
  })

  it('counts the activity as visible until onStop, like Capacitor appStateChange (one end cue, not two)', () => {
    expect(block(plugin, /protected void handleOnResume\(\)/)).toMatch(/appVisible = true/)
    expect(block(plugin, /protected void handleOnStop\(\)/)).toMatch(/appVisible = false/)
    expect(plugin).not.toMatch(/handleOnPause\(\)/)
  })

  it('gives the paused countdown its own timeout (Android 8-14 keep the running one otherwise)', () => {
    const countdown = block(notif, /private static Notification buildCountdown\(/)
    expect(block(countdown, /if \(s\.paused\(\)\)/)).toMatch(/\.setTimeoutAfter\(PAUSED_TIMEOUT_MS\)/)
    expect(notif).toMatch(/PAUSED_TIMEOUT_MS = [^;]*60_000L;/)
  })

  it('names the bundled sound in the channel URI and versions the channels that froze the old one', () => {
    const sound = block(notif, /private static Uri doneSound\(Context ctx\)/)
    expect(sound).toContain('"/raw/" + RAW_SOUND_NAME')
    expect(sound).not.toMatch(/"\/" \+ res\b/) // a numeric id, which a later build can repoint
    for (const [id, v1] of [
      ['CH_DONE', 'forma_rest_done'],
      ['CH_DONE_SOUND', 'forma_rest_done_sound'],
      ['CH_DONE_ALARM', 'forma_rest_done_alarm'],
    ]) {
      const value = new RegExp(`static final String ${id} = "([^"]+)"`).exec(notif)?.[1]
      expect(value, id).toBeDefined()
      expect(value, id).not.toBe(v1)
      expect(block(notif, /LEGACY_CHANNELS =/), v1).toContain(`"${v1}"`)
    }
    expect(block(notif, /private static void ensureChannel\(/)).toMatch(/for \(String legacy : LEGACY_CHANNELS\)[\s\S]*deleteNotificationChannel\(legacy\)/)
  })

  it('keeps "Rest over" a heads-up on Android 7 in vibrate-only and silent modes', () => {
    const pre26 = block(block(notif, /private static Notification buildFinished\(/), /if \(Build\.VERSION\.SDK_INT < 26\)/)
    expect(pre26).toMatch(/\}\s*else\s*\{\s*b\.setVibrate\(new long\[\] \{ 0L \}\);\s*\}\s*$/)
  })
})
