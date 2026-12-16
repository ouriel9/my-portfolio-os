/**
 * Rest-timer runtime: call `initRestTimerSync()` ONCE at app start (main.tsx, before render).
 * It is idempotent, so RestDock / startRest() also call it as a safety net.
 *
 * What it wires up
 *  1. Finish ticker (all platforms): marks the rest finished at `endsAt` with a single timeout
 *     (re-armed on every change and on return to the app). A late finish is stamped with `endsAt`,
 *     so a stale finish never replays the cue.
 *  2. In-app cue: beep (settings.restSound) + haptic (settings.restVibration), only when the app
 *     is in the foreground and `finishedAt` is < 3 s old. The flash is drawn by RestDock.
 *  3. Android: the native RestTimer bridge (live notification, −15/+15/Skip, exact alarm) with
 *     localized strings and the resolved alert mode (re-sent when either changes mid-rest).
 *  4. iOS: one time-sensitive local notification at `endsAt` (@capacitor/local-notifications).
 *  5. Web: a service-worker "Rest over" notification when the page is hidden at the end (if
 *     permission was granted), and a "Rest ended 0:42 ago" toast when the user comes back.
 */
import { liveQuery } from 'dexie'
import { db } from '@/core/db'
import { IOS_REST_NOTIFICATION_ID } from '@/core/notificationIds'
import { DEFAULT_SETTINGS, withSettingsDefaults } from '@/core/repo'
import type { Settings } from '@/core/types'
import { getLocale, subscribeLocale } from '@/i18n'
import { initRestTimerBridge, RestTimer, type RestTimerStrings } from '@/native/restTimer'
import { formatClock } from '@/ui/Duration'
import { toast } from '@/ui/Toaster'
import { bidiSafe } from './bidi'
import { playRestOverCue, unlockAudio } from './cue'
import { isFreshFinish, resolveAlertMode } from './nativeSync'
import { timerPlatform } from './platform'
import { restDisplayBits } from './restDisplay'
import { timerStrings } from './strings'
import { useTimerPrefs } from './timerPrefs'
import { isTimerActive, syncTimerAcrossTabs, useTimer, type RestMeta } from './timerStore'

/** The REST sky blue (תכלת, the `--color-rest` dark hex and the card's `ws_card_rest`) for the notification accent. */
const ACCENT_HEX = '#7dd3f8'
const IOS_NOTIFICATION_ID = IOS_REST_NOTIFICATION_ID
const WEB_NOTIFICATION_TAG = 'forma-rest'

/* ───────────────────────── settings cache (sync reads for the cue) ───────────────────────── */

let settings: Settings = DEFAULT_SETTINGS
let settingsSub: { unsubscribe(): void } | null = null
/** Called when restSound / restVibration change (the native alert mode depends on them), and the rest display (§9). */
const alertSettingsListeners = new Set<() => void>()

function watchSettings() {
  if (settingsSub) return
  try {
    settingsSub = liveQuery(() => db.settings.get('app')).subscribe({
      next: (s) => {
        const prev = settings
        settings = withSettingsDefaults(s)
        if (
          settings.restSound !== prev.restSound ||
          settings.restVibration !== prev.restVibration ||
          settings.notificationStyle !== prev.notificationStyle ||
          settings.debugForceLive !== prev.debugForceLive ||
          settings.restCountUp !== prev.restCountUp ||
          settings.restShowTotal !== prev.restShowTotal
        ) {
          alertSettingsListeners.forEach((fn) => fn())
        }
      },
      error: () => undefined,
    })
  } catch {
    /* IndexedDB unavailable: defaults apply */
  }
}

export const getTimerSettings = () => settings

/** What the native alert mode and notification text depend on: sound/vibration, alert mode, language. */
function watchNativeInputs(onChange: () => void): () => void {
  alertSettingsListeners.add(onChange)
  const unsubs = [
    () => void alertSettingsListeners.delete(onChange),
    useTimerPrefs.subscribe((s, p) => {
      if (s.alertMode !== p.alertMode) onChange()
    }),
    subscribeLocale(onChange),
  ]
  return () => unsubs.forEach((fn) => fn())
}

/* ───────────────────────── foreground tracking ───────────────────────── */

let nativeActive = true
const isForeground = () =>
  timerPlatform() === 'web' ? typeof document === 'undefined' || document.visibilityState === 'visible' : nativeActive

/* ───────────────────────── text for the native layers ───────────────────────── */

const t = () => timerStrings[getLocale()]

/** Rule B2 (V3-WORKOUT-UX §4.19): the shade text carries no isolates (native strips them anyway). */
const plain = (s: string) => s.replace(/[\u2066-\u2069]/gu, '')

function nativeStrings(meta: RestMeta | null): RestTimerStrings {
  const n = t().notif
  // The OVER row: "סט 3 · לחיצת חזה במוט על ספסל שטוח" (the next line starts "סט 3 · 80 ק״ג × 8").
  const setPart = meta?.next ? plain(meta.next).split(' · ')[0] : ''
  const finishedBody = [setPart, meta?.label ?? ''].filter(Boolean).join(' · ')
  return {
    minus: n.minus,
    plus: n.plus,
    skip: n.skip,
    finishedTitle: n.overTitle,
    ...(finishedBody ? { finishedBody } : {}),
    channelCountdown: n.channelCountdown,
    channelCountdownDesc: n.channelCountdownDesc,
    channelDone: n.channelDone,
    channelDoneDesc: n.channelDoneDesc,
    channelDoneSound: n.channelDoneSound,
    channelDoneSoundDesc: n.channelDoneSoundDesc,
    channelDoneAlarm: n.channelDoneAlarm,
    channelDoneAlarmDesc: n.channelDoneAlarmDesc,
    channelDoneVibrate: n.channelDoneVibrate,
    channelDoneVibrateDesc: n.channelDoneVibrateDesc,
    channelDoneSilent: n.channelDoneSilent,
    channelDoneSilentDesc: n.channelDoneSilentDesc,
  }
}

export const notificationTitle = (meta: RestMeta | null) => t().notif.title(meta?.label ?? '')
const notificationBody = (meta: RestMeta | null, paused: boolean) => {
  const next = meta?.next ? t().notif.next(plain(meta.next)) : ''
  return paused ? (next ? `${t().notif.paused} · ${next}` : t().notif.paused) : next
}

/* ───────────────────────── init ───────────────────────── */

let initialized = false
let dispose: (() => void) | null = null

/** Idempotent. Returns a disposer (tests / HMR). */
export function initRestTimerSync(): () => void {
  if (initialized) return dispose ?? (() => {})
  initialized = true
  const cleanups: Array<() => void> = []
  watchSettings()
  syncTimerAcrossTabs()

  // 1. Finish ticker
  let timer: ReturnType<typeof setTimeout> | undefined
  const schedule = () => {
    clearTimeout(timer)
    const { endsAt } = useTimer.getState()
    if (endsAt == null) return
    const ms = endsAt - Date.now()
    if (ms <= 0) {
      useTimer.getState().markFinished(endsAt)
      return
    }
    // One timeout per rest (not a chain), so hidden-tab throttling only rounds it to ~1 s.
    timer = setTimeout(schedule, Math.min(ms + 10, 2 ** 31 - 1))
  }
  cleanups.push(useTimer.subscribe((s, p) => s.endsAt !== p.endsAt && schedule()))
  const onVisible = () => {
    if (document.visibilityState === 'visible') schedule()
  }
  if (typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', onVisible)
    cleanups.push(() => document.removeEventListener('visibilitychange', onVisible))
  }
  cleanups.push(() => clearTimeout(timer))
  schedule()

  // 2. In-app cue (and the web background notification / "ended ago" toast)
  let pendingAgoToast: number | null = null
  cleanups.push(
    useTimer.subscribe((s, p) => {
      if (s.finishedAt == null || s.finishedAt === p.finishedAt) return
      if (isFreshFinish(s.finishedAt, Date.now()) && isForeground()) {
        playRestOverCue({ sound: settings.restSound, vibration: settings.restVibration })
      } else if (timerPlatform() === 'web') {
        if (!isForeground()) void showWebNotification(s.meta, s.finishedAt)
        pendingAgoToast = s.finishedAt
        if (isForeground()) flushAgoToast()
      }
    }),
  )
  const flushAgoToast = () => {
    const at = pendingAgoToast
    pendingAgoToast = null
    if (at == null || isTimerActive(useTimer.getState())) return
    // The workout screen and the full log's green dock show "0:42 since the rest ended" themselves (V3-WORKOUT-UX §3.2, §3.11).
    if (typeof location !== 'undefined' && /^#\/(focus|workout)/.test(location.hash)) return
    const ago = Math.round((Date.now() - at) / 1000)
    if (ago >= 3 && ago < 30 * 60) toast(t().endedAgo(formatClock(ago)), { id: 'forma-rest-ended' })
  }
  if (typeof document !== 'undefined') {
    const onShow = () => {
      if (document.visibilityState === 'visible') {
        flushAgoToast()
        void closeWebNotification()
      }
    }
    document.addEventListener('visibilitychange', onShow)
    cleanups.push(() => document.removeEventListener('visibilitychange', onShow))
    // Unlock WebAudio on the first gesture (the tap that completes a set is enough).
    const unlock = () => {
      if (settings.restSound) unlockAudio()
    }
    document.addEventListener('pointerdown', unlock, { capture: true, passive: true })
    cleanups.push(() => document.removeEventListener('pointerdown', unlock, { capture: true }))
  }

  const platform = timerPlatform()

  // Foreground state on native (the WebView keeps reporting "visible" while backgrounded).
  if (platform !== 'web') {
    void import('@capacitor/app')
      .then(({ App }) => App.addListener('appStateChange', ({ isActive }) => (nativeActive = isActive)))
      .then((h) => cleanups.push(() => void h.remove()))
      .catch(() => undefined)
  }

  // 3. Android (kill switch: localStorage['forma.restTimer.native'] = 'off' keeps the in-app timer only)
  if (platform === 'android' && !nativeTimerDisabled()) {
    cleanups.push(
      initRestTimerBridge({
        title: notificationTitle,
        body: notificationBody,
        alert: () => resolveAlertMode(useTimerPrefs.getState().alertMode, settings.restSound, settings.restVibration),
        strings: nativeStrings,
        accentColor: () => ACCENT_HEX,
        extras: () => ({
          locale: getLocale(),
          notificationStyle: settings.notificationStyle,
          restDisplay: restDisplayBits(settings),
          ...(import.meta.env.DEV || settings.debugForceLive ? { debugForceLive: settings.debugForceLive } : {}),
        }),
        watch: watchNativeInputs,
        onLateAlert: (sec) => {
          if (useTimerPrefs.getState().batteryTipOffered) return
          useTimerPrefs.getState().markBatteryTipOffered()
          toast(t().lateAlert(sec), {
            duration: 10_000,
            action: { label: t().batterySettingsShort, onClick: () => void RestTimer.openBatterySettings().catch(() => undefined) },
          })
        },
      }),
    )
  }

  // 4. iOS
  if (platform === 'ios') cleanups.push(initIosNotifications())

  dispose = () => {
    cleanups.splice(0).forEach((fn) => fn())
    initialized = false
    dispose = null
  }
  return dispose
}

/** Kill switch for the native notification path (user-voice §4: ship it behind one). */
function nativeTimerDisabled(): boolean {
  try {
    return localStorage.getItem('forma.restTimer.native') === 'off'
  } catch {
    return false
  }
}

/* ───────────────────────── iOS: one local notification at endsAt ───────────────────────── */

function initIosNotifications(): () => void {
  type LN = typeof import('@capacitor/local-notifications').LocalNotifications
  let ln: LN | null = null
  const load = import('@capacitor/local-notifications').then((m) => (ln = m.LocalNotifications)).catch(() => null)

  const cancel = () => {
    void load.then(() => {
      ln?.cancel({ notifications: [{ id: IOS_NOTIFICATION_ID }] }).catch(() => undefined)
    })
  }
  const sync = () => {
    const s = useTimer.getState()
    if (s.endsAt == null || s.endsAt <= Date.now() + 1000) return cancel()
    const endsAt = s.endsAt
    const text = t()
    void load.then(async () => {
      if (!ln) return
      try {
        await ln.cancel({ notifications: [{ id: IOS_NOTIFICATION_ID }] })
        await ln.schedule({
          notifications: [
            {
              id: IOS_NOTIFICATION_ID,
              title: text.notif.overTitle,
              body: bidiSafe(s.meta?.next ?? s.meta?.label ?? ''),
              schedule: { at: new Date(endsAt), allowWhileIdle: true },
              interruptionLevel: 'timeSensitive',
              ...(settings.restSound ? {} : { silent: true }),
            },
          ],
        })
      } catch {
        /* permission denied: the in-app timer still works */
      }
    })
  }
  const unsub = useTimer.subscribe((s, p) => {
    if (s.endsAt !== p.endsAt || s.pausedLeftSec !== p.pausedLeftSec || s.meta?.next !== p.meta?.next) sync()
  })
  sync()
  return unsub
}

/* ───────────────────────── Web: service-worker notification ───────────────────────── */

async function showWebNotification(meta: RestMeta | null, finishedAt: number) {
  if (typeof Notification === 'undefined' || Notification.permission !== 'granted') return
  if (Date.now() - finishedAt > 60_000) return // too late to be useful
  const title = t().notif.overTitle
  const options: NotificationOptions & { renotify?: boolean; vibrate?: number[]; timestamp?: number } = {
    body: bidiSafe(meta?.next ?? meta?.label ?? ''),
    tag: WEB_NOTIFICATION_TAG,
    renotify: true,
    silent: !settings.restSound,
    timestamp: finishedAt,
    icon: './icons/icon-192.png',
    ...(settings.restVibration ? { vibrate: [350, 150, 350, 150, 600] } : {}),
  }
  try {
    const reg = await navigator.serviceWorker?.getRegistration()
    if (reg) return void (await reg.showNotification(title, options))
  } catch {
    /* fall through */
  }
  try {
    new Notification(title, options) // desktop browsers without a service worker (dev)
  } catch {
    /* Android Chrome requires the service worker; nothing else to do */
  }
}

async function closeWebNotification() {
  try {
    const reg = await navigator.serviceWorker?.getRegistration()
    const list = (await reg?.getNotifications({ tag: WEB_NOTIFICATION_TAG })) ?? []
    list.forEach((n) => n.close())
  } catch {
    /* ignore */
  }
}

/** Web: ask for notification permission (call from a tap). Resolves to the final permission. */
export async function requestWebNotificationPermission(): Promise<NotificationPermission | 'unsupported'> {
  if (typeof Notification === 'undefined') return 'unsupported'
  try {
    return await Notification.requestPermission()
  } catch {
    return Notification.permission
  }
}
