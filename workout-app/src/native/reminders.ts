/**
 * Training-day reminders (spec §4): local notifications at the time set in the program, on
 * each training day of the ACTIVE program's fixed-days schedule, through
 * @capacitor/local-notifications. Web / tests: everything here is a no-op.
 *
 *  - Notification ids 7600–7631 (`REMINDER_ID_BASE` + day offset). The plugin also uses the
 *    id as the request code of the reminder's tap PendingIntent (MainActivity, launcher intent),
 *    so the block must stay clear of every native notification id AND request code: the rest
 *    timer (RestTimerNotifications.java: ids 7301 / 7302, iOS 7301, request codes 7310–7316) and
 *    the workout session (WorkoutNotifications / WorkoutMedia / WorkoutSession.java: 74xx).
 *    reminders.test.ts reads those Java files and fails on an overlap. Every sync cancels the
 *    whole block and re-adds what is due, so it is idempotent.
 *  - Own channel `forma_workout_reminders` ("תזכורות אימון" / "Workout reminders"), high
 *    importance (heads-up + default sound + vibration; Garmin mirrors it to the watch), public
 *    on the lock screen. Re-created on every sync so its name follows the app language.
 *  - Tapping a reminder opens the Train tab (not over a running workout).
 *  - Which days and texts: `buildReminderSpecs` (features/schedule/reminderPlan.ts, pure and
 *    unit-tested). One-shot notifications for the next 28 days, rebuilt whenever the active
 *    program, its schedule, today's sessions or the language change, and on app start / resume.
 *  - Permission: asked only from a tap (the program editor's reminder switch,
 *    `requestReminderPermission`). Without it nothing is scheduled; granting it later in the
 *    system settings is picked up on the next resume.
 *
 * App start (main.tsx, integrator): `initReminders()` once, after the database is open.
 */
import { Capacitor } from '@capacitor/core'
import type { LocalNotificationSchema } from '@capacitor/local-notifications'
import { liveQuery } from 'dexie'
import { startOfDay } from '@/core/dates'
import { db } from '@/core/db'
import { isLifting } from '@/core/kinds'
import { getSettings } from '@/core/repo'
import { NOTIFICATION_ID_BLOCKS } from '@/core/notificationIds'
import type { ReminderInput, ReminderSpec } from '@/features/schedule/reminderPlan'

/** First reminder id: the start of the reserved `reminders` block (docs/V2-CONTRACTS.md §6). */
export const REMINDER_ID_BASE = NOTIFICATION_ID_BLOCKS.reminders.from
/** Size of the reserved id block (≥ REMINDER_HORIZON_DAYS). */
export const REMINDER_ID_COUNT = NOTIFICATION_ID_BLOCKS.reminders.to - NOTIFICATION_ID_BLOCKS.reminders.from + 1
export const REMINDER_CHANNEL_ID = 'forma_workout_reminders'
/** `extra.kind` of every reminder (tap routing). */
export const REMINDER_KIND = 'forma.reminder'

export const reminderIds = (): number[] => Array.from({ length: REMINDER_ID_COUNT }, (_, i) => REMINDER_ID_BASE + i)
export const isReminderId = (id: number) => id >= REMINDER_ID_BASE && id < REMINDER_ID_BASE + REMINDER_ID_COUNT

/** Pure: reminder specs → the local notifications to schedule. */
export function toLocalNotifications(specs: readonly ReminderSpec[], opts: { exact: boolean }): LocalNotificationSchema[] {
  return specs
    .filter((s) => s.dayOffset >= 0 && s.dayOffset < REMINDER_ID_COUNT)
    .map((s) => ({
      id: REMINDER_ID_BASE + s.dayOffset,
      title: s.title,
      body: s.body,
      channelId: REMINDER_CHANNEL_ID,
      schedule: { at: new Date(s.at), allowWhileIdle: true },
      // Only when already allowed: otherwise the plugin would open the "Alarms & reminders"
      // settings screen at app start. Inexact (a few minutes late at most) is fine for a reminder.
      isExactNotification: opts.exact,
      autoCancel: true,
      extra: { kind: REMINDER_KIND, day: s.day, workoutId: s.workoutId },
    }))
}

/** Same content → same key: unchanged reminders are not rescheduled. */
export const reminderKey = (list: readonly LocalNotificationSchema[]) =>
  JSON.stringify(list.map((n) => [n.id, n.schedule?.at?.getTime(), n.title, n.body, n.isExactNotification]))

/* ───────────────────────── Platform + permission ───────────────────────── */

export type ReminderPermission = 'granted' | 'denied' | 'prompt' | 'unsupported'

/** Local notifications exist here (the Android / iOS app). */
export function remindersSupported(): boolean {
  try {
    return Capacitor.isNativePlatform() && Capacitor.isPluginAvailable('LocalNotifications')
  } catch {
    return false
  }
}

const isAndroid = () => {
  try {
    return Capacitor.getPlatform() === 'android'
  } catch {
    return false
  }
}

const plugin = () => import('@capacitor/local-notifications').then((m) => m.LocalNotifications)

const toPermission = (s: string | undefined): ReminderPermission =>
  s === 'granted' ? 'granted' : s === 'denied' ? 'denied' : 'prompt'

export async function reminderPermission(): Promise<ReminderPermission> {
  if (!remindersSupported()) return 'unsupported'
  try {
    return toPermission((await (await plugin()).checkPermissions()).display)
  } catch {
    return 'unsupported'
  }
}

/** Asks when it still can (call from a tap). Resolves to the final state. */
export async function requestReminderPermission(): Promise<ReminderPermission> {
  if (!remindersSupported()) return 'unsupported'
  try {
    const ln = await plugin()
    const now = toPermission((await ln.checkPermissions()).display)
    if (now === 'granted' || now === 'denied') return now
    return toPermission((await ln.requestPermissions()).display)
  } catch {
    return 'unsupported'
  }
}

/** Android: the app's notification settings (after a "denied"). */
export async function openReminderSettings(): Promise<void> {
  try {
    const { RestTimer, isRestTimerNative } = await import('@/native/restTimer')
    if (isRestTimerNative()) await RestTimer.openNotificationSettings()
  } catch {
    /* nothing to open */
  }
}

/* ───────────────────────── Scheduling ───────────────────────── */

/**
 * Cancels the whole reminder id block, then schedules `specs` (none without permission).
 * Returns false when it could not schedule (no permission / plugin error).
 */
export async function applyReminders(specs: readonly ReminderSpec[], channel: { name: string; description: string }): Promise<boolean> {
  if (!remindersSupported()) return false
  const ln = await plugin()
  await ln.cancel({ notifications: reminderIds().map((id) => ({ id })) }).catch(() => undefined)
  if (!specs.length) return true
  if ((await reminderPermission()) !== 'granted') return false
  let exact = false
  if (isAndroid()) {
    exact = await ln
      .checkExactNotificationSetting()
      .then((s) => s.exact_alarm === 'granted')
      .catch(() => false)
    await ln
      .createChannel({
        id: REMINDER_CHANNEL_ID,
        name: channel.name,
        description: channel.description,
        importance: 4,
        visibility: 1,
        vibration: true,
      })
      .catch(() => undefined)
  }
  await ln.schedule({ notifications: toLocalNotifications(specs, { exact }) })
  return true
}

/** What the reminders depend on: the active program, the language, today's sessions of it. */
async function loadInput(): Promise<ReminderInput> {
  const settings = await getSettings()
  const found = settings.activeProgramId ? await db.programs.get(settings.activeProgramId) : undefined
  const program = found && !found.archived ? found : null
  const now = Date.now()
  let skipToday = false
  if (program) {
    // Lifted (any program, as the Train tab counts it) or lifting today: no reminder today. A
    // stretch session never silences the lifting reminder; activities are not sessions (V3 §4.5).
    skipToday = (await db.sessions.where('startedAt').aboveOrEqual(startOfDay(now)).filter(isLifting).count()) > 0
  }
  return { program, locale: settings.locale, now, skipToday }
}

let dispose: (() => void) | null = null

/**
 * Keeps the reminders in sync with the data (idempotent; call once at app start). Returns a
 * cleanup. No-op on the web.
 */
export function initReminders(): () => void {
  if (dispose) return dispose
  if (!remindersSupported()) return () => undefined
  const cleanups: Array<() => void> = []
  let closed = false
  let lastKey: string | null = null
  let chain: Promise<unknown> = Promise.resolve()

  const handle = (input: ReminderInput) => {
    chain = chain
      .then(async () => {
        if (closed) return
        const { buildReminderSpecs, reminderChannel } = await import('@/features/schedule/reminderPlan')
        const specs = buildReminderSpecs(input)
        const permission = specs.length ? await reminderPermission() : 'granted'
        // Without permission the key differs, so granting it later (then a resume) schedules.
        const key = `${permission}|${reminderKey(toLocalNotifications(specs, { exact: false }))}`
        if (key === lastKey) return
        const ok = await applyReminders(specs, reminderChannel(input.locale))
        lastKey = ok ? key : null
      })
      .catch((err) => {
        lastKey = null
        console.warn('reminders: sync failed', err)
      })
  }

  const sub = liveQuery(loadInput).subscribe({
    next: handle,
    error: (err) => console.warn('reminders: query failed', err),
  })
  cleanups.push(() => sub.unsubscribe())

  // A new day (or a permission granted in the system settings) while the app slept.
  void import('@capacitor/app')
    .then(({ App }) => App.addListener('resume', () => void loadInput().then(handle).catch(() => undefined)))
    .then((h) => (closed ? void h.remove() : cleanups.push(() => void h.remove())))
    .catch(() => undefined)

  // Tap → Train tab. A tap that launched the app is delivered once the listener exists.
  void plugin()
    .then((ln) =>
      ln.addListener('localNotificationActionPerformed', (action) => {
        const n = action.notification
        if (n?.extra?.kind !== REMINDER_KIND && !isReminderId(n?.id ?? -1)) return
        void openTrain()
      }),
    )
    .then((h) => (closed ? void h.remove() : cleanups.push(() => void h.remove())))
    .catch(() => undefined)

  dispose = () => {
    closed = true
    cleanups.splice(0).forEach((fn) => fn())
    dispose = null
  }
  return dispose
}

/** Train tab, unless a workout screen is open (a reminder tap must not pull the lifter out of a set). */
async function openTrain() {
  const path = location.hash.replace(/^#/, '') || '/'
  if (/^\/(focus|workout)(\/|$)/.test(path) || path === '/') return
  const { navigate } = await import('wouter/use-hash-location')
  navigate('/')
}
