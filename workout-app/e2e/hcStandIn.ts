/**
 * The Health Connect stand-in for the e2e suite (V3-SPEC §7.5): the native plugin replaced by
 * `window.__spotterHealthConnect` (web builds read it; the Android app always uses the real plugin).
 * Its state lives in localStorage so it survives reloads: what is granted, the Garmin sessions it
 * holds, and deletions to report. Shared by the imports spec and the 3.1.0 tennis heart-rate spec.
 */
import { expect, type Page } from '@playwright/test'

export const MIN = 60_000
export const HOUR = 60 * MIN
export const DAY = 24 * HOUR
export const READS = ['exercise', 'heartRate', 'totalCalories', 'activeCalories', 'distance', 'speed', 'restingHeartRate']

export interface MockSession {
  id: string
  start: number
  end: number
  type: number
  distanceM?: number
  /** Garmin's resting heart rate of that day (the plugin's `restingBpm`); none when left out. */
  restingBpm?: number
}

export interface MockState {
  granted: string[]
  grantOnRequest: string[]
  sessions: MockSession[]
  deletions: string[]
  opened: string[]
}

/** Garmin's records in Health Connect, relative to now: a run yesterday, tennis two days ago, a generic workout three days ago. */
export function garminWeek(now = Date.now()): MockSession[] {
  const at = (daysAgo: number, hour: number) => {
    const d = new Date(now - daysAgo * DAY)
    d.setHours(hour, 0, 0, 0)
    return d.getTime()
  }
  return [
    { id: 'run-1', start: at(1, 7), end: at(1, 7) + 42 * MIN + 10_000, type: 56, distanceM: 7100 },
    { id: 'tennis-1', start: at(2, 18), end: at(2, 18) + 75 * MIN, type: 76 },
    { id: 'workout-1', start: at(3, 12), end: at(3, 12) + 12 * MIN, type: 0 },
  ]
}

/** Installs the stand-in before the app loads (every navigation and reload). */
export async function installHealthConnect(page: Page, init: Partial<MockState> = {}) {
  const state: MockState = { granted: [], grantOnRequest: READS, sessions: garminWeek(), deletions: [], opened: [], ...init }
  await page.addInitScript((initial: MockState) => {
    const KEY = 'e2e.healthConnect'
    const load = (): MockState => JSON.parse(localStorage.getItem(KEY) || 'null')
    const save = (s: MockState) => localStorage.setItem(KEY, JSON.stringify(s))
    if (!localStorage.getItem(KEY)) save(initial)
    const sessionAt = (start: number) => load().sessions.find((s) => s.start === start)
    ;(window as unknown as { __spotterHealthConnect: unknown }).__spotterHealthConnect = {
      getStatus: async () => ({
        sdk: 'available',
        androidSdk: 35,
        builtIn: true,
        providerInstalled: true,
        garminInstalled: true,
        historyAvailable: false,
        granted: load().granted,
      }),
      requestAccess: async () => {
        const s = load()
        s.granted = s.grantOnRequest
        save(s)
        return { granted: s.granted }
      },
      open: async ({ target }: { target: string }) => {
        const s = load()
        s.opened.push(target)
        save(s)
        return { opened: true }
      },
      getChangesToken: async () => ({ token: `token-${Date.now()}` }),
      getChanges: async () => {
        const s = load()
        const deletions = s.deletions
        s.deletions = []
        save(s)
        return { upserts: [], deletions, nextToken: `token-${Date.now()}`, hasMore: false, expired: false }
      },
      readSessions: async ({ start, end }: { start: number; end: number }) => ({
        sessions: load()
          .sessions.filter((s) => s.end > start && s.start < end)
          .map((s) => ({ id: s.id, start: s.start, end: s.end, type: s.type, origin: 'com.garmin.android.apps.connectmobile', modified: s.end, segments: [], laps: 0 })),
      }),
      readDetails: async ({ start, end }: { start: number; end: number }) => {
        const t: number[] = []
        const bpm: number[] = []
        for (let x = start; x <= end; x += 5000) {
          t.push(x)
          bpm.push(Math.round(138 + 18 * Math.sin((x - start) / 240_000)))
        }
        const s = sessionAt(start)
        return {
          hr: { t, bpm },
          kcalTotal: Math.round((end - start) / 6000),
          ...(s?.distanceM ? { distanceM: s.distanceM } : {}),
          ...(s?.restingBpm ? { restingBpm: s.restingBpm } : {}),
        }
      },
    }
  }, state)
}

export async function mockState(page: Page, patch: Partial<MockState>) {
  await page.evaluate((p) => {
    const KEY = 'e2e.healthConnect'
    localStorage.setItem(KEY, JSON.stringify({ ...JSON.parse(localStorage.getItem(KEY) || '{}'), ...p }))
  }, patch)
}

export const toastText = (page: Page, text: string | RegExp) => page.locator('[data-sonner-toast]').filter({ hasText: text }).first()

/** Settings › Import from Garmin › the switch › the rationale sheet › Health Connect's screen (the stand-in grants). */
export async function connect(page: Page) {
  await page.goto('./#/settings')
  // the row sits in the closed "Watch and controls" group (V3-WORKOUT-UX §3.16)
  const group = page.getByRole('main').getByRole('button', { name: 'שעון ושליטה', exact: true })
  if ((await group.getAttribute('aria-expanded')) !== 'true') await group.click()
  const row = page.getByRole('link', { name: /ייבוא מ‑Garmin דרך Health Connect/ })
  await expect(row).toContainText('לא מחובר')
  await row.click()
  await expect(page).toHaveURL(/#\/settings\/imports$/)
  await expect(page.getByRole('heading', { level: 1, name: 'ייבוא מ‑Garmin' })).toBeVisible()
  await page.getByRole('switch').first().click()
  const sheet = page.getByRole('dialog', { name: 'חיבור ל‑Health Connect' })
  await expect(sheet).toBeVisible()
  await expect(sheet).toContainText('היא לא כותבת דבר, ושום מידע לא יוצא מהטלפון')
  await sheet.getByRole('button', { name: 'מעבר לאישור ההרשאות' }).click()
  await expect(toastText(page, 'מחובר. הייבוא הראשון קורא את 30 הימים האחרונים.')).toBeVisible()
}
