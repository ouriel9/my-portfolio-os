/**
 * v3 phase 2a: importing from Garmin (V3-SPEC §7.5, §7.6, §10.2 rows 22–25 and 46), with the native
 * Health Connect plugin replaced by a stand-in on `window.__spotterHealthConnect` (web builds read it;
 * the Android app always uses the real plugin). The stand-in keeps its state in localStorage so it
 * survives reloads: what is granted, the Garmin sessions it holds, and deletions to report.
 *
 * FIT files are built in the test with the same tiny writer the unit tests use (no real activity data).
 * Everything else goes through the UI (Hebrew, the default locale).
 */
import { expect, test, type Page } from '@playwright/test'
import { zipSync } from 'fflate'
import { buildActivityFit } from '../src/core/fit/testing/fitWriter'
import { onboard } from './support'

const MIN = 60_000
const HOUR = 60 * MIN
const DAY = 24 * HOUR
const READS = ['exercise', 'heartRate', 'totalCalories', 'activeCalories', 'distance', 'speed']

interface MockSession {
  id: string
  start: number
  end: number
  type: number
  distanceM?: number
}

interface MockState {
  granted: string[]
  grantOnRequest: string[]
  sessions: MockSession[]
  deletions: string[]
  opened: string[]
}

/** Garmin's records in Health Connect, relative to now: a run yesterday, tennis two days ago, a generic workout three days ago. */
function garminWeek(now = Date.now()): MockSession[] {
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
async function installHealthConnect(page: Page, init: Partial<MockState> = {}) {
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
        return { hr: { t, bpm }, kcalTotal: Math.round((end - start) / 6000), ...(s?.distanceM ? { distanceM: s.distanceM } : {}) }
      },
    }
  }, state)
}

async function mockState(page: Page, patch: Partial<MockState>) {
  await page.evaluate((p) => {
    const KEY = 'e2e.healthConnect'
    localStorage.setItem(KEY, JSON.stringify({ ...JSON.parse(localStorage.getItem(KEY) || '{}'), ...p }))
  }, patch)
}

const toastText = (page: Page, text: string | RegExp) => page.locator('[data-sonner-toast]').filter({ hasText: text }).first()

/** Settings › Import from Garmin › the switch › the rationale sheet › Health Connect's screen (the stand-in grants). */
async function connect(page: Page) {
  await page.goto('./#/settings')
  const row = page.getByRole('link', { name: /ייבוא מ-Garmin דרך Health Connect/ })
  await expect(row).toContainText('לא מחובר')
  await row.click()
  await expect(page).toHaveURL(/#\/settings\/imports$/)
  await expect(page.getByRole('heading', { level: 1, name: 'ייבוא מ-Garmin' })).toBeVisible()
  await page.getByRole('switch').first().click()
  const sheet = page.getByRole('dialog', { name: 'חיבור ל-Health Connect' })
  await expect(sheet).toBeVisible()
  await expect(sheet).toContainText('היא לא כותבת דבר, ושום מידע לא יוצא מהטלפון')
  await sheet.getByRole('button', { name: 'מעבר לאישור ההרשאות' }).click()
  await expect(toastText(page, 'מחובר. הייבוא הראשון קורא את 30 הימים האחרונים.')).toBeVisible()
}

/** A FIT run built in the test. */
function fitRun(start: number, minutes: number, distanceM: number) {
  return buildActivityFit({
    start,
    elapsedSec: minutes * 60,
    sport: 1,
    subSport: 0,
    distanceM,
    kcal: 520,
    hrAvg: 142,
    hrMax: 171,
    hr: { everySec: 1, bpm: (i) => Math.round(140 + 25 * Math.sin(i / 300)) },
  })
}

test.describe('imports from Garmin', () => {
  test('connect, the first import, and History’s review list', async ({ page }) => {
    await installHealthConnect(page)
    await onboard(page)
    await connect(page)

    // Run and tennis are added at once (decision 11); the generic workout waits for its type.
    await expect(toastText(page, /נוספו.*2.*פעילויות מ-Garmin, ועוד אחת מחכה בהיסטוריה/)).toBeVisible()
    await expect(page.getByRole('switch').first()).toBeChecked()
    await expect(page.getByText(/מחובר · ייבוא אחרון/)).toBeVisible()
    await expect(page.getByRole('button', { name: /ייבוא עכשיו/ })).toBeVisible()
    await expect(page.getByRole('group', { name: 'נכנסים אוטומטית' })).toBeVisible()

    // Settings shows the status and the auto list.
    await page.goto('./#/settings')
    const row = page.getByRole('link', { name: /ייבוא מ-Garmin דרך Health Connect/ })
    await expect(row).toContainText('מחובר · ייבוא אחרון ממש עכשיו')
    await expect(row).toContainText('נכנסים אוטומטית: ריצה, הליכון, טניס')
    // W3-A10 (row 22): the Health Connect row, the auto types and the file row live in "שעון ושליטה".
    const watchGroup = page.getByRole('region', { name: 'שעון ושליטה' })
    await expect(watchGroup.getByRole('link', { name: /ייבוא מ-Garmin דרך Health Connect/ })).toContainText('נכנסים אוטומטית')
    await expect(watchGroup.getByRole('button', { name: /ייבוא קובץ FIT או ZIP/ })).toBeVisible()
    await expect(page.getByRole('region', { name: 'ייבוא מ-Garmin', exact: true })).toHaveCount(0)

    // History: the generic workout asks for its type, then is added.
    await page.goto('./#/history')
    const inbox = page.getByRole('region', { name: 'מ-Garmin' })
    await expect(inbox).toBeVisible()
    await expect(inbox).toContainText('מ-Garmin: אימון')
    await expect(inbox.getByText(/אימון מ-Garmin, .*12.*: איזה סוג\?/)).toBeVisible()
    const add = inbox.getByRole('button', { name: 'הוספה', exact: true })
    await expect(add).toBeDisabled()
    await inbox.getByRole('radiogroup', { name: 'סוג הפעילות' }).getByRole('radio', { name: 'קפיצה בחבל' }).click()
    await add.click()
    await expect(toastText(page, 'נוספה')).toBeVisible()
    await expect(inbox).not.toContainText('איזה סוג?')

    // Every import asks for its effort; tennis asks singles or doubles first, once.
    await expect(inbox.getByText(/ריצה .*: כמה קשה היה\?/)).toBeVisible()
    await expect(inbox.getByText('יחידים או זוגות?')).toBeVisible()
    await expect(page.getByRole('main').locator('a[href^="#/history/activity/"]')).toHaveCount(3)
  })

  test('the one-tap effort chip on Train, singles or doubles, and Skip', async ({ page }) => {
    await installHealthConnect(page, { sessions: garminWeek().slice(0, 2) })
    await onboard(page)
    await connect(page)
    await expect(toastText(page, /נוספו.*2.*מ-Garmin/)).toBeVisible()

    await page.goto('./#/')
    // Newest first: yesterday's run.
    const question = page.getByText(/ריצה .*: כמה קשה היה\?/)
    await expect(question).toBeVisible()
    await page.getByRole('radiogroup', { name: /ריצה .*: כמה קשה היה\?/ }).getByRole('radio', { name: /^7(,|$)/ }).click()
    await expect(toastText(page, 'המאמץ נשמר')).toBeVisible()
    await expect(question).toBeHidden()

    // Then the tennis: singles / doubles once, then Skip drops the question.
    await expect(page.getByText(/טניס .*: כמה קשה היה\?/)).toBeVisible()
    await page.getByRole('radiogroup', { name: 'יחידים או זוגות?' }).getByRole('radio', { name: 'זוגות' }).click()
    await expect(page.getByText('יחידים או זוגות?')).toBeHidden()
    await page.getByRole('button', { name: 'דילוג', exact: true }).click()
    await expect(page.getByText(/כמה קשה היה\?/)).toBeHidden()

    // The rated run shows its effort; the tennis keeps doubles.
    await page.goto('./#/history')
    await expect(page.getByRole('region', { name: 'מ-Garmin' })).toBeHidden()
    await expect(page.getByRole('main').locator('a[href^="#/history/activity/"]').filter({ hasText: 'טניס' })).toContainText('זוגות')
  })

  test('an imported run: its device fields are read-only with a note, while effort and notes save (§7.5 rule 3)', async ({ page }) => {
    await installHealthConnect(page, { sessions: [garminWeek()[0]] })
    await onboard(page)
    await connect(page)
    await expect(toastText(page, /נוספה פעילות אחת מ-Garmin/)).toBeVisible()

    // (A toast from the import may still cover the row: open it by its link.)
    await page.goto('./#/history')
    const href = await page.getByRole('main').locator('a[href^="#/history/activity/"]').first().getAttribute('href')
    await page.goto(`./${href}`)
    await page.getByRole('link', { name: 'עריכה' }).click()
    await expect(page.getByRole('heading', { level: 1, name: 'עריכה: ריצה' })).toBeVisible()
    await expect(page.locator('[data-imported-note]')).toHaveText('הזמן, המרחק, הדופק והקלוריות מגיעים מ-Garmin; ייבוא מאוחר יותר עשוי לעדכן אותם.')
    await expect(page.getByLabel('מרחק', { exact: true })).toHaveAttribute('readonly', '')
    await expect(page.getByRole('group', { name: 'משך' }).getByLabel('דקות', { exact: true })).toHaveAttribute('readonly', '')
    await expect(page.getByLabel('קלוריות פעילות מהשעון')).toHaveAttribute('readonly', '')
    // The summary's heart rate is not a form field here, and there is no "add heart rate" button to type one in.
    await expect(page.getByRole('button', { name: 'הוספת דופק' })).toHaveCount(0)
    await expect(page.getByRole('button', { name: /^התחלה/ })).toBeDisabled()

    // The lifter's own fields still save.
    await page.getByRole('radiogroup', { name: /^המאמץ באימון/ }).getByRole('radio', { name: /^7(,|$)/ }).click()
    await page.getByLabel('הערות', { exact: true }).fill('דרך הנהר')
    await page.getByRole('button', { name: 'שמירה', exact: true }).click()
    await expect(page).toHaveURL(/#\/history\/activity\/[^/]+$/)
    await expect(page.getByRole('main')).toContainText('דרך הנהר')
    await expect(page.getByRole('main')).toContainText('7.1')
  })

  test('a duplicate: the same run from a FIT file merges, a second import finds nothing, and a removal asks first', async ({ page }) => {
    const week = garminWeek()
    await installHealthConnect(page, { sessions: [week[0]] })
    await onboard(page)
    await connect(page)
    await expect(toastText(page, /נוספה פעילות אחת מ-Garmin/)).toBeVisible()

    // The same run as a FIT file: one activity, updated (FIT is richer), not a second row.
    const chooser = page.waitForEvent('filechooser')
    await page.getByRole('button', { name: 'בחירת קובץ FIT או ZIP' }).click()
    await (await chooser).setFiles({ name: 'run.fit', mimeType: 'application/octet-stream', buffer: Buffer.from(fitRun(week[0].start, 42, 7120)) })
    await expect(toastText(page, 'עודכנה פעילות אחת')).toBeVisible()
    await expect(page.getByText('פעילות אחת בקובץ')).toBeVisible()

    // Import now: nothing new.
    await page.getByRole('button', { name: /ייבוא עכשיו/ }).click()
    await expect(toastText(page, 'אין פעילויות חדשות מ-Garmin')).toBeVisible()

    await page.goto('./#/history')
    await expect(page.getByRole('main').locator('a[href^="#/history/activity/"]')).toHaveCount(1)

    // Deleted in Garmin Connect: History asks, never deletes on its own.
    await mockState(page, { deletions: ['run-1'] })
    await page.goto('./#/settings/imports')
    await page.getByRole('button', { name: /ייבוא עכשיו/ }).click()
    await page.goto('./#/history')
    const inbox = page.getByRole('region', { name: 'מ-Garmin' })
    await expect(inbox.getByText('הפעילות נמחקה ב-Garmin Connect. למחוק גם כאן?')).toBeVisible()
    await inbox.getByRole('button', { name: 'השארה', exact: true }).click()
    await expect(toastText(page, 'הפעילות נשארת כאן')).toBeVisible()
    await expect(page.getByRole('main').locator('a[href^="#/history/activity/"]')).toHaveCount(1)
  })

  test('a FIT file and a ZIP without Health Connect, problems listed, and the heart-rate card', async ({ page }) => {
    await onboard(page)
    const start = Date.now() - 2 * DAY
    // Settings' file row opens the picker at once.
    await page.goto('./#/settings')
    const chooser = page.waitForEvent('filechooser')
    await page.getByRole('region', { name: 'שעון ושליטה' }).getByRole('button', { name: /ייבוא קובץ FIT או ZIP/ }).click()
    await (await chooser).setFiles({ name: 'morning-run.fit', mimeType: 'application/octet-stream', buffer: Buffer.from(fitRun(start, 35, 6200)) })
    await expect(toastText(page, 'נוספה פעילות אחת מ-Garmin')).toBeVisible()

    // A ZIP from "Export Original" plus a file that is not one: the problem is listed by name.
    await page.goto('./#/settings/imports')
    await expect(page.getByRole('switch').first()).toBeDisabled()
    const zip = zipSync({ '123456789_ACTIVITY.fit': fitRun(start - DAY, 50, 9000) })
    const chooser2 = page.waitForEvent('filechooser')
    await page.getByRole('button', { name: 'בחירת קובץ FIT או ZIP' }).click()
    await (await chooser2).setFiles([
      { name: 'export.zip', mimeType: 'application/zip', buffer: Buffer.from(zip) },
      { name: 'notes.txt', mimeType: 'text/plain', buffer: Buffer.from('not a fit file') },
    ])
    await expect(toastText(page, 'נוספה פעילות אחת מ-Garmin')).toBeVisible()
    await expect(page.getByText('פעילות אחת בקובץ')).toBeVisible()
    await expect(page.getByText('הקובץ אינו FIT או ZIP.')).toBeVisible()
    await expect(page.getByText('notes.txt')).toBeVisible()

    // The detail page: source line, heart-rate chart and the zone note (no profile yet).
    await page.goto('./#/history')
    await page.getByRole('main').locator('a[href^="#/history/activity/"]').first().click()
    await expect(page.getByText('מקובץ FIT של Garmin')).toBeVisible()
    await expect(page.getByRole('heading', { name: 'דופק' })).toBeVisible()
    await expect(page.getByRole('img', { name: /גרף דופק: ממוצע/ })).toBeVisible()
    await expect(page.getByText('אזורי דופק דורשים דופק מרבי או שנת לידה בפרופיל.')).toBeVisible()
  })
})
