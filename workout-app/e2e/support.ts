/**
 * Shared steps for the Spotter e2e suite. Everything goes through the UI with
 * role/label selectors (the app's own accessible names), never app internals,
 * so the suite runs against the production build.
 *
 * Hebrew is the default locale; English strings are only used by the tests
 * that switch language.
 */
import { expect, type Locator, type Page } from '@playwright/test'

export const BENCH = 'לחיצת חזה במוט על ספסל שטוח'
export const DECLINE = 'לחיצת חזה במוט בשיפוע שלילי'
export const SQUAT = 'סקוואט עם מוט'

/* ───────────────────────── The weekly plan (3.2) ───────────────────────── */

/** Puts a stretch routine on today's weekday in the weekly plan (Weekly plan › today › Add). */
export async function planRoutineToday(page: Page, name: string) {
  await page.goto('./#/schedule')
  await page.getByTestId('week-plan').locator('li[aria-current="date"] button').click()
  const sheet = page.getByRole('dialog').first()
  await sheet.getByRole('button', { name: /^(הוספה|Add)$/ }).click()
  await sheet.getByRole('button', { name, exact: true }).click()
  await expect(sheet.getByRole('button', { name: /^(הוספה|Add)$/ })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
}

/* ───────────────────────── Onboarding ───────────────────────── */

const ONBOARDING = {
  he: { cont: 'המשך', finish: 'סיום ההגדרה', notNow: 'לא עכשיו' },
  en: { cont: 'Continue', finish: 'Finish setup', notNow: 'Not now' },
} as const

/**
 * First run: language → units → program (owner's A/B) → alerts, accepting the defaults.
 * `startMode`: what "Start workout" opens. The v1 suite drives the classic list, so it defaults to
 * 'classic' here (the app's own default is 'focus'); focus-mode tests pass 'focus'.
 */
export async function onboard(page: Page, opts: { locale?: 'he' | 'en'; units?: 'kg' | 'lb'; startMode?: 'focus' | 'classic' } = {}) {
  const locale = opts.locale ?? 'he'
  await page.goto('./#/')
  await expect(page).toHaveURL(/#\/onboarding$/)
  await expect(page.getByRole('progressbar', { name: 'שלב 1 מתוך 4' })).toBeVisible()
  if (locale === 'en') await page.getByRole('radio', { name: 'English' }).click()
  const s = ONBOARDING[locale]
  await page.getByRole('button', { name: s.cont, exact: true }).click()
  if (opts.units === 'lb') await page.getByRole('radio', { name: locale === 'he' ? /ליברות/ : /Pounds/ }).click()
  await page.getByRole('button', { name: s.cont, exact: true }).click()
  await page.getByRole('button', { name: s.cont, exact: true }).click()
  // Step 4: "Turn on alerts / Not now" when the browser can still ask, otherwise "Finish setup".
  const finish = page.getByRole('button', { name: s.finish, exact: true }).or(page.getByRole('button', { name: s.notNow, exact: true }))
  await finish.first().click()
  await expect(page).toHaveURL(/#\/$/)
  if ((opts.startMode ?? 'classic') === 'classic') await setStartMode(page, 'classic')
}

/**
 * Sets Settings.defaultStartMode straight in IndexedDB (no settings UI is needed for it) and
 * reloads so the app reads it.
 */
export async function setStartMode(page: Page, mode: 'focus' | 'classic') {
  await page.evaluate(
    (m) =>
      new Promise<void>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const idb = open.result
          const tx = idb.transaction('settings', 'readwrite')
          const store = tx.objectStore('settings')
          const get = store.get('app')
          get.onsuccess = () => store.put({ ...(get.result ?? { id: 'app' }), defaultStartMode: m })
          tx.oncomplete = () => {
            idb.close()
            resolve()
          }
          tx.onerror = () => reject(tx.error)
        }
      }),
    mode,
  )
  await page.reload()
  await expect(page.getByRole('main')).toBeVisible()
}

/* ───────────────────────── Train ───────────────────────── */

/**
 * Train "+" on "Log" or "Start now" (V3-WORKOUT-UX §3.16: one sheet, the mode remembered on the
 * phone); returns the open sheet.
 */
export async function activitySheet(page: Page, mode: 'log' | 'start', locale: 'he' | 'en' = 'he') {
  const he = locale === 'he'
  await page.getByRole('button', { name: he ? 'הוספת פעילות' : 'Add activity', exact: true }).click()
  const sheet = page.getByRole('dialog', { name: he ? 'הוספת פעילות' : 'Add activity' })
  await expect(sheet).toBeVisible()
  const toggle = sheet.getByRole('button', { name: mode === 'log' ? (he ? 'רישום' : 'Log') : he ? 'התחלה עכשיו' : 'Start now', exact: true })
  if ((await toggle.getAttribute('aria-pressed')) !== 'true') await toggle.click()
  return sheet
}

/**
 * Settings: open one of its group pages (3.2.0, D59) by its name, from the Settings home (opened
 * first when another screen shows). The row's accessible name is the group's name and its summary.
 */
export async function settingsGroup(page: Page, name: string) {
  if (!/#\/settings$/.test(page.url())) await page.goto('./#/settings')
  // No group's name starts another's, so the name as a prefix picks one row.
  await page.getByRole('main').getByRole('link', { name: new RegExp(`^${name}`) }).first().click()
  await expect(page.getByRole('heading', { level: 1, name, exact: true })).toBeVisible()
}


export async function startWorkout(page: Page, name = 'A') {
  await page.getByRole('button', { name: `התחלת אימון ${name}`, exact: true }).click()
  await expect(page).toHaveURL(/#\/workout$/)
  await expect(page.getByRole('heading', { level: 1, name: `אימון ${name}` })).toBeVisible()
}

/** "Pick another workout" sheet → choose a workout of the active program. */
export async function pickNextWorkout(page: Page, name: string) {
  await page.getByRole('button', { name: 'בחירת אימון אחר' }).click()
  const sheet = page.getByRole('dialog', { name: 'בחירת אימון' })
  await expect(sheet).toBeVisible()
  await sheet.getByRole('button', { name: new RegExp(`אימון ${name}\\b`) }).first().click()
  await expect(sheet).toBeHidden()
  await expect(page.getByRole('button', { name: `התחלת אימון ${name}`, exact: true })).toBeVisible()
}

/* ───────────────────────── Workout ───────────────────────── */

export const exercise = (page: Page, name: string) => page.getByRole('region', { name, exact: true })
/** A value cell. Its accessible name is "<field> in set n: <spoken value>", so match the prefix. */
const cellName = (field: string, n: number) => new RegExp(`^${field} בסט ${n}(?::|$)`)
export const weightCell = (ex: Locator, n: number) => ex.getByRole('button', { name: cellName('משקל', n) })
export const repsCell = (ex: Locator, n: number) => ex.getByRole('button', { name: cellName('חזרות', n) })
export const tick = (ex: Locator, n: number) => ex.getByRole('button', { name: `סימון סט ${n} כבוצע`, exact: true })
export const untick = (ex: Locator, n: number) => ex.getByRole('button', { name: `ביטול הסימון של סט ${n}`, exact: true })
export const restDock = (page: Page) => page.getByRole('region', { name: 'טיימר מנוחה', exact: true })

/** The docked NumberPad for one exercise + field ("משקל" / "חזרות"). */
export const pad = (page: Page, exerciseName: string, field: 'משקל' | 'חזרות') =>
  page.getByRole('region', { name: `${exerciseName}, ${field}`, exact: true })

export async function typeOnPad(padRegion: Locator, value: string) {
  await expect(padRegion).toBeVisible()
  for (const ch of value) {
    const name = ch === '.' ? 'נקודה עשרונית' : ch
    await padRegion.getByRole('button', { name, exact: true }).click()
  }
}

/** Type weight then reps for set n on the docked keypad (weight cell → digits → Next → digits → close). */
export async function enterSet(page: Page, exerciseName: string, n: number, weight: string, reps: string) {
  const ex = exercise(page, exerciseName)
  await weightCell(ex, n).click()
  const w = pad(page, exerciseName, 'משקל')
  await expect(w.getByText(`סט ${n} · משקל`)).toBeVisible()
  await typeOnPad(w, weight)
  await expect(weightCell(ex, n)).toHaveText(weight)
  await w.getByRole('button', { name: 'הבא', exact: true }).click()
  const r = pad(page, exerciseName, 'חזרות')
  await typeOnPad(r, reps)
  await expect(repsCell(ex, n)).toHaveText(reps)
  await r.getByRole('button', { name: 'סגירת המקלדת' }).click()
  await expect(r).toBeHidden()
}

export async function tickSet(page: Page, exerciseName: string, n: number) {
  const ex = exercise(page, exerciseName)
  await tick(ex, n).click()
  await expect(untick(ex, n)).toHaveAttribute('aria-pressed', 'true')
}

/** "3:00" / "1:02:03" → seconds. */
export function clockToSec(text: string): number {
  const parts = text.replace(/[^\d:]/g, '').split(':').map(Number)
  return parts.reduce((acc, p) => acc * 60 + p, 0)
}

/**
 * v3: finishing asks how hard the session was (Settings › askSessionEffort, on by default): in
 * the finish sheet itself, or after focus mode's DONE "Save" in its own sheet. Finishes without a
 * rating ("סיום בלי דירוג").
 */
export async function skipEffort(page: Page) {
  const finish = page.getByRole('dialog').getByRole('button', { name: 'סיום בלי דירוג', exact: true })
  await expect(finish).toBeVisible()
  await finish.click()
}

/**
 * Opens the finish sheet from the bottom button and finishes without a rating (two taps,
 * V3-WORKOUT-UX §3.15). Lands on the summary.
 */
export async function finishWorkout(page: Page, name = 'A') {
  await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
  const sheet = page.getByRole('dialog', { name: `סיום אימון ${name}` })
  await expect(sheet).toBeVisible()
  await expect(sheet.getByRole('radiogroup', { name: 'כמה קשה היה האימון?' })).toBeVisible()
  await sheet.getByRole('button', { name: 'סיום בלי דירוג', exact: true }).click()
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
  return sheet
}

/** The value cell of a static ListRow, found by its exact label ("סטים", "נפח"). */
export function listRow(scope: Page | Locator, label: string) {
  // The inner locator must be page-rooted: it is evaluated inside each <li>.
  const page = 'page' in scope && typeof scope.page === 'function' ? scope.page() : (scope as Page)
  return scope.locator('li').filter({ has: page.getByText(label, { exact: true }) })
}

/**
 * Summary → back on Train through the tab bar (the summary has no "Done", V3-WORKOUT-UX §3.15:
 * its Train tab goes back to the Train entry the workout was started from).
 */
export async function leaveSummary(page: Page) {
  await expect(page.getByRole('button', { name: 'סיום', exact: true })).toHaveCount(0)
  await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היום', exact: true }).click()
  await expect(page).toHaveURL(/#\/$/)
  await page.waitForTimeout(450)
}

/** One full bench session: set 1 typed (weight × reps), sets 2–4 ticked from their ghosts, finished. */
export async function benchSession(page: Page, weight: string, reps: string, workout = 'A') {
  await startWorkout(page, workout)
  await enterSet(page, BENCH, 1, weight, reps)
  for (let n = 1; n <= 4; n++) await tickSet(page, BENCH, n)
  await finishWorkout(page, workout)
  await leaveSummary(page)
}

/**
 * No horizontal scrolling at this width once motion settles (RTL overflow bugs
 * show up here first). Polls because step/sheet transitions slide in from the side.
 */
export async function expectNoHorizontalScroll(page: Page) {
  await expect
    .poll(
      () => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth),
      { message: 'page scrolls sideways', timeout: 3_000 },
    )
    .toBeLessThanOrEqual(0)
}
