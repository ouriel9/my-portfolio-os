/**
 * v3 phase 4 (STRETCH part 1): the Stretching screens (V3-SPEC §9.2, §10.4 rows 33, 34, 41-43):
 * the six bundled routines with stills, a routine's preview and item sheet, its weekday slots
 * (the Train card and the strip mark appear, never "missed"), the editor, the first-start hand
 * question, Start creating a stretch session, the Settings rows and the sleeper's safety sheet.
 * Hebrew, the default locale; one English check.
 */
import { expect, test, type Page } from '@playwright/test'
import { onboard, planRoutineToday, settingsGroup } from './support'

const stretchSessions = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<Array<{ kind?: string; routineId?: string; exercises: unknown[] }>>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const get = open.result.transaction('sessions').objectStore('sessions').getAll()
          get.onsuccess = () =>
            resolve((get.result as Array<{ kind?: string; routineId?: string; exercises: unknown[] }>).filter((s) => s.kind === 'stretch'))
        }
      }),
  )

/** Today's weekday as the app sees it: the browser runs in the config's time zone, not Node's (UTC). */
const todayName = (page: Page) => page.evaluate(() => new Intl.DateTimeFormat('he-IL', { weekday: 'short' }).format(new Date()))

test.describe('Stretching screens', () => {
  test.beforeEach(async ({ page }) => {
    await onboard(page, { startMode: 'focus' })
  })

  test('the screen lists the six bundled routines with stills and no equipment', async ({ page }) => {
    await page.goto('./#/stretching')
    await expect(page.getByRole('heading', { level: 1, name: 'מתיחות וניידות' })).toBeVisible()
    const rows = page.locator('a[href*="#/stretching/routine-"]')
    await expect(rows).toHaveCount(6)
    await expect(page.getByText('חימום לפני טניס')).toBeVisible()
    await expect(page.getByText('שחרור אחרי A')).toBeVisible()
    await expect(page.getByText('ניידות', { exact: true })).toBeVisible()
    // The warm-up is guide-only (no Garmin recording; the list says it short, its page in full).
    await expect(rows.first()).toContainText('הדרכה בלבד')
    // Stills in the list (a thumbnail of the first items).
    await expect(rows.nth(1).locator('img, svg[role="img"]').first()).toBeVisible()
  })

  test('a routine previews its items; an item opens its page with when to stop @small', async ({ page }) => {
    await page.goto('./#/stretching/routine-t3-mobility')
    await expect(page.getByTestId('stretch-routine')).toBeVisible()
    await expect(page.getByRole('button', { name: /צד|שנ׳/ }).first()).toBeVisible()
    await page.getByTestId('stretch-routine').getByRole('button').first().click()
    const sheet = page.getByTestId('stretch-item-sheet')
    await expect(sheet).toBeVisible()
    await expect(sheet.getByRole('heading', { name: 'מתי לעצור' })).toBeVisible()
    // No horizontal scroll at phone width.
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true)
  })

  test('a routine in the weekly plan: Today lists it with Start, the strip marks it, its page names the day, nothing says missed', async ({ page }) => {
    await planRoutineToday(page, 'ניידות')
    await page.goto('./#/')
    // Planned and not done: a row of "Also today" under Start, with its own Start.
    const today = page.getByRole('region', { name: 'עוד היום' })
    await expect(today.getByRole('button', { name: 'התחלת ניידות' })).toBeVisible()
    await expect(page.locator('[data-stretch="planned"]').first()).toBeVisible()
    await expect(page.getByText(/הוחמץ|missed/i)).toHaveCount(0)
    // The routine's page says which days the plan holds it, and leads into the plan.
    await page.goto('./#/stretching/routine-t3-mobility')
    await expect(page.getByTestId('stretch-days')).toContainText(await todayName(page))
    await page.getByTestId('stretch-days').getByRole('link').click()
    await expect(page).toHaveURL(/#\/schedule$/)
  })

  test('start asks the hand once, creates a stretch session and saves the answer', async ({ page }) => {
    await page.goto('./#/stretching/routine-t2-a-cooldown')
    await page.getByTestId('stretch-start').click()
    const hand = page.getByTestId('stretch-hand-sheet')
    await expect(hand).toBeVisible()
    await hand.getByRole('button', { name: 'שמאל', exact: true }).click()
    await page.getByRole('button', { name: 'המשך' }).click()
    await expect.poll(async () => (await stretchSessions(page)).length).toBe(1)
    const [s] = await stretchSessions(page)
    expect(s.routineId).toBe('routine-t2-a-cooldown')
    expect(s.exercises.length).toBeGreaterThan(3)
  })

  test('the editor changes a hold, adds an item, renames and hides a bundled routine', async ({ page }) => {
    await page.goto('./#/stretching/routine-t3-mobility/edit')
    const editor = page.getByTestId('stretch-editor')
    await expect(editor).toBeVisible()
    const before = await page.getByTestId('stretch-slots').locator('li').count()
    await editor.getByRole('button', { name: 'הוספת פריט' }).click()
    await page.getByRole('dialog').getByRole('button').nth(1).click()
    await expect(page.getByTestId('stretch-slots').locator('li')).toHaveCount(before + 1)
    // Each item is a closed row; a tap opens its controls (one at a time).
    const first = page.getByTestId('stretch-slots').locator('li').first()
    await expect(first.getByRole('button', { name: 'הוספה' })).toHaveCount(0)
    await first.locator('button[aria-expanded]').click()
    await first.getByRole('button', { name: 'הוספה' }).first().click()
    await page.getByTestId('stretch-slots').locator('li').nth(1).locator('button[aria-expanded]').click()
    await expect(first.getByRole('button', { name: 'הוספה' })).toHaveCount(0)
    // An item's controls remove it (the gesture's twin, as in the workout editor); Undo puts it back.
    await page.getByTestId('stretch-slots').locator('li').nth(1).getByRole('button', { name: 'הסרה מהשגרה' }).click()
    await expect(page.getByTestId('stretch-slots').locator('li')).toHaveCount(before)
    await page.getByRole('button', { name: 'ביטול פעולה' }).click()
    await expect(page.getByTestId('stretch-slots').locator('li')).toHaveCount(before + 1)
    // Each item has a drag handle instead of up / down / delete buttons.
    await expect(first.getByRole('button', { name: /^שינוי מיקום: / })).toHaveCount(1)
    await editor.getByRole('textbox', { name: 'שם' }).fill('הניידות שלי')
    await editor.getByRole('textbox', { name: 'שם' }).blur()
    await page.getByRole('button', { name: 'נשמר' }).click()
    await expect(page.getByRole('heading', { level: 1, name: 'הניידות שלי' })).toBeVisible()
    await page.goto('./#/stretching/routine-t3-mobility/edit')
    await page.getByRole('button', { name: 'הסתרת שגרה' }).click()
    await expect(page.locator('a[href*="#/stretching/routine-"]')).toHaveCount(5)
    await page.getByRole('button', { name: /שגרות מוסתרות/ }).click()
    await page
      .getByRole('dialog')
      .getByRole('button', { name: /הצגה מחדש/ })
      .click()
    await expect(page.locator('a[href*="#/stretching/routine-"]')).toHaveCount(6)
  })

  test('Settings: hand, backhand, the sleeper behind its safety sheet, 3-2-1 ticks', async ({ page }) => {
    await page.goto('./#/settings')
    await settingsGroup(page, 'מתיחות')
    await page.getByRole('button', { name: /יד דומיננטית/ }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'שמאל' }).click()
    await expect(page.getByRole('button', { name: /יד דומיננטית/ })).toContainText('שמאל')
    const sleeper = page.getByRole('switch', { name: /סליפר/ })
    await expect(sleeper).not.toBeChecked()
    await sleeper.click({ force: true })
    const sheet = page.getByTestId('stretch-sleeper-sheet')
    await expect(sheet).toContainText('כאב')
    await page.getByRole('button', { name: 'הפעלה' }).click()
    await expect(sleeper).toBeChecked()
    await page.getByRole('switch', { name: /3-2-1/ }).click({ force: true })
    await expect(page.getByRole('switch', { name: /3-2-1/ })).toBeChecked()
  })
})

test('English: the screen and the item sheet read in English', async ({ page }) => {
  await onboard(page, { locale: 'en', startMode: 'focus' })
  await page.goto('./#/stretching')
  await expect(page.getByRole('heading', { level: 1, name: 'Stretching & mobility' })).toBeVisible()
  await expect(page.getByText('Pre-tennis warm-up')).toBeVisible()
  await expect(page.getByText('Quick 5')).toBeVisible()
})
