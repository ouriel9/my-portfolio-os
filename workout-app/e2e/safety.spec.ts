/**
 * Zero-data-loss and "never blocks" rules from user-voice §4: deletes offer undo,
 * discarding needs a confirm plus an undo, Android/browser back closes layers
 * first, and the rest timer's controls work.
 */
import { expect, test } from '@playwright/test'
import {
  BENCH,
  clockToSec,
  enterSet,
  exercise,
  onboard,
  pad,
  repsCell,
  restDock,
  startWorkout,
  tick,
  tickSet,
  typeOnPad,
  untick,
  weightCell,
} from './support'

test.describe('safety nets', () => {
  test.beforeEach(async ({ page }) => {
    await onboard(page)
    await startWorkout(page, 'A')
  })

  test('leaving with the keypad open keeps the workout running; resume restores it', async ({ page }) => {
    const bench = exercise(page, BENCH)
    await weightCell(bench, 1).click()
    await typeOnPad(pad(page, BENCH, 'משקל'), '70')
    // On the web, browser back is left to the browser (Android back is handled natively).
    await page.goBack()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('button', { name: /המשך אימון A/ })).toBeVisible()
    await page.getByRole('button', { name: /המשך אימון A/ }).click()
    await expect(page).toHaveURL(/#\/workout$/)
    await expect(weightCell(exercise(page, BENCH), 1)).toHaveText('70')
    // Transient layers start closed.
    await expect(pad(page, BENCH, 'משקל')).toBeHidden()
  })

  test('deleting a set offers undo, and undo brings back its values', async ({ page }) => {
    const bench = exercise(page, BENCH)
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    await expect(bench.getByRole('listitem')).toHaveCount(4)

    // Set sheet (tap the set number) → delete.
    await bench.getByRole('button', { name: 'סט 1, סוג סט' }).click()
    const sheet = page.getByRole('dialog', { name: 'סט 1' })
    await expect(sheet).toBeVisible()
    await sheet.getByRole('button', { name: 'מחיקת הסט' }).click()
    await expect(bench.getByRole('listitem')).toHaveCount(3)

    await page.getByRole('button', { name: 'ביטול פעולה' }).click()
    await expect(bench.getByRole('listitem')).toHaveCount(4)
    await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
    await expect(weightCell(bench, 1)).toHaveText('60')
    await expect(repsCell(bench, 1)).toHaveText('8')
  })

  test('discarding asks first, and undo restores the workout with its sets', async ({ page }) => {
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)

    await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'סיום אימון A' })
    await sheet.getByRole('button', { name: 'מחיקת האימון' }).click()
    const confirm = page.getByRole('alertdialog', { name: 'מחיקת אימון A?' })
    await expect(confirm).toBeVisible()
    await confirm.getByRole('button', { name: 'מחיקת אימון A', exact: true }).click()

    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByText('אימון A נמחק')).toBeVisible()
    await expect(page.getByRole('button', { name: 'התחלת אימון A', exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'ביטול פעולה' }).click()

    await expect(page).toHaveURL(/#\/workout$/)
    const bench = exercise(page, BENCH)
    await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
    await expect(weightCell(bench, 1)).toHaveText('60')
  })

  test('finishing with nothing ticked saves nothing and offers undo', async ({ page }) => {
    await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'סיום אימון A' })
    await expect(sheet.getByText('עוד לא סומנו סטים. סיום עכשיו לא ישמור את האימון.')).toBeVisible()
    await sheet.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByText('לא נרשמו סטים, האימון לא נשמר')).toBeVisible()
    // Still A next: the empty session did not advance the rotation.
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(page.getByRole('main').locator('a[href^="#/history/"]')).toHaveCount(0)
  })

  test('rest timer: −15 / +15 / skip', async ({ page }) => {
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    const dock = restDock(page)
    const timer = dock.getByRole('timer')
    await expect(dock).toBeVisible()
    const start = clockToSec(await timer.innerText())

    await dock.getByRole('button', { name: 'הפחתת 15 שניות' }).click()
    await expect.poll(async () => clockToSec(await timer.innerText())).toBeLessThanOrEqual(start - 15)
    const lowered = clockToSec(await timer.innerText())
    await dock.getByRole('button', { name: 'הוספת 15 שניות' }).click()
    await expect.poll(async () => clockToSec(await timer.innerText())).toBeGreaterThanOrEqual(lowered + 13)

    await dock.getByRole('button', { name: 'דילוג על המנוחה' }).click()
    await expect(dock).toBeHidden({ timeout: 5_000 })
    // Ticking the next set starts a fresh rest.
    await tick(exercise(page, BENCH), 2).click()
    await expect(dock).toBeVisible()
  })
})
