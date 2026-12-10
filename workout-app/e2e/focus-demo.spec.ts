/**
 * The 3D demo on the workout screen (3.0.1): a "הדגמה" button in GO and REST opens a full-height
 * sheet with the viewer; closing it leaves the very same set current and the rest running; the
 * same viewer is at the top of "פרטים".
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, clockToSec, expectNoHorizontalScroll, onboard } from './support'

test.use({ reducedMotion: 'reduce' })

const root = (page: Page) => page.locator('[data-focus-state]')
const demoButton = (page: Page) => page.locator('[data-demo-button]')
const progress = (page: Page) => page.getByRole('progressbar', { name: /^(התקדמות האימון|Workout progress)/ })

async function startFocus(page: Page) {
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(BENCH)
}

test('Demo opens the viewer in a sheet, closing it returns to the same set and the rest goes on', async ({ page }) => {
  await startFocus(page)
  await expect(demoButton(page)).toBeVisible()
  const box = await demoButton(page).boundingBox()
  expect(box!.height).toBeGreaterThanOrEqual(44)
  await expectNoHorizontalScroll(page)

  // GO: the sheet is titled with the exercise and shows the viewer's canvas.
  await demoButton(page).click()
  const sheet = page.getByRole('dialog', { name: BENCH })
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-focus-demo] [data-anatomy] canvas')).toBeVisible()
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(BENCH)
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '0')

  // REST: log the set, open the sheet over the countdown, close it: still the same rest, nothing logged twice.
  await page.locator('[data-focus-primary]').click()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '1')
  await expect(demoButton(page)).toBeVisible()
  const before = clockToSec(await page.locator('[data-hero="clock"]').innerText())
  await demoButton(page).click()
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-anatomy] canvas')).toBeVisible()
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '1')
  const after = clockToSec(await page.locator('[data-hero="clock"]').innerText())
  expect(after).toBeLessThanOrEqual(before)
  expect(before - after).toBeLessThanOrEqual(15)
})

test('the viewer is also at the top of the details', async ({ page }) => {
  await startFocus(page)
  await page.locator('[data-utility="details"]').click()
  await expect(page).toHaveURL(/#\/focus\/details$/)
  const details = page.locator('[data-focus-details]')
  const viewer = details.locator('[data-focus-details-demo]')
  await expect(viewer.locator('[data-anatomy] canvas')).toBeVisible()
  // It comes before the technique cues and the setup card.
  const sections = details.locator('section')
  await expect(sections.first().locator('[data-focus-details-demo]')).toHaveCount(1)
})
