import { expect, test, type Locator, type Page } from '@playwright/test'
import { BENCH, exercise, onboard, pad, pickNextWorkout, startWorkout, tickSet, typeOnPad, weightCell } from './support'

/** QA rounds 3–4 regressions. */

const CURL = 'כפיפת מרפקים בישיבה עם משקולות יד'

/** The toast and the action never overlap vertically. */
async function clearOf(toast: Locator, action: Locator) {
  const tb = (await toast.boundingBox())!
  const ab = (await action.boundingBox())!
  expect(tb.y + tb.height <= ab.y + 0.5 || tb.y >= ab.y + ab.height - 0.5, `toast ${tb.y}–${tb.y + tb.height} vs action ${ab.y}–${ab.y + ab.height}`).toBe(true)
}

async function openWorkoutAEditor(page: Page) {
  await page.goto('./#/programs')
  await page.getByRole('link', { name: /My program/ }).first().click()
  await page.getByRole('link', { name: /Workout A/ }).first().click()
}

test('editor: Undo toasts stay clear of Add exercise, removal after removal', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 })
  await onboard(page, { locale: 'en' })
  await openWorkoutAEditor(page)
  const add = page.getByRole('button', { name: 'Add exercise' })
  for (const name of ['Decline Barbell Bench Press', 'Pec Deck (Machine Fly)', 'Cable Reverse Fly']) {
    await page.getByRole('button', { name: `Edit ${name}` }).click()
    await page.getByRole('button', { name: 'Remove exercise' }).click()
    const toast = page.locator('[data-sonner-toast][data-y-position="bottom"]').filter({ hasText: `Removed ${name}` })
    await expect(toast).toBeVisible()
    await page.waitForTimeout(500)
    await clearOf(toast, add)
  }
  // The action still takes the tap.
  await add.click({ timeout: 3000 })
  await expect(page.getByRole('dialog')).toBeVisible()
})

test('custom exercise: the group preselects a muscle until the lifter picks muscles', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 })
  await onboard(page, { locale: 'en' })
  await openWorkoutAEditor(page)
  await page.getByRole('button', { name: 'Add exercise' }).click()
  const picker = page.getByRole('dialog')
  await picker.getByRole('searchbox').fill('Landmine press')
  await picker.getByRole('button', { name: /Create “Landmine press”/ }).click()
  const form = page.getByRole('dialog', { name: 'New exercise' })
  const primary = form.getByRole('group', { name: 'Primary muscles' })
  const selected = () => primary.locator('[aria-pressed="true"]').allInnerTexts()
  await form.getByRole('radio', { name: 'Shoulders' }).click()
  expect(await selected()).toEqual(['Side delts'])
  await primary.getByText('Front delts', { exact: true }).click()
  await form.getByRole('radio', { name: 'Arms' }).click()
  // Chosen muscles survive a group change.
  expect((await selected()).sort()).toEqual(['Front delts', 'Side delts'])
})

test('keypad ± step: no lag while typing; follows the weights ticked today', async ({ page }) => {
  await onboard(page)
  await startWorkout(page, 'A')
  const bench = exercise(page, BENCH)
  await weightCell(bench, 1).click()
  const w = pad(page, BENCH, 'משקל')
  await typeOnPad(w, '72.5')
  await expect(w.getByRole('button', { name: 'הוספה 2.5', exact: true })).toBeVisible()
  await w.getByRole('button', { name: 'הוספה 2.5', exact: true }).click()
  await expect(weightCell(bench, 1)).toHaveText('75')
  await expect(w.getByRole('button', { name: 'הוספה 2.5', exact: true })).toBeVisible()
  await w.getByRole('button', { name: 'סגירת המקלדת' }).click()
})

test('keypad ± step: 12.5 kg dumbbells in a first session step by 2.5 once a set is ticked', async ({ page }) => {
  await onboard(page)
  await pickNextWorkout(page, 'B')
  await startWorkout(page, 'B')
  const curl = exercise(page, CURL)
  // Dumbbells are logged per hand.
  const w = page.getByRole('region', { name: `${CURL}, משקל לכל יד`, exact: true })
  await weightCell(curl, 1).click()
  await typeOnPad(w, '12.5')
  await expect(weightCell(curl, 1)).toHaveText('12.5')
  await w.getByRole('button', { name: 'הבא', exact: true }).click()
  const r = pad(page, CURL, 'חזרות')
  await typeOnPad(r, '10')
  await r.getByRole('button', { name: 'סגירת המקלדת' }).click()
  await tickSet(page, CURL, 1)
  await weightCell(curl, 2).click()
  await expect(w.getByRole('button', { name: 'הוספה 2.5', exact: true })).toBeVisible()
  await w.getByRole('button', { name: 'הוספה 2.5', exact: true }).click()
  await expect(weightCell(curl, 2)).toHaveText('15')
})
