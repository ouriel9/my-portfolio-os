import { expect, test, type Locator, type Page } from '@playwright/test'
import { BENCH, exercise, onboard, pad, pickNextWorkout, startWorkout, tickSet, typeOnPad, weightCell } from './support'

/** QA rounds 3–4 regressions. */

/** Workout B's supinated seated curl (spec §1.3: the 65° bench; src/data/exercises.generated.ts). */
const CURL = 'כפיפת מרפקים בישיבה בשיפוע קל (65°)'

/** How the toast and the action sit vertically ("clear" when they do not overlap). */
async function overlapOf(toast: Locator, action: Locator): Promise<string> {
  const tb = await toast.boundingBox()
  const ab = await action.boundingBox()
  if (!tb || !ab) return 'not laid out yet'
  const clear = tb.y + tb.height <= ab.y + 0.5 || tb.y >= ab.y + ab.height - 0.5
  return clear ? 'clear' : `toast ${tb.y}–${tb.y + tb.height} vs action ${ab.y}–${ab.y + ab.height}`
}

/** The toast and the action never overlap vertically, once the toast has settled (it slides in and is lifted). */
async function clearOf(toast: Locator, action: Locator) {
  await expect.poll(() => overlapOf(toast, action), { timeout: 5_000 }).toBe('clear')
  // And it stays clear (no late lift back down over the action).
  await toast.page().waitForTimeout(300)
  expect(await overlapOf(toast, action)).toBe('clear')
}

async function openWorkoutAEditor(page: Page) {
  await page.goto('./#/programs')
  await page.getByRole('link', { name: /My program/ }).first().click()
  await expect(page.getByRole('link', { name: /Workout A/ }).first()).toBeVisible()
  await page.getByRole('link', { name: /Workout A/ }).first().click()
  await expect(page.getByRole('button', { name: 'Add exercise' })).toBeVisible()
}

test('editor: Undo toasts stay clear of Add exercise, removal after removal', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 })
  await onboard(page, { locale: 'en' })
  await openWorkoutAEditor(page)
  const add = page.getByRole('button', { name: 'Add exercise' })
  for (const name of ['Decline Barbell Bench Press', 'Pec Deck (Machine Fly)', 'Cable Reverse Fly']) {
    const edit = page.getByRole('button', { name: `Edit ${name}` })
    await edit.click()
    const sheet = page.getByRole('dialog')
    await expect(sheet.getByRole('button', { name: 'Remove exercise' })).toBeVisible()
    await sheet.getByRole('button', { name: 'Remove exercise' }).click()
    // The sheet has closed and the row is gone before anything is measured.
    await expect(sheet).toBeHidden()
    await expect(edit).toHaveCount(0)
    const toast = page.locator('[data-sonner-toast][data-y-position="bottom"]').filter({ hasText: `Removed ${name}` })
    await expect(toast).toBeVisible()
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
