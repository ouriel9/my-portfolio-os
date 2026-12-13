/**
 * The rest of M4's acceptance list: supersets (rest after the round), exercises
 * added mid-workout show last time's values, and logging in pounds.
 */
import { expect, test } from '@playwright/test'
import {
  BENCH,
  benchSession,
  DECLINE,
  enterSet,
  exercise,
  finishWorkout,
  leaveSummary,
  listRow,
  onboard,
  pickNextWorkout,
  repsCell,
  restDock,
  startWorkout,
  tickSet,
  weightCell,
} from './support'

test('superset: ticking the first exercise hands off to the partner, rest comes after the round', async ({ page }) => {
  await onboard(page)
  await startWorkout(page, 'A')
  await page.getByRole('button', { name: `עוד פעולות: ${BENCH}` }).click()
  const menu = page.getByRole('dialog', { name: BENCH })
  await menu.getByRole('button', { name: 'סופרסט עם התרגיל הבא' }).click()
  await expect(menu).toBeHidden()
  const group = page.getByRole('group', { name: 'סופרסט' })
  await expect(group.getByRole('region')).toHaveCount(2)

  await enterSet(page, BENCH, 1, '60', '8')
  await tickSet(page, BENCH, 1)
  await page.waitForTimeout(600)
  await expect(restDock(page)).toBeHidden()

  await enterSet(page, DECLINE, 1, '50', '10')
  await tickSet(page, DECLINE, 1)
  await expect(restDock(page)).toBeVisible()
  // The rest names what comes next: bench set 2 (back to the first exercise of the round).
  await expect(restDock(page)).toContainText(BENCH)
  await expect(restDock(page)).toContainText('סט 2')
})

test('an exercise added mid-workout shows last time’s values', async ({ page }) => {
  await onboard(page)
  // History for decline press comes from a B session where it was added by hand.
  await pickNextWorkout(page, 'B')
  await startWorkout(page, 'B')
  await page.getByRole('button', { name: 'הוספת תרגיל', exact: true }).click()
  const picker = page.getByRole('dialog', { name: 'הוספת תרגיל' })
  await picker.getByRole('searchbox').or(picker.getByRole('textbox')).first().fill('שיפוע שלילי')
  await picker.getByRole('button', { name: new RegExp(DECLINE) }).first().click()
  await expect(picker).toBeHidden()
  const decline = exercise(page, DECLINE)
  await expect(decline).toBeVisible()
  await expect(decline.getByRole('listitem')).toHaveCount(3)
  await enterSet(page, DECLINE, 1, '55', '9')
  await tickSet(page, DECLINE, 1)
  await finishWorkout(page, 'B')
  await leaveSummary(page)

  // Next A: decline press shows 55 × 9 as PREVIOUS and as the ghost of set 1.
  await startWorkout(page, 'A')
  const again = exercise(page, DECLINE)
  const prev = again.getByRole('button', { name: /העתקת הערכים הקודמים/ }).first()
  await expect(prev).toContainText(/55\s*×\s*9/)
  // Weight first on screen too, as History writes it: one LTR formula, "55" left of "9" (C7).
  const formula = prev.locator('bdi[dir="ltr"]')
  const w = await formula.locator('span.text-end').boundingBox()
  const r = await formula.locator('span.text-start').boundingBox()
  expect(w!.x).toBeLessThan(r!.x)
  await expect(weightCell(again, 1)).toHaveText('55')
})

test('replacing an exercise mid-way keeps the sets already done with the original', async ({ page }) => {
  const DB_PRESS = 'לחיצת חזה עם משקולות יד'
  await onboard(page)
  await startWorkout(page, 'A')
  await enterSet(page, BENCH, 1, '100', '5')
  await tickSet(page, BENCH, 1)

  // Machine taken: ⋯ → Replace exercise → dumbbell press (a suggested alternative).
  await exercise(page, BENCH).getByRole('button', { name: `עוד פעולות: ${BENCH}` }).click()
  await page.getByRole('dialog').getByRole('button', { name: /החלפת תרגיל/ }).click()
  const picker = page.getByRole('dialog', { name: `החלפת ${BENCH}` })
  await expect(picker).toBeVisible()
  await picker.getByRole('button', { name: new RegExp(DB_PRESS) }).first().click()
  await expect(picker).toBeHidden()

  // The logged 100 × 5 stays barbell bench; only the open sets became dumbbell press, with no 100 kg ghost.
  const bench = exercise(page, BENCH)
  const dumbbell = exercise(page, DB_PRESS)
  await expect(bench.getByRole('listitem')).toHaveCount(1)
  await expect(weightCell(bench, 1)).toHaveText('100')
  await expect(dumbbell.getByRole('listitem')).toHaveCount(3)
  await expect(weightCell(dumbbell, 1)).not.toHaveText('100')
  await expect(page.locator('[data-se-id]').first()).toHaveAttribute('aria-label', BENCH)
  await expect(page.locator('[data-se-id]').nth(1)).toHaveAttribute('aria-label', DB_PRESS)
})

test('logging in pounds (chosen at onboarding) keeps lb end to end', async ({ page }) => {
  await onboard(page, { units: 'lb' })
  await startWorkout(page, 'A')
  const bench = exercise(page, BENCH)
  await expect(page.getByRole('main')).toContainText('ליב׳')
  await enterSet(page, BENCH, 1, '135', '8')
  for (const n of [1, 2, 3, 4]) await tickSet(page, BENCH, n)
  for (const n of [2, 3, 4]) {
    await expect(weightCell(bench, n)).toHaveText('135')
    await expect(repsCell(bench, n)).toHaveText('8')
  }
  await finishWorkout(page, 'A')
  // 4 × 135 × 8 = 4,320 lb.
  await expect(listRow(page, 'נפח')).toContainText('4,320')
  await expect(listRow(page, 'נפח')).toContainText('ליב׳')
  await leaveSummary(page)

  // A second session: the 135 lb ghost round-trips through kg storage without drift.
  await pickNextWorkout(page, 'A')
  await startWorkout(page, 'A')
  await expect(weightCell(exercise(page, BENCH), 1)).toHaveText('135')
  await expect(exercise(page, BENCH).getByRole('button', { name: /העתקת הערכים הקודמים/ }).first()).toContainText(/135\s*×\s*8/)
})

test.describe('history-backed', () => {
  test('editing a past set updates the history totals', async ({ page }) => {
    await onboard(page)
    await benchSession(page, '60', '8')
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היסטוריה' }).click()
    const row = page.getByRole('main').locator('a[href^="#/history/"]').first()
    await expect(row).toContainText('1,920')
    await row.click()
    await expect(page).toHaveURL(/#\/history\/[^/]+$/)
    // Open bench's card (closed: its sets on one line), tap set 1 → set editor sheet.
    await expect(page.locator('[data-sets-line]').first()).toHaveText('60 × 8 · 60 × 8 · 60 × 8 · 60 × 8')
    await page.getByRole('button', { name: BENCH, exact: true }).click()
    await page.getByRole('button', { name: /סט 1/ }).first().click()
    const sheet = page.getByRole('dialog', { name: new RegExp(`סט 1 · ${BENCH}`) })
    await expect(sheet).toBeVisible()
    await sheet.getByRole('button', { name: /^משקל/ }).first().click()
    for (const d of '70') await sheet.getByRole('button', { name: d, exact: true }).click()
    await sheet.getByRole('button', { name: 'שמירה', exact: true }).click()
    await expect(sheet).toBeHidden()
    await page.goBack()
    // 70×8 + 3 × 60×8 = 560 + 1,440 = 2,000.
    await expect(page.getByRole('main').locator('a[href^="#/history/"]').first()).toContainText('2,000')
  })
})
