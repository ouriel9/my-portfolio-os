import { expect, test, type Page } from '@playwright/test'
import { BENCH, DECLINE, exercise, expectNoHorizontalScroll, onboard, SQUAT, startWorkout } from './support'

/** Drag one reorder handle onto another (pointer drag in small steps, like a finger). */
async function dragHandle(page: Page, fromLabel: string, toLabel: string) {
  const from = page.getByRole('button', { name: fromLabel })
  const to = page.getByRole('button', { name: toLabel })
  await to.scrollIntoViewIfNeeded()
  const a = (await from.boundingBox())!
  const b = (await to.boundingBox())!
  const x = a.x + a.width / 2
  await page.mouse.move(x, a.y + a.height / 2)
  await page.mouse.down()
  const steps = 20
  for (let i = 1; i <= steps; i++) {
    await page.mouse.move(x, a.y + a.height / 2 + (b.y - 10 - a.y) * (i / steps))
  }
  await page.mouse.up()
}

test.describe('program editor', () => {
  test('add an exercise from the picker, reorder it, change its sets → Train and the workout follow', async ({ page }) => {
    await onboard(page)

    // Library → my program → workout A.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'ספרייה' }).click()
    await page.getByTestId('library-home').getByRole('link', { name: /^התוכנית שלי/ }).click()
    await expect(page).toHaveURL(/#\/programs\/[^/]+$/)
    await page.getByRole('link', { name: /אימון A/ }).click()
    await expect(page).toHaveURL(/#\/programs\/[^/]+\/[^/]+$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()

    const rows = page.getByRole('main').getByRole('listitem').filter({ has: page.locator('[data-drag-handle]') })
    await expect(rows).toHaveCount(8)
    await expect(rows.first()).toContainText(BENCH)

    // Add: picker sheet with search → barbell back squat. It lands at the end.
    await page.getByRole('button', { name: 'הוספת תרגיל' }).click()
    const picker = page.getByRole('dialog', { name: 'הוספת תרגיל' })
    await expect(picker).toBeVisible()
    await picker.getByRole('searchbox').or(picker.getByRole('textbox')).first().fill('סקוואט')
    await picker.getByRole('button', { name: new RegExp(SQUAT) }).first().click()
    await expect(picker).toBeHidden()
    await expect(rows).toHaveCount(9)
    await expect(rows.last()).toContainText(SQUAT)
    await expectNoHorizontalScroll(page)

    // Reorder by dragging the handle: squat (last) → top. One drop = one write.
    await dragHandle(page, `שינוי מיקום: ${SQUAT}`, `שינוי מיקום: ${BENCH}`)
    await expect(rows.first()).toContainText(SQUAT)
    await expect(rows.nth(1)).toContainText(BENCH)

    // …and with the keyboard (focus the handle, one arrow press = one place, announced).
    // Quick successive presses must all land (no move lost while the previous write is in flight):
    // down, down, up = one place down.
    const benchHandle = page.getByRole('button', { name: `שינוי מיקום: ${BENCH}` })
    await benchHandle.focus()
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('ArrowUp')
    await expect(page.getByText(`${BENCH}, מקום 3 מתוך 9`)).toBeAttached()
    await expect(rows.nth(1)).toContainText(DECLINE)
    await expect(rows.nth(2)).toContainText(BENCH)
    await expect(benchHandle).toBeFocused()

    // Change sets: slot sheet → sets stepper to 5 → Done.
    await page.getByRole('button', { name: `עריכת ${SQUAT}` }).click()
    const slot = page.getByRole('dialog', { name: SQUAT })
    await expect(slot).toBeVisible()
    const sets = slot.getByRole('spinbutton', { name: 'סטים', exact: true })
    const before = Number(await sets.getAttribute('aria-valuenow'))
    await slot.getByRole('button', { name: 'הוספה סטים', exact: true }).click()
    await expect(sets).toHaveAttribute('aria-valuenow', String(before + 1))
    while (Number(await sets.getAttribute('aria-valuenow')) < 5) await slot.getByRole('button', { name: 'הוספה סטים', exact: true }).click()
    await expect(sets).toHaveAttribute('aria-valuenow', '5')
    await slot.getByRole('button', { name: 'סיום', exact: true }).click()
    await expect(slot).toBeHidden()
    await expect(rows.first()).toContainText(/ × 5(?!\d)/)

    // The order survives a reload (persisted, not just local state).
    await page.reload()
    await expect(rows.first()).toContainText(SQUAT)
    await expect(rows.first()).toContainText(/ × 5(?!\d)/)
    await expect(rows.nth(1)).toContainText(DECLINE)
    await expect(rows.nth(2)).toContainText(BENCH)

    // Train preview reflects it: squat first, 5 sets, 9 exercises (five shown, four more folded).
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היום' }).click()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(page.getByRole('button', { name: 'ועוד 4 תרגילים' })).toBeVisible()
    const preview = page.getByRole('main').getByRole('list').first().getByRole('listitem')
    await expect(preview.first()).toContainText(SQUAT)
    await expect(preview.first()).toContainText(/ × 5(?!\d)/)
    await expect(preview.nth(1)).toContainText(DECLINE)
    await expect(preview.nth(2)).toContainText(BENCH)

    // …and so does the next workout started from it.
    await startWorkout(page, 'A')
    const blocks = page.getByRole('main').getByRole('region').filter({ has: page.getByRole('list') })
    await expect(blocks.first()).toHaveAccessibleName(SQUAT)
    await expect(exercise(page, SQUAT).getByRole('list').getByRole('listitem')).toHaveCount(5)
    await expect(blocks.nth(1)).toHaveAccessibleName(DECLINE)
    await expect(blocks.nth(2)).toHaveAccessibleName(BENCH)
  })
})
