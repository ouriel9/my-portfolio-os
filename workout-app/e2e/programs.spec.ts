import { expect, test } from '@playwright/test'
import { BENCH, DECLINE, exercise, expectNoHorizontalScroll, onboard, SQUAT, startWorkout } from './support'

test.describe('program editor', () => {
  test('add an exercise from the picker, reorder it, change its sets → Train and the workout follow', async ({ page }) => {
    await onboard(page)

    // Train → program → workout A.
    await page.getByRole('link', { name: /התוכנית שלי/ }).click()
    await expect(page).toHaveURL(/#\/programs$/)
    await page.getByRole('link', { name: /התוכנית שלי/ }).first().click()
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

    // Reorder with the handle (keyboard: focus + ArrowUp moves one place per press) → first.
    // Each move is announced ("…, מקום 8 מתוך 9"); wait for it before the next press.
    const handle = page.getByRole('button', { name: `שינוי מיקום: ${SQUAT}` })
    await handle.focus()
    for (let pos = 8; pos >= 1; pos--) {
      await page.keyboard.press('ArrowUp')
      await expect(page.getByText(`${SQUAT}, מקום ${pos} מתוך 9`)).toBeAttached()
      await expect(rows.nth(pos - 1)).toContainText(SQUAT)
    }
    await expect(handle).toBeFocused()
    await expect(rows.first()).toContainText(SQUAT)
    await expect(rows.nth(1)).toContainText(BENCH)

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
    await expect(rows.first()).toContainText(/5 × /)

    // The order survives a reload (persisted, not just local state).
    await page.reload()
    await expect(rows.first()).toContainText(SQUAT)
    await expect(rows.first()).toContainText(/5 × /)

    // Train preview reflects it: squat first, 5 sets, 9 exercises.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'אימון' }).click()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(page.getByText('9 תרגילים')).toBeVisible()
    const preview = page.getByRole('main').getByRole('list').first().getByRole('listitem')
    await expect(preview.first()).toContainText(SQUAT)
    await expect(preview.first()).toContainText(/5 × /)
    await expect(preview.nth(1)).toContainText(BENCH)

    // …and so does the next workout started from it.
    await startWorkout(page, 'A')
    const blocks = page.getByRole('main').getByRole('region').filter({ has: page.getByRole('list') })
    await expect(blocks.first()).toHaveAccessibleName(SQUAT)
    await expect(exercise(page, SQUAT).getByRole('list').getByRole('listitem')).toHaveCount(5)
    await expect(blocks.nth(1)).toHaveAccessibleName(BENCH)
    await expect(blocks.nth(2)).toHaveAccessibleName(DECLINE)
  })
})
