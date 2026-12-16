import { expect, test } from '@playwright/test'
import { benchSession, expectNoHorizontalScroll, onboard, settingsGroup } from './support'

test.describe('settings', () => {
  test('switching language flips the direction; lb units convert every weight', async ({ page }) => {
    await onboard(page)
    await benchSession(page, '60', '8')

    await page.getByRole('link', { name: 'הגדרות' }).click()
    await expect(page).toHaveURL(/#\/settings$/)
    await expect(page.getByRole('heading', { level: 1, name: 'הגדרות' })).toBeVisible()
    await settingsGroup(page, 'כללי')

    // Language → English: document direction and language flip at once.
    await page.getByRole('button', { name: /^שפה/ }).click()
    const langSheet = page.getByRole('dialog', { name: 'שפה' })
    await expect(langSheet).toBeVisible()
    await langSheet.getByRole('button', { name: 'English' }).click()
    await expect(page.locator('html')).toHaveAttribute('dir', 'ltr')
    await expect(page.locator('html')).toHaveAttribute('lang', 'en')
    await expect(page.getByRole('heading', { level: 1, name: 'General' })).toBeVisible()
    if (await langSheet.isVisible()) await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page.getByRole('button', { name: /^Language/ })).toContainText('English')

    // Units → lb (the row reads "Weight" under "Units"; its sheet is "Weight units").
    await page.getByRole('button', { name: /^Weight/ }).click()
    const unitSheet = page.getByRole('dialog', { name: 'Weight units' })
    await expect(unitSheet).toBeVisible()
    await unitSheet.getByRole('button', { name: 'Pounds (lb)' }).click()
    if (await unitSheet.isVisible()) await page.keyboard.press('Escape')
    await expect(page.getByRole('button', { name: /^Weight/ })).toContainText('lb')
    await expectNoHorizontalScroll(page)

    // The language survives a reload (settings mirror → no Hebrew flash).
    await page.reload()
    await expect(page.locator('html')).toHaveAttribute('dir', 'ltr')
    await expect(page.getByRole('heading', { level: 1, name: 'General' })).toBeVisible()

    // History: volume 1,920 kg → 4,233 lb.
    await page.getByRole('button', { name: 'Back', exact: true }).click()
    await page.getByRole('navigation').getByRole('link', { name: 'History' }).click()
    const row = page.getByRole('main').locator('a[href^="#/history/"]').first()
    await expect(row).toContainText('4,233')
    await expect(row).toContainText('lb')
    await expect(row).not.toContainText('kg')

    // Session detail: 60 kg sets read 132.3 lb.
    await row.click()
    await expect(page).toHaveURL(/#\/history\/[^/]+$/)
    await expect(page.getByText('Barbell Bench Press').first()).toBeVisible()
    await expect(page.getByRole('main')).toContainText('132.3')
    await expect(page.getByRole('main')).not.toContainText(/\b60\s*kg/)

    // Logging in lb: a new A session offers last time's 60 kg (132.3 lb) as a load that exists
    // in lb, rounded down so "same weight" is never heavier (130 lb), and the keypad steps in 5 lb.
    await page.getByRole('navigation').getByRole('link', { name: 'Today' }).click()
    await page.getByRole('button', { name: 'Pick another workout' }).click()
    await page.getByRole('dialog', { name: 'Pick a workout' }).getByRole('button', { name: /Workout A\b/ }).first().click()
    await page.getByRole('button', { name: 'Start workout A', exact: true }).click()
    const bench = page.getByRole('region', { name: 'Barbell Bench Press', exact: true })
    await expect(bench.getByRole('button', { name: /^Set 1 weight(?::|$)/ })).toHaveText('130')
    await bench.getByRole('button', { name: /^Set 1 weight(?::|$)/ }).click()
    const pad = page.getByRole('region', { name: 'Barbell Bench Press, Weight', exact: true })
    await expect(pad.getByRole('button', { name: 'Increase 5' })).toBeVisible()
    await expect(page.locator('html')).toHaveAttribute('dir', 'ltr')
  })

  test('3.2.0: the rest display rows and the watch fields sheet (order, preview, default) @small', async ({ page }) => {
    await onboard(page)
    await page.getByRole('link', { name: 'הגדרות' }).click()

    // §9: two switches in the rest-timer group, off by default.
    await settingsGroup(page, 'טיימר מנוחה')
    const up = page.getByRole('switch', { name: /ספירת מנוחה עולה/ })
    const total = page.getByRole('switch', { name: /הצגת אורך המנוחה/ })
    await expect(up).not.toBeChecked()
    await expect(total).not.toBeChecked()
    await up.click()
    await expect(up).toBeChecked()

    // §15: the watch fields row lists the default; the sheet edits on/off and order.
    await settingsGroup(page, 'שעון ושליטה')
    const row = page.getByRole('button', { name: /^שדות בשעון/ })
    await expect(row).toContainText('השעה · מספר הסט · דופק · נקודת סנכרון')
    await row.click()
    const sheet = page.getByRole('dialog', { name: 'שדות בשעון' })
    await expect(sheet).toBeVisible()
    const line = sheet.getByTestId('watch-preview-line')
    await expect(line).toContainText('סט 2/4')
    await sheet.getByRole('switch', { name: /^קלוריות/ }).click()
    await sheet.getByRole('button', { name: 'הזזת קלוריות למעלה' }).click()
    await sheet.getByRole('button', { name: 'הזזת קלוריות למעלה' }).click()
    await expect(sheet.getByRole('button', { name: 'הזזת קלוריות למעלה' })).toBeDisabled()
    await expect(line).toContainText('186 קק״ל')
    await sheet.getByRole('switch', { name: /^השעה/ }).click()
    await expect(sheet.getByTestId('watch-preview')).not.toContainText('18:42')
    await expectNoHorizontalScroll(page)
    await page.keyboard.press('Escape')
    await expect(row).toContainText('קלוריות · מספר הסט · דופק · נקודת סנכרון')

    // Back to the default in one tap; the choices survive a reload.
    await page.reload()
    await settingsGroup(page, 'שעון ושליטה')
    await expect(page.getByRole('button', { name: /^שדות בשעון/ })).toContainText('קלוריות')
    await page.getByRole('button', { name: /^שדות בשעון/ }).click()
    await page.getByRole('dialog', { name: 'שדות בשעון' }).getByRole('button', { name: 'חזרה לברירת המחדל' }).click()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('button', { name: /^שדות בשעון/ })).toContainText('השעה · מספר הסט · דופק · נקודת סנכרון')
    await settingsGroup(page, 'טיימר מנוחה')
    await expect(page.getByRole('switch', { name: /ספירת מנוחה עולה/ })).toBeChecked()
  })

  test('3.2.0 (D71): counting reps on the watch is a switch on the watch page, off by default @small', async ({ page }) => {
    await onboard(page)
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'שעון ושליטה')
    const reps = page.getByRole('switch', { name: /^ספירת חזרות/ })
    await expect(reps).not.toBeChecked()
    await reps.click()
    await expect(reps).toBeChecked()
    await page.reload()
    await settingsGroup(page, 'שעון ושליטה')
    await expect(page.getByRole('switch', { name: /^ספירת חזרות/ })).toBeChecked()
  })
})
