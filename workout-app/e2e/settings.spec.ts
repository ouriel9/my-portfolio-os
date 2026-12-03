import { expect, test } from '@playwright/test'
import { benchSession, expectNoHorizontalScroll, onboard } from './support'

test.describe('settings', () => {
  test('switching language flips the direction; lb units convert every weight', async ({ page }) => {
    await onboard(page)
    await benchSession(page, '60', '8')

    await page.getByRole('link', { name: 'הגדרות' }).click()
    await expect(page).toHaveURL(/#\/settings$/)
    await expect(page.getByRole('heading', { level: 1, name: 'הגדרות' })).toBeVisible()

    // Language → English: document direction and language flip at once.
    await page.getByRole('button', { name: /^שפה/ }).click()
    const langSheet = page.getByRole('dialog', { name: 'שפה' })
    await expect(langSheet).toBeVisible()
    await langSheet.getByRole('button', { name: 'English' }).click()
    await expect(page.locator('html')).toHaveAttribute('dir', 'ltr')
    await expect(page.locator('html')).toHaveAttribute('lang', 'en')
    await expect(page.getByRole('heading', { level: 1, name: 'Settings' })).toBeVisible()
    if (await langSheet.isVisible()) await page.keyboard.press('Escape')
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page.getByRole('button', { name: /^Language/ })).toContainText('English')

    // Units → lb.
    await page.getByRole('button', { name: /^Weight units/ }).click()
    const unitSheet = page.getByRole('dialog', { name: 'Weight units' })
    await expect(unitSheet).toBeVisible()
    await unitSheet.getByRole('button', { name: 'Pounds (lb)' }).click()
    if (await unitSheet.isVisible()) await page.keyboard.press('Escape')
    await expect(page.getByRole('button', { name: /^Weight units/ })).toContainText('lb')
    await expectNoHorizontalScroll(page)

    // The language survives a reload (settings mirror → no Hebrew flash).
    await page.reload()
    await expect(page.locator('html')).toHaveAttribute('dir', 'ltr')
    await expect(page.getByRole('heading', { level: 1, name: 'Settings' })).toBeVisible()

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
    await page.getByRole('navigation').getByRole('link', { name: 'Train' }).click()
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
})
