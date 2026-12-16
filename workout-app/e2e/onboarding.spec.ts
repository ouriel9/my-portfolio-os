import { expect, test } from '@playwright/test'
import { BENCH, expectNoHorizontalScroll } from './support'

test.describe('first run', () => {
  test('onboarding in Hebrew lands on Train with workout A of the owner’s program @small', async ({ page }) => {
    await page.goto('./#/history')
    // Any route redirects to onboarding until it is finished.
    await expect(page).toHaveURL(/#\/onboarding$/)
    await expect(page.locator('html')).toHaveAttribute('dir', 'rtl')
    await expect(page.locator('html')).toHaveAttribute('lang', 'he')

    // The app is called Spotter: the tab / task title, the installed name and the first screen's wordmark.
    await expect(page).toHaveTitle('Spotter')
    const manifest = await (await page.request.get('./manifest.webmanifest')).json()
    expect([manifest.name, manifest.short_name]).toEqual(['Spotter', 'Spotter'])
    await expect(page.getByText('Spotter', { exact: true })).toBeVisible()
    await expect(page.getByText(/Forma/)).toHaveCount(0)

    // Step 1: language, Hebrew preselected.
    await expect(page.getByRole('heading', { level: 1, name: 'שפת האפליקציה' })).toBeVisible()
    await expect(page.getByRole('radio', { name: 'עברית' })).toHaveAttribute('aria-checked', 'true')
    await page.getByRole('button', { name: 'המשך', exact: true }).click()

    // Step 2: units, kg preselected. Back returns to step 1 and forward again.
    await expect(page.getByRole('progressbar', { name: 'שלב 2 מתוך 4' })).toBeVisible()
    await expect(page.getByRole('radio', { name: /קילוגרם/ })).toHaveAttribute('aria-checked', 'true')
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await expect(page.getByRole('progressbar', { name: 'שלב 1 מתוך 4' })).toBeVisible()
    await page.getByRole('button', { name: 'המשך', exact: true }).click()
    await page.getByRole('button', { name: 'המשך', exact: true }).click()

    // Step 3: the owner's A/B program is preselected and previews both workouts.
    await expect(page.getByRole('heading', { level: 1, name: 'תוכנית אימונים' })).toBeVisible()
    const mine = page.getByRole('radio', { name: 'התוכנית שלי · A/B' })
    await expect(mine).toHaveAttribute('aria-checked', 'true')
    // Each workout as a count (8 and 13 exercises); the names behind one expander.
    await expect(page.getByText('8 תרגילים')).toBeVisible()
    await expect(page.getByText('13 תרגילים')).toBeVisible()
    await expect(page.getByText(BENCH)).toHaveCount(0)
    await page.getByRole('button', { name: 'הצגת התרגילים' }).click()
    await expect(page.getByText(BENCH).first()).toBeVisible()
    await expectNoHorizontalScroll(page)
    await page.getByRole('button', { name: 'המשך', exact: true }).click()

    // Step 4: alerts, then finish.
    await expect(page.getByRole('heading', { level: 1, name: 'התראה בסוף המנוחה' })).toBeVisible()
    await page
      .getByRole('button', { name: 'סיום ההגדרה', exact: true })
      .or(page.getByRole('button', { name: 'לא עכשיו', exact: true }))
      .first()
      .click()

    // Train: workout A of "התוכנית שלי", 8 exercises, bench first, one primary action.
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    // The focus line (its parts wrap separately; the dots between them are drawn, not text).
    const focusLine = page.getByRole('main').getByRole('paragraph').filter({ hasText: 'כתפיים' }).first()
    for (const part of ['חזה', 'יד אחורית', 'כתפיים', 'בטן']) await expect(focusLine).toContainText(part)
    // 3.2: no count in the meta line; the preview's "+3 more" tells the rest of the 8.
    await expect(page.getByRole('button', { name: 'ועוד 3 תרגילים' })).toBeVisible()
    const preview = page.getByRole('main').getByRole('list').first()
    await expect(preview.getByRole('listitem').first()).toContainText(BENCH)
    await expect(preview.getByRole('listitem').first()).toContainText('6–10 × 4')
    await expect(page.getByRole('button', { name: 'התחלת אימון A', exact: true })).toBeVisible()
    await expect(page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link')).toHaveCount(4)
    await expectNoHorizontalScroll(page)

    // Finished onboarding sticks across a reload.
    await page.reload()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()

    // The program is the Library's (3.2): "My program", the A/B split.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'ספרייה' }).click()
    await expect(page.getByTestId('library-home').getByRole('link', { name: /^התוכנית שלי/ })).toContainText('A/B')
  })

})
