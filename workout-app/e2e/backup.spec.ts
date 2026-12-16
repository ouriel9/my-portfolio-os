import { readFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'
import { BENCH, benchSession, onboard, settingsGroup } from './support'

test.describe('backup', () => {
  test('export JSON → delete all data → import restores everything', async ({ page }, testInfo) => {
    await onboard(page)
    await benchSession(page, '60', '8')
    // Rotation moved on to B.
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()

    // Export: Settings › Data › Export backup → Save file (a real download).
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    await page.getByRole('button', { name: /^ייצוא גיבוי/ }).click()
    const sheet = page.getByRole('dialog', { name: 'ייצוא גיבוי' })
    await expect(sheet).toBeVisible()
    await expect(sheet).toContainText('אימון אחד')
    await expect(sheet).toContainText('4 סטים')
    const [download] = await Promise.all([
      page.waitForEvent('download'),
      sheet.getByRole('button', { name: 'שמירת הקובץ' }).click(),
    ])
    expect(download.suggestedFilename()).toMatch(/^spotter-backup-.*\.json$/)
    const file = testInfo.outputPath(download.suggestedFilename())
    await download.saveAs(file)
    const backup = JSON.parse(await readFile(file, 'utf8'))
    expect(backup.data.sessions).toHaveLength(1)
    expect(backup.data.sets.filter((s: { done: boolean }) => s.done)).toHaveLength(4)
    expect(backup.data.programs.length).toBeGreaterThanOrEqual(1)

    // Delete all data (confirm dialog names it) → back to first run.
    await page.getByRole('button', { name: 'מחיקת כל הנתונים' }).click()
    const confirm = page.getByRole('alertdialog', { name: 'מחיקת כל הנתונים?' })
    await expect(confirm).toBeVisible()
    await confirm.getByRole('button', { name: 'מחיקת כל הנתונים' }).click()
    await expect(page).toHaveURL(/#\/onboarding$/)

    // Go through onboarding again: nothing logged any more.
    for (let i = 0; i < 3; i++) await page.getByRole('button', { name: 'המשך', exact: true }).click()
    await page
      .getByRole('button', { name: 'סיום ההגדרה', exact: true })
      .or(page.getByRole('button', { name: 'לא עכשיו', exact: true }))
      .first()
      .click()
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(page.getByText('עוד לא בוצע')).toBeVisible()
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(page.getByRole('main').locator('a[href^="#/history/"]')).toHaveCount(0)

    // Import the file: confirm summarises it, then everything is back.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היום' }).click()
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    await page.getByTestId('backup-file').setInputFiles(file)
    const importDialog = page.getByRole('alertdialog', { name: 'החלפת כל הנתונים בגיבוי?' })
    await expect(importDialog).toBeVisible()
    await expect(importDialog).toContainText('אימון אחד')
    await expect(importDialog).toContainText('4 סטים')
    await importDialog.getByRole('button', { name: 'החלפת כל הנתונים', exact: true }).click()
    await expect(page.getByText('הגיבוי שוחזר')).toBeVisible()

    // Back to the Settings home, then to Today (3.2.0: each group is its own page).
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await expect(page).toHaveURL(/#\/settings$/)
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await expect(page).toHaveURL(/#\/$/)
    // Rotation state came back too: B is next again.
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היסטוריה' }).click()
    const rows = page.getByRole('main').locator('a[href^="#/history/"]')
    await expect(rows).toHaveCount(1)
    await expect(rows.first()).toContainText('4 סטים')
    await expect(rows.first()).toContainText('1,920')
    await rows.first().click()
    await expect(page.getByText(BENCH).first()).toBeVisible()
  })

  test('a file that is not a Spotter backup is rejected with a clear error', async ({ page }, testInfo) => {
    await onboard(page)
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    const bogus = testInfo.outputPath('not-a-backup.json')
    await import('node:fs/promises').then((fs) => fs.writeFile(bogus, JSON.stringify({ hello: 'world' })))
    await page.getByTestId('backup-file').setInputFiles(bogus)
    await expect(page.getByRole('alert')).toContainText('הקובץ')
    await expect(page.getByRole('alert')).toContainText('spotter-backup-')
    await expect(page.getByRole('dialog')).toHaveCount(0)
  })
})
