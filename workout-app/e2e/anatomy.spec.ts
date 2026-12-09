/**
 * Exercise page › the 3D viewer's anatomy views (V3-SPEC §8.1, §10.3 rows 27–30): Clay by default,
 * Muscles and Work map from the segmented control, remembered on the device; the work-map legend;
 * "Muscles in this exercise" as text; a row opens the region sheet with its evidence and sources.
 */
import { expect, test } from '@playwright/test'
import { BENCH, onboard } from './support'

test('anatomy views: mode switch, legend, muscle list, region sheet, remembered after reload', async ({ page }) => {
  // Headless Chromium renders WebGL in software, so the first frame can take a while.
  test.setTimeout(150_000)
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)

  await page.goto('./#/exercises/barbell-bench-press')
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await expect(page.getByRole('status').filter({ hasText: 'טעינת ההדגמה בתלת־ממד' })).toHaveCount(0, { timeout: 75_000 })

  const modes = page.getByRole('group', { name: 'תצוגת הדמות' })
  // the default is clay, with the v2 muscle legend
  await expect(modes.getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(page.getByText('מאמץ יחסי בתרגיל הזה, לא מדידת EMG')).toHaveCount(0)

  // Work map: legend with its "not EMG" note, and the muscle list as text
  await modes.getByRole('button', { name: 'מפת עבודה', exact: true }).click()
  await expect(modes.getByRole('button', { name: 'מפת עבודה', exact: true })).toHaveAttribute('aria-pressed', 'true')
  const legend = page.getByRole('region', { name: 'מקרא מפת העבודה' })
  await expect(legend).toBeVisible()
  for (const word of ['גבוה', 'בינוני', 'נמוך', 'מייצב', 'ראיות מוגבלות או שנויות במחלוקת']) {
    await expect(legend.getByText(word, { exact: true })).toBeVisible()
  }
  await expect(legend.getByText('מאמץ יחסי בתרגיל הזה, לא מדידת EMG')).toBeVisible()
  const list = page.getByRole('region', { name: 'השרירים בתרגיל' })
  const row = list.getByRole('button', { name: /החזה הגדול, חלק עצם החזה והצלעות/ })
  await expect(row).toBeVisible()

  // a row opens the region sheet: level, evidence, sources
  await row.click()
  const sheet = page.getByRole('dialog', { name: 'החזה הגדול, חלק עצם החזה והצלעות' })
  await expect(sheet).toBeVisible()
  await expect(sheet.getByText(/ראיות (חזקות|בינוניות|מוגבלות)/).first()).toBeVisible()
  await expect(sheet.getByRole('heading', { name: 'מקורות' })).toBeVisible()
  await expect(sheet.getByRole('link').first()).toHaveAttribute('target', '_blank')
  await page.keyboard.press('Escape')
  await expect(sheet).toHaveCount(0)

  // Muscles: anatomy only (no legend), the list stays
  await modes.getByRole('button', { name: 'שרירים', exact: true }).click()
  await expect(legend).toHaveCount(0)
  await expect(list).toBeVisible()

  // remembered on this device
  await page.reload()
  await expect(page.getByRole('group', { name: 'תצוגת הדמות' }).getByRole('button', { name: 'שרירים', exact: true })).toHaveAttribute(
    'aria-pressed',
    'true',
  )
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBe('muscles')

  expect(errors, 'uncaught page errors').toEqual([])
})
