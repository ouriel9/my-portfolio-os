/**
 * Exercise page › the 3D viewer's anatomy views (V3-SPEC §8.1, §10.3 rows 27–30): the work map by
 * default (phase 5: every muscle is drawn), Clay and Muscles from the segmented control, an explicit
 * choice remembered on the device; the work-map legend; "Muscles in this exercise" as text (a section
 * of its own on the exercise page, in any view); a row opens the region sheet with its evidence and
 * sources. The page's sections start closed: the demo and the muscle list are opened first.
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, onboard, settingsGroup } from './support'

const open = async (page: Page, name: string) => {
  const b = page.getByRole('button', { name, exact: true })
  await b.click()
  await expect(b).toHaveAttribute('aria-expanded', 'true')
}

test('anatomy views: mode switch, legend, muscle list, region sheet, remembered after reload', async ({ page }) => {
  // Headless Chromium renders WebGL in software, so the first frame can take a while.
  test.setTimeout(150_000)
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)

  await page.goto('./#/exercises/barbell-bench-press')
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await open(page, 'הדגמה')
  await expect(page.getByRole('status').filter({ hasText: 'טעינת ההדגמה בתלת־ממד' })).toHaveCount(0, { timeout: 75_000 })

  const modes = page.getByRole('group', { name: 'תצוגת הדמות' })
  // the default is the work map (nothing chosen yet on this device): legend with its "not EMG" note,
  // and the muscle list as text
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBeNull()
  await expect(modes.getByRole('button', { name: 'מפת עבודה', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(modes.getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute('aria-pressed', 'false')
  const legend = page.getByRole('region', { name: 'מקרא מפת העבודה' })
  await expect(legend).toBeVisible()
  for (const word of ['גבוה', 'בינוני', 'נמוך', 'מייצב', 'ראיות מוגבלות או שנויות במחלוקת']) {
    await expect(legend.getByText(word, { exact: true })).toBeVisible()
  }
  await expect(legend.getByText('מאמץ יחסי בתרגיל הזה, לא מדידת EMG')).toBeVisible()
  await open(page, 'השרירים בתרגיל')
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

  // remembered on this device (the sections are closed again after the reload)
  await page.reload()
  await open(page, 'הדגמה')
  await expect(page.getByRole('group', { name: 'תצוגת הדמות' }).getByRole('button', { name: 'שרירים', exact: true })).toHaveAttribute(
    'aria-pressed',
    'true',
  )
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBe('muscles')

  // Clay: the plain figure with the v2 muscle legend (no work-map legend, no region list in the
  // viewer); the muscle list stays in its own section. An explicit Clay wins over the work-map default
  await page.getByRole('group', { name: 'תצוגת הדמות' }).getByRole('button', { name: 'חימר', exact: true }).click()
  await expect(legend).toHaveCount(0)
  await expect(page.getByText('מאמץ יחסי בתרגיל הזה, לא מדידת EMG')).toHaveCount(0)
  await expect(page.getByRole('group', { name: 'שרירים עובדים' })).toBeVisible()
  await open(page, 'השרירים בתרגיל')
  await expect(list.getByRole('button', { name: /החזה הגדול, חלק עצם החזה והצלעות/ })).toBeVisible()
  await page.reload()
  await open(page, 'הדגמה')
  await expect(page.getByRole('group', { name: 'תצוגת הדמות' }).getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute(
    'aria-pressed',
    'true',
  )
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBe('clay')

  expect(errors, 'uncaught page errors').toEqual([])
})

/**
 * Settings › Training › the anatomy rows (V3-SPEC §10.3 row 31, §8.4). The volume switch shows its
 * change list before any number moves: switching it on opens the sheet and only "Turn on" sets it;
 * off applies at once. The splits toggle changes the exercise page's muscle list.
 *
 * The rows come from `AnatomySettings`, mounted in SettingsPage's Training group.
 */
test('anatomy settings: volume switch with its change sheet, reasoning-only splits', async ({ page }) => {
  test.setTimeout(150_000)
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)

  await page.goto('./#/settings')
  await expect(page.getByRole('heading', { level: 1, name: 'הגדרות' })).toBeVisible()
  await settingsGroup(page, 'אימון')
  const volume = page.getByRole('switch', { name: /ספירת נפח לפי מפת העבודה/ })
  // the rows sit in Settings › Workout › Muscle maps
  const training = page.getByRole('region', { name: 'מפות שרירים', exact: true })
  await expect(training.getByRole('switch', { name: /ספירת נפח לפי מפת העבודה/ })).toBeVisible()
  await expect(volume).not.toBeChecked()
  await expect(page.getByRole('button', { name: /מה משתנה/ })).toContainText('תרגילים')

  // on: the change sheet first, the switch still off
  await volume.click()
  const sheet = page.getByRole('dialog', { name: 'ספירת נפח לפי מפת העבודה' })
  await expect(sheet).toBeVisible()
  await expect(sheet.getByTestId('anatomy-changes')).toContainText('שינויים')
  await expect(sheet.getByRole('heading', { name: 'לחיצת רגליים 45°' })).toBeVisible()
  await expect(sheet.getByText('לחיצת רגליים מגדילה את העכוז, אבל פחות מאשר את הרחבים.')).toBeVisible()
  // closing without the button changes nothing
  await page.keyboard.press('Escape')
  await expect(sheet).toHaveCount(0)
  await expect(volume).not.toBeChecked()

  await volume.click()
  await sheet.getByRole('button', { name: 'הפעלה', exact: true }).click()
  await expect(sheet).toHaveCount(0)
  await expect(volume).toBeChecked()
  await page.reload()
  await settingsGroup(page, 'אימון')
  await expect(volume).toBeChecked()

  // off applies at once, no sheet
  await volume.click()
  await expect(volume).not.toBeChecked()
  await expect(page.getByRole('dialog')).toHaveCount(0)

  // "What changes" opens the same sheet while off
  await page.getByRole('button', { name: /מה משתנה/ }).click()
  await expect(sheet.getByRole('button', { name: 'הפעלה', exact: true })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(sheet).toHaveCount(0)

  // reasoning-only splits: the pushdown's long head drops from high (uniform) to medium (its split)
  const splits = page.getByRole('switch', { name: /הצגת פיצולים משוערים/ })
  await expect(splits).not.toBeChecked()
  // the exercise page's muscle list (its own section, closed until opened)
  const longHead = async () => {
    await page.goto('./#/exercises/rope-triceps-pushdown')
    await open(page, 'השרירים בתרגיל')
    const list = page.getByRole('region', { name: 'השרירים בתרגיל' })
    await expect(list).toBeVisible({ timeout: 75_000 })
    return list.getByRole('button', { name: /התלת-ראשי, הראש הארוך/ })
  }
  await expect(await longHead()).toContainText('גבוה')
  await page.goto('./#/settings')
  await settingsGroup(page, 'אימון')
  await splits.click()
  await expect(splits).toBeChecked()
  await expect(await longHead()).toContainText('בינוני')

  expect(errors, 'uncaught page errors').toEqual([])
})
