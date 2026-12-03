/**
 * Exercise page › Technique: the text cues are there without waiting for 3D,
 * and the 3D viewer loads offline, plays/pauses and switches camera angles.
 */
import { expect, test } from '@playwright/test'
import { BENCH, onboard } from './support'

test('technique tab: cues, then a working 3D viewer (play/pause, camera angles)', async ({ page }) => {
  // Headless Chromium renders WebGL in software, so the first frame can take a while.
  test.setTimeout(150_000)
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)

  await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'תרגילים' }).click()
  // Search matches Hebrew aliases (with a geresh) and English names in the Hebrew UI.
  const search = page.getByRole('searchbox').or(page.getByRole('textbox')).first()
  const result = page.getByRole('link', { name: new RegExp(BENCH) }).or(page.getByRole('button', { name: new RegExp(BENCH) })).first()
  await search.fill('בנץ׳ פרס')
  await expect(result).toBeVisible()
  await search.fill('bench press')
  await expect(result).toBeVisible()
  await result.click()
  await expect(page).toHaveURL(/#\/exercises\/barbell-bench-press/)
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await expect(page.getByRole('group', { name: 'חלקי התרגיל' }).getByRole('button', { name: 'טכניקה' })).toHaveAttribute('aria-pressed', 'true')

  // Text first: cues and setup are readable without the 3D demo.
  await expect(page.getByRole('region', { name: 'דגשים' }).getByRole('listitem').first()).toBeVisible()
  await expect(page.getByRole('region', { name: 'הכנה' })).toBeVisible()

  // 3D: the figure loads (bundled, no network) and leaves no spinner behind.
  const viewer = page.getByRole('img', { name: new RegExp(`הדגמה בתלת־ממד: ${BENCH}`) })
  await expect(viewer).toBeVisible()
  await expect(page.getByRole('status').filter({ hasText: 'טעינת ההדגמה בתלת־ממד' })).toHaveCount(0, { timeout: 75_000 })
  await expect(page.getByText('ההדגמה בתלת־ממד לא נטענה')).toHaveCount(0)
  await expect(viewer.locator('canvas').or(page.locator('canvas')).first()).toBeVisible()

  await page.getByRole('button', { name: 'השהיה', exact: true }).click()
  await expect(page.getByRole('button', { name: 'הפעלה', exact: true })).toBeVisible()
  const angles = page.getByRole('group', { name: 'זווית צפייה' })
  await angles.getByRole('button', { name: 'מבט מהצד' }).click()
  await expect(angles.getByRole('button', { name: 'מבט מהצד' })).toHaveAttribute('aria-pressed', 'true')

  expect(errors, 'uncaught page errors').toEqual([])
})
