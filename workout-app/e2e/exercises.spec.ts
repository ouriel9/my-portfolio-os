/**
 * Exercise page: one scrolling page, a summary card, then collapsible sections that are all closed
 * on every visit. One tap opens a section (the text cues are there without waiting for 3D); the
 * demo section mounts the 3D viewer, which loads offline, plays/pauses and switches camera angles.
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, expectNoHorizontalScroll, onboard } from './support'

const header = (page: Page, name: string) => page.getByRole('button', { name, exact: true })
const openHeaders = (page: Page) => page.locator('[data-collapsible] > h2 > button[aria-expanded="true"]')

test('one page: summary card, closed sections, one tap opens; the demo section holds a working 3D viewer @small', async ({ page }) => {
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

  // No tabs. The summary card first: never logged here, with one action that logs the exercise.
  await expect(page.getByRole('group', { name: 'חלקי התרגיל' })).toHaveCount(0)
  const summary = page.getByRole('region', { name: 'סיכום' })
  await expect(summary).toContainText('עוד לא תיעדת את התרגיל')
  await expect(summary.getByRole('button', { name: /רישום התרגיל|הוספה לאימון/ })).toBeVisible()

  // Every section closed, each a 56 px+ row with a one-line summary; no history sections yet.
  const rows = page.locator('[data-collapsible] > h2 > button')
  expect(await rows.count()).toBeGreaterThan(8)
  await expect(openHeaders(page)).toHaveCount(0)
  for (const name of ['הדגמה', 'דגשים', 'הכנה וביצוע', 'טעויות נפוצות', 'השרירים בתרגיל', 'הערה אישית', 'ברירות מחדל וחלופות', 'מקורות'])
    await expect(header(page, name)).toHaveAttribute('aria-expanded', 'false')
  for (const name of ['התקדמות', 'היסטוריה', 'שיאים']) await expect(header(page, name)).toHaveCount(0)
  expect((await header(page, 'דגשים').boundingBox())!.height).toBeGreaterThanOrEqual(56)
  await expect(page.locator('canvas')).toHaveCount(0) // the viewer mounts only when its section opens
  await expectNoHorizontalScroll(page)

  // Text first: one tap opens the cues, another the steps; each is a region named by its title.
  await header(page, 'דגשים').click()
  await expect(header(page, 'דגשים')).toHaveAttribute('aria-expanded', 'true')
  await expect(page.getByRole('region', { name: 'דגשים' }).getByRole('listitem').first()).toBeVisible()
  await header(page, 'הכנה וביצוע').click()
  await expect(page.getByRole('region', { name: 'הכנה וביצוע' }).getByRole('listitem').first()).toBeVisible()
  // One tap closes.
  await header(page, 'דגשים').click()
  await expect(header(page, 'דגשים')).toHaveAttribute('aria-expanded', 'false')
  await expect(page.getByRole('region', { name: 'דגשים' })).toHaveCount(0)
  await header(page, 'הכנה וביצוע').click()

  // 3D: the figure loads (bundled, no network) and leaves no spinner behind.
  await header(page, 'הדגמה').click()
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
  await expectNoHorizontalScroll(page)

  // Nothing is remembered: back on the page, every section is closed again.
  await page.reload()
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await expect(header(page, 'הדגמה')).toHaveAttribute('aria-expanded', 'false')
  await expect(openHeaders(page)).toHaveCount(0)

  expect(errors, 'uncaught page errors').toEqual([])
})
