/**
 * Exercise page › rich cues and the setup card: a cue's "?" opens its explanation sheet with a
 * diagram (prev / next inside the sheet), and the lifter's own number ("גובה פולי · 14") is
 * edited in place and survives a reload.
 */
import { expect, test, type Locator } from '@playwright/test'
import { onboard } from './support'

const NAME = 'פרפר הפוך בפולי'

/** The tab bar is fixed over the bottom of the page; tap targets are brought to mid-screen first. */
async function tap(target: Locator) {
  await target.evaluate((el) => el.scrollIntoView({ block: 'center' }))
  await target.click()
}

test('cue sheet with a diagram, and a setup memo that persists', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)
  // Through the library, as a lifter gets there (search matches English names in the Hebrew UI).
  await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'תרגילים' }).click()
  await page.getByRole('searchbox').or(page.getByRole('textbox')).first().fill('cable reverse fly')
  await page.getByRole('link', { name: new RegExp(NAME) }).or(page.getByRole('button', { name: new RegExp(NAME) })).first().click()
  await expect(page).toHaveURL(/#\/exercises\/cable-reverse-fly/)
  await expect(page.getByRole('heading', { level: 1, name: NAME })).toBeVisible()

  // Rich cues: numbered rows, each with a 44 px "?" that names the cue it explains.
  const cues = page.getByRole('region', { name: 'דגשים' })
  const explain = cues.getByRole('button', { name: /^הסבר: / })
  await expect(explain.first()).toBeVisible()
  expect(await explain.count()).toBeGreaterThan(2)
  const first = (await explain.first().getAttribute('aria-label'))!.replace(/^הסבר: /, '')

  await tap(explain.first())
  const sheet = page.getByRole('dialog')
  await expect(sheet).toBeVisible()
  await expect(sheet.getByRole('heading', { name: first })).toBeVisible()
  await expect(sheet.getByText(/^דגש 1 מתוך \d+$/)).toBeVisible()
  // The first cue of this exercise sets the pulleys: a drawn diagram with an accessible name.
  const diagram = sheet.locator('[data-diagram]')
  await expect(diagram).toBeVisible()
  await expect(diagram).toHaveAttribute('data-diagram', 'pulley')
  await expect(diagram.getByRole('img').first()).toHaveAttribute('aria-label', /.+/)
  const box = await diagram.boundingBox()
  expect(box!.width).toBeGreaterThan(120)
  expect(box!.height).toBeGreaterThan(80)

  // Next / previous move through the cues without closing the sheet.
  const nav = sheet.getByRole('navigation', { name: 'דגשים' })
  await expect(nav.getByRole('button', { name: 'הדגש הקודם' })).toBeDisabled()
  await nav.getByRole('button', { name: 'הדגש הבא' }).click()
  await expect(sheet.getByText(/^דגש 2 מתוך \d+$/)).toBeVisible()
  await nav.getByRole('button', { name: 'הדגש הקודם' }).click()
  await expect(sheet.getByRole('heading', { name: first })).toBeVisible()

  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()

  // My numbers: "+ גובה פולי" opens a numeric field in place; Enter saves it as a chip.
  const mine = page.getByRole('group', { name: 'המספרים שלי' })
  await tap(mine.getByRole('button', { name: 'הוספת גובה פולי' }))
  const field = mine.getByRole('textbox', { name: 'גובה פולי' })
  await expect(field).toBeFocused()
  await expect(field).toHaveAttribute('inputmode', 'decimal')
  await field.fill('14')
  await field.press('Enter')
  const chip = mine.getByRole('button', { name: 'עריכת גובה פולי: 14' })
  await expect(chip).toBeVisible()
  await expect(chip).toBeFocused()
  await expect(mine.getByRole('button', { name: 'הוספת גובה פולי' })).toHaveCount(0)

  await page.reload()
  await expect(page.getByRole('group', { name: 'המספרים שלי' }).getByRole('button', { name: 'עריכת גובה פולי: 14' })).toBeVisible()
  expect(errors).toEqual([])
})
