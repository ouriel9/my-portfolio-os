/**
 * Exercise page › rich cues and the setup card: a cue's "?" opens its explanation sheet with a
 * diagram (prev / next inside the sheet), and the lifter's own number ("גובה פולי · 14") is
 * edited in place and survives a reload. The page's sections start closed: one tap opens the cues,
 * one the setup card.
 */
import { expect, test, type Locator, type Page } from '@playwright/test'
import { onboard } from './support'

const NAME = 'פרפר הפוך בפולי'

/** The tab bar is fixed over the bottom of the page; tap targets are brought to mid-screen first. */
async function tap(target: Locator) {
  await target.evaluate((el) => el.scrollIntoView({ block: 'center' }))
  await target.click()
}

/** Opens a section of the exercise page by its title. */
async function open(page: Page, name: string) {
  const b = page.getByRole('button', { name, exact: true })
  await tap(b)
  await expect(b).toHaveAttribute('aria-expanded', 'true')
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
  await open(page, 'דגשים')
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
  // Stepping onto the last cue disables "next"; focus moves to "previous", inside the sheet.
  const next = nav.getByRole('button', { name: 'הדגש הבא' })
  while (await next.isEnabled()) await next.click()
  await expect(nav.getByRole('button', { name: 'הדגש הקודם' })).toBeFocused()

  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()

  // My numbers: "+ גובה פולי" opens a numeric field in place; Enter saves it as a chip.
  await open(page, 'כיוון והתמקמות')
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

  // The pulley and the number also show in one line on the summary card at the top.
  await expect(page.getByRole('region', { name: 'סיכום' }).getByText(/פולי: .+ · שלי: 14/)).toBeVisible()

  // A custom setting needs a name that is not taken.
  await tap(mine.getByRole('button', { name: 'הוספת הגדרה אחרת' }))
  const name = mine.getByRole('textbox', { name: 'הגדרה', exact: true })
  await expect(name).toBeFocused()
  await name.fill('גובה פולי')
  await expect(mine.getByRole('alert')).toHaveText('כבר קיימת הגדרה בשם הזה')
  await expect(mine.getByRole('button', { name: 'שמירת ההגדרה' })).toBeDisabled()
  await name.fill('')
  const value = mine.getByRole('textbox', { name: 'הגדרה, ערך' })
  await value.fill('חבל')
  await value.press('Enter')
  await expect(mine.getByRole('alert')).toHaveText('יש לתת שם להגדרה')
  await expect(name).toBeFocused()
  await name.fill('ידית')
  await mine.getByRole('textbox', { name: 'ידית, ערך' }).press('Enter')
  await expect(mine.getByRole('button', { name: 'עריכת ידית: חבל' })).toBeVisible()

  // With one chip open, tapping another saves the first and opens the second.
  await tap(mine.getByRole('button', { name: 'עריכת גובה פולי: 14' }))
  await mine.getByRole('textbox', { name: 'גובה פולי' }).fill('15')
  await mine.getByRole('button', { name: 'עריכת ידית: חבל' }).click()
  await expect(mine.getByRole('textbox', { name: 'ידית' })).toBeFocused()
  await expect(mine.getByRole('button', { name: 'עריכת גובה פולי: 15' })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(mine.getByRole('button', { name: 'עריכת ידית: חבל' })).toBeFocused()

  // A saved value shows at once; the reload waits until the database has it (data-pending gone).
  await expect(mine.locator('[data-pending]')).toHaveCount(0)
  await page.reload()
  await open(page, 'כיוון והתמקמות')
  const after = page.getByRole('group', { name: 'המספרים שלי' })
  await expect(after.getByRole('button', { name: 'עריכת גובה פולי: 15' })).toBeVisible()
  await expect(after.getByRole('button', { name: 'עריכת ידית: חבל' })).toBeVisible()
  expect(errors).toEqual([])
})

test('at 200 % text the cue sheet keeps its explanation in view and the setup card stays readable', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await onboard(page)
  await page.goto('/#/exercises/cable-reverse-fly')
  await expect(page.getByRole('heading', { level: 1, name: NAME })).toBeVisible()
  await page.addStyleTag({ content: 'html{font-size:200% !important}' })

  // The 4th cue (right vs wrong): its title moves into the scrolling body, the footer is two
  // icon buttons around the counter, and together they leave most of the sheet to the text.
  await open(page, 'דגשים')
  const explain = page.getByRole('region', { name: 'דגשים' }).getByRole('button', { name: /^הסבר: / })
  const cue = (await explain.nth(3).getAttribute('aria-label'))!.replace(/^הסבר: /, '')
  await tap(explain.nth(3))
  // Still named by the cue, though the header no longer shows it.
  await expect(page.getByRole('dialog', { name: cue })).toBeVisible()
  const sheet = page.getByRole('dialog')
  const nav = sheet.getByRole('navigation', { name: 'דגשים' })
  await expect(nav.getByRole('button', { name: 'הדגש הקודם' })).toBeVisible()
  await expect(nav.getByRole('button', { name: 'הדגש הבא' })).toBeVisible()
  await expect(nav.getByText('דגש 4 מתוך 9')).toBeVisible()
  await expect(sheet.locator('[data-diagram="compare"]')).toBeAttached()
  const dialogBox = (await sheet.boundingBox())!
  const bodyBox = (await sheet.locator('.overflow-y-auto').first().boundingBox())!
  expect(bodyBox.height).toBeGreaterThan(dialogBox.height * 0.55)
  await nav.getByRole('button', { name: 'הדגש הבא' }).click()
  await expect(nav.getByText('דגש 5 מתוך 9')).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()

  // The pulley figure keeps its size; the words beside it are not squeezed into a ribbon.
  await open(page, 'כיוון והתמקמות')
  const pulley = page.locator('[data-setup-pulley]')
  const height = pulley.getByText('מעט מעל הכתף', { exact: true })
  await height.evaluate((el) => el.scrollIntoView({ block: 'center' }))
  expect((await pulley.locator('svg').boundingBox())!.width).toBeLessThanOrEqual(100)
  expect((await height.boundingBox())!.width).toBeGreaterThan(200)

  // The memo editor's key is never cut to a letter.
  const mine = page.getByRole('group', { name: 'המספרים שלי' })
  await tap(mine.getByRole('button', { name: 'הוספת גובה פולי' }))
  const label = mine.locator('label', { hasText: 'גובה פולי' })
  await expect(label).toBeVisible()
  expect(await label.evaluate((el) => el.scrollWidth <= el.clientWidth + 1)).toBe(true)
  expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBe(0)
  expect(errors).toEqual([])
})
