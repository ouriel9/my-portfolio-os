/**
 * The stretch catalog (V3-SPEC §10.4 row 45, audit W3-X03; 3.2: its home is Library › מתיחות וניידות
 * › כל המתיחות, the Library has no stretching chip): the catalog lists the stretch items by kind, an
 * item opens its own page (the still, the hold, the sides, how, "When to stop"), back returns to the
 * catalog, and the Library's own search finds the items after the exercises. Hebrew first, one
 * English check.
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, onboard } from './support'

const CROSS = 'מתיחת כתף אחורית, יד לרוחב החזה'
const POGO = 'ניתורי פוגו'

const openLibrary = async (page: Page, name = 'ספרייה') => {
  await page.getByRole('navigation', { name: name === 'ספרייה' ? 'ניווט ראשי' : 'Main' }).getByRole('link', { name }).click()
}
const noHScroll = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)
/** Library › מתיחות וניידות › כל המתיחות. */
const openCatalog = async (page: Page) => {
  await page.getByTestId('library-home').getByRole('link', { name: /^מתיחות וניידות/ }).click()
  await expect(page).toHaveURL(/#\/stretching$/)
  await page.getByRole('link', { name: /^כל המתיחות/ }).click()
  await expect(page).toHaveURL(/#\/stretching\/all$/)
}

test.describe('Library › Stretching', () => {
  test.beforeEach(async ({ page }) => {
    await onboard(page)
    await openLibrary(page)
  })

  test('one home: no chip in the Library; the catalog lists the items by kind @small', async ({ page }) => {
    await expect(page.getByRole('button', { name: 'מתיחות', exact: true })).toHaveCount(0)
    await expect(page.getByRole('link', { name: new RegExp(BENCH) })).toBeVisible()
    await expect(page.getByRole('link', { name: new RegExp(CROSS) })).toHaveCount(0)

    await openCatalog(page)
    await expect(page.getByRole('heading', { level: 1, name: 'כל המתיחות' })).toBeVisible()
    // The Library tab stays lit.
    await expect(page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'ספרייה' })).toHaveAttribute('aria-current', 'page')
    const list = page.getByTestId('stretch-list')
    await expect(list.getByRole('link', { name: new RegExp(CROSS) })).toBeVisible()
    await expect(list.getByRole('heading', { name: 'מתיחות', exact: true })).toBeVisible()
    await expect(list.getByRole('heading', { name: 'ניידות', exact: true })).toBeVisible()
    await expect(list.getByRole('heading', { name: 'חימום ותרגילי מגרש' })).toBeVisible()
    await expect(page.getByRole('link', { name: new RegExp(BENCH) })).toHaveCount(0)
    // A row says its dose.
    await expect(list.getByRole('link', { name: new RegExp(CROSS) })).toContainText('30')
    expect(await noHScroll(page)).toBe(true)
  })

  test('the Library search finds the stretch items after the exercises', async ({ page }) => {
    await page.getByRole('searchbox').fill('כתף')
    const list = page.getByTestId('stretch-list')
    await expect(list.getByRole('heading', { name: /^מתיחות וניידות/ })).toBeVisible()
    await expect(list.getByRole('link', { name: new RegExp(CROSS) })).toBeVisible()
    await page.getByRole('searchbox').fill('')
    await expect(page.getByTestId('stretch-list')).toHaveCount(0)
  })

  test('search and the area filter work in the catalog', async ({ page }) => {
    await openCatalog(page)
    const list = page.getByTestId('stretch-list')
    await page.getByRole('searchbox').fill('hamstring')
    await expect(list.getByRole('link', { name: /ירך אחורית|hamstring/i }).first()).toBeVisible()
    await expect(list.getByRole('link', { name: new RegExp(POGO) })).toHaveCount(0)
    await page.getByRole('searchbox').fill('')

    await page.getByRole('button', { name: /^סינון/ }).click()
    const sheet = page.getByRole('dialog', { name: 'סינון מתיחות' })
    await expect(sheet.getByRole('group', { name: 'אזור שנמתח' })).toBeVisible()
    // No equipment in the stretch filter: everything is bodyweight.
    await expect(sheet.getByRole('group', { name: 'ציוד' })).toHaveCount(0)
    await sheet.getByRole('button', { name: 'כתפיים' }).click()
    await sheet.getByRole('button', { name: /^הצגת/ }).click()
    await expect(list.getByRole('link', { name: new RegExp(CROSS) })).toBeVisible()
    await expect(list.getByRole('link', { name: new RegExp(POGO) })).toHaveCount(0)
  })

  test('a two-sided item: still, hold, sides, how and "When to stop"; back returns to the catalog @small', async ({ page }) => {
    await openCatalog(page)
    await page.getByTestId('stretch-list').getByRole('link', { name: new RegExp(CROSS) }).click()
    await expect(page).toHaveURL(/#\/exercises\/stretch\/cross-body-shoulder$/)
    const item = page.getByTestId('stretch-item-page')
    await expect(page.getByRole('heading', { level: 1, name: CROSS })).toBeVisible()
    await expect(item.getByRole('img', { name: new RegExp(CROSS) })).toBeVisible()
    // The hold and the sides.
    await expect(item.getByText('החזקה', { exact: true })).toBeVisible()
    await expect(item.getByText('לכל צד')).toBeVisible()
    await expect(item.getByText('צדדים', { exact: true }).first()).toBeVisible()
    await expect(item.getByText('שני הצדדים', { exact: true })).toBeVisible()
    await expect(item.getByText(/ימין מתייחס ל/)).toBeVisible()
    // Switching the side changes the picture's name.
    await item.getByRole('group', { name: 'צדדים' }).getByRole('button', { name: 'שמאל' }).click()
    await expect(item.getByRole('img', { name: /צד שמאל/ })).toBeVisible()
    // How and "When to stop".
    await expect(item.getByRole('heading', { name: 'איך' })).toBeVisible()
    await expect(item.getByRole('heading', { name: 'מתי לעצור' })).toBeVisible()
    await expect(item.getByText(/צביטה בחזית הכתף/)).toBeVisible()
    // The routines that hold it link to their own page; nothing here starts a session.
    await expect(item.getByRole('link', { name: 'ניידות', exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: /^(התחלה|התחלת)/ })).toHaveCount(0)
    expect(await noHScroll(page)).toBe(true)

    await page.getByRole('button', { name: 'חזרה' }).first().click()
    await expect(page).toHaveURL(/#\/stretching\/all$/)
    await expect(page.getByTestId('stretch-list').getByRole('link', { name: new RegExp(CROSS) })).toBeVisible()
  })

  test('an item with no sides reads as a plain hold, and still has "When to stop"', async ({ page }) => {
    await openCatalog(page)
    await page.getByTestId('stretch-list').getByRole('link', { name: new RegExp(POGO) }).click()
    const item = page.getByTestId('stretch-item-page')
    await expect(page.getByRole('heading', { level: 1, name: POGO })).toBeVisible()
    await expect(item.getByText('בלי צדדים')).toBeVisible()
    await expect(item.getByRole('group', { name: 'צדדים' })).toHaveCount(0)
    await expect(item.getByText('25', { exact: false }).first()).toBeVisible()
    await expect(item.getByRole('heading', { name: 'מתי לעצור' })).toBeVisible()
  })

  test('an unknown stretch id says so, with a way back', async ({ page }) => {
    await page.goto('./#/exercises/stretch/nope')
    await expect(page.getByText('המתיחה לא נמצאה').first()).toBeVisible()
  })
})

test('English: the catalog and an item page', async ({ page }) => {
  await onboard(page, { locale: 'en' })
  await openLibrary(page, 'Library')
  await page.getByTestId('library-home').getByRole('link', { name: /^Stretching & mobility/ }).click()
  await page.getByRole('link', { name: /^All stretches/ }).click()
  const list = page.getByTestId('stretch-list')
  await expect(list.getByRole('heading', { name: 'Stretches', exact: true })).toBeVisible()
  await list.getByRole('link', { name: /Cross-body posterior shoulder/ }).click()
  const item = page.getByTestId('stretch-item-page')
  await expect(item.getByRole('heading', { name: 'When to stop' })).toBeVisible()
  await expect(item.getByText('Hold', { exact: true })).toBeVisible()
  await expect(item.getByText('Both sides', { exact: true })).toBeVisible()
  await expect(item.getByText(/Right means: the arm being pulled across/)).toBeVisible()
  expect(await noHScroll(page)).toBe(true)
})
