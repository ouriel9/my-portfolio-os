/**
 * 3.1.0: the weekly whole-body stretch (V3-SPEC §9.8, docs/v31-research/stretch-40.md): the routine
 * is listed on the Stretching screen with its length and the honest line on what to expect, it takes
 * a weekday like the other routines, and it starts in the guided runtime: the first items run by
 * themselves (60 s holds, the switch between sides, the dominant shoulder's extra round) and "finish
 * now" lands on DONE with the items held kept and saved as a stretch session of this routine.
 *
 * Everything runs on Playwright's fake clock: a 60 s hold takes no time.
 *
 * STRETCH40_SHOTS=<dir> also writes the screenshot gallery (he/en × dark/light × 360×640/412×915):
 * the list row, the routine page and two items in the runtime (the side neck stretch, the supine
 * twist).
 */
import { expect, test, type Page } from '@playwright/test'
import { clockToSec, expectNoHorizontalScroll, onboard, skipEffort, settingsGroup } from './support'

test.use({ reducedMotion: 'reduce' })

const ID = 'routine-t4-full-40'
const root = (page: Page) => page.locator('[data-stretch-state]')
const clock = (page: Page) => page.locator('[data-hero="clock"]')
const itemName = (page: Page) => page.locator('[data-exercise-block] h1')
const sideBadge = (page: Page) => page.locator('[data-side-badge]')
const row = (page: Page) => page.locator(`a[href$="#/stretching/${ID}"]`)

const clockSec = async (page: Page) => clockToSec(await clock(page).innerText())

async function inState(page: Page, kind: 'prep' | 'switch' | 'again' | 'hold' | 'done') {
  await expect(root(page)).toHaveAttribute('data-stretch-state', kind)
}

/** Steps the fake clock 1 s at a time (every auto edge fires at its own time). */
async function tick(page: Page, sec: number) {
  for (let i = 0; i < sec; i++) await page.clock.runFor(1_000)
}

/** Waits out the countdown or the hold on screen (one second past its end). */
async function waitOut(page: Page) {
  await tick(page, (await clockSec(page)) + 1)
}

/** Opens the routine and starts it; the first start asks the dominant hand (right). */
async function start(page: Page, locale: 'he' | 'en' = 'he') {
  await page.goto(`./#/stretching/${ID}`)
  await page.getByTestId('stretch-start').click()
  const hand = page.getByTestId('stretch-hand-sheet')
  await expect(hand.or(root(page)).first()).toBeVisible()
  if (await hand.isVisible()) {
    await hand.getByRole('button', { name: locale === 'he' ? 'ימין' : 'Right', exact: true }).click()
    await page.getByRole('button', { name: locale === 'he' ? 'המשך' : 'Continue' }).click()
  }
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toBeVisible()
}

/** The menu's "skip this item" (after the 4 s guard on the menu). */
async function skipItem(page: Page) {
  await page.clock.runFor(4_100)
  await page.locator('[data-utility="more"]').click()
  await page.locator('[data-stretch-menu]').getByRole('button', { name: /דילוג על הפריט|Skip this item/ }).click()
}

const stretchSessions = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<Array<{ kind?: string; routineId?: string; endedAt: number | null }>>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const get = open.result.transaction('sessions').objectStore('sessions').getAll()
          get.onsuccess = () => resolve((get.result as Array<{ kind?: string; routineId?: string; endedAt: number | null }>).filter((s) => s.kind === 'stretch'))
        }
      }),
  )

/** Today's weekday as the app sees it: the browser runs in the config's time zone, not Node's (UTC). */
const todayName = (page: Page) => page.evaluate(() => new Intl.DateTimeFormat('he-IL', { weekday: 'short' }).format(new Date()))
const todayChip = async (page: Page) => page.getByTestId('stretch-days').getByRole('checkbox', { name: await todayName(page) })

test('listed with its length and what to expect; a weekday; start → the first items run by themselves → finish now → saved', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })

  // The Stretching screen: the row says 40 min, 16 items and the honest line.
  await page.goto('./#/stretching')
  await expect(row(page)).toContainText('מתיחות לכל הגוף')
  await expect(row(page)).toContainText('40 דק׳')
  await expect(row(page)).toContainText('16 פריטים')
  await expect(row(page).getByTestId('routine-expect')).toHaveText('פעם בשבוע עדיף על כלום, אבל כנראה משפר את טווח התנועה פחות מאותו זמן שמחולק על כמה ימים.')
  await expectNoHorizontalScroll(page)

  // The routine page: the blurb, the same line, the items in order, then a weekday like any routine.
  await row(page).click()
  await expect(page.getByTestId('stretch-routine')).toBeVisible()
  await expect(page.getByTestId('stretch-routine')).toContainText('כל הגוף בסשן אחד בשבוע')
  await expect(page.getByTestId('stretch-routine').getByTestId('routine-expect')).toContainText('פעם בשבוע עדיף על כלום')
  await expect(page.getByTestId('stretch-routine').getByRole('button').first()).toContainText('מתיחת צוואר לצד')
  const chip = await todayChip(page)
  await chip.click()
  await expect(chip).toBeChecked()
  await page.goto('./#/')
  const card = page.getByTestId('train-stretch-today')
  await expect(card).toBeVisible()
  await expect(card.getByRole('button', { name: /^התחלה: מתיחות לכל הגוף/ })).toBeVisible()
  await page.goto('./#/stretching')
  await expect(row(page)).toContainText(await todayName(page))

  // Start: the guided runtime, the side neck stretch first (still and all), 60 s on the right.
  await start(page)
  await inState(page, 'prep')
  await expect(itemName(page)).toHaveText('מתיחת צוואר לצד')
  await expect(page.locator('[data-stretch-still="neck-side"]')).toBeVisible()
  await expect(page.locator('[data-stretch-still="neck-side"]')).toHaveAttribute('data-side', 'r')
  await waitOut(page)
  await inState(page, 'hold')
  await expect(sideBadge(page)).toHaveText('ימין')
  const hold = await clockSec(page)
  expect(hold).toBeGreaterThanOrEqual(58)
  expect(hold).toBeLessThanOrEqual(60)
  await waitOut(page)
  // The switch, then the left side.
  await inState(page, 'switch')
  await expect(sideBadge(page)).toHaveText('שמאל')
  await waitOut(page)
  await inState(page, 'hold')
  await expect(page.locator('[data-stretch-still="neck-side"]')).toHaveAttribute('data-side', 'l')
  await waitOut(page)

  // The overhead triceps stretch, both sides.
  await inState(page, 'prep')
  await expect(itemName(page)).toHaveText('מתיחת יד אחורית מעל הראש')
  await expect(page.locator('[data-stretch-still="overhead-triceps"]')).toBeVisible()
  for (let i = 0; i < 4; i++) await waitOut(page)

  // The cross-body shoulder: the dominant (right) side gets a second round after the left.
  await inState(page, 'prep')
  await expect(itemName(page)).toHaveText('מתיחת כתף אחורית, יד חוצה')
  const sides: string[] = []
  for (let i = 0; i < 12 && (await itemName(page).innerText()) === 'מתיחת כתף אחורית, יד חוצה'; i++) {
    if ((await root(page).getAttribute('data-stretch-state')) === 'hold') sides.push(await sideBadge(page).innerText())
    await waitOut(page)
  }
  expect(sides).toEqual(['ימין', 'שמאל', 'ימין'])
  await expect(itemName(page)).toHaveText('מתיחת כופפי שורש כף היד')

  // Finish now: the three items held are kept, the other thirteen are skipped.
  await page.clock.runFor(4_100)
  await page.locator('[data-utility="more"]').click()
  await page.locator('[data-stretch-menu]').getByRole('button', { name: /סיום עכשיו/ }).click()
  await inState(page, 'done')
  const done = page.locator('[data-stretch-done]')
  await expect(done).toHaveAttribute('data-skips', '13')
  await expect(done).toContainText('3 פריטים')
  await expect(done).toContainText('13 דולגו')
  await expectNoHorizontalScroll(page)
  await page.locator('[data-done-save]').click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/stretching$/)
  const sessions = await stretchSessions(page)
  expect(sessions).toHaveLength(1)
  expect(sessions[0].routineId).toBe(ID)
  expect(sessions[0].endedAt).not.toBeNull()
})

test('360 × 640: the PNF hamstring reads "cycle n of 3", and its "again" countdown shows the whole cue @small', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 640 })
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await start(page)
  for (let i = 0; i < 20 && !/ירך אחורית/.test(await itemName(page).innerText()); i++) await skipItem(page)
  await inState(page, 'prep')
  await expect(page.locator('[data-exercise-block]')).toContainText('מחזור 1 מתוך 3')
  await waitOut(page)
  await inState(page, 'hold')
  await waitOut(page)
  await inState(page, 'again')
  await expect(page.locator('[data-exercise-block]')).toContainText('מחזור 2 מתוך 3')
  // no room for the still above the cue: the cue stands alone, whole, inside the zone
  const zone = page.locator('[data-visual-zone="again"]')
  const cue = zone.locator('p').first()
  await expect(cue).toContainText('בגב הירך')
  const z = (await zone.boundingBox())!
  const c = (await cue.boundingBox())!
  expect(c.y).toBeGreaterThanOrEqual(z.y - 0.5)
  expect(c.y + c.height).toBeLessThanOrEqual(z.y + z.height + 0.5)
  expect(await cue.evaluate((p) => p.scrollHeight <= p.clientHeight + 1)).toBe(true)
  await expectNoHorizontalScroll(page)
})

test('English: the row and the routine page say the length and what to expect @small', async ({ page }) => {
  await onboard(page, { locale: 'en', startMode: 'focus' })
  await page.goto('./#/stretching')
  await expect(row(page)).toContainText('Full-body stretch')
  await expect(row(page)).toContainText('40 min')
  await expect(row(page).getByTestId('routine-expect')).toHaveText('Once a week beats nothing, but probably gains less range than the same time spread over several days.')
  await row(page).click()
  await expect(page.getByTestId('stretch-routine').getByTestId('routine-expect')).toBeVisible()
  await expectNoHorizontalScroll(page)
})

test('the opt-in sleeper, switched on before the Stretching screen is first opened, joins the routine in its floor part @small', async ({ page }) => {
  await onboard(page, { startMode: 'focus' })
  await page.goto('./#/settings')
  await settingsGroup(page, 'מתיחות')
  await page.getByRole('switch', { name: /סליפר/ }).click({ force: true })
  await expect(page.getByTestId('stretch-sleeper-sheet')).toBeVisible()
  await page.getByRole('button', { name: 'הפעלה' }).click()
  await expect(page.getByRole('switch', { name: /סליפר/ })).toBeChecked()
  // a fresh load, as after an update: the routines are seeded while the settings are still loading
  await page.goto('./#/stretching')
  await page.reload()
  await expect(row(page)).toContainText('41 דק׳')
  await expect(row(page)).toContainText('17 פריטים')
  await row(page).click()
  await expect(page.getByTestId('stretch-routine')).toContainText('מתיחת סליפר מותאמת')
  // the items in order: the side-lying sleeper comes right after the supine twist, at the end
  const texts = await page.getByTestId('stretch-routine').getByRole('button').allInnerTexts()
  const at = (name: string) => texts.findIndex((x) => x.includes(name))
  expect(at('מתיחת סליפר מותאמת')).toBe(at('סיבוב גו בשכיבה') + 1)
  expect(at('מתיחת סליפר מותאמת')).toBeGreaterThan(at('מתיחת כתף אחורית, יד חוצה') + 1)
})

/* ───────────────────────── The gallery (STRETCH40_SHOTS=<dir>) ───────────────────────── */

const SHOTS = process.env.STRETCH40_SHOTS
for (const locale of ['he', 'en'] as const)
  for (const scheme of ['dark', 'light'] as const)
    for (const [width, height] of [
      [360, 640],
      [412, 915],
    ] as const) {
      test(`gallery ${locale} ${scheme} ${width}x${height}`, async ({ page }) => {
        test.skip(!SHOTS, 'STRETCH40_SHOTS is not set')
        await page.setViewportSize({ width, height })
        await page.emulateMedia({ colorScheme: scheme, reducedMotion: 'reduce' })
        await page.clock.install()
        await onboard(page, { locale, startMode: 'focus' })
        const shot = (name: string) => page.screenshot({ path: `${SHOTS}/${locale}-${scheme}-${width}x${height}-${name}.png` })

        await page.goto('./#/stretching')
        await row(page).scrollIntoViewIfNeeded()
        await page.waitForTimeout(300)
        await shot('1-list')
        await row(page).click()
        await expect(page.getByTestId('stretch-routine')).toBeVisible()
        await page.waitForTimeout(400)
        await shot('2-routine')
        await page.getByTestId('stretch-days').scrollIntoViewIfNeeded()
        await page.waitForTimeout(200)
        await shot('3-routine-days')

        await start(page, locale)
        await inState(page, 'prep')
        await waitOut(page)
        await inState(page, 'hold')
        await tick(page, 3)
        await page.waitForTimeout(300)
        await shot('4-neck-hold')
        // On to the last item, the supine twist.
        for (let i = 0; i < 20; i++) {
          if (/סיבוב גו בשכיבה|Supine knee-drop twist/.test(await itemName(page).innerText())) break
          await skipItem(page)
        }
        await inState(page, 'prep')
        await waitOut(page)
        await inState(page, 'hold')
        await tick(page, 3)
        await page.waitForTimeout(300)
        await shot('5-twist-hold')
        await expectNoHorizontalScroll(page)
      })
    }
