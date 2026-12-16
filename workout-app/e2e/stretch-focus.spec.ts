/**
 * v3 phase 4 (STRETCH part 2): the guided stretching runtime in focus mode (V3-SPEC §9.4–9.6, §10.4
 * rows 35–40): a routine starts in focus mode whatever the start mode, the get-ready counts down by
 * itself, the hold counts down and ends by itself, +10 s, Pause / Resume, Skip, the countdown between
 * two holds of one side and the switch between sides, the pause when the app is hidden (no watch)
 * and the sheet on return (continue / jump to now), the done view (items, the week against the soft
 * target, felt tight) and the cool-down offer on the lifting done view.
 *
 * Everything runs on Playwright's fake clock: a 30 s hold takes no time.
 *
 * STRETCH_SHOTS=<dir> also writes the screenshot gallery (he/en × dark/light × 360/412) there.
 */
import { expect, test, type Page } from '@playwright/test'
import { clockToSec, DECLINE, expectNoHorizontalScroll, onboard, skipEffort } from './support'

test.use({ reducedMotion: 'reduce' })

const root = (page: Page) => page.locator('[data-stretch-state]')
const clock = (page: Page) => page.locator('[data-hero="clock"]')
const button = (page: Page, id: 'pause' | 'resume' | 'skip' | 'start-now' | 'start-hold' | 'end-hold') => page.locator(`[data-stretch-button="${id}"]`)
const plus10 = (page: Page) => page.locator('[data-plus10]')
const itemName = (page: Page) => page.locator('[data-exercise-block] h1')
const sideBadge = (page: Page) => page.locator('[data-side-badge]')
const progress = (page: Page) => page.getByRole('progressbar', { name: /^(התקדמות הסשן|Session progress)/ })

const clockSec = async (page: Page) => clockToSec(await clock(page).innerText())

async function inState(page: Page, kind: 'ready' | 'prep' | 'switch' | 'again' | 'hold' | 'done') {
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

const stretchSessions = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<
        Array<{
          id: string
          kind?: string
          endedAt: number | null
          afterSessionId?: string
          routineId?: string
        }>
      >((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const get = open.result.transaction('sessions').objectStore('sessions').getAll()
          get.onsuccess = () => resolve(get.result)
        }
      }),
  )

/** Opens a routine and starts it; the first start asks the dominant hand (right). */
async function startRoutine(page: Page, id: string, locale: 'he' | 'en' = 'he') {
  await page.goto(`./#/stretching/${id}`)
  await page.getByTestId('stretch-start').click()
  const hand = page.getByTestId('stretch-hand-sheet')
  await expect(hand.or(root(page)).first()).toBeVisible()
  if (await hand.isVisible()) {
    await hand
      .getByRole('button', {
        name: locale === 'he' ? 'ימין' : 'Right',
        exact: true,
      })
      .click()
    await page.getByRole('button', { name: locale === 'he' ? 'המשך' : 'Continue' }).click()
  }
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toBeVisible()
}

/** Hides / shows the page the way Android's WebView reports it on the web (visibilitychange). */
async function setHidden(page: Page, hidden: boolean) {
  await page.evaluate((h) => {
    Object.defineProperty(document, 'visibilityState', {
      configurable: true,
      get: () => (h ? 'hidden' : 'visible'),
    })
    Object.defineProperty(document, 'hidden', {
      configurable: true,
      get: () => h,
    })
    document.dispatchEvent(new Event('visibilitychange'))
  }, hidden)
}

test('a routine runs by itself: get-ready, hold, +10 s, pause and resume, skip, another round, the side switch @small', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'classic' })
  // Quick 5: the cross-body stretch twice on the dominant side, then the hip flexor on both sides.
  await startRoutine(page, 'routine-quick-5')

  // Row 35: the get-ready counts down by itself (no rest dock, no rest timer).
  await inState(page, 'prep')
  await expect(itemName(page)).toHaveText('מתיחת כתף אחורית, יד לרוחב החזה')
  await expect(sideBadge(page)).toHaveText('ימין')
  await expect(page.locator('[data-exercise-block]')).toContainText('סט 1 מתוך 2')
  await expect(button(page, 'pause')).toBeVisible()
  await expect(button(page, 'start-now')).toHaveText(/התחלה עכשיו/)
  const prep = await clockSec(page)
  expect(prep).toBeGreaterThanOrEqual(5)
  expect(prep).toBeLessThanOrEqual(10)
  await waitOut(page)

  // Row 36: the hold counts down from 0:30; +10 beside it.
  await inState(page, 'hold')
  await expect(page.locator('[data-state-label]')).toHaveText('החזקה')
  const start = await clockSec(page)
  expect(start).toBeGreaterThanOrEqual(28)
  expect(start).toBeLessThanOrEqual(30)
  await tick(page, 5)
  const before = await clockSec(page)
  await plus10(page).click()
  await expect.poll(() => clockSec(page)).toBe(before + 10)

  // Pause freezes the clock; Resume goes on from the same second.
  await button(page, 'pause').click()
  await expect(root(page)).toHaveAttribute('data-paused', 'true')
  await expect(page.locator('[data-state-label]')).toHaveText('בהשהיה')
  const frozen = await clockSec(page)
  await tick(page, 6)
  expect(await clockSec(page)).toBe(frozen)
  await button(page, 'resume').click()
  await expect(root(page)).not.toHaveAttribute('data-paused', 'true')
  await tick(page, 2)
  expect(await clockSec(page)).toBeLessThanOrEqual(frozen - 1)

  // Skip ends the hold now: the next round of the same side counts down.
  await page.clock.runFor(2_100)
  await button(page, 'skip').click()
  await inState(page, 'again')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '1')
  await expect(page.locator('[data-exercise-block]')).toContainText('סט 2 מתוך 2')
  await waitOut(page)
  await inState(page, 'hold')
  // The last hold of the item says what comes next.
  await expect(page.locator('[data-sub-line]')).toContainText('הבא: מתיחת כופפי הירך')
  await waitOut(page)

  // A new item: the get-ready, then the right side, then the switch (words only), then the left.
  await inState(page, 'prep')
  await expect(itemName(page)).toContainText('כופפי הירך')
  await waitOut(page)
  await inState(page, 'hold')
  await expect(sideBadge(page)).toHaveText('ימין')
  await expect(page.locator('[data-sub-line]')).toContainText('הבא: שמאל')
  await waitOut(page)
  await inState(page, 'switch')
  await expect(page.locator('[data-switch-words]')).toHaveText('החלפה: צד שמאל')
  await expect(sideBadge(page)).toHaveText('שמאל')
  await waitOut(page)
  await inState(page, 'hold')
  await expect(sideBadge(page)).toHaveText('שמאל')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '3')
  await expectNoHorizontalScroll(page)

  // The classic start mode still ran it here; the classic list sends a stretch session back to focus.
  await page.goto('./#/workout')
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toBeVisible()
})

test('hidden without the watch: the session pauses; back, the sheet continues from there or jumps to now', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await startRoutine(page, 'routine-quick-5')
  await inState(page, 'prep')
  await waitOut(page)
  await inState(page, 'hold')
  await tick(page, 4)

  // Hidden: paused at once; nothing moves while away.
  await setHidden(page, true)
  await expect(root(page)).toHaveAttribute('data-paused', 'true')
  const paused = await clockSec(page)
  await page.clock.runFor(90_000)
  await setHidden(page, false)

  // Row 40: continue from the item (the default), or jump.
  const sheet = page.locator('[data-resume-sheet]')
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-resume="continue"]')).toContainText('המשך מ: מתיחת כתף אחורית, יד לרוחב החזה · ימין')
  await expect(sheet.locator('[data-resume="continue"]')).toContainText('הושהה 1:30')
  await expect(sheet.locator('[data-resume="jump"]')).toContainText('מעבר למקום שבו התוכנית הייתה עכשיו')
  await sheet.locator('[data-resume="continue"]').click()
  await expect(sheet).toBeHidden()
  await expect(root(page)).not.toHaveAttribute('data-paused', 'true')
  await inState(page, 'hold')
  expect(await clockSec(page)).toBeGreaterThanOrEqual(paused - 1)
  expect(await progress(page).getAttribute('aria-valuenow')).toBe('0')

  // Again, and jump: the 90 s away run as planned (both rounds and into the next item).
  await setHidden(page, true)
  await expect(root(page)).toHaveAttribute('data-paused', 'true')
  await page.clock.runFor(90_000)
  await setHidden(page, false)
  await expect(sheet).toBeVisible()
  await sheet.locator('[data-resume="jump"]').click()
  await expect(sheet).toBeHidden()
  await expect.poll(async () => Number(await progress(page).getAttribute('aria-valuenow'))).toBeGreaterThanOrEqual(2)
  await expect(itemName(page)).toContainText('כופפי הירך')

  // Closing the sheet keeps the pause.
  await setHidden(page, true)
  await page.clock.runFor(10_000)
  await setHidden(page, false)
  await expect(sheet).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
  await expect(root(page)).toHaveAttribute('data-paused', 'true')
  await expect(button(page, 'resume')).toBeVisible()
})

test('the done view: items done and skipped, the week against 5:00, felt tight; Save lands on Stretching', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await startRoutine(page, 'routine-quick-5')
  await inState(page, 'prep')
  // Skip the last item from the menu once it comes up; let the rest run.
  for (let i = 0; i < 60; i++) {
    if ((await root(page).getAttribute('data-stretch-state')) === 'done') break
    if (/תאומים|סולאוס/.test(await itemName(page).innerText())) {
      await page.clock.runFor(4_100)
      await page.locator('[data-utility="more"]').click()
      await page
        .locator('[data-stretch-menu]')
        .getByRole('button', { name: /דילוג על הפריט/ })
        .click()
      continue
    }
    await waitOut(page)
  }
  await inState(page, 'done')
  const done = page.locator('[data-stretch-done]')
  await expect(done.getByRole('heading', { level: 1 })).toHaveText('הסשן הסתיים')
  await expect(done).toContainText('5 דקות')
  await expect(done).toContainText('3 פריטים')
  await expect(done).toContainText('אחד דולג')
  // The week: the dominant shoulder has 60 s of the 5:00 soft target.
  const week = page.locator('[data-done-week]')
  await expect(week).toContainText('השבוע')
  await expect(week.locator('[data-week-target="shoulder-post"]')).toContainText('ימין (צד דומיננטי): 1:00 מתוך 5:00')
  await expect(week.locator('[data-week-target="hip-flexors"]')).toContainText('שמאל: 0:30 מתוך 5:00')
  await expectNoHorizontalScroll(page)

  // Felt tight → saved with the session.
  const chip = page.locator('[data-felt-tight]').getByRole('checkbox', { name: /מכופפי ירך/ })
  await chip.click()
  await expect(chip).toBeChecked()
  await page.locator('[data-done-save]').click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/stretching$/)
  const sessions = (await stretchSessions(page)).filter((s) => s.kind === 'stretch')
  expect(sessions).toHaveLength(1)
  expect(sessions[0].endedAt).not.toBeNull()
  const marks = await page.evaluate(
    () =>
      new Promise<unknown>((resolve) => {
        const open = indexedDB.open('forma')
        open.onsuccess = () => {
          const get = open.result.transaction('meta').objectStore('meta').get('stretch.tight')
          get.onsuccess = () => resolve(get.result)
        }
      }),
  )
  expect(JSON.stringify(marks)).toContain('hip-flexors')
})

test('"finish now" in the menu skips every item still open, in one go, and lands on DONE with the first item kept', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await startRoutine(page, 'routine-quick-5')
  await inState(page, 'prep')
  const first = await itemName(page).innerText()
  // Let the first item run to its end (both rounds), so one item is done and two are still open.
  for (let i = 0; i < 40 && (await itemName(page).innerText()) === first; i++) await waitOut(page)
  await expect(itemName(page)).not.toHaveText(first)
  await page.clock.runFor(4_100)
  await page.locator('[data-utility="more"]').click()
  await page
    .locator('[data-stretch-menu]')
    .getByRole('button', { name: /סיום עכשיו/ })
    .click()
  await inState(page, 'done')
  const done = page.locator('[data-stretch-done]')
  // One item done (its two rounds); the other two items are skipped as a whole: 3 holds (2 + 1).
  await expect(done).toHaveAttribute('data-skips', '3')
  await expect(done).toContainText('פריט אחד')
  await expect(done).toContainText('3 דולגו')
  await expectNoHorizontalScroll(page)
})

test('after a lifting workout, DONE offers the cool-down; Start saves the workout and opens the cool-down in focus mode', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  const primary = page.locator('[data-focus-primary]')
  // Six sets, two presses each (3.0.1): start, the 3 s set guard, done, the 2 s start guard.
  for (let n = 1; n <= 6; n++) {
    await primary.click()
    await page.clock.fastForward(3_100)
    await primary.click()
    await page.clock.fastForward(2_100)
  }
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(DECLINE)
  for (let i = 0; i < 7; i++) {
    await page.clock.fastForward(4_100)
    await page.getByRole('button', { name: 'עוד', exact: true }).click()
    const menu = page.locator('[data-focus-menu]')
    await menu.getByRole('button', { name: 'דילוג על התרגיל' }).click()
    await expect(menu).toBeHidden()
  }
  await expect(page.locator('[data-done]')).toBeVisible()

  // Row 39.
  const offer = page.locator('[data-cool-down-offer]')
  await expect(offer).toBeVisible()
  await expect(offer).toContainText(/שחרור \(\d+ דק׳\)\?/)
  await expect(offer.getByRole('button', { name: 'התחלה' })).toBeVisible()
  await expect(offer.getByRole('button', { name: 'לא עכשיו' })).toBeVisible()
  await expectNoHorizontalScroll(page)
  await offer.getByRole('button', { name: 'התחלה' }).click()

  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toBeVisible()
  const all = await stretchSessions(page)
  const lifting = all.find((s) => s.kind !== 'stretch')!
  const cool = all.find((s) => s.kind === 'stretch')!
  expect(lifting.endedAt).not.toBeNull()
  expect(cool.endedAt).toBeNull()
  expect(cool.afterSessionId).toBe(lifting.id)

})

test('English: the hold reads in English, the side as a word @small', async ({ page }) => {
  await page.clock.install()
  await onboard(page, { locale: 'en', startMode: 'focus' })
  await startRoutine(page, 'routine-quick-5', 'en')
  await inState(page, 'prep')
  await expect(page.locator('[data-state-label]')).toHaveText('Get ready')
  await expect(button(page, 'start-now')).toHaveText(/Start now/)
  await page.clock.runFor(2_100)
  await button(page, 'start-now').click()
  await inState(page, 'hold')
  await expect(sideBadge(page)).toHaveText('Right')
  await expect(button(page, 'pause')).toHaveText(/Pause/)
  await expect(button(page, 'skip')).toHaveText(/Skip/)
  await expect(plus10(page)).toHaveAccessibleName('Add 10 seconds to this hold')
  await expectNoHorizontalScroll(page)
})

/* ───────────────────────── The gallery (STRETCH_SHOTS=<dir>) ───────────────────────── */

const SHOTS = process.env.STRETCH_SHOTS
for (const locale of ['he', 'en'] as const)
  for (const scheme of ['dark', 'light'] as const)
    for (const width of [360, 412] as const) {
      test(`gallery ${locale} ${scheme} ${width}`, async ({ page }) => {
        test.skip(!SHOTS, 'STRETCH_SHOTS is not set')
        const height = width === 360 ? 780 : 915
        await page.setViewportSize({ width, height })
        await page.emulateMedia({
          colorScheme: scheme,
          reducedMotion: 'reduce',
        })
        await page.clock.install()
        await onboard(page, { locale, startMode: 'focus' })
        const shot = (name: string) =>
          page.screenshot({
            path: `${SHOTS}/${locale}-${scheme}-${width}-${name}.png`,
          })
        await startRoutine(page, 'routine-t3-mobility', locale)
        await inState(page, 'prep')
        await page.waitForTimeout(300)
        await shot('1-prep-text')
        await waitOut(page)
        await inState(page, 'hold')
        await tick(page, 3)
        await shot('2-hold-text')
        await waitOut(page)
        // cross-body shoulder: get-ready with the still
        await inState(page, 'prep')
        await page.waitForTimeout(300)
        await shot('3-prep-still')
        await waitOut(page)
        await tick(page, 4)
        await shot('4-hold-still')
        await button(page, 'pause').click()
        await shot('5-paused')
        await button(page, 'resume').click()
        await waitOut(page)
        await page.waitForTimeout(200)
        await shot('6-again-or-switch')
        // Through to the hip flexor's PNF holds.
        for (let i = 0; i < 40; i++) {
          if ((await itemName(page).innerText()).match(/כופפי הירך|hip-flexor/i) && (await root(page).getAttribute('data-stretch-state')) === 'hold') break
          await waitOut(page)
        }
        await tick(page, 2)
        await shot('7-pnf-push')
        await tick(page, 5)
        await shot('8-pnf-relax')
        await waitOut(page)
        await page.waitForTimeout(200)
        await shot('9-switch')
        await setHidden(page, true)
        await page.clock.runFor(130_000)
        await setHidden(page, false)
        await expect(page.locator('[data-resume-sheet]')).toBeVisible()
        await page.waitForTimeout(400)
        await shot('10-resume-sheet')
        await page.locator('[data-resume="continue"]').click()
        await page.clock.runFor(4_100)
        await page.locator('[data-utility="more"]').click()
        await page.waitForTimeout(400)
        await shot('11-menu')
        await page
          .locator('[data-stretch-menu]')
          .getByRole('button', { name: /סיום עכשיו|Finish now/ })
          .click()
        await inState(page, 'done')
        await page.waitForTimeout(300)
        await shot('12-done')
        await page.locator('[data-felt-tight]').getByRole('checkbox').first().click()
        await page.locator('[data-stretch-done]').evaluate((el) => el.parentElement?.scrollTo(0, 9999))
        await shot('13-done-bottom')
      })
    }
