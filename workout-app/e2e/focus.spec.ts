/**
 * The v3 workout screen (V3-WORKOUT-UX §3, acceptance list §5.3 AC-P1..P17): two presses per set
 * (3.0.1, §2.5: "▶ התחלת סט 3" starts it, "✓ סט 3 בוצע" logs it and starts the rest), the rest
 * counts down in the hero, GO shows the next set's target, the set clock counts up under "בסט", the
 * logged card corrects the set just logged, undo covers logs, starts, skips, Replace and Later, and
 * DONE says what was skipped.
 *
 * Most tests run on Playwright's fake clock (`page.clock`), so a 3:00 rest takes no time. The 3 s
 * set guard, the 2 s start guard and the 4 s undo caption are fast-forwarded the same way.
 *
 * Not covered here: GO · started and the Garmin rows (AC-P16) need the watch, and the web build
 * has no live source; AC-P14's gallery is captured outside the suite.
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, clockToSec, DECLINE, exercise, expectNoHorizontalScroll, onboard, skipEffort, untick, weightCell } from './support'

test.use({ reducedMotion: 'reduce' })

type Locale = 'he' | 'en'
const S = {
  he: {
    start: 'התחלת אימון A',
    adjust: 'שינוי משקל וחזרות',
    save: 'שמירה',
    decimal: 'נקודה עשרונית',
    more: 'עוד',
    restMore: 'הוספת 30 שניות מנוחה',
    last10: 'עוד רגע',
    late: 'מאז סוף המנוחה',
    caption: 'ביטול · סט 1 נרשם',
  },
  en: {
    start: 'Start workout A',
    adjust: 'Change weight and reps',
    save: 'Save',
    decimal: 'Decimal point',
    more: 'More',
    restMore: 'Add 30 seconds to the rest',
    last10: 'Almost time',
    late: 'since the rest ended',
    caption: 'Undo · Set 1 logged',
  },
} as const

const root = (page: Page) => page.locator('[data-focus-state]')
const primary = (page: Page) => page.locator('[data-focus-primary]')
const clock = (page: Page) => page.locator('[data-hero="clock"]')
const loadHero = (page: Page) => page.locator('[data-hero="load"]')
const stateLabel = (page: Page) => page.locator('[data-state-label]')
const loggedCard = (page: Page) => page.locator('[data-logged-card]')
const loggedWeight = (page: Page) => loggedCard(page).locator('[data-logged-weight]')
const exerciseName = (page: Page) => page.locator('[data-exercise-block] h1')
/** The progress ticks: aria-valuenow is the number of sets logged in this workout. */
const progress = (page: Page) => page.getByRole('progressbar', { name: /^(התקדמות האימון|Workout progress)/ })
const undoButton = (page: Page) => page.locator('[data-utility="undo"]')

async function inState(page: Page, kind: 'go' | 'rest' | 'hold' | 'done') {
  await expect(root(page)).toHaveAttribute('data-focus-state', kind)
}

/** The set guard (§2.6): a set started less than 3 s ago is not logged by a tap from the app. */
const SET_GUARD = 3_000

/**
 * One set, 3.0.1 style (§2.5): "▶ התחלת סט" (the set starts: GO · started, "בסט"), the set guard
 * waited out, then "✓ סט בוצע" (logged; the rest starts). `wait` is the fake clock unless a test
 * runs on the real one.
 */
async function doSet(page: Page, wait: (ms: number) => Promise<void> = (ms) => page.clock.fastForward(ms)) {
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'log')
  await wait(SET_GUARD + 100)
  await expect(primary(page)).not.toHaveAttribute('data-settling', /.*/)
  await primary(page).click()
  await expect(root(page)).not.toHaveAttribute('data-started', /.*/)
}

async function loggedSets(page: Page, n: number) {
  await expect(progress(page)).toHaveAttribute('aria-valuenow', String(n))
}

async function restLeft(page: Page) {
  return clockToSec(await clock(page).innerText())
}

/** Onboards with the workout screen as the start mode and opens workout A on it (GO · intro). */
async function startFocus(page: Page, locale: Locale = 'he') {
  await onboard(page, { locale, startMode: 'focus' })
  await page.getByRole('button', { name: S[locale].start, exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await inState(page, 'go')
  if (locale === 'he') await expect(exerciseName(page)).toHaveText(BENCH)
}

/** "✎ שינוי" → the keypad sheet → `value` → save (the GO target of the set on screen). */
async function typeTarget(page: Page, value: string, locale: Locale = 'he') {
  await page.locator('[data-change]').click()
  const sheet = page.getByRole('dialog', { name: S[locale].adjust })
  await expect(sheet).toBeVisible()
  for (const ch of value) await sheet.getByRole('button', { name: ch === '.' ? S[locale].decimal : ch, exact: true }).click()
  await sheet.getByRole('button', { name: S[locale].save, exact: true }).last().click()
  await expect(sheet).toBeHidden()
}

async function setTarget(page: Page, value: string, locale: Locale = 'he') {
  await typeTarget(page, value, locale)
  await expect(loadHero(page)).toContainText(value)
}

/** Waits out the rest on the fake clock: GO. */
async function waitRest(page: Page) {
  await inState(page, 'rest')
  await page.clock.fastForward(((await restLeft(page)) + 1) * 1000)
  await inState(page, 'go')
}

/** The "⋯ עוד" sheet. The 4 s undo caption takes the whole row after a step, so it is waited out first. */
async function openMenu(page: Page, locale: Locale = 'he') {
  await page.clock.fastForward(4_100)
  await page.getByRole('button', { name: S[locale].more, exact: true }).click()
  const menu = page.locator('[data-focus-menu]')
  await expect(menu).toBeVisible()
  return menu
}

test('two presses per set on a fake clock: start, the guards, done, undo in the rest, last 10, late, next exercise @small', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  await expect(root(page)).toHaveAttribute('data-intro', 'true')
  await setTarget(page, '80')
  await expectNoHorizontalScroll(page)

  // §2.5: "▶ התחלת סט 1" starts the set: "בסט", the set clock counting up, the target, "✓ סט 1 בוצע".
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
  await expect(primary(page)).toContainText('התחלת סט 1')
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  const started = await page.evaluate(() => Date.now())

  // §2.6: a press within 3 s of the start logs nothing (the finger bouncing on the new label). The
  // button is dimmed and aria-disabled meanwhile, so the bounce is a forced click (Playwright would
  // wait for the button to be enabled).
  await expect(primary(page)).toHaveAttribute('data-settling', 'true')
  await expect(primary(page)).toHaveAttribute('aria-disabled', 'true')
  await page.clock.fastForward(1_000)
  await primary(page).click({ force: true })
  expect((await page.evaluate(() => Date.now())) - started).toBeLessThan(3_000)
  await page.clock.fastForward(100)
  await loggedSets(page, 0)

  await inState(page, 'go')
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await expect(stateLabel(page)).toHaveAttribute('data-state-label', 'set')
  await expect(stateLabel(page)).toHaveText('בסט')
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'log')
  await expect(primary(page)).toContainText('סט 1 בוצע')
  await expect(page.locator('[data-target-line]')).toContainText('80')
  await expect(loadHero(page)).toHaveCount(0)
  await page.clock.fastForward(2_000)
  await expect(clock(page)).toHaveText('0:03')
  await expect(primary(page)).not.toHaveAttribute('data-settling', /.*/)

  // "✓ סט 1 בוצע" logs set 1 and starts the rest; AC-P2: a start within 2 s of the log does nothing.
  await primary(page).click()
  await inState(page, 'rest')
  const logged = await page.evaluate(() => Date.now())
  await page.clock.fastForward(1_500)
  await primary(page).click({ force: true })
  expect((await page.evaluate(() => Date.now())) - logged).toBeLessThan(2_000)
  await page.clock.fastForward(100)
  await inState(page, 'rest')
  await loggedSets(page, 1)
  await expect(loggedCard(page)).toHaveAccessibleName('סט 1 נרשם')
  await expect(loggedWeight(page)).toContainText('80')
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
  // In the rest it is an enabled secondary that skips the rest into set 2 (C9).
  await expect(primary(page)).toContainText('דילוג על המנוחה · סט 2')
  await expect(primary(page)).toHaveAttribute('data-focus-primary', 'tonal')

  // AC-P3: a press in the rest starts set 2 at once (the rest ends); undo brings back set 1's rest where it was.
  await page.clock.fastForward(1_000)
  const before = await restLeft(page)
  const t0 = await page.evaluate(() => Date.now())
  await primary(page).click()
  await inState(page, 'go')
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await loggedSets(page, 1)
  await page.clock.fastForward(1_000)
  await undoButton(page).click()
  await loggedSets(page, 1)
  await inState(page, 'rest')
  const after = await restLeft(page)
  const t1 = await page.evaluate(() => Date.now())
  // The display shows whole seconds: the restored rest is the old one minus the time gone, ±1 s.
  expect(Math.abs(after - (before - (t1 - t0) / 1000))).toBeLessThanOrEqual(1.5)

  // AC-P5: REST · last 10 switches at 10 s.
  await page.clock.fastForward(((await restLeft(page)) - 13) * 1000)
  await expect(stateLabel(page)).toHaveAttribute('data-state-label', 'rest')
  await expect(root(page)).not.toHaveAttribute('data-last10', /.*/)
  await page.clock.fastForward(4_000)
  await expect(stateLabel(page)).toHaveAttribute('data-state-label', 'last10')
  await expect(stateLabel(page)).toHaveText(S.he.last10)
  await expect(root(page)).toHaveAttribute('data-last10', 'true')
  await expect(clock(page)).toHaveClass(/text-rest/)

  // AC-P6: GO · late 42 s after the rest's end; "עוד 30 שנ׳" goes back to a 0:30 rest.
  await page.clock.fastForward(((await restLeft(page)) + 42) * 1000)
  await inState(page, 'go')
  await expect(root(page)).toHaveAttribute('data-late', 'true')
  const late = page.locator('[data-late-line]')
  await expect(late).toContainText(/0:4[23]/)
  await expect(late).toContainText(S.he.late)
  await expectNoHorizontalScroll(page)
  await page.getByRole('button', { name: S.he.restMore }).click()
  await inState(page, 'rest')
  const rest30 = await restLeft(page)
  expect(rest30).toBeGreaterThanOrEqual(29)
  expect(rest30).toBeLessThanOrEqual(30)

  // AC-P1: rest → wait → start, done; each pair logs exactly one set. A double click on start starts
  // set 3 and logs nothing; its done logs it.
  for (const n of [2, 3, 4]) {
    await waitRest(page)
    if (n === 3) {
      await primary(page).dblclick({ force: true })
      await expect(root(page)).toHaveAttribute('data-started', 'true')
      await page.clock.fastForward(300)
      await loggedSets(page, n - 1)
      await page.clock.fastForward(SET_GUARD)
      await primary(page).click()
    } else await doSet(page)
    await loggedSets(page, n)
    await page.clock.fastForward(300)
    await loggedSets(page, n)
  }

  // AC-P8 (in part): the rest before the next exercise names the finished one and shows the next.
  await inState(page, 'rest')
  await expect(root(page)).toHaveAttribute('data-next-exercise', 'true')
  await expect(page.locator('[data-exercise-done]')).toContainText(`התרגיל הושלם · ${BENCH}`)
  await expect(page.locator('[data-station-card="next"]')).toContainText(DECLINE)
  await expect(loggedCard(page)).toContainText(BENCH)
  await expect(loggedCard(page)).toHaveAccessibleName('סט 4 נרשם')
  await expectNoHorizontalScroll(page)
})

/* 3.0.1 (§2.5): the owner's cycle, "a tap to start a set, then a tap to start the rest, then the next set". */
for (const locale of ['he', 'en'] as const)
  test(`start → done → rest → start: the set clock counts up, the rest counts down, the big button never undoes (${locale}) @small`, async ({ page }) => {
    const L =
      locale === 'he'
        ? { start1: 'התחלת סט 1', inSet: 'בסט', done1: 'סט 1 בוצע', rest: 'מנוחה', start2: 'דילוג על המנוחה · סט 2', done2: 'סט 2 בוצע', undo: 'ביטול', skip3: 'דילוג על המנוחה · סט 3' }
        : { start1: 'Start set 1', inSet: 'In set', done1: 'Set 1 done', rest: 'Rest', start2: 'Skip rest · set 2', done2: 'Set 2 done', undo: 'Undo', skip3: 'Skip rest · set 3' }
    await page.clock.install()
    await startFocus(page, locale)

    // GO: the target in the hero, "▶ התחלת סט 1" on the green button.
    await expect(loadHero(page)).toBeVisible()
    await expect(primary(page)).toHaveAttribute('data-focus-primary', 'go')
    await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
    await expect(primary(page)).toHaveText(new RegExp(`^${L.start1}`))

    // Start: "בסט" over the set clock, counting up; "✓ סט 1 בוצע".
    await primary(page).click()
    await expect(stateLabel(page)).toHaveText(L.inSet)
    await expect(clock(page)).toHaveText(/^0:0[0-2]$/)
    await page.clock.fastForward(45_000)
    await expect(clock(page)).toHaveText(/^0:4[5-7]$/)
    await expect(primary(page)).toHaveAttribute('data-primary-action', 'log')
    await expect(primary(page)).toHaveText(L.done1)
    await loggedSets(page, 0)

    // Done: set 1 is logged and the rest counts down; the button offers "דילוג על המנוחה · סט 2".
    await primary(page).click()
    await inState(page, 'rest')
    await loggedSets(page, 1)
    await expect(stateLabel(page)).toHaveText(L.rest)
    const left = await restLeft(page)
    await page.clock.fastForward(10_000)
    expect(await restLeft(page)).toBeLessThanOrEqual(left - 9)
    await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
    await expect(primary(page)).toContainText(L.start2)
    await expect(primary(page)).not.toContainText(L.undo)

    // Start in the middle of the rest: the rest ends, set 2 is under way; nothing more is logged.
    await primary(page).click()
    await inState(page, 'go')
    await expect(stateLabel(page)).toHaveText(L.inSet)
    await expect(primary(page)).toHaveText(L.done2)
    await loggedSets(page, 1)

    // The undo cell stays in the utility row (after the 4 s caption); done logs set 2.
    await page.clock.fastForward(4_100)
    await expect(undoButton(page)).toBeVisible()
    await primary(page).click()
    await inState(page, 'rest')
    await loggedSets(page, 2)
    await expect(primary(page)).toContainText(L.skip3)
  })

test('GO edit changes only the set on screen; a slip like 725 asks before anything is logged', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  await setTarget(page, '80')
  await doSet(page)
  await waitRest(page)

  // AC-P15: in GO after a rest, "✎ שינוי" → 82.5. The set just logged keeps 80; the next set logs 82.5.
  await setTarget(page, '82.5')
  await expect(loggedCard(page)).toHaveAccessibleName('סט 1 נרשם')
  await expect(loggedWeight(page)).toContainText('80')
  await expect(loggedWeight(page)).not.toContainText('82.5')
  await doSet(page)
  await loggedSets(page, 2)
  await expect(loggedCard(page)).toHaveAccessibleName('סט 2 נרשם')
  await expect(loggedWeight(page)).toContainText('82.5')
  await waitRest(page)

  // AC-P7: typing 725 opens the check; nothing is committed (or celebrated) before the choice.
  const records = await page.locator('[data-pr]').count()
  await typeTarget(page, '725')
  const check = page.locator('[data-plausibility="weight"]')
  await expect(check).toBeVisible()
  await expect(page.getByRole('dialog').filter({ has: check })).toContainText('725')
  await expect(page.locator('[data-focus-column]')).not.toContainText('725')
  await expect(page.locator('[data-pr]')).toHaveCount(records)
  await expect(page.locator('[data-plaus-suggest]')).toContainText('72.5')
  await page.locator('[data-plaus-suggest]').click()
  await expect(check).toBeHidden()
  await expect(loadHero(page)).toContainText('72.5')
  await doSet(page)
  await loggedSets(page, 3)
  await expect(loggedWeight(page)).toContainText('72.5')
  // Later sets do not carry 725.
  await waitRest(page)
  await expect(loadHero(page)).toContainText('72.5')
  await expect(page.locator('[data-focus-column]')).not.toContainText('725')
})

test('DONE with skips: amber icon, what was logged and skipped, back to the skipped sets, then save', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  await setTarget(page, '60')
  // 4 bench sets and 2 of the next exercise, start and done each (2 s apart: the start guard).
  for (let n = 1; n <= 6; n++) {
    await doSet(page)
    await loggedSets(page, n)
    await page.clock.fastForward(2_100)
  }
  await expect(exerciseName(page)).toHaveText(DECLINE)

  // Skip what is left: the rest of this exercise and the six after it.
  const skipAll = async () => {
    for (let i = 0; i < 7; i++) {
      const menu = await openMenu(page)
      await menu.getByRole('button', { name: 'דילוג על התרגיל' }).click()
      await expect(menu).toBeHidden()
    }
    await inState(page, 'done')
  }
  await skipAll()

  // AC-P10
  const done = page.locator('[data-done]')
  await expect(done).toHaveAttribute('data-skips', '26')
  await expect(done.getByRole('heading', { level: 1 })).toHaveText('האימון נגמר')
  await expect(done.locator('svg.text-skip')).toBeVisible()
  await expect(done).toContainText('6 סטים נרשמו · 26 דולגו')
  await expect(done).toContainText('סטים שדולגו לא יישמרו')
  await expectNoHorizontalScroll(page)

  // "Back to the skipped sets" undoes the skips: set 3 of the second exercise again.
  await done.getByRole('button', { name: 'חזרה לסטים שדולגו' }).click()
  await expect(done).toBeHidden()
  await expect(exerciseName(page)).toHaveText(DECLINE)
  await expect(page.locator('[data-exercise-block]')).toContainText('סט 3 מתוך 4')
  await loggedSets(page, 6)

  // Skip again and save from DONE: the effort question (finish without a rating), then the summary.
  await skipAll()
  await page.locator('[data-done-save]').click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
})

test('DONE after skips and then a log: "back to the skipped sets" opens the first skipped set (W3-A13)', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  // Skip exercise after exercise until the last one is on screen, then log it set by set: the newest step is a log.
  let name = await exerciseName(page).innerText()
  for (let i = 0; i < 12; i++) {
    const menu = await openMenu(page)
    await menu.getByRole('button', { name: 'דילוג על התרגיל' }).click()
    await expect(menu).toBeHidden()
    const next = page.locator('[data-exercise-block] h1')
    if ((await root(page).getAttribute('data-focus-state')) === 'done') break
    await expect(next).not.toHaveText(name)
    const now = await next.innerText()
    // The last exercise is the one that is not followed by another: log it rather than skip it.
    if (i >= 6) {
      name = now
      break
    }
    name = now
  }
  for (let i = 0; i < 12 && (await root(page).getAttribute('data-focus-state')) !== 'done'; i++) {
    if ((await root(page).getAttribute('data-focus-state')) === 'rest') await page.clock.fastForward(130_000)
    await doSet(page)
    await page.clock.fastForward(2_100)
  }
  await inState(page, 'done')
  const done = page.locator('[data-done]')
  await done.getByRole('button', { name: 'חזרה לסטים שדולגו' }).click()
  await expect(done).toBeHidden()
  // The first skipped set: the first exercise's first set, ready to go.
  await expect(exerciseName(page)).toHaveText(BENCH)
  await expect(page.locator('[data-exercise-block]')).toContainText('סט 1 מתוך')
  await inState(page, 'go')
})

test("DONE: the bounce of the last set's done lands on Save and does nothing; Save 2 s later asks the effort (3.0.1, §2.6)", async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  // Skip to the last exercise (seven skips), then log its sets: the last set's "✓ done" opens DONE.
  for (let i = 0; i < 7; i++) {
    const menu = await openMenu(page)
    await menu.getByRole('button', { name: 'דילוג על התרגיל' }).click()
    await expect(menu).toBeHidden()
  }
  const effort = page.getByRole('dialog', { name: 'כמה קשה היה האימון?' })
  for (let i = 0; i < 12 && (await root(page).getAttribute('data-focus-state')) !== 'done'; i++) {
    if ((await root(page).getAttribute('data-focus-state')) === 'rest') await page.clock.fastForward(130_000)
    await doSet(page)
    if ((await root(page).getAttribute('data-focus-state')) === 'done') break
    await page.clock.fastForward(2_100)
  }
  await inState(page, 'done')
  // Save sits where the big button was: the second tap of a double tap on "✓ done" lands on it.
  await page.locator('[data-done-save]').click()
  await page.clock.fastForward(300)
  await expect(effort).toBeHidden()
  await inState(page, 'done')
  await expect(page).toHaveURL(/#\/focus$/)
  // Past the 2 s guard, Save works.
  await page.clock.fastForward(2_000)
  await page.locator('[data-done-save]').click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
})

for (const locale of ['he', 'en'] as const) {
  test(`the utility row: undo on the start side, more on the end side; the 4 s caption fills the row (${locale})`, async ({ page }) => {
    await page.clock.install()
    await startFocus(page, locale)

    // AC-P11: RTL puts undo on the right and more on the left; English mirrors it.
    const row = page.locator('[data-utility-row=""]')
    const box = async (k: string) => (await row.locator(`[data-utility="${k}"]`).boundingBox())!
    const [undo, details, more] = [await box('undo'), await box('details'), await box('more')]
    if (locale === 'he') {
      expect(undo.x).toBeGreaterThan(details.x)
      expect(details.x).toBeGreaterThan(more.x)
    } else {
      expect(undo.x).toBeLessThan(details.x)
      expect(details.x).toBeLessThan(more.x)
    }
    for (const b of [undo, details, more]) {
      expect(b.height).toBeGreaterThanOrEqual(56)
      expect(b.width).toBeGreaterThanOrEqual(88)
    }

    // After a step the whole row is one undo button with the caption, untruncated, for 4 s.
    await setTarget(page, '80', locale)
    await doSet(page)
    const caption = page.locator('[data-utility-row="undo"]')
    await expect(caption).toBeVisible()
    await expect(caption).toContainText(S[locale].caption)
    const fit = await caption.evaluate((el) => {
      const btn = el.querySelector('button')!
      const text = btn.querySelector('span.truncate') as HTMLElement
      const cs = getComputedStyle(el)
      return {
        inner: el.getBoundingClientRect().width - parseFloat(cs.paddingLeft) - parseFloat(cs.paddingRight),
        button: btn.getBoundingClientRect().width,
        truncated: text.scrollWidth > text.clientWidth,
      }
    })
    expect(fit.button).toBeGreaterThanOrEqual(fit.inner - 1)
    expect(fit.truncated).toBe(false)
    await page.clock.fastForward(4_100)
    await expect(caption).toBeHidden()
    await expect(row.locator('[data-utility="more"]')).toBeVisible()
  })
}

test('Replace and Later can be undone; the replace list pins the way back', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)

  // AC-P17: replace, then undo restores the exercise.
  let menu = await openMenu(page)
  await menu.getByRole('button', { name: /^החלפת תרגיל/ }).click()
  const list = page.locator('[data-replace-sheet]')
  await expect(list).toBeVisible()
  await list.getByRole('button').first().click()
  await expect(list).toBeHidden()
  await expect(exerciseName(page)).not.toHaveText(BENCH)
  const replaced = await exerciseName(page).innerText()
  await expect(page.locator('[data-utility-row="undo"]')).toContainText('ביטול · ההחלפה')
  await undoButton(page).click()
  await expect(exerciseName(page)).toHaveText(BENCH)

  // Replace again: the list now pins "חזרה ל…" on top, and it goes back.
  menu = await openMenu(page)
  await menu.getByRole('button', { name: /^החלפת תרגיל/ }).click()
  await list.getByRole('button').first().click()
  await expect(exerciseName(page)).toHaveText(replaced)
  menu = await openMenu(page)
  await menu.getByRole('button', { name: /^החלפת תרגיל/ }).click()
  await expect(list.getByRole('button').first()).toHaveText(`חזרה ל${BENCH}`)
  await list.getByRole('button').first().click()
  await expect(exerciseName(page)).toHaveText(BENCH)

  // Later moves the exercise to the end; undo restores the order.
  menu = await openMenu(page)
  await menu.getByRole('button', { name: /^אחר כך/ }).click()
  await expect(exerciseName(page)).toHaveText(DECLINE)
  await expect(page.locator('[data-utility-row="undo"]')).toContainText('ביטול · אחר כך')
  await undoButton(page).click()
  await expect(exerciseName(page)).toHaveText(BENCH)
  menu = await openMenu(page)
  await menu.getByRole('button', { name: 'רשימת התרגילים' }).click()
  const jump = page.getByRole('dialog', { name: 'מעבר לתרגיל' })
  await expect(jump.getByRole('listitem').nth(0)).toContainText(BENCH)
  await expect(jump.getByRole('listitem').nth(1)).toContainText(DECLINE)
})

test('superset: straight to GO with the superset label, no rest, never late', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  // The superset is made in the full log (the same session).
  const menu = await openMenu(page)
  await menu.getByRole('button', { name: /יומן מלא/ }).click()
  await expect(page).toHaveURL(/#\/workout$/)
  await page.getByRole('button', { name: `עוד פעולות: ${BENCH}` }).click()
  const actions = page.getByRole('dialog', { name: BENCH })
  await actions.getByRole('button', { name: 'סופרסט עם התרגיל הבא' }).click()
  await expect(actions).toBeHidden()
  await page.getByRole('button', { name: 'מעבר למצב מיקוד' }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await inState(page, 'go')
  await setTarget(page, '60')

  // AC-P9: the log hands straight over to the partner: GO, no rest screen, no late line after 60 s.
  // Two presses here too: "✓ סט 1 בוצע" goes straight to "▶ התחלת סט 1" of the partner.
  await doSet(page)
  await loggedSets(page, 1)
  await inState(page, 'go')
  await expect(exerciseName(page)).toHaveText(DECLINE)
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
  await expect(primary(page)).toContainText('התחלת סט 1')
  await expect(root(page)).toHaveAttribute('data-superset', 'true')
  await expect(stateLabel(page)).toContainText('סופרסט · 2/2 · בלי מנוחה')
  await page.clock.fastForward(61_000)
  await inState(page, 'go')
  await expect(page.locator('[data-late-line]')).toHaveCount(0)
  await expect(clock(page)).toHaveCount(0)
})

test('reload, the full log, details and minimise keep the same workout; finish from the menu @small', async ({ page }) => {
  await startFocus(page)
  await setTarget(page, '80')
  await doSet(page, (ms) => page.waitForTimeout(ms))
  await inState(page, 'rest')
  const left = await restLeft(page)

  // Reload: the same rest (its end is absolute) and the same logged set.
  await page.reload()
  await inState(page, 'rest')
  await loggedSets(page, 1)
  await expect(loggedWeight(page)).toContainText('80')
  const leftAfter = await restLeft(page)
  expect(leftAfter).toBeLessThanOrEqual(left)
  expect(leftAfter).toBeGreaterThan(left - 30)

  // The full log shows the same set; back on the workout screen in the same rest.
  await page.getByRole('button', { name: 'עוד', exact: true }).click()
  await page.locator('[data-focus-menu]').getByRole('button', { name: /יומן מלא/ }).click()
  await expect(page).toHaveURL(/#\/workout$/)
  const bench = exercise(page, BENCH)
  await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
  await expect(weightCell(bench, 1)).toHaveText('80')
  await page.getByRole('button', { name: 'מעבר למצב מיקוד' }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await inState(page, 'rest')

  // Details and back.
  await page.locator('[data-utility="details"]').click()
  await expect(page).toHaveURL(/#\/focus\/details$/)
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await page.getByRole('button', { name: 'חזרה לאימון' }).first().click()
  await expect(page).toHaveURL(/#\/focus$/)
  await inState(page, 'rest')

  // Minimise → Train; the active-workout bar brings the workout screen back.
  await page.getByRole('button', { name: 'מזעור האימון' }).click()
  await expect(page).toHaveURL(/#\/$/)
  await page.getByRole('link', { name: /^המשך רישום/ }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await inState(page, 'rest')

  // End the workout from the menu: the finish sheet asks the effort itself; a chip saves and finishes.
  await page.getByRole('button', { name: 'עוד', exact: true }).click()
  await page.locator('[data-focus-menu]').getByRole('button', { name: 'סיום אימון' }).click()
  const finish = page.getByRole('dialog', { name: 'סיום אימון A' })
  await expect(finish).toBeVisible()
  await finish.getByRole('radiogroup', { name: 'כמה קשה היה האימון?' }).getByRole('radio', { name: /^6/ }).click()
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
  // The summary has nothing to confirm: no "Done", the tab bar is there.
  await expect(page.getByRole('button', { name: 'סיום', exact: true })).toHaveCount(0)
  await expect(page.getByRole('navigation', { name: 'ניווט ראשי' })).toBeVisible()
})

test('nothing logged: discard from the finish sheet; /focus without a workout goes to Train', async ({ page }) => {
  await startFocus(page)
  await page.getByRole('button', { name: 'עוד', exact: true }).click()
  await page.locator('[data-focus-menu]').getByRole('button', { name: 'סיום אימון' }).click()
  const finish = page.getByRole('dialog', { name: 'סיום אימון A' })
  // Nothing logged: discarding needs no confirmation (the undo toast covers it).
  await finish.getByRole('button', { name: 'מחיקת האימון', exact: true }).click()
  await expect(page).toHaveURL(/#\/$/)
  await page.goto('./#/focus')
  await expect(page).toHaveURL(/#\/$/)
})

/* ───────────────────────── AC-P12: motion ───────────────────────── */

/** Counts CSS animations from now on (animationstart bubbles from every element). */
async function countAnimations(page: Page) {
  await page.evaluate(() => {
    const w = window as unknown as { __anims: string[] }
    w.__anims = []
    document.addEventListener('animationstart', (e) => w.__anims.push((e as AnimationEvent).animationName), true)
  })
  return () => page.evaluate(() => (window as unknown as { __anims: string[] }).__anims)
}

/** A start, a log, the rest, its last 10 s, GO and the menu. */
async function motionPass(page: Page) {
  await setTarget(page, '80')
  await doSet(page)
  await inState(page, 'rest')
  await page.clock.fastForward(((await restLeft(page)) - 5) * 1000)
  await expect(root(page)).toHaveAttribute('data-last10', 'true')
  await page.clock.fastForward(8_000)
  await inState(page, 'go')
  const menu = await openMenu(page)
  await page.keyboard.press('Escape')
  await expect(menu).toBeHidden()
}

test('reduced motion: no animation runs through a log, the rest, GO and the menu', async ({ page }) => {
  await page.clock.install()
  await startFocus(page)
  const animations = await countAnimations(page)
  await motionPass(page)
  expect(await animations()).toEqual([])
})

test.describe('with motion', () => {
  test.use({ reducedMotion: 'no-preference' })

  test('the same pass animates (the counter above works) and throws nothing', async ({ page }) => {
    const errors: string[] = []
    page.on('pageerror', (e) => errors.push(String(e)))
    await page.clock.install()
    await startFocus(page)
    const animations = await countAnimations(page)
    await motionPass(page)
    expect((await animations()).length).toBeGreaterThan(0)
    expect(errors).toEqual([])
  })
})

/* ───────────────────────── AC-P4: geometry ───────────────────────── */

/** Every block of the screen: boxes that overlap, boxes cut off by the column or the viewport, the hero and button sizes. */
function layout(page: Page) {
  return page.evaluate(() => {
    const sel = [
      '[data-exercise-block]',
      '[data-exercise-done]',
      '[data-state-label]',
      '[data-station-card]',
      '[data-hero]',
      '[data-change]',
      '[data-time-bar]',
      '[data-late-line]',
      '[data-target-line]',
      '[data-rest-pills]',
      '[data-logged-card]',
      '[data-focus-primary]',
      '[data-utility-row]',
    ]
    const col = document.querySelector('[data-focus-column]')!.getBoundingClientRect()
    const boxes: { s: string; r: DOMRect; inCol: boolean }[] = []
    for (const s of sel)
      for (const el of document.querySelectorAll(s)) {
        const r = el.getBoundingClientRect()
        if (r.width > 0 && r.height > 0) boxes.push({ s, r, inCol: !!el.closest('[data-focus-column]') })
      }
    const overlaps: string[] = []
    for (let i = 0; i < boxes.length; i++)
      for (let j = i + 1; j < boxes.length; j++) {
        const a = boxes[i].r
        const b = boxes[j].r
        const h = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top)
        const w = Math.min(a.right, b.right) - Math.max(a.left, b.left)
        if (h > 1 && w > 1) overlaps.push(`${boxes[i].s} × ${boxes[j].s}`)
      }
    const clipped = boxes
      .filter(({ r, inCol }) => r.bottom > innerHeight + 0.5 || r.top < -0.5 || r.left < -0.5 || r.right > innerWidth + 0.5 || (inCol && (r.bottom > col.bottom + 0.5 || r.top < col.top - 0.5)))
      .map((b) => b.s)
    const hero = document.querySelector('[data-hero]')
    const prim = document.querySelector('[data-focus-primary]')
    const d = document.documentElement
    return {
      overlaps,
      clipped,
      heroPx: hero ? parseFloat(getComputedStyle(hero).fontSize) : 0,
      primaryH: prim ? prim.getBoundingClientRect().height : 0,
      sideways: d.scrollWidth - d.clientWidth,
    }
  })
}

async function expectLayout(page: Page, heroMin: number) {
  // The screen fits itself to the height (one shrink step per frame): wait for it to settle.
  await expect.poll(async () => (await layout(page)).overlaps, { timeout: 3_000 }).toEqual([])
  const g = await layout(page)
  expect(g.clipped).toEqual([])
  expect(g.sideways).toBeLessThanOrEqual(0)
  expect(g.heroPx).toBeGreaterThanOrEqual(heroMin)
  expect(g.primaryH).toBeGreaterThanOrEqual(176)
}

const SIZES = [
  { width: 360, height: 780, rest: 136 },
  { width: 412, height: 915, rest: 160 },
]
for (const size of SIZES)
  for (const locale of ['he', 'en'] as const)
    for (const scheme of ['dark', 'light'] as const)
      test.describe(`${size.width} × ${size.height}, ${locale}, ${scheme}`, () => {
        test.use({ viewport: { width: size.width, height: size.height }, colorScheme: scheme })

        test('hero sizes, no overlap and no sideways scroll in GO, in a set, REST, REST · last 10, GO · late and REST · next exercise', async ({ page }) => {
          await page.clock.install()
          await startFocus(page, locale)
          await setTarget(page, '80', locale)
          await expectLayout(page, 90)
          // In a set (3.0.1): the set clock under "בסט", the target line, "✓ סט 1 בוצע".
          await primary(page).click()
          await expect(root(page)).toHaveAttribute('data-started', 'true')
          await page.clock.fastForward(SET_GUARD + 100)
          await expectLayout(page, size.rest)
          await primary(page).click()
          await inState(page, 'rest')
          await expectLayout(page, size.rest)
          await page.clock.fastForward(((await restLeft(page)) - 5) * 1000)
          await expect(root(page)).toHaveAttribute('data-last10', 'true')
          await expect(stateLabel(page)).toHaveText(S[locale].last10)
          await expectLayout(page, size.rest)
          await page.clock.fastForward(50_000)
          await expect(root(page)).toHaveAttribute('data-late', 'true')
          await expect(page.locator('[data-late-line]')).toContainText(S[locale].late)
          await expectLayout(page, 90)
          // The last bench set: REST · next exercise with the station card and the old exercise's logged
          // card (the crowded screen at 360 × 780: the hero runs at 0.85 and may take the 120 px step).
          for (let n = 2; n <= 4; n++) {
            await doSet(page)
            await loggedSets(page, n)
            await page.clock.fastForward(2_100)
          }
          await inState(page, 'rest')
          await expect(root(page)).toHaveAttribute('data-next-exercise', 'true')
          await expect(page.locator('[data-station-card="next"]')).toBeVisible()
          await expectLayout(page, 100)
        })
      })

/* The logged card with no weight yet ("משקל לסט 1?" and the reps stepper) at the narrowest width:
   the load may wrap, but the stepper's + stays whole inside the card, in both languages. */
for (const locale of ['he', 'en'] as const)
  test.describe(`360 × 780 logged card without a weight (${locale})`, () => {
    test.use({ viewport: { width: 360, height: 780 } })

    test('the + of the reps stepper stays inside the card', async ({ page }) => {
      await page.clock.install()
      await startFocus(page, locale)
      await doSet(page)
      await inState(page, 'rest')
      await expect(loggedWeight(page)).toBeVisible()
      const out = await loggedCard(page).evaluate((card) => {
        const c = card.getBoundingClientRect()
        return [...card.querySelectorAll('button')]
          .map((b) => b.getBoundingClientRect())
          .filter((r) => r.left < c.left - 0.5 || r.right > c.right + 0.5 || r.width < 44)
          .map((r) => `${Math.round(r.left)}..${Math.round(r.right)} of ${Math.round(c.left)}..${Math.round(c.right)}`)
      })
      expect(out).toEqual([])
      await expectNoHorizontalScroll(page)
    })
  })
