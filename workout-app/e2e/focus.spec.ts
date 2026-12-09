/**
 * Focus mode (spec §5): the default live-workout screen. One set at a time, one big button,
 * undo, reload-safe state, skips, finish — and the classic full log shows the same sets.
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, DECLINE, exercise, expectNoHorizontalScroll, onboard, pad, repsCell, restDock, skipEffort, tick, typeOnPad, untick, weightCell } from './support'

// The 3D backdrop renders in software GL on CI machines; the reduced-motion still keeps the page
// responsive enough for the undo chip (and covers that path).
test.use({ reducedMotion: 'reduce' })

const main = (page: Page) => page.locator('[data-focus-main]')
const phase = (page: Page) => page.locator('[data-focus-phase]')
const heading = (page: Page) => page.getByRole('heading', { level: 1 })
const dots = (page: Page, status: 'done' | 'current' | 'open' | 'skipped') => page.locator(`[data-dot="${status}"]`)

/** One tap of the big button, then the phase it leads to (no settle wait: taps during a write queue). */
async function tapTo(page: Page, next: 'working' | 'rest' | 'done') {
  await main(page).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', next)
  // The 350 ms double-tap window.
  await page.waitForTimeout(360)
}

async function openMenu(page: Page) {
  await page.getByRole('button', { name: 'אפשרויות אימון' }).click()
  const sheet = page.getByRole('dialog', { name: 'אימון' })
  await expect(sheet).toBeVisible()
  return sheet
}

async function startFocus(page: Page) {
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'ready')
  await expect(heading(page)).toHaveText(BENCH)
}

test('focus mode: log, correct, undo, reload, skip, finish @small', async ({ page }) => {
  await startFocus(page)
  await expect(page.getByText('סט 1 מתוך 4')).toBeVisible()
  // A fresh install has no load for the bench yet.
  await expect(page.getByText('הגדרת משקל')).toBeVisible()
  await expectNoHorizontalScroll(page)

  // Tap → working (the set timer runs).
  await main(page).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'working')
  await expect(main(page)).toHaveAccessibleName('סיום סט')

  // Tap → no weight known: the weight prompt, then the set is logged and the rest starts.
  await page.waitForTimeout(400)
  await main(page).click()
  const prompt = page.getByRole('dialog', { name: 'משקל לסט הזה' })
  await expect(prompt).toBeVisible()
  for (const ch of '60') await prompt.getByRole('button', { name: ch, exact: true }).click()
  await prompt.getByRole('button', { name: 'שמירה וסיום הסט', exact: true }).click()
  await expect(prompt).toBeHidden()
  // The press that opened the prompt started the 350 ms double-tap window: let it pass, so the
  // tap after the quick-entry correction below is a tap, not the second half of a double tap.
  await page.waitForTimeout(360)
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
  await expect(page.getByRole('timer', { name: 'זמן מנוחה שנותר' })).toBeVisible()
  await expect(page.getByRole('button', { name: 'ביטול: סט 1 נרשם' })).toBeVisible()
  await expect(main(page)).toHaveAccessibleName(/^התחלת סט 2/)
  await expectNoHorizontalScroll(page)

  // Rest quick entry: one rep more on the set just logged.
  const reps = page.getByRole('spinbutton', { name: 'חזרות' })
  const before = Number(await reps.getAttribute('aria-valuenow'))
  await page.getByRole('button', { name: 'הוספה חזרות' }).click()
  await expect(reps).toHaveAttribute('aria-valuenow', String(before + 1))
  await expect(page.getByRole('spinbutton', { name: 'משקל' })).toHaveAttribute('aria-valuenow', '60')

  // Tap right after the correction (its write may still be in flight) → set 2 working; undo →
  // back in the rest after set 1, with the corrected reps.
  await main(page).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'working')
  await expect(page.getByText('סט 2 מתוך 4')).toBeVisible()
  await page.getByRole('button', { name: 'ביטול: סט 2 התחיל' }).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
  await expect(reps).toHaveAttribute('aria-valuenow', String(before + 1))

  // Reload: the same state (rest after set 1, the countdown keeps its absolute end).
  const left = await page.getByRole('timer', { name: 'זמן מנוחה שנותר' }).innerText()
  await page.reload()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
  await expect(heading(page)).toHaveText(BENCH)
  await expect(page.getByRole('spinbutton', { name: 'חזרות' })).toHaveAttribute('aria-valuenow', String(before + 1))
  await expect(main(page)).toHaveAccessibleName(/^התחלת סט 2/)
  const leftAfter = await page.getByRole('timer', { name: 'זמן מנוחה שנותר' }).innerText()
  const sec = (s: string) => s.replace(/[^\d:]/g, '').split(':').reduce((a, p) => a * 60 + Number(p), 0)
  expect(sec(leftAfter)).toBeLessThanOrEqual(sec(left))
  expect(sec(leftAfter)).toBeGreaterThan(sec(left) - 30)

  // The classic full log shows the same logged set.
  let sheet = await openMenu(page)
  await sheet.getByRole('button', { name: /יומן מלא/ }).click()
  await expect(page).toHaveURL(/#\/workout$/)
  const bench = exercise(page, BENCH)
  await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
  await expect(weightCell(bench, 1)).toHaveText('60')
  await expect(repsCell(bench, 1)).toHaveText(String(before + 1))
  await page.getByRole('button', { name: 'מעבר למצב מיקוד' }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')

  // Sets 2 and 3 with taps (start, finish each): the dots and the progress line follow.
  await tapTo(page, 'working')
  await tapTo(page, 'rest')
  await expect(page.getByRole('button', { name: 'ביטול: סט 2 נרשם' })).toBeVisible()
  await tapTo(page, 'working')
  await tapTo(page, 'rest')
  await expect(page.getByText('סט 4 מתוך 4')).toBeVisible()
  await expect(dots(page, 'done')).toHaveCount(3)
  await expect(dots(page, 'current')).toHaveCount(1)
  await expect(page.getByText('תרגיל 1/8 · 3/32 סטים')).toBeVisible()

  // Focus mode and the full log are one screen: after the round trip, minimise leaves the
  // workout (Train), and the active-workout bar brings focus mode back.
  await page.getByRole('button', { name: 'מזעור האימון' }).click()
  await expect(page).toHaveURL(/#\/$/)
  await page.getByRole('link', { name: /^המשך רישום/ }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')

  // Skip the rest of the bench: the next exercise is up (undoable).
  sheet = await openMenu(page)
  await sheet.getByRole('button', { name: 'דילוג על התרגיל' }).click()
  await expect(heading(page)).toHaveText(DECLINE)
  await expect(page.getByText('תרגיל 2/8', { exact: false })).toBeVisible()
  await expect(page.getByRole('button', { name: `ביטול: דילוג על ${BENCH}` })).toBeVisible()

  // End the workout from the menu: the finish sheet, then the summary.
  sheet = await openMenu(page)
  await sheet.getByRole('button', { name: 'סיום אימון' }).click()
  const finish = page.getByRole('dialog', { name: 'סיום אימון A' })
  await expect(finish).toBeVisible()
  await finish.getByRole('button', { name: 'סיום אימון', exact: true }).click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
})

test('focus mode follows the full log: a corrected set, a jump in the rest, an unticked set', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 })
  await startFocus(page)
  // A name on two lines keeps the full display size.
  await expect(heading(page)).toHaveCSS('font-size', '32px')

  // Log set 1 at 60 kg (the weight prompt), then the rest.
  await tapTo(page, 'working')
  await main(page).click()
  const prompt = page.getByRole('dialog', { name: 'משקל לסט הזה' })
  for (const ch of '60') await prompt.getByRole('button', { name: ch, exact: true }).click()
  await prompt.getByRole('button', { name: 'שמירה וסיום הסט', exact: true }).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
  const reps = page.getByRole('spinbutton', { name: 'חזרות' })
  const corrected = Number(await reps.getAttribute('aria-valuenow')) === 4 ? 3 : 4

  // The full log corrects the reps: the quick entry follows, and its next press starts there.
  let sheet = await openMenu(page)
  await sheet.getByRole('button', { name: /יומן מלא/ }).click()
  await expect(page).toHaveURL(/#\/workout$/)
  const bench = exercise(page, BENCH)
  await repsCell(bench, 1).click()
  const keypad = pad(page, BENCH, 'חזרות')
  await typeOnPad(keypad, String(corrected))
  await expect(repsCell(bench, 1)).toHaveText(String(corrected))
  await keypad.getByRole('button', { name: 'סגירת המקלדת' }).click()
  await page.getByRole('button', { name: 'מעבר למצב מיקוד' }).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
  await expect(reps).toHaveAttribute('aria-valuenow', String(corrected))
  await page.getByRole('button', { name: 'הוספה חזרות' }).click()
  await expect(reps).toHaveAttribute('aria-valuenow', String(corrected + 1))

  // A jump during the rest: the rest timer names the exercise that is up now.
  sheet = await openMenu(page)
  await sheet.getByRole('button', { name: 'רשימת התרגילים' }).click()
  await page.getByRole('dialog', { name: 'מעבר לתרגיל' }).getByRole('button', { name: new RegExp(DECLINE) }).click()
  await expect(heading(page)).toHaveText(DECLINE)
  sheet = await openMenu(page)
  await sheet.getByRole('button', { name: /יומן מלא/ }).click()
  await expect(restDock(page)).toContainText(DECLINE)
  await expect(repsCell(bench, 1)).toHaveText(String(corrected + 1))

  // The full log unticks set 1: focus mode waits on set 1 again, with nothing logged.
  await untick(bench, 1).click()
  await expect(tick(bench, 1)).toBeVisible()
  await page.getByRole('button', { name: 'מעבר למצב מיקוד' }).click()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'ready')
  await expect(heading(page)).toHaveText(BENCH)
  await expect(page.getByText('סט 1 מתוך 4')).toBeVisible()
  await expect(page.getByText('תרגיל 1/8 · 0/32 סטים')).toBeVisible()
  await expect(dots(page, 'done')).toHaveCount(0)
})

test('focus mode: details, double taps and no active workout', async ({ page }) => {
  await startFocus(page)

  // Rapid double tap: one transition only.
  await main(page).dblclick()
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'working')

  // Details: back returns to the same set.
  await page.getByRole('button', { name: 'פתיחת פרטי התרגיל' }).click()
  await expect(page).toHaveURL(/#\/focus\/details$/)
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'סטים' })).toBeVisible()
  await page.getByRole('button', { name: 'חזרה לאימון' }).first().click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(phase(page)).toHaveAttribute('data-focus-phase', 'working')

  // Discard from the finish sheet → Train; /focus without a workout goes back to Train.
  const sheet = await openMenu(page)
  await sheet.getByRole('button', { name: 'סיום אימון' }).click()
  const finish = page.getByRole('dialog', { name: 'סיום אימון A' })
  // Nothing logged: discarding needs no confirmation (the undo toast covers it).
  await finish.getByRole('button', { name: 'מחיקת האימון', exact: true }).click()
  await expect(page).toHaveURL(/#\/$/)
  await page.goto('./#/focus')
  await expect(page).toHaveURL(/#\/$/)
})

test.describe('with motion', () => {
  // One short pass with the animated 3D backdrop (the rest of the file runs reduced motion).
  test.use({ reducedMotion: 'no-preference' })

  test('focus mode: the animated backdrop never takes the big button', async ({ page }) => {
    const errors: string[] = []
    page.on('pageerror', (e) => errors.push(String(e)))
    await startFocus(page)
    await tapTo(page, 'working')
    await main(page).click()
    const prompt = page.getByRole('dialog', { name: 'משקל לסט הזה' })
    for (const ch of '40') await prompt.getByRole('button', { name: ch, exact: true }).click()
    await prompt.getByRole('button', { name: 'שמירה וסיום הסט', exact: true }).click()
    await expect(phase(page)).toHaveAttribute('data-focus-phase', 'rest')
    await expect(main(page)).toHaveAccessibleName(/^התחלת סט 2/)
    expect(errors).toEqual([])
  })
})
