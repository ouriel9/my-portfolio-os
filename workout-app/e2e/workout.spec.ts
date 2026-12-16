import { expect, test } from '@playwright/test'
import {
  BENCH,
  benchSession,
  clockToSec,
  DECLINE,
  enterSet,
  exercise,
  expectNoHorizontalScroll,
  finishWorkout,
  leaveSummary,
  listRow,
  onboard,
  pad,
  pickNextWorkout,
  repsCell,
  restDock,
  skipEffort,
  startWorkout,
  tick,
  tickSet,
  typeOnPad,
  untick,
  weightCell,
} from './support'

test.describe('workout logging', () => {
  test.beforeEach(async ({ page }) => {
    await onboard(page)
  })

  test('keypad "✓ רישום" logs in one tap; a slim rest strip while typing; the log bar names its exercise @small', async ({ page }) => {
    await startWorkout(page, 'A')
    const bench = exercise(page, BENCH)
    // The log bar says which exercise the set it ticks belongs to (C3).
    const bar = page.locator('[data-log-bar]')
    await expect(bar.locator('[data-log-bar-exercise]')).toHaveText(BENCH)
    await expect(bar).toContainText('סט 1')

    await weightCell(bench, 1).click()
    const w = pad(page, BENCH, 'משקל')
    await typeOnPad(w, '60')
    // The weight field moves on; the reps field of an open set logs it (C5).
    await expect(w.getByRole('button', { name: 'רישום', exact: true })).toHaveCount(0)
    await w.getByRole('button', { name: 'הבא', exact: true }).click()
    const r = pad(page, BENCH, 'חזרות')
    await expect(bar).toBeHidden()
    await typeOnPad(r, '8')
    await r.getByRole('button', { name: 'רישום', exact: true }).click()
    await expect(r).toBeHidden()
    await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
    await expect(weightCell(bench, 1)).toHaveText('60')
    await expect(repsCell(bench, 1)).toHaveText('8')
    const dock = restDock(page)
    await expect(dock).toBeVisible()
    await expect(bar).toContainText('סט 2')

    // Typing during the rest (C2): the dock is one slim strip, and the row being typed stays
    // above the keypad.
    await weightCell(bench, 2).click()
    await expect(w).toBeVisible()
    await expect(dock.locator('[data-rest-slim]')).toBeVisible()
    expect((await dock.boundingBox())!.height).toBeLessThanOrEqual(52)
    await expect(dock.getByRole('button', { name: 'דילוג על המנוחה' })).toBeVisible()
    const cell = (await weightCell(bench, 2).boundingBox())!
    expect(cell.y + cell.height).toBeLessThanOrEqual((await w.boundingBox())!.y + 1)
    await w.getByRole('button', { name: 'סגירת המקלדת' }).click()
    await expect(dock.locator('[data-rest-slim]')).toHaveCount(0)

    // A ticked set's reps keep "Next" (an edit, not a log).
    await repsCell(bench, 1).click()
    await expect(r.getByRole('button', { name: 'רישום', exact: true })).toHaveCount(0)
    await expect(r.getByRole('button', { name: 'הבא', exact: true })).toBeVisible()
  })

  test('log 4 bench sets (typed + ghosts), rest countdown, finish → summary @small', async ({ page }) => {
    await startWorkout(page, 'A')
    const bench = exercise(page, BENCH)
    await expect(bench).toBeVisible()
    await expect(bench.getByRole('listitem')).toHaveCount(4)

    // Set 1: weight 60 and reps 8 typed on the in-app keypad (no OS keyboard).
    await weightCell(bench, 1).click()
    const weightPad = pad(page, BENCH, 'משקל')
    await expect(weightPad).toBeVisible()
    await expect(page.locator('input:focus, textarea:focus')).toHaveCount(0)
    await expectNoHorizontalScroll(page)
    await typeOnPad(weightPad, '60')
    await expect(weightCell(bench, 1)).toHaveText('60')
    await weightPad.getByRole('button', { name: 'הבא', exact: true }).click()
    const repsPad = pad(page, BENCH, 'חזרות')
    await expect(repsPad.getByText('סט 1 · חזרות')).toBeVisible()
    await typeOnPad(repsPad, '8')
    await expect(repsCell(bench, 1)).toHaveText('8')
    await repsPad.getByRole('button', { name: 'סגירת המקלדת' }).click()
    await expect(repsPad).toBeHidden()

    // Sets 2–4 show set 1's values as ghosts.
    for (const n of [2, 3, 4]) {
      await expect(weightCell(bench, n)).toHaveText('60')
      await expect(repsCell(bench, n)).toHaveText('8')
    }

    // Tick set 1 → rest timer docks with the bench rest (3:00) and counts down.
    await tickSet(page, BENCH, 1)
    const dock = restDock(page)
    await expect(dock).toBeVisible()
    const timer = dock.getByRole('timer')
    const first = clockToSec(await timer.innerText())
    expect(first).toBeGreaterThan(170)
    expect(first).toBeLessThanOrEqual(180)
    await expect.poll(async () => clockToSec(await timer.innerText()), { timeout: 5_000 }).toBeLessThan(first)
    await expect(dock.getByRole('button', { name: 'דילוג על המנוחה' })).toBeVisible()

    // Remaining sets: one tap each, committing the ghost values.
    for (const n of [2, 3, 4]) await tickSet(page, BENCH, n)
    for (const n of [1, 2, 3, 4]) {
      await expect(untick(bench, n)).toBeVisible()
      await expect(weightCell(bench, n)).toHaveText('60')
      await expect(repsCell(bench, n)).toHaveText('8')
    }
    // The next exercise is up next and the rest still runs.
    await expect(tick(exercise(page, DECLINE), 1)).toBeVisible()
    await expect(dock).toBeVisible()

    // Finish sheet previews 4 sets and 4 × 60 × 8 = 1,920 kg; summary shows the same.
    await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'סיום אימון A' })
    await expect(sheet).toBeVisible()
    await expect(listRow(sheet, 'סטים')).toContainText('4')
    await expect(listRow(sheet, 'נפח')).toContainText('1,920')
    await expect(sheet.getByText(/סטים לא סומנו ולא יישמרו/)).toBeVisible()
    // Two taps: the effort scale is in the same sheet as the preview and the guard.
    await skipEffort(page)

    await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(listRow(page, 'סטים')).toContainText('4')
    await expect(listRow(page, 'נפח')).toContainText('1,920')
    const benchRow = listRow(page, BENCH)
    await expect(benchRow).toContainText('4 סטים')
    await expect(benchRow).toContainText('60')
    await expect(benchRow).toContainText('× 8')
    // The rest timer was stopped with the workout.
    await expect(restDock(page)).toBeHidden()
    await expectNoHorizontalScroll(page)

    // No "Done": back on the summary returns to Train, where B is next in the rotation.
    await expect(page.getByRole('navigation', { name: 'ניווט ראשי' })).toBeVisible()
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
  })

  test('v3 classic: the sticky bar logs the next set in one tap; the rest dock turns green at 0 @small', async ({ page }) => {
    // AC-P13. The fake clock is installed on the next load (the beforeEach already onboarded).
    await page.clock.install()
    await page.reload()
    await startWorkout(page, 'A')
    const bench = exercise(page, BENCH)
    await enterSet(page, BENCH, 1, '60', '8')

    // The bar names the next set and its values; one tap ticks it and starts the rest.
    const bar = page.locator('[data-log-bar]')
    await expect(bar).toBeVisible()
    const log = bar.getByRole('button')
    await expect(log).toHaveAccessibleName(new RegExp(`^סט 1 · .*60.*×.*8.*, ${BENCH}, סימון כבוצע$`))
    await log.click()
    await expect(untick(bench, 1)).toHaveAttribute('aria-pressed', 'true')
    const dock = restDock(page)
    await expect(dock).toBeVisible()
    await expect(dock).not.toHaveAttribute('data-rest-over', /.*/)
    // While the rest runs the bar offers set 2, tonal; the dock's word pills adjust the rest.
    await expect(log).toHaveAccessibleName(/^סט 2 · /)
    await expect(dock.getByRole('button', { name: 'פחות 15 שנ׳' })).toBeVisible()
    await expect(dock.getByRole('button', { name: 'עוד 30 שנ׳' })).toBeVisible()
    await expectNoHorizontalScroll(page)

    // At 0 the dock turns green and counts the time since the end. The log bar right above names
    // the next set, so the dock does not repeat it ("עכשיו · סט 2" only without the bar, D61).
    const left = clockToSec(await dock.getByRole('timer').innerText())
    await page.clock.fastForward((left + 42) * 1000)
    await expect(dock).toHaveAttribute('data-rest-over', 'true')
    await expect(dock).not.toContainText('עכשיו')
    await expect(log).toBeVisible()
    const late = dock.locator('[data-rest-late]')
    await expect(late).toContainText('מאז סוף המנוחה')
    await expect(late.getByRole('timer')).toHaveText(/0:4[23]/)

    // "עוד 30 שנ׳" goes back to a 0:30 rest; the bar's next tap logs set 2.
    await dock.getByRole('button', { name: 'עוד 30 שנ׳' }).click()
    await expect(dock).not.toHaveAttribute('data-rest-over', /.*/)
    const again = clockToSec(await dock.getByRole('timer').innerText())
    expect(again).toBeGreaterThanOrEqual(29)
    expect(again).toBeLessThanOrEqual(30)
    await log.click()
    await expect(untick(bench, 2)).toHaveAttribute('aria-pressed', 'true')
    await expect(weightCell(bench, 2)).toHaveText('60')
  })

  test('reload mid-workout keeps the exact state', async ({ page }) => {
    await startWorkout(page, 'A')
    const bench = exercise(page, BENCH)
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    // Set 2: weight typed but not ticked yet.
    await weightCell(bench, 2).click()
    await typeOnPad(pad(page, BENCH, 'משקל'), '62.5')
    await expect(weightCell(bench, 2)).toHaveText('62.5')

    const elapsedBefore = clockToSec(await page.getByRole('timer', { name: 'זמן אימון' }).innerText())
    const restBefore = clockToSec(await restDock(page).getByRole('timer').innerText())

    await page.reload()

    await expect(page).toHaveURL(/#\/workout$/)
    const after = exercise(page, BENCH)
    await expect(untick(after, 1)).toHaveAttribute('aria-pressed', 'true')
    await expect(weightCell(after, 1)).toHaveText('60')
    await expect(repsCell(after, 1)).toHaveText('8')
    await expect(weightCell(after, 2)).toHaveText('62.5')
    await expect(tick(after, 2)).toHaveAttribute('aria-pressed', 'false')
    await expect(tick(after, 3)).toHaveAttribute('aria-pressed', 'false')
    // Transient UI starts closed.
    await expect(pad(page, BENCH, 'משקל')).toBeHidden()

    // The workout clock and the rest countdown carry on from absolute timestamps.
    const elapsedAfter = clockToSec(await page.getByRole('timer', { name: 'זמן אימון' }).innerText())
    expect(elapsedAfter).toBeGreaterThanOrEqual(elapsedBefore)
    const dock = restDock(page)
    await expect(dock).toBeVisible()
    const restAfter = clockToSec(await dock.getByRole('timer').innerText())
    expect(restAfter).toBeLessThanOrEqual(restBefore)
    expect(restAfter).toBeGreaterThan(restBefore - 30)

    // Train shows the running session as "resume", and resuming lands back on the same state.
    await page.getByRole('button', { name: 'חזרה למסך הראשי' }).click()
    await expect(page).toHaveURL(/#\/$/)
    await page.getByRole('button', { name: /המשך אימון A/ }).click()
    await expect(page).toHaveURL(/#\/workout$/)
    await expect(weightCell(exercise(page, BENCH), 2)).toHaveText('62.5')
  })

  test('the summary Train tab lands on Train when the workout was resumed from another tab', async ({ page }) => {
    await startWorkout(page, 'A')
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    await page.getByRole('button', { name: 'חזרה למסך הראשי' }).click()
    await expect(page).toHaveURL(/#\/$/)
    const tabs = page.getByRole('navigation', { name: 'ניווט ראשי' })
    await tabs.getByRole('link', { name: 'היסטוריה', exact: true }).click()
    await expect(page).toHaveURL(/#\/history$/)
    // Resumed from History through the workout bar: the entry under the summary is History.
    await page.getByRole('link', { name: /המשך רישום: אימון A/ }).click()
    await expect(page).toHaveURL(/#\/workout$/)
    await finishWorkout(page, 'A')
    await page.waitForTimeout(400)
    await tabs.getByRole('link', { name: 'היום', exact: true }).click()
    await expect(page).toHaveURL(/#\/$/)
  })

  test('beating a previous best shows the PR banner without blocking logging', async ({ page }) => {
    // Session 1 sets the baseline; a first-ever set is never a PR.
    await startWorkout(page, 'A')
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    await expect(page.getByText('שיא חדש', { exact: true })).toBeHidden()
    await finishWorkout(page, 'A')
    await leaveSummary(page)

    // Session 2: A again, 65 × 8 beats 60 × 8.
    await pickNextWorkout(page, 'A')
    await startWorkout(page, 'A')
    const bench = exercise(page, BENCH)
    // Last time's set shows in the PREVIOUS column and as the ghost.
    await expect(bench.getByRole('button', { name: /העתקת הערכים הקודמים/ }).first()).toContainText('60')
    await enterSet(page, BENCH, 1, '65', '8')
    await tickSet(page, BENCH, 1)

    const banner = page.getByText('שיא חדש', { exact: true })
    await expect(banner).toBeVisible()
    // The banner itself is aria-hidden (the live region below speaks for it).
    const bannerButton = page.locator('button', { hasText: 'שיא חדש' })
    await expect(bannerButton).toContainText(BENCH)
    await expect(bannerButton).toContainText('65')
    // Announced politely for screen readers.
    await expect(page.locator('[aria-live="polite"]').filter({ hasText: 'שיא אישי חדש' })).toContainText('65')

    // Not a modal: the next set can be ticked while the banner shows.
    await tickSet(page, BENCH, 2)
    // It goes away by itself.
    await expect(banner).toBeHidden({ timeout: 8_000 })

    // The summary lists the record.
    await finishWorkout(page, 'A')
    const prs = page.getByRole('region', { name: 'שיאים אישיים' }).or(page.locator('section').filter({ hasText: 'שיאים אישיים' }))
    await expect(prs.first()).toContainText(BENCH)
    await expect(prs.first()).toContainText('65')
  })
})

test.describe('workout logging — history-backed', () => {
  test('two sessions: History lists both and the bench chart has ≥ 2 points', async ({ page }) => {
    await onboard(page)
    await benchSession(page, '60', '8')
    await pickNextWorkout(page, 'A')
    await benchSession(page, '62.5', '8')

    // History: both workouts, newest first.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(page).toHaveURL(/#\/history$/)
    const sessions = page.getByRole('main').locator('a[href^="#/history/"]')
    await expect(sessions).toHaveCount(2)
    await expect(sessions.first()).toContainText('4 סטים')
    await expect(sessions.first()).toContainText('2,000')
    await expect(sessions.nth(1)).toContainText('1,920')

    // Session detail opens from the list.
    await sessions.first().click()
    await expect(page).toHaveURL(/#\/history\/[^/]+$/)
    await expect(page.getByText(BENCH).first()).toBeVisible()
    await page.goBack()

    // Exercise library → bench: the summary card shows the last session; one tap opens Progress.
    await page.getByRole('navigation', { name: 'ניווט ראשי' }).getByRole('link', { name: 'ספרייה' }).click()
    await page.getByRole('searchbox').or(page.getByRole('textbox')).first().fill('לחיצת חזה במוט')
    await page.getByRole('link', { name: new RegExp(BENCH) }).or(page.getByRole('button', { name: new RegExp(BENCH) })).first().click()
    await expect(page).toHaveURL(/#\/exercises\/barbell-bench-press/)
    const summary = page.getByRole('region', { name: 'סיכום' })
    await expect(summary).toContainText('אימון אחרון')
    await expect(summary.locator('[data-summary-sets] bdi[dir="ltr"]').first()).toHaveText('62.5 × 8')
    await expect(summary).toContainText('1RM משוער')
    await page.getByRole('button', { name: 'התקדמות', exact: true }).click()

    const chart = page.getByRole('group', { name: new RegExp(BENCH) })
    await expect(chart).toBeVisible()
    // One point per session (sr-only data table mirrors the plotted points) and a drawn line.
    await expect(page.locator('figure table tbody tr')).toHaveCount(2)
    // Line + markers: plain sessions are dots, PR sessions are red diamonds.
    await expect(chart.locator('svg path[stroke="var(--color-ink)"]')).toHaveCount(1)
    expect(await chart.locator('svg circle, svg path[fill="var(--color-pr)"]').count()).toBeGreaterThanOrEqual(2)
    await expectNoHorizontalScroll(page)

    // The old tab URLs (session detail, the PR list, trained exercises link to them) open their one
    // section, scrolled into view, the others closed.
    for (const [slug, name] of [
      ['history', 'היסטוריה'],
      ['records', 'שיאים'],
      ['progress', 'התקדמות'],
    ] as const) {
      await page.goto(`./#/exercises/barbell-bench-press/${slug}`)
      const row = page.getByRole('button', { name, exact: true })
      await expect(row).toHaveAttribute('aria-expanded', 'true')
      await expect(page.locator('[data-collapsible] > h2 > button[aria-expanded="true"]')).toHaveCount(1)
      await expect(page.getByRole('region', { name })).toBeVisible()
      await expect(row).toBeInViewport()
    }
    await expect(page.getByRole('region', { name: 'היסטוריה' })).toHaveCount(0)
  })
})
