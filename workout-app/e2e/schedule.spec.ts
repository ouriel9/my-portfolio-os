/**
 * Fixed training days (spec §4): the weekly plan (3.2: Library › Weekly plan, where the active
 * program's days live) → Today's week strip, today's workout, a rest day with the next workout,
 * the missed-workout prompt. Another program keeps its own days section in its editor.
 * The clock is fixed (page.clock) so weekdays are deterministic: Tuesday 8 December 2026 is a
 * rest day of the default A/B preset (Sun A · Mon B · Wed A · Thu B).
 */
import { expect, test, type Page } from '@playwright/test'
import { expectNoHorizontalScroll, onboard } from './support'

// Asia/Jerusalem (the suite's timezone) is UTC+2 in December.
const TUE = new Date('2026-12-08T10:00:00+02:00')
const THU = new Date('2026-12-10T10:00:00+02:00')
const FRI = new Date('2026-12-11T10:00:00+02:00')

/** Library › Weekly plan: the active program's days, rotation or fixed, the reminder. */
async function openPlan(page: Page) {
  await page.getByRole('navigation').getByRole('link', { name: /^(ספרייה|Library)$/ }).click()
  await page.getByRole('link', { name: /^(לוח שבועי|Weekly plan)/ }).click()
  await expect(page).toHaveURL(/#\/schedule$/)
}

/** Library › My program: the active program's editor. */
async function openActiveProgram(page: Page) {
  await page.getByRole('navigation').getByRole('link', { name: /^(ספרייה|Library)$/ }).click()
  await page.getByRole('link', { name: /^(התוכנית שלי|My program)/ }).click()
  await expect(page).toHaveURL(/#\/programs\/[^/]+$/)
}

/** The plan's day rows, in the week's order ("יום ראשון, 6 בדצמ׳: אימון A"). */
const dayRows = (page: Page) => page.getByTestId('week-plan').getByRole('button')
const dayRow = (page: Page, day: string, what: string) => page.getByTestId('week-plan').getByRole('button', { name: new RegExp(`^${day}.*: ${what}$`) })

/** The weekly plan of a day gets a strength workout (the day sheet, "Every <day>"). */
async function planWorkout(page: Page, day: string, workout: string) {
  await page.getByTestId('week-plan').getByRole('button', { name: new RegExp(`^${day}`) }).click()
  const sheet = page.getByRole('dialog').first()
  await sheet.getByRole('button', { name: /^(הוספה|Add)$/ }).click()
  await sheet.getByRole('button', { name: new RegExp(workout) }).click()
  await expect(sheet.getByRole('button', { name: /^(הוספה|Add)$/ })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(sheet).toBeHidden()
}

async function backToTrain(page: Page) {
  await page.goto('./#/')
  await expect(page.getByRole('main')).toBeVisible()
}

const chips = (page: Page) => page.getByRole('main').getByRole('button', { name: /^(יום \S+|\w+day): / })
const SUN_FIRST = ['יום ראשון', 'יום שני', 'יום שלישי', 'יום רביעי', 'יום חמישי', 'יום שישי', 'יום שבת']

test.describe('fixed training days', () => {
  test('set days in the weekly plan → week strip, rest day with the next workout, training day, missed prompt @small', async ({ page }) => {
    await page.clock.setFixedTime(TUE)
    await onboard(page)
    // Rotation (the default) is unchanged: workout A first.
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()

    await openPlan(page)
    await expect(page.getByRole('button', { name: 'סבב', exact: true })).toHaveAttribute('aria-pressed', 'true')
    await page.getByRole('button', { name: 'ימים קבועים', exact: true }).click()
    // Sunday first in Hebrew; the A/B default is 4 days.
    await expect(dayRows(page)).toHaveCount(7)
    for (const [i, day] of SUN_FIRST.entries()) await expect(dayRows(page).nth(i)).toHaveAccessibleName(new RegExp(`^${day}`))
    await expect(dayRow(page, 'יום ראשון', 'אימון A')).toBeVisible()
    await expect(dayRow(page, 'יום שני', 'אימון B')).toBeVisible()
    await expect(dayRow(page, 'יום שלישי', 'מנוחה')).toBeVisible()
    await expectNoHorizontalScroll(page)

    // Train on a rest day: what is next, and the week as planned.
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'יום מנוחה' })).toBeVisible()
    await expect(page.getByText('הבא: A מחר')).toBeVisible()
    await expect(page.getByRole('group', { name: /^היום, יום שלישי.*: מנוחה$/ })).toBeVisible()
    await expect(page.locator('li[aria-current="date"]')).toHaveAttribute('data-state', 'rest')
    await expect(page.getByRole('group', { name: /^יום רביעי.*: אימון A, מתוכנן$/ })).toBeVisible()
    // Days before the plan existed are not "missed", and nothing nags about Monday.
    await expect(page.getByRole('group', { name: /^יום שני.*: אימון B, מתוכנן$/ })).toBeVisible()
    await expect(page.getByRole('heading', { name: 'האימון של אתמול עוד מחכה' })).toBeHidden()
    // The week's count starts on the day the plan began (today): Wednesday A and Thursday B.
    await expect(page.getByText('השבוע בוצעו 0 מתוך 2 אימונים מתוכננים')).toHaveCount(1)
    await expect(page.getByRole('button', { name: 'להתאמן בכל זאת' })).toBeVisible()
    await expectNoHorizontalScroll(page)

    // Tuesday = B: today's workout becomes the hero.
    await openPlan(page)
    await planWorkout(page, 'יום שלישי', 'אימון B')
    await expect(dayRow(page, 'יום שלישי', 'אימון B')).toBeVisible()
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
    await expect(page.getByRole('button', { name: 'התחלת אימון B', exact: true })).toBeVisible()
    await expect(page.locator('li[aria-current="date"]')).toHaveAttribute('data-state', 'today')
    // Tuesday B joins the count (Sunday and Monday, before the plan began, still do not).
    await expect(page.getByText('השבוע בוצעו 0 מתוך 3 אימונים מתוכננים')).toHaveCount(1)

    // Thursday: Wednesday's A was missed → a gentle prompt to do it today instead of B.
    await page.clock.setFixedTime(THU)
    await page.reload()
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
    const prompt = page.getByRole('region', { name: 'האימון של אתמול עוד מחכה' })
    await expect(prompt).toContainText('אפשר להשלים את אימון A היום, במקום אימון B.')
    await expect(page.getByRole('group', { name: /^יום רביעי.*: אימון A, לא בוצע$/ })).toBeVisible()
    await prompt.getByRole('button', { name: 'השלמת אימון A' }).click()
    await expect(prompt).toBeHidden()
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(page.getByText('השלמה של אתמול, במקום אימון B')).toBeVisible()
    await expect(page.getByRole('button', { name: 'התחלת אימון A', exact: true })).toBeVisible()

    // Friday (rest): Thursday's B is waiting; "Train anyway" starts the next planned workout (Sunday A).
    await page.clock.setFixedTime(FRI)
    await page.reload()
    await expect(page.getByRole('heading', { level: 1, name: 'יום מנוחה' })).toBeVisible()
    await expect(page.getByText('הבא: A ביום ראשון')).toBeVisible()
    await expect(page.getByRole('region', { name: 'האימון של אתמול עוד מחכה' })).toContainText('אפשר להשלים את אימון B היום.')
    await page.getByRole('region', { name: 'האימון של אתמול עוד מחכה' }).getByRole('button', { name: 'סגירה' }).click()
    await expect(page.getByRole('region', { name: 'האימון של אתמול עוד מחכה' })).toBeHidden()
    await page.getByRole('button', { name: 'להתאמן בכל זאת' }).click()
    await expect(page).toHaveURL(/#\/workout$/)
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
  })

  test('English: Monday-first chips, quick fill with undo, reminder time, back to rotation', async ({ page }) => {
    await page.clock.setFixedTime(TUE)
    await onboard(page, { locale: 'en' })
    await openPlan(page)
    await page.getByRole('button', { name: 'Fixed days', exact: true }).click()
    // Monday first in English (the week starts by language until a day is picked): Mon A · Tue B · Thu A · Fri B.
    await expect(dayRows(page).first()).toHaveAccessibleName(/^Monday.*: Workout A$/)
    await expect(dayRows(page).last()).toHaveAccessibleName(/^Sunday.*: Rest$/)
    await expect(dayRow(page, 'Tuesday', 'Workout B')).toBeVisible()

    // Quick fill: 3 days → Mon A · Wed B · Fri A; Undo brings the 4 days back.
    await page.getByRole('button', { name: 'Quick fill' }).click()
    const fill = page.getByRole('dialog', { name: 'Quick fill' })
    await fill.getByRole('button', { name: /^3 days a week/ }).click()
    await expect(dayRow(page, 'Wednesday', 'Workout B')).toBeVisible()
    await expect(dayRow(page, 'Tuesday', 'Rest')).toBeVisible()
    await page.getByRole('button', { name: 'Undo' }).click()
    await expect(dayRow(page, 'Tuesday', 'Workout B')).toBeVisible()

    // Reminder: a time per program (it fires in the Android app only).
    await page.getByText('Reminders on training days').click()
    await expect(page.getByText('Reminders work in the Android app.')).toBeVisible()
    const time = page.getByLabel('Reminder time')
    await expect(time).toHaveValue('18:00')
    await time.fill('07:30')
    // Saved: the plan opened again reads it back from the program (no reload while it saves).
    await backToTrain(page)
    await openPlan(page)
    await expect(page.getByLabel('Reminder time')).toHaveValue('07:30')
    await expectNoHorizontalScroll(page)

    // Train: Tuesday is B.
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'Workout B' })).toBeVisible()
    await expect(page.getByRole('button', { name: 'Start workout B', exact: true })).toBeVisible()
    await expect(page.getByRole('group', { name: /^Today, Tuesday.*: Workout B$/ })).toBeVisible()

    // Back to the rotation: Today is the v1 screen again (next in rotation: A).
    await openPlan(page)
    await page.getByRole('button', { name: 'Rotation', exact: true }).click()
    await expect(dayRow(page, 'Monday', 'Nothing planned')).toBeVisible()
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'Workout A' })).toBeVisible()
    await expect(page.getByRole('heading', { name: 'This week' })).toBeVisible()
  })

  test('the week starts by language until a day is picked in Settings; the picked day wins in every language', async ({ page }) => {
    await page.clock.setFixedTime(TUE)
    await onboard(page)
    // Stored Sunday-first: Sun A · Mon B · Wed A · Thu B. Hebrew shows Sunday first.
    await openPlan(page)
    await page.getByRole('button', { name: 'ימים קבועים', exact: true }).click()
    await expect(dayRows(page).first()).toHaveAccessibleName(/^יום ראשון.*: אימון A$/)
    const stripFirst = () => page.getByRole('main').locator('li[data-state]').first().getByRole('group')

    // Settings › General: "by language" (Sunday in Hebrew, Monday in English) until a day is picked.
    await page.goto('./#/settings/general')
    const row = page.getByRole('button', { name: /^השבוע מתחיל ביום/ })
    await expect(row).toContainText('לפי השפה')
    await row.click()
    const sheet = page.getByRole('dialog', { name: 'השבוע מתחיל ביום' })
    await expect(sheet.getByRole('button', { name: /^לפי השפה/ })).toHaveAttribute('aria-pressed', 'true')
    await expect(sheet.getByRole('button', { name: /^לפי השפה/ })).toContainText('ראשון בעברית, שני באנגלית')
    await expectNoHorizontalScroll(page)
    await sheet.getByRole('button', { name: 'שני', exact: true }).click()
    await expect(sheet).toBeHidden()
    await expect(row).toContainText('שני')

    // Monday picked: Today's strip and the plan start on Monday, in Hebrew too.
    await backToTrain(page)
    await expect(stripFirst()).toHaveAccessibleName(/^יום שני/)
    await openPlan(page)
    await expect(dayRows(page).first()).toHaveAccessibleName(/^יום שני.*: אימון B$/)

    // English keeps the picked day; Sunday picked there wins over the English default.
    await page.goto('./#/settings/general')
    await page.getByRole('button', { name: /^שפה/ }).click()
    const lang = page.getByRole('dialog', { name: 'שפה' })
    await lang.getByRole('button', { name: 'English' }).click()
    await expect(page.getByRole('heading', { level: 1, name: 'General' })).toBeVisible()
    if (await lang.isVisible()) await page.keyboard.press('Escape')
    const enRow = page.getByRole('button', { name: /^Week starts on/ })
    await expect(enRow).toContainText('Monday')
    await enRow.click()
    const enSheet = page.getByRole('dialog', { name: 'Week starts on' })
    await enSheet.getByRole('button', { name: 'Sunday', exact: true }).click()
    await expect(enSheet).toBeHidden()
    await expect(enRow).toContainText('Sunday')
    await backToTrain(page)
    await expect(stripFirst()).toHaveAccessibleName(/^Sunday/)
    await openPlan(page)
    await expect(dayRows(page).first()).toHaveAccessibleName(/^Sunday.*: Workout A$/)

    // Back to "By language": Monday first in English.
    await page.goto('./#/settings/general')
    await enRow.click()
    await enSheet.getByRole('button', { name: /^By language/ }).click()
    await expect(enRow).toContainText('By language')
    await backToTrain(page)
    await expect(stripFirst()).toHaveAccessibleName(/^Monday/)
    await openPlan(page)
    await expect(dayRows(page).first()).toHaveAccessibleName(/^Monday.*: Workout B$/)
  })

  test('the Train tab moves on to the new day while the app stays open', async ({ page }) => {
    // Tuesday 21:00 (rest) → the app stays open overnight → Wednesday 07:30 (A).
    await page.clock.install({ time: new Date('2026-12-08T21:00:00+02:00') })
    await onboard(page)
    await openPlan(page)
    await page.getByRole('button', { name: 'ימים קבועים', exact: true }).click()
    await expect(dayRow(page, 'יום ראשון', 'אימון A')).toBeVisible()
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'יום מנוחה' })).toBeVisible()
    await expect(page.getByText('הבא: A מחר')).toBeVisible()

    // Past midnight: the midnight timer alone moves the screen on.
    await page.clock.runFor('03:30:00')
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await expect(page.locator('li[aria-current="date"]')).toHaveAttribute('data-state', 'today')
    await expect(page.getByRole('group', { name: /^היום, יום רביעי/ })).toBeVisible()
    await expect(page.getByRole('button', { name: 'התחלת אימון A', exact: true })).toBeVisible()

    // A phone asleep until the next morning (no timer ran): coming back to the app catches up.
    await page.clock.setSystemTime(new Date('2026-12-10T07:30:00+02:00'))
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')))
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
    await expect(page.getByRole('group', { name: /^היום, יום חמישי/ })).toBeVisible()
  })

  test('a program made active today judges no earlier day against its fixed days', async ({ page }) => {
    // Sunday 22 Nov: fixed days on "My program", then a copy (not active) that keeps them; the
    // original goes back to the rotation and stays the active program.
    await page.clock.setFixedTime(new Date('2026-11-22T10:00:00+02:00'))
    await onboard(page)
    await openPlan(page)
    await page.getByRole('button', { name: 'ימים קבועים', exact: true }).click()
    await expect(dayRow(page, 'יום ראשון', 'אימון A')).toBeVisible()
    await backToTrain(page)
    await openActiveProgram(page)
    await page.getByRole('button', { name: 'פעולות לתוכנית התוכנית שלי' }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'שכפול התוכנית' }).click()
    // The copy is not active: its own days section, with the days it kept.
    await expect(page.getByRole('heading', { level: 1, name: /\(עותק\)/ })).toBeVisible()
    await expect(page.getByRole('button', { name: 'יום שני: אימון B' })).toBeVisible()
    await backToTrain(page)
    await openPlan(page)
    await page.getByRole('button', { name: 'סבב', exact: true }).click()
    await expect(dayRow(page, 'יום שני', 'לא מתוכנן כלום')).toBeVisible()

    // Tuesday 8 Dec: the copy becomes the active program. Monday's B was its plan, but the copy
    // was not the plan on Monday: no "still waiting", and Monday is not marked missed.
    await page.clock.setFixedTime(TUE)
    await backToTrain(page)
    await page.reload()
    await expect(page.getByRole('heading', { level: 1, name: 'אימון A' })).toBeVisible()
    await openActiveProgram(page)
    await page.getByRole('link', { name: 'כל התוכניות' }).click()
    await expect(page).toHaveURL(/#\/programs$/)
    await page.getByRole('link', { name: /\(עותק\)/ }).click()
    await expect(page).toHaveURL(/#\/programs\/[^/]+$/)
    await page.getByRole('button', { name: 'הגדרה כתוכנית פעילה' }).first().click()
    await expect(page.getByRole('button', { name: 'הגדרה כתוכנית פעילה' })).toHaveCount(0)
    await backToTrain(page)
    await expect(page.getByRole('heading', { level: 1, name: 'יום מנוחה' })).toBeVisible()
    await expect(page.getByText('הבא: A מחר')).toBeVisible()
    await expect(page.getByRole('heading', { name: 'האימון של אתמול עוד מחכה' })).toHaveCount(0)
    await expect(page.locator('li[data-state="missed"]')).toHaveCount(0)
    await expect(page.getByRole('group', { name: /^יום שני.*: אימון B, מתוכנן$/ })).toBeVisible()

    // The next day it is judged as usual: Wednesday's A, not trained, is waiting on Thursday.
    await page.clock.setFixedTime(THU)
    await page.reload()
    await expect(page.getByRole('region', { name: 'האימון של אתמול עוד מחכה' })).toContainText('אפשר להשלים את אימון A היום, במקום אימון B.')
  })

  test('a duplicated program keeps its fixed days', async ({ page }) => {
    await page.clock.setFixedTime(TUE)
    await onboard(page)
    await openPlan(page)
    await page.getByRole('button', { name: 'ימים קבועים', exact: true }).click()
    await expect(dayRow(page, 'יום ראשון', 'אימון A')).toBeVisible()
    await backToTrain(page)
    await openActiveProgram(page)
    await page.getByRole('button', { name: 'פעולות לתוכנית התוכנית שלי' }).click()
    await page.getByRole('dialog').getByRole('button', { name: 'שכפול התוכנית' }).click()
    await expect(page.getByRole('heading', { level: 1, name: /\(עותק\)/ })).toBeVisible()
    await expect(chips(page)).toHaveText(['א׳A', 'ב׳B', 'ג׳', 'ד׳A', 'ה׳B', 'ו׳', 'ש׳'].map((x) => new RegExp(x)))
    await expect(page.getByText(/נמחק מהתוכנית/)).toHaveCount(0)
  })

  test('at 200 % text the mode control wraps its labels instead of scrolling them', async ({ page }) => {
    // At 360 px the two labels no longer fit side by side, but each word fits half the row.
    await page.setViewportSize({ width: 360, height: 780 })
    await onboard(page)
    await openPlan(page)
    await page.addStyleTag({ content: 'html{font-size:200% !important}' })
    const rotation = page.getByRole('button', { name: 'סבב', exact: true })
    const fixed = page.getByRole('button', { name: 'ימים קבועים', exact: true })
    await fixed.scrollIntoViewIfNeeded()
    // Equal halves, the long label on two lines, nothing to scroll sideways in the row.
    const widthGap = async () => Math.abs((await rotation.boundingBox())!.width - (await fixed.boundingBox())!.width)
    await expect.poll(widthGap, { message: 'segments share the row equally' }).toBeLessThanOrEqual(1)
    const label = fixed.locator('[data-segment-label]')
    expect((await label.boundingBox())!.height).toBeGreaterThan((await rotation.locator('[data-segment-label]').boundingBox())!.height * 1.5)
    expect(await label.evaluate((el) => el.scrollWidth <= el.clientWidth + 1)).toBe(true)
    await expect(page.locator('[data-scroll]')).toHaveCount(0)
    await expectNoHorizontalScroll(page)
  })
})
