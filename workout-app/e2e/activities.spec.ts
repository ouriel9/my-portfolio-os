/**
 * v3 activities (V3-SPEC §10.1): log each type from Train's "+", edit, delete + undo, the live
 * phone stopwatch (pause / resume / end), History's filter chips, the Progress family page,
 * Settings › Profile and units, the lifting finish sheet's effort step, and a backup round-trip
 * that carries activities. Everything goes through the UI (Hebrew, the default locale).
 */
import { readFile, writeFile } from 'node:fs/promises'
import { expect, test, type Page } from '@playwright/test'
import { benchSession, onboard, startWorkout, tickSet, BENCH, expectNoHorizontalScroll, leaveSummary, activitySheet, settingsGroup } from './support'

const nav = (page: Page) => page.getByRole('navigation', { name: 'ניווט ראשי' })

/** Train › "+" › Log activity › a type tile → the log form. */
async function openLogForm(page: Page, type: string) {
  const picker = await activitySheet(page, 'log')
  await picker.getByRole('button', { name: type, exact: true }).click()
  await expect(page).toHaveURL(/#\/activity\/new\//)
  await expect(page.getByRole('heading', { level: 1, name: type })).toBeVisible()
}

/** A clock field (a group of h / m / s inputs) by its label. */
async function setClock(page: Page, label: string | RegExp, parts: Partial<Record<'שעות' | 'דקות' | 'שניות', string>>) {
  const group = page.getByRole('group', { name: label }).first()
  for (const [part, v] of Object.entries(parts)) await group.getByLabel(part, { exact: true }).fill(v)
}

/** Save → the form closes and the toast says so (an earlier toast may still be showing). */
async function save(page: Page) {
  await page.getByRole('button', { name: 'שמירה', exact: true }).click()
  await expect(page).not.toHaveURL(/#\/activity\/(new|edit|end)\//)
  await expect(page.getByText('הפעילות נשמרה').first()).toBeVisible()
}

async function logRun(page: Page, km: string, min: string) {
  await openLogForm(page, 'ריצה')
  await page.getByLabel('מרחק', { exact: true }).fill(km)
  await setClock(page, 'משך', { דקות: min, שניות: '00' })
  await save(page)
  await expect(page).toHaveURL(/#\/$/)
}

const historyRows = (page: Page) => page.getByRole('main').locator('a[href^="#/history/"]')
const activityRows = (page: Page) => page.getByRole('main').locator('a[href^="#/history/activity/"]')

test.describe('activities', () => {
  test.beforeEach(async ({ page }) => {
    await onboard(page)
  })

  test('logs each of the five types from Train’s "+" @small', async ({ page }) => {
    // Run: distance and time fill the pace in (shown as calculated).
    await openLogForm(page, 'ריצה')
    await page.getByLabel('מרחק', { exact: true }).fill('5')
    await setClock(page, 'משך', { דקות: '25', שניות: '00' })
    const pace = page.getByRole('group', { name: 'קצב' })
    await expect(pace.getByLabel('דקות', { exact: true })).toHaveValue('5')
    await expect(pace.getByLabel('שניות', { exact: true })).toHaveValue('00')
    await expect(page.getByText('חושב', { exact: true })).toBeVisible()
    // The calorie estimate shows as soon as there is a duration (under "More details", closed on a new entry).
    await expect(page.getByRole('button', { name: /איך חושבו הקלוריות/ })).toBeHidden()
    await page.getByRole('button', { name: 'פרטים נוספים', exact: true }).click()
    await expect(page.getByRole('button', { name: /איך חושבו הקלוריות/ })).toBeVisible()
    await expectNoHorizontalScroll(page)
    await save(page)
    await expect(page).toHaveURL(/#\/$/)

    // Treadmill: a speed fills its pace in.
    await openLogForm(page, 'הליכון')
    await setClock(page, 'משך', { דקות: '30', שניות: '00' })
    await page.getByLabel('מהירות', { exact: true }).fill('10')
    const tmPace = page.getByRole('group', { name: /^קצב/ })
    await expect(tmPace.getByLabel('דקות', { exact: true })).toHaveValue('6')
    await expectNoHorizontalScroll(page)
    await save(page)

    // Tennis: singles or doubles is required.
    await openLogForm(page, 'טניס')
    await setClock(page, 'זמן במגרש', { שעות: '1', דקות: '30' })
    await page.getByRole('button', { name: 'שמירה', exact: true }).click()
    await expect(page.getByText('יש לבחור יחידים או זוגות.')).toBeVisible()
    await page.getByRole('radio', { name: 'זוגות' }).click()
    await page.getByRole('radio', { name: 'משחק' }).click()
    // The score by sets (D62): one tap per side, the next set from "+"; the result follows the score.
    const score = page.getByRole('group', { name: 'ניקוד', exact: true })
    await score.getByRole('button', { name: /^מערכה 1, אני/ }).click()
    await score.getByRole('radio', { name: '6', exact: true }).click()
    await score.getByRole('radio', { name: '4', exact: true }).click()
    await score.getByRole('button', { name: 'הוספת מערכה', exact: true }).click()
    await score.getByRole('radio', { name: '6', exact: true }).click()
    await score.getByRole('radio', { name: '3', exact: true }).click()
    await expect(score.getByRole('button', { name: /^מערכה 2, יריב: 3$/ })).toBeVisible()
    await expect(page.getByRole('radio', { name: 'ניצחון' })).toHaveAttribute('aria-checked', 'true')
    await expectNoHorizontalScroll(page)
    await save(page)

    // Jump rope.
    await openLogForm(page, 'קפיצה בחבל')
    await setClock(page, 'משך', { דקות: '10', שניות: '00' })
    await page.getByLabel('קפיצות', { exact: true }).fill('900')
    await save(page)

    // Other: a name is required.
    await openLogForm(page, 'אחר')
    await setClock(page, 'משך', { שעות: '1', דקות: '15' })
    await page.getByRole('button', { name: 'שמירה', exact: true }).click()
    await expect(page.getByText('יש לתת שם לפעילות.')).toBeVisible()
    await page.getByRole('textbox', { name: 'פעילות', exact: true }).fill('פאדל')
    await save(page)

    // Train: the week strip and its "+ n" clause count them.
    await expect(page.getByText(/ועוד 5 פעילויות/)).toBeVisible()

    // History lists all five, newest first, each with its own line.
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page)).toHaveCount(5)
    await expect(activityRows(page).filter({ hasText: 'פאדל' })).toHaveCount(1)
    await expect(activityRows(page).filter({ hasText: 'טניס' })).toContainText('ניצחון')
    await expect(activityRows(page).filter({ hasText: 'ריצה' })).toContainText('5.0')
    // "Other" is offered again as a recent label.
    await nav(page).getByRole('link', { name: 'היום' }).click()
    await expect((await activitySheet(page, 'log')).getByRole('button', { name: 'פאדל', exact: true })).toBeVisible()
  })

  test('run and treadmill: pace and speed both, either one typed @small', async ({ page }) => {
    // Run: a speed is a pace typed the other way; with the time, the distance fills in.
    await openLogForm(page, 'ריצה')
    await setClock(page, 'משך', { דקות: '30', שניות: '00' })
    await page.getByLabel('מהירות', { exact: true }).fill('10')
    const pace = page.getByRole('group', { name: /^קצב/ })
    await expect(pace.getByLabel('דקות', { exact: true })).toHaveValue('6')
    await expect(pace.getByLabel('שניות', { exact: true })).toHaveValue('00')
    await expect(page.getByLabel('מרחק', { exact: true })).toHaveValue('5')
    // And a pace fills the speed in.
    await pace.getByLabel('דקות', { exact: true }).fill('5')
    await expect(page.getByLabel('מהירות', { exact: true })).toHaveValue('12')
    await expectNoHorizontalScroll(page)
    await save(page)

    // Treadmill: the unit switch is for this entry; an odd speed is named with its pace too.
    await openLogForm(page, 'הליכון')
    await setClock(page, 'משך', { דקות: '20', שניות: '00' })
    await page.getByLabel('מהירות', { exact: true }).fill('30')
    await expect(page.getByText(/^מהירות של 30\.0\s*קמ״ש\s*\(2:00\s*\/ק״מ\) נראית חריגה/)).toBeVisible()
    await page.getByRole('group', { name: 'יחידת מהירות' }).getByRole('button', { name: 'מייל לשעה', exact: true }).click()
    await expect(page.getByLabel('מהירות', { exact: true })).toHaveValue('18.6')
    await expect(page.getByText(/^מהירות של 18\.6\s*מייל לשעה\s*\(2:00\s*\/ק״מ\) נראית חריגה/)).toBeVisible()
    await page.getByLabel('מהירות', { exact: true }).fill('6')
    await expect(page.getByText(/נראית חריגה/)).toHaveCount(0)
    await save(page)

    // History shows both on each row (pace, then speed).
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page).filter({ hasText: 'ריצה' })).toContainText('5:00')
    await expect(activityRows(page).filter({ hasText: 'ריצה' })).toContainText('12.0')
    await expect(activityRows(page).filter({ hasText: 'הליכון' })).toContainText('6:13')
    await expect(activityRows(page).filter({ hasText: 'הליכון' })).toContainText('9.7')
    await expectNoHorizontalScroll(page)
  })

  test('an activity can be edited, deleted and brought back with undo', async ({ page }) => {
    await logRun(page, '5', '25')
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await activityRows(page).first().click()
    await expect(page).toHaveURL(/#\/history\/activity\/[^/]+$/)
    await expect(page.getByRole('heading', { level: 1, name: 'ריצה' })).toBeVisible()
    await expect(page.getByRole('main')).toContainText('5:00')

    // Edit: 6 km in the same time.
    await page.getByRole('link', { name: 'עריכה' }).click()
    await expect(page.getByRole('heading', { level: 1, name: 'עריכה: ריצה' })).toBeVisible()
    await page.getByLabel('מרחק', { exact: true }).fill('6')
    await save(page)
    await expect(page).toHaveURL(/#\/history\/activity\/[^/]+$/)
    await expect(page.getByRole('main')).toContainText('6.0')
    await expect(page.getByRole('main')).toContainText('4:10')

    // Delete → History, with undo.
    await page.getByRole('button', { name: 'מחיקה', exact: true }).click()
    await expect(page.getByText('הפעילות נמחקה')).toBeVisible()
    await expect(page).toHaveURL(/#\/history$/)
    await expect(activityRows(page)).toHaveCount(0)
    await page.getByRole('button', { name: 'ביטול פעולה' }).click()
    await expect(activityRows(page)).toHaveCount(1)
    await expect(activityRows(page).first()).toContainText('6.0')
  })

  test('the live stopwatch pauses, resumes and ends into the prefilled form', async ({ page }) => {
    await (await activitySheet(page, 'start')).getByRole('button', { name: 'ריצה', exact: true }).click()
    await expect(page).toHaveURL(/#\/activity\/live$/)
    await expect(page.getByText('בתהליך', { exact: true })).toBeVisible()

    await page.getByRole('button', { name: 'השהיה', exact: true }).click()
    await expect(page.getByText('מושהה', { exact: true })).toBeVisible()
    await page.getByRole('button', { name: 'המשך', exact: true }).click()
    await expect(page.getByText('בתהליך', { exact: true })).toBeVisible()

    // Train shows the live card; "+" offers to open it instead of starting another.
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('link', { name: 'פתיחת ריצה, בתהליך' })).toBeVisible()
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    await expect(page.getByRole('dialog', { name: 'הוספת פעילות' }).getByRole('button', { name: /^ריצה, בתהליך/ })).toBeVisible()
    await page.keyboard.press('Escape')
    await page.getByRole('link', { name: 'פתיחת ריצה, בתהליך' }).click()
    await expect(page).toHaveURL(/#\/activity\/live$/)

    // End → the log form, ended now (a phone stopwatch of a few seconds is too short to save).
    await page.getByRole('button', { name: 'סיום', exact: true }).click()
    await expect(page).toHaveURL(/#\/activity\/end\/[^/]+$/)
    await expect(page.getByText('הסתיים עכשיו. בודקים את הפרטים ושומרים.')).toBeVisible()
    await page.getByLabel('מרחק', { exact: true }).fill('3')
    await setClock(page, 'משך', { דקות: '18', שניות: '00' })
    await save(page)
    // The live page left the history stack: back lands on Train, not on the stopwatch.
    await expect(page).toHaveURL(/#\/$/)
    await expect(page.getByRole('link', { name: 'פתיחת ריצה, בתהליך' })).toHaveCount(0)
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await activityRows(page).first().click()
    await expect(page.getByRole('main')).toContainText('סטופר בטלפון')
    await expect(page.getByRole('main')).toContainText('6:00')
  })

  test('the card\'s End link opens the End form; the end can move back 10, 20 or 30 min', async ({ page }) => {
    // A fake clock, so the run can be 35 minutes old.
    await page.clock.install()
    await page.reload()
    await (await activitySheet(page, 'start')).getByRole('button', { name: 'ריצה', exact: true }).click()
    await expect(page).toHaveURL(/#\/activity\/live$/)
    await page.clock.fastForward('35:00')

    // The notification's End button (V3-CONTRACTS §10.4): the hash path /activity/live/end → the End form.
    await page.goto('./#/activity/live/end')
    await expect(page).toHaveURL(/#\/activity\/end\/[^/]+$/)
    expect(new URL(page.url()).search).toBe('')
    // The native side sets location.hash at runtime while the app runs; the same result.
    await page.evaluate(() => {
      location.hash = '/activity/live'
    })
    await expect(page).toHaveURL(/#\/activity\/live$/)
    await page.evaluate(() => {
      location.hash = '/activity/live/end'
    })
    await expect(page).toHaveURL(/#\/activity\/end\/[^/]+$/)
    // The older query form still works as a fallback.
    await page.goto('./?end=1#/activity/live')
    await expect(page).toHaveURL(/#\/activity\/end\/[^/]+$/)
    const chips = page.getByRole('radiogroup', { name: 'שעת הסיום' })
    await expect(chips.getByRole('radio')).toHaveCount(4)
    await expect(chips.getByRole('radio', { name: 'עכשיו' })).toHaveAttribute('aria-checked', 'true')
    const minutes = page.getByRole('group', { name: 'משך' }).getByLabel('דקות', { exact: true })
    await expect(minutes).toHaveValue('35')
    await chips.getByRole('radio', { name: 'לפני 10 דק׳' }).click()
    await expect(minutes).toHaveValue('25')
    await chips.getByRole('radio', { name: 'לפני 30 דק׳' }).click()
    await expect(minutes).toHaveValue('05')
    // A typed duration moves the end off the chip.
    await minutes.fill('20')
    await expect(chips.getByRole('radio', { checked: true })).toHaveCount(0)
    await expectNoHorizontalScroll(page)
    await save(page)
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page).first()).toContainText(/20\s*דק׳/)
  })

  test('Train "+" lists Stretching & mobility and opens the Stretching screen @small', async ({ page }) => {
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    const menu = page.getByRole('dialog', { name: 'הוספת פעילות' })
    const row = menu.getByRole('button', { name: /^מתיחות וניידות/ })
    await expect(row).toBeVisible()
    await row.click()
    await expect(page).toHaveURL(/#\/stretching$/)
    await expect(menu).toBeHidden()
  })

  test('"+" keeps Log or Start; a duration chip logs tennis; "Repeat last" opens the form filled', async ({ page }) => {
    // "+" → Tennis → a chip → Save (V3-WORKOUT-UX §3.16).
    await openLogForm(page, 'טניס')
    await page.getByRole('radio', { name: 'יחידים' }).click()
    const chips = page.getByRole('group', { name: 'משכים נפוצים' })
    await chips.getByRole('button', { name: /^1:30/ }).click()
    await expect(chips.getByRole('button', { name: /^1:30/ })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.getByRole('group', { name: 'זמן במגרש' }).getByLabel('דקות', { exact: true })).toHaveValue('30')
    await save(page)

    // The sheet opens on the mode last picked.
    await activitySheet(page, 'start')
    await page.keyboard.press('Escape')
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'הוספת פעילות' })
    await expect(sheet.getByRole('button', { name: 'התחלה עכשיו', exact: true })).toHaveAttribute('aria-pressed', 'true')

    // Back on Log, "Repeat last" names the entry and opens the form with its choices and length.
    await sheet.getByRole('button', { name: 'רישום', exact: true }).click()
    const repeat = sheet.locator('[data-repeat-last]')
    await expect(repeat).toContainText('טניס')
    await expect(repeat).toContainText('1:30')
    await repeat.click()
    await expect(page).toHaveURL(/#\/activity\/new\/tennis/)
    await expect(page.getByRole('radio', { name: 'יחידים' })).toBeChecked()
    await expect(page.getByRole('group', { name: 'זמן במגרש' }).getByLabel('דקות', { exact: true })).toHaveValue('30')
    await save(page)
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page)).toHaveCount(2)
  })

  test('the mode picked in "+" is the one it opens on next time', async ({ page }) => {
    // 3.2: "+" is the one way to log or start something not planned (the body button is gone).
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'הוספת פעילות' })
    const start = sheet.getByRole('button', { name: 'התחלה עכשיו', exact: true })
    await expect(start).toHaveAttribute('aria-pressed', 'false')
    await start.click()
    await expect(start).toHaveAttribute('aria-pressed', 'true')
    await page.keyboard.press('Escape')
    await expect(sheet).toBeHidden()
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    await expect(start).toHaveAttribute('aria-pressed', 'true')
  })

  test('History merges workouts and activities and filters them', async ({ page }) => {
    await benchSession(page, '60', '8')
    await logRun(page, '5', '25')
    await openLogForm(page, 'טניס')
    await setClock(page, 'זמן במגרש', { שעות: '1', דקות: '00' })
    await page.getByRole('radio', { name: 'יחידים' }).click()
    await save(page)

    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(historyRows(page)).toHaveCount(3)
    const chips = page.getByRole('radiogroup', { name: 'הצגה' })
    await expect(chips.getByRole('radio', { name: 'הכול' })).toHaveAttribute('aria-checked', 'true')

    await chips.getByRole('radio', { name: 'כוח' }).click()
    await expect(historyRows(page)).toHaveCount(1)
    await expect(activityRows(page)).toHaveCount(0)
    await chips.getByRole('radio', { name: 'פעילויות' }).click()
    await expect(historyRows(page)).toHaveCount(2)
    await expect(activityRows(page)).toHaveCount(2)
    await chips.getByRole('radio', { name: 'טניס' }).click()
    await expect(activityRows(page)).toHaveCount(1)
    await expect(activityRows(page).first()).toContainText('טניס')

    // The filter is remembered on this device.
    await page.reload()
    await expect(page.getByRole('radiogroup', { name: 'הצגה' }).getByRole('radio', { name: 'טניס' })).toHaveAttribute('aria-checked', 'true')
    await page.getByRole('radiogroup', { name: 'הצגה' }).getByRole('radio', { name: 'הכול' }).click()
    await expect(historyRows(page)).toHaveCount(3)
    await expectNoHorizontalScroll(page)
  })

  test('Progress: the week card counts activities and opens the running page', async ({ page }) => {
    await logRun(page, '5', '25')
    await logRun(page, '8', '44')
    await nav(page).getByRole('link', { name: 'התקדמות' }).click()
    await expect(page.getByText(/פעילויות: 2 ריצות/)).toBeVisible()
    await page.getByRole('link', { name: 'ריצה', exact: true }).click()
    await expect(page).toHaveURL(/#\/progress\/activity\/running$/)
    await expect(page.getByRole('heading', { level: 1, name: 'ריצה' })).toBeVisible()
    await expect(page.getByRole('heading', { name: 'מרחק שבועי' })).toBeVisible()
    await expect(page.getByRole('heading', { name: 'קצב בכל ריצה' })).toBeVisible()
    await expect(page.getByText('מהיר יותר ↑', { exact: true })).toBeVisible()
    await expect(page.getByText('הריצה הארוכה ביותר')).toBeVisible()
    // Best average pace, never "PR".
    await expect(page.getByText('הקצב הממוצע הטוב ביותר')).toBeVisible()
    await expect(page.getByRole('main')).not.toContainText('PR')
    await expectNoHorizontalScroll(page)
  })

  test('Settings: profile with its privacy note, distance unit and the effort question', async ({ page }) => {
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'פרופיל')
    await expect(page.getByText('משמש רק להערכת קלוריות ואזורי דופק. נשמר בטלפון הזה ובקובצי הגיבוי, ולא נשלח לשום מקום.')).toBeVisible()

    // Birth year on the number sheet.
    await page.getByRole('button', { name: /^שנת לידה/ }).click()
    const year = page.getByRole('dialog', { name: 'שנת לידה' })
    for (const d of '1990') await year.getByRole('button', { name: d, exact: true }).click()
    await year.getByRole('button', { name: 'שמירה', exact: true }).click()
    await expect(year).toBeHidden()
    // A year has no thousands separator.
    await expect(page.getByRole('button', { name: /^שנת לידה/ })).toContainText('1990')

    // Distance in miles (General): the run form follows.
    await settingsGroup(page, 'כללי')
    await page.getByRole('button', { name: /^מרחק/ }).click()
    await page.getByRole('dialog', { name: 'מרחק' }).getByRole('button', { name: /^מיילים/ }).click()
    await expect(page.getByRole('dialog', { name: 'מרחק' })).toBeHidden()
    await expect(page.getByRole('button', { name: /^מרחק/ })).toContainText('מייל')

    // The effort question can be turned off (Workout).
    await settingsGroup(page, 'אימון')
    const ask = page.getByRole('switch', { name: /שאלה על קושי האימון/ })
    await expect(ask).toBeChecked()
    await ask.click()
    await expect(ask).not.toBeChecked()

    await nav(page).getByRole('link', { name: 'היום' }).click()
    await openLogForm(page, 'ריצה')
    await expect(page.getByRole('main')).toContainText('מייל')
  })

  test('finishing a workout asks how hard it was: skip or rate', async ({ page }) => {
    // Skip (benchSession's finishWorkout skips): the week has an unrated session.
    await benchSession(page, '60', '8')
    await nav(page).getByRole('link', { name: 'התקדמות' }).click()
    await expect(page.getByText('חסר דירוג מאמץ לחלק מהשבוע')).toBeVisible()

    // Rate a second session 7 → it shows on the session; the week is still partly unrated.
    await nav(page).getByRole('link', { name: 'היום' }).click()
    await startWorkout(page, 'B')
    await page.getByRole('button', { name: 'סימון סט 1 כבוצע', exact: true }).first().click()
    // One sheet, two taps: the finish sheet asks the effort; a chip saves it and finishes.
    await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    const effort = page.getByRole('dialog', { name: 'סיום אימון B' }).getByRole('radiogroup', { name: 'כמה קשה היה האימון?' })
    await expect(effort).toBeVisible()
    await expect(effort).toContainText('קשה מאוד')
    await expect(effort).toContainText('מרבי')
    await effort.getByRole('radio', { name: /^7/ }).click()
    await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
    await leaveSummary(page)

    // Turned off in Settings: Finish goes straight to the summary.
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'אימון')
    await page.getByRole('switch', { name: /שאלה על קושי האימון/ }).click()
    await nav(page).getByRole('link', { name: 'היום' }).click()
    await startWorkout(page, 'A')
    await tickSet(page, BENCH, 1)
    await page.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    const sheetA = page.getByRole('dialog', { name: 'סיום אימון A' })
    await expect(sheetA.getByRole('radiogroup')).toHaveCount(0)
    await sheetA.getByRole('button', { name: 'סיום אימון', exact: true }).click()
    await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
  })

  test('a backup carries activities; restoring names what it removes', async ({ page }, testInfo) => {
    await logRun(page, '5', '25')

    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    await page.getByRole('button', { name: /^ייצוא גיבוי/ }).click()
    const sheet = page.getByRole('dialog', { name: 'ייצוא גיבוי' })
    const [download] = await Promise.all([page.waitForEvent('download'), sheet.getByRole('button', { name: 'שמירת הקובץ' }).click()])
    const file = testInfo.outputPath(download.suggestedFilename())
    await download.saveAs(file)
    const backup = JSON.parse(await readFile(file, 'utf8'))
    expect(backup.data.activities).toHaveLength(1)
    expect(backup.data.activities[0]).toMatchObject({ type: 'run', distanceM: 5000, durationSec: 1500 })
    await page.keyboard.press('Escape')

    // A second run after the backup: the restore will remove it, and says so.
    await nav(page).getByRole('link', { name: 'היום' }).click()
    await logRun(page, '3', '20')
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    await page.getByTestId('backup-file').setInputFiles(file)
    const dialog = page.getByRole('alertdialog', { name: 'החלפת כל הנתונים בגיבוי?' })
    await expect(dialog).toBeVisible()
    await expect(dialog).toContainText('בגיבוי יש גם פעילות אחת.')
    await expect(dialog).toContainText('בטלפון יש פעילות אחת שאינה בגיבוי הזה, והיא תימחק.')
    await dialog.getByRole('button', { name: 'החלפת כל הנתונים', exact: true }).click()
    await expect(page.getByText('הגיבוי שוחזר')).toBeVisible()

    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page)).toHaveCount(1)
    await expect(activityRows(page).first()).toContainText('5.0')

    // A hand-edited file (V3-SPEC §4.4): the same activity twice, the newer one linked to a workout
    // the file lacks, and a heart-rate series of nothing. The confirmation counts each repair.
    const a0 = backup.data.activities[0]
    const edited = {
      ...backup,
      data: {
        ...backup.data,
        activities: [
          { ...a0, externalKey: 'edited:1', updatedAt: 1 },
          { ...a0, id: 'edited-copy', externalKey: 'edited:1', updatedAt: 2, sessionId: 'no-such-workout' },
        ],
        heartRate: [{ ownerId: 'nobody', owner: 'activity', segment: 0, source: 'fit', t0: a0.startedAt, stepSec: 1, bpm: [120, 121], updatedAt: 1 }],
      },
    }
    const editedFile = testInfo.outputPath('edited-backup.json')
    await writeFile(editedFile, JSON.stringify(edited))
    await nav(page).getByRole('link', { name: 'היום' }).click()
    await page.getByRole('link', { name: 'הגדרות' }).click()
    await settingsGroup(page, 'נתונים')
    await page.getByTestId('backup-file').setInputFiles(editedFile)
    await expect(dialog).toBeVisible()
    await expect(dialog).toContainText('פעילות אחת מופיעה בקובץ פעמיים; רק העותק החדש ביותר שלה ייובא.')
    await expect(dialog).toContainText('פעילות אחת הייתה חלק מאימון שאינו בקובץ; היא תיובא כפעילות נפרדת.')
    await expect(dialog).toContainText('רשומת דופק אחת שאינה שייכת לשום דבר בקובץ לא תיובא.')
    await expect(dialog).toContainText(/היחידות \(ק״ג, ק״מ\)/)
    await dialog.getByRole('button', { name: 'החלפת כל הנתונים', exact: true }).click()
    await expect(page.getByText('הגיבוי שוחזר').first()).toBeVisible()
    await page.getByRole('button', { name: 'חזרה', exact: true }).click()
    await nav(page).getByRole('link', { name: 'היסטוריה' }).click()
    await expect(activityRows(page)).toHaveCount(1)
  })
})

test('Train "+" lists Stretching & mobility in English and opens the Stretching screen', async ({ page }) => {
  await onboard(page, { locale: 'en' })
  await page.getByRole('button', { name: 'Add activity', exact: true }).click()
  const menu = page.getByRole('dialog', { name: 'Add activity' })
  const row = menu.getByRole('button', { name: /^Stretching & mobility/ })
  await expect(row).toBeVisible()
  await row.click()
  await expect(page).toHaveURL(/#\/stretching$/)
})

test('W3-A14: a run that ends in the future warns on the duration field and never blocks the save', async ({ page }) => {
  await onboard(page)
  const now = Date.now()
  await page.evaluate(
    (n) =>
      new Promise<void>((resolve) => {
        const open = indexedDB.open('forma')
        open.onsuccess = () => {
          const tx = open.result.transaction('activities', 'readwrite')
          tx.objectStore('activities').put({ id: 'future-run', type: 'run', startedAt: n - 30 * 60_000, endedAt: n + 40 * 60_000, durationSec: 4200, source: 'manual', createdAt: n, updatedAt: n })
          tx.oncomplete = () => resolve()
        }
      }),
    now,
  )
  await page.goto('./#/activity/edit/future-run')
  await page.reload()
  await expect(page.getByText('סוף הפעילות בעתיד. בשמירה ההתחלה תוקדם, כך שהפעילות תסתיים עכשיו.')).toBeVisible()
  await page.getByRole('button', { name: 'שמירה', exact: true }).click()
  await expect(page).not.toHaveURL(/#\/activity\/edit\//)
})
