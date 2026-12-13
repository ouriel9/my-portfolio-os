/**
 * 3.1.0 (V3-SPEC §18, rows T1–T8): tennis with heart rate. A Garmin tennis session comes in through the
 * Health Connect stand-in (./hcStandIn.ts) with its heart rate (138 ± 18 bpm, every 5 s, 75 minutes).
 * With a resting heart rate of 60 and a maximum of 185 in the profile (62 % of the reserve, 4.7 unrounded),
 * the effort from heart rate is 5 ("קשה"). The test checks the setup check in Settings › "שעון ושליטה", the activity detail, the History
 * row, the weekly load on Progress, and the rule: a rating by feel wins, and both stay on screen.
 *
 * TENNIS_SHOTS=<dir> also writes the screenshot gallery (he/en × dark/light × 360×640 / 412×915) there.
 */
import { expect, test, type Page } from '@playwright/test'
import { connect, garminWeek, installHealthConnect, toastText } from './hcStandIn'
import { onboard, settingsGroup } from './support'

/** Garmin's tennis two days ago at 18:00, 75 minutes. */
const tennisSession = () => garminWeek()[1]

const tennisLink = (page: Page) => page.getByRole('main').locator('a[href^="#/history/activity/"]').filter({ hasText: /טניס|Tennis/ })

/** Opens the tennis entry by its link's address (a toast may sit over the row). */
async function openTennis(page: Page) {
  await page.goto(`./${await tennisLink(page).getAttribute('href')}`)
  await expect(page.getByRole('main')).toBeVisible()
}

/** Progress › the weekly card: steps back a week when the tennis fell before this week's first day. */
async function openWeekOf(page: Page, start: number, prev: string | RegExp) {
  await page.goto('./#/progress')
  const before = await page.evaluate((t) => {
    const d = new Date()
    d.setHours(0, 0, 0, 0)
    d.setDate(d.getDate() - d.getDay())
    return t < d.getTime()
  }, start)
  if (before) await page.getByRole('button', { name: prev }).click()
}

/** Writes the profile's heart rate straight into IndexedDB (the gallery only; the test types it in). */
async function setProfile(page: Page, profile: Record<string, number>) {
  await page.evaluate(
    (p) =>
      new Promise<void>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const idb = open.result
          const tx = idb.transaction('settings', 'readwrite')
          const store = tx.objectStore('settings')
          const get = store.get('app')
          get.onsuccess = () => store.put({ ...(get.result ?? { id: 'app' }), profile: p })
          tx.oncomplete = () => {
            idb.close()
            resolve()
          }
          tx.onerror = () => reject(tx.error)
        }
      }),
    profile,
  )
  await page.reload()
  await expect(page.getByRole('main')).toBeVisible()
}

/** A number sheet of the profile: type the digits, save. */
async function typeNumber(page: Page, dialog: string, value: string) {
  const sheet = page.getByRole('dialog', { name: dialog })
  await expect(sheet).toBeVisible()
  for (const d of value) await sheet.getByRole('button', { name: d, exact: true }).click()
  await sheet.getByRole('button', { name: 'שמירה', exact: true }).click()
  await expect(sheet).toBeHidden()
}

test.describe('tennis with heart rate (3.1.0)', () => {
  test('the setup check, the effort on the entry, in History and in the weekly load; a rating by feel wins', async ({ page }) => {
    const tennis = tennisSession()
    await installHealthConnect(page, { sessions: [tennis] })
    await onboard(page)
    await connect(page)
    await expect(toastText(page, /מ‑Garmin/)).toBeVisible()

    // T5: without a maximum heart rate there is no effort yet; the entry says why and links the check.
    await page.goto('./#/history')
    await expect(tennisLink(page)).toBeVisible()
    await expect(tennisLink(page)).not.toContainText('מאמץ')
    await openTennis(page)
    const effortGroup = page.getByRole('region', { name: 'מאמץ', exact: true })
    await expect(effortGroup).toContainText('מאמץ לפי דופק')
    await expect(effortGroup).toContainText('צריך דופק מרבי או שנת לידה בפרופיל.')
    await expect(effortGroup.getByRole('button', { name: 'הגדרת טניס עם דופק' })).toBeVisible()

    // T6: Settings › "שעון ושליטה" › "טניס עם דופק": one thing is missing; each line says what to do.
    await page.goto('./#/settings')
    await settingsGroup(page, 'שעון ושליטה')
    const watchGroup = page.getByRole('region', { name: 'שעון ושליטה' })
    const row = watchGroup.getByRole('button', { name: /טניס עם דופק/ })
    await expect(row).toContainText('חסר דבר אחד')
    await row.click()
    const sheet = page.getByRole('dialog', { name: 'טניס עם דופק' })
    await expect(sheet).toBeVisible()
    await expect(sheet.getByRole('link', { name: /Garmin\sConnect משתף עם Health\sConnect/ })).toContainText('מוכן')
    await expect(sheet.getByRole('switch', { name: /טניס נכנס אוטומטית/ })).toBeChecked()
    await expect(sheet).toContainText(/הטניס האחרון שיובא.*עם דופק/)
    const maxRow = sheet.getByRole('button', { name: /^דופק מרבי/ })
    await expect(maxRow).toContainText('חסר: להקליד דופק מרבי או שנת לידה.')
    await maxRow.click()
    await typeNumber(page, 'דופק מרבי', '185')
    await expect(maxRow).toContainText(/185.*מהפרופיל/)
    const restRow = sheet.getByRole('button', { name: /^דופק במנוחה/ })
    await expect(restRow).toContainText('משוער')
    await restRow.click()
    await typeNumber(page, 'דופק במנוחה', '60')
    await expect(restRow).toContainText(/60.*מהפרופיל/)
    await page.keyboard.press('Escape')
    await expect(sheet).toBeHidden()
    await expect(row).toContainText('מוכן')

    // T2: History shows the effort from heart rate where a rating would be.
    await page.goto('./#/history')
    await expect(tennisLink(page)).toContainText(/מאמץ לפי דופק.*5/)

    // T1: the detail: the number, its word, the zones bar, the load and how it was worked out.
    await openTennis(page)
    const hr = page.getByTestId('hr-effort')
    await expect(hr).toContainText('מאמץ לפי דופק')
    await expect(hr.getByLabel('מאמץ לפי דופק 5 מתוך 10')).toContainText(/5.*קשה/)
    await expect(hr.getByRole('img', { name: /^זמן באזורים: .*אזור 1 .*אזור 5 / })).toBeVisible()
    await expect(effortGroup).toContainText('לא דורג')
    await expect(effortGroup).toContainText('העומס השבועי סופר את המאמץ לפי דופק')
    await expect(effortGroup).toContainText(/60.*185/)
    await expect(effortGroup).toContainText('דופק משעון יד פחות מדויק בטניס, ולכן זה אומדן.')

    // T3: the weekly load counts it and says so.
    await openWeekOf(page, tennis.start, 'השבוע הקודם')
    await expect(page.getByText('עומס שבועי')).toBeVisible()
    await expect(page.getByText(/כולל .* שנספרו לפי דופק/)).toBeVisible()

    // T4: a rating by feel wins the weekly load; both stay on screen, never merged.
    await page.goto('./#/history')
    const inbox = page.getByRole('region', { name: 'מ‑Garmin' })
    await inbox.getByRole('radiogroup', { name: 'יחידים או זוגות?' }).getByRole('radio', { name: 'יחידים' }).click()
    await inbox.getByRole('radiogroup', { name: /טניס .*: כמה קשה היה\?/ }).getByRole('radio', { name: /^3(,|$)/ }).click()
    await expect(toastText(page, 'המאמץ נשמר')).toBeVisible()
    await expect(tennisLink(page)).toContainText(/מאמץ 3 \(לפי דופק 5\)/)
    await openTennis(page)
    await expect(hr).toContainText(/5.*קשה/)
    await expect(effortGroup).toContainText(/מאמץ לפי תחושה.*3/)
    await expect(effortGroup).toContainText('העומס השבועי סופר את הדירוג לפי תחושה')
    await openWeekOf(page, tennis.start, 'השבוע הקודם')
    await expect(page.getByText('עומס שבועי')).toBeVisible()
    await expect(page.getByText(/שנספרו לפי דופק/)).toBeHidden()
  })
})

/* ───────────────────────── The gallery (TENNIS_SHOTS=<dir>) ───────────────────────── */

const SHOTS = process.env.TENNIS_SHOTS
for (const locale of ['he', 'en'] as const)
  for (const scheme of ['dark', 'light'] as const)
    for (const [width, height] of [
      [360, 640],
      [412, 915],
    ] as const) {
      test(`gallery ${locale} ${scheme} ${width}`, async ({ page }) => {
        test.skip(!SHOTS, 'TENNIS_SHOTS is not set')
        const tennis = tennisSession()
        await page.setViewportSize({ width, height })
        await page.emulateMedia({ colorScheme: scheme, reducedMotion: 'reduce' })
        await installHealthConnect(page, { sessions: [tennis] })
        await onboard(page)
        await connect(page)
        await expect(toastText(page, /מ‑Garmin/)).toBeVisible()
        await page.goto('./#/history')
        const href = await tennisLink(page).getAttribute('href')
        // A reload clears the import's toasts (and switches the language for the English set).
        if (locale === 'en') await page.evaluate(() => localStorage.setItem('forma.locale', 'en'))
        await page.reload()
        const shot = async (name: string) => {
          await page.waitForTimeout(300)
          await page.screenshot({ path: `${SHOTS}/${locale}-${scheme}-${width}-${name}.png` })
        }
        const settle = () => expect(page.getByRole('main')).toBeVisible()

        // Before the profile: the entry says why, and the check lists what is missing.
        await page.goto(`./${href}`)
        await settle()
        await page.getByRole('region', { name: /^(מאמץ|Effort)$/ }).scrollIntoViewIfNeeded()
        await shot('1-detail-no-max')
        await page.goto('./#/settings')
        await settingsGroup(page, /^(שעון ושליטה|Watch and controls)$/)
        const row = page.getByRole('button', { name: /טניס עם דופק|Tennis with heart rate/ })
        await row.scrollIntoViewIfNeeded()
        await shot('2-settings-row')
        await row.click()
        await shot('3-setup-missing')

        // The maximum only: an approximate effort.
        await setProfile(page, { maxHr: 185 })
        await page.goto(`./${href}`)
        await settle()
        await page.getByTestId('hr-effort').scrollIntoViewIfNeeded()
        await shot('4-detail-approx')

        // Resting and maximum: the effort, the list, the week, the check ready.
        await setProfile(page, { maxHr: 185, restingHr: 60 })
        await page.goto(`./${href}`)
        await settle()
        await page.getByTestId('hr-effort').scrollIntoViewIfNeeded()
        await shot('5-detail-effort')
        await page.getByRole('region', { name: /^(מאמץ|Effort)$/ }).evaluate((el) => el.scrollIntoView({ block: 'end' }))
        await shot('6-detail-footer')
        await page.goto('./#/history')
        await tennisLink(page).scrollIntoViewIfNeeded()
        await page.evaluate(() => window.scrollBy(0, 160))
        await shot('7-history')
        await openWeekOf(page, tennis.start, /השבוע הקודם|Previous week/)
        const load = page.getByText(/עומס שבועי|Weekly load/)
        await load.scrollIntoViewIfNeeded()
        await page.evaluate(() => window.scrollBy(0, 120))
        await shot('8-weekly-load')
        await page.goto('./#/settings')
        await settingsGroup(page, /^(שעון ושליטה|Watch and controls)$/)
        await page.getByRole('button', { name: /טניס עם דופק|Tennis with heart rate/ }).click()
        await shot('9-setup-ready')

        // Rated 4 by feel: both numbers side by side; the rating keeps no word between anchors.
        await page.goto('./#/history')
        const inbox = page.getByRole('region', { name: /^(מ‑Garmin|From Garmin)$/ })
        await inbox.getByRole('radiogroup', { name: /יחידים או זוגות\?|Singles or doubles\?/ }).getByRole('radio').first().click()
        await inbox.getByRole('radiogroup', { name: /כמה קשה היה\?|How hard was/ }).getByRole('radio', { name: /^4(,|$)/ }).click()
        await expect(toastText(page, /המאמץ נשמר|Effort saved/)).toBeVisible()
        // A reload clears the toast.
        await page.goto(`./${href}`)
        await page.reload()
        await settle()
        await page.getByTestId('hr-effort').scrollIntoViewIfNeeded()
        await shot('10-detail-both')
        await page.goto('./#/history')
        await tennisLink(page).scrollIntoViewIfNeeded()
        await shot('11-history-both')
      })
    }
