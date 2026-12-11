/**
 * Tennis kept on Spotter's watch, on the phone (tennis-on-the-watch design §5.5–5.7, acceptance §7.6).
 * The native side is a stand-in (`window.__spotterTennisWatch`): it holds the match summaries the
 * watch sent and fires the plugin's 'tennis' event; JS lists them, stores the match and acknowledges.
 * The summary is the golden match (6–4 3–6 10–8, 78 of 143 points), moved to two days ago.
 *  - the History row: "6–4 3–6 10–8 · ניצחון" / "· Won", the sets left to right in Hebrew too;
 *  - the detail: one row per set, points won, the format, the source "שעון";
 *  - a Health Connect import of the same match afterwards joins it (no second entry);
 *  - Start › Tennis offers Spotter's watch app when Garmin is on.
 *
 * TJ_SHOTS=<dir> also writes the screenshot gallery (he/en × dark/light × 360×640 / 412×915) there.
 */
import { existsSync, readFileSync } from 'node:fs'
import { expect, test, type Page } from '@playwright/test'
import { connect, DAY, installHealthConnect } from './hcStandIn'
import { expectNoHorizontalScroll, onboard } from './support'

test.use({ reducedMotion: 'reduce' })

/* ───────────────────────── the golden match ───────────────────────── */

const at = (rel: string) => new URL(rel, import.meta.url)
const SHARED = at('../garmin/tools/fixtures/tennis-golden.json')
const GOLDEN = JSON.parse(readFileSync(existsSync(SHARED) ? SHARED : at('../src/core/__fixtures__/tennis-golden.json'), 'utf8')) as {
  summary: Record<string, unknown> & { a: number; b: number; ps: number[][]; pz: number[][] }
}

/** The golden summary, moved to two days ago at 18:00 (inside the import's first 30 days). */
function match(now = Date.now()) {
  const d = new Date(now - 2 * DAY)
  d.setHours(18, 0, 0, 0)
  const a = Math.floor(d.getTime() / 1000)
  const s = GOLDEN.summary
  const shift = a - s.a
  return {
    ...s,
    m: `tw${a}`,
    a,
    b: s.b + shift,
    ps: s.ps.map(([x, y, g, f]) => [x + shift, y + shift, g, f]),
    pz: s.pz.map(([x, y]) => [x + shift, y + shift]),
  }
}
type Summary = ReturnType<typeof match>

/* ───────────────────────── stand-ins ───────────────────────── */

/** The plugin's tennis methods: summaries in localStorage (they survive reloads), the event to listeners. */
async function installTennisWatch(page: Page) {
  await page.addInitScript(() => {
    type State = { matches: Array<{ mid: string; v: number; json: string }>; acks: Array<[string, number]> }
    const KEY = 'e2e.tennisWatch'
    const load = (): State => JSON.parse(localStorage.getItem(KEY) || '{"matches":[],"acks":[]}')
    const save = (s: State) => localStorage.setItem(KEY, JSON.stringify(s))
    const listeners: Array<(d: unknown) => void> = []
    const w = window as unknown as Record<string, unknown>
    w.__tennisMock = {
      deliver(summary: { m: string; v: number }) {
        const s = load()
        s.matches = s.matches.filter((m) => m.mid !== summary.m)
        s.matches.push({ mid: summary.m, v: summary.v, json: JSON.stringify(summary) })
        save(s)
        for (const cb of listeners) cb({ mid: summary.m, v: summary.v })
      },
    }
    w.__spotterTennisWatch = {
      async getTennisMatches() {
        return { matches: load().matches }
      },
      async ackTennisMatch({ mid, v }: { mid: string; v: number }) {
        const s = load()
        s.matches = s.matches.filter((m) => !(m.mid === mid && m.v <= v))
        s.acks.push([mid, v])
        save(s)
        return { ok: true }
      },
      async addListener(_e: string, cb: (d: unknown) => void) {
        listeners.push(cb)
        return {
          remove: async () => {
            const i = listeners.indexOf(cb)
            if (i >= 0) listeners.splice(i, 1)
          },
        }
      },
    }
  })
}

/** The watch-metrics plugin, enough for "open Spotter on the watch" (the start sheet). */
async function installWatchMetrics(page: Page) {
  await page.addInitScript(() => {
    const w = window as unknown as Record<string, unknown>
    const m = { asks: 0 }
    w.__watchMock = m
    w.__spotterWatchMetrics = {
      getWatchMetrics: async ({ sid }: { sid: string }) => ({ sid, lines: [], segments: [], latest: null, rec: null, upTo: 0 }),
      ackWatchMetrics: async () => ({ left: 0 }),
      dropWatchMetrics: async () => ({ dropped: 0 }),
      setGarminRecording: async () => undefined,
      openWatchApp: async () => {
        m.asks++
        return { status: 'prompt-shown' }
      },
      getGarminStatus: async () => ({ state: 'connected', device: 'epix Pro', appOpen: false, watchApp: 'v3', openRequest: null }),
      addListener: async () => ({ remove: async () => undefined }),
    }
  })
}

const deliver = (page: Page, s: Summary) => page.evaluate((x) => (window as unknown as { __tennisMock: { deliver(s: unknown): void } }).__tennisMock.deliver(x), s)
const acks = (page: Page) => page.evaluate(() => (JSON.parse(localStorage.getItem('e2e.tennisWatch') || '{"acks":[]}') as { acks: unknown[] }).acks)

/** Patches Settings (IndexedDB) and reloads. */
async function patchSettings(page: Page, patch: Record<string, unknown>) {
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
          get.onsuccess = () => store.put({ ...(get.result ?? { id: 'app' }), ...p })
          tx.oncomplete = () => {
            idb.close()
            resolve()
          }
          tx.onerror = () => reject(tx.error)
        }
      }),
    patch,
  )
  await page.reload()
  await expect(page.getByRole('main')).toBeVisible()
}

/** An imported "Spotter Tennis" entry whose summary has not arrived (the gallery's hint state). */
async function putPendingMatch(page: Page, startedAt: number) {
  await page.evaluate(
    (t) =>
      new Promise<void>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const idb = open.result
          const tx = idb.transaction('activities', 'readwrite')
          tx.objectStore('activities').put({
            id: 'pending-1',
            type: 'tennis',
            variant: 'singles',
            mode: 'match',
            startedAt: t,
            endedAt: t + 80 * 60_000,
            durationSec: 80 * 60,
            source: 'health-connect',
            externalKey: 'hc:pending-1',
            tennis: { watchPending: true },
            metrics: { source: 'health-connect', kcalTotal: 640 },
            createdAt: t,
            updatedAt: t,
          })
          tx.oncomplete = () => {
            idb.close()
            resolve()
          }
          tx.onerror = () => reject(tx.error)
        }
      }),
    startedAt,
  )
}

const tennisRows = (page: Page) => page.getByRole('main').locator('a[href^="#/history/activity/"]').filter({ hasText: /טניס|Tennis/ })

/** The x of each set token, left to right as drawn. */
async function tokenXs(page: Page, scope: ReturnType<Page['locator']>) {
  const boxes = await scope.locator('[data-score-token]').evaluateAll((els) => els.map((e) => ({ x: e.getBoundingClientRect().left, text: e.textContent })))
  return boxes
}

/** A detail row by its label (the row's text starts with it). */
const detailRow = (page: Page, label: string | RegExp) =>
  page
    .getByRole('main')
    .getByRole('listitem')
    .filter({ hasText: typeof label === 'string' ? new RegExp(`^${label.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}`) : label })

/* ───────────────────────── tests ───────────────────────── */

test.describe('tennis on the watch (phone)', () => {
  test('he: the summary becomes the match; row, detail; a later Health Connect import joins it @small', async ({ page }) => {
    const s = match()
    await installTennisWatch(page)
    await installHealthConnect(page, { sessions: [{ id: 'tennis-w', start: s.a * 1000, end: s.b * 1000, type: 76 }] })
    await onboard(page)

    // The plugin's 'tennis' event: the summary is stored and acknowledged.
    await deliver(page, s)
    await expect.poll(() => acks(page)).toEqual([[s.m, 1]])

    await page.goto('./#/history')
    const row = tennisRows(page)
    await expect(row).toHaveCount(1)
    await expect(row).toContainText(/6–4 3–6 10–8\s*·\s*ניצחון/)
    // The sets read left to right in a Hebrew row (the score is one LTR isolate).
    const xs = await tokenXs(page, row)
    expect(xs.map((x) => x.text)).toEqual(['6–4', '3–6', '10–8'])
    expect(xs[0].x).toBeLessThan(xs[1].x)
    expect(xs[1].x).toBeLessThan(xs[2].x)

    await row.click()
    await expect(page.getByRole('main')).toContainText('שעון')
    await expect(detailRow(page, /^ניקוד/)).toContainText('6–4 3–6 10–8')
    await expect(detailRow(page, 'מערכה 1')).toContainText('6–4')
    await expect(detailRow(page, 'מערכה 2')).toContainText('3–6')
    await expect(detailRow(page, 'שובר שוויון מכריע')).toContainText('10–8')
    await expect(detailRow(page, 'נקודות שזכיתי')).toContainText('78 מתוך 143 (55%)')
    await expect(detailRow(page, 'פורמט')).toContainText(/2 מתוך 3.*יתרון.*שובר שוויון ב־6–6.*מכרעת עד 10/)
    const detailXs = await tokenXs(page, detailRow(page, /^ניקוד/))
    expect(detailXs[0].x).toBeLessThan(detailXs[2].x)
    await expectNoHorizontalScroll(page)

    // Garmin's record of the same match through Health Connect: it joins the match, no second entry.
    await connect(page)
    // Nothing new: the record joined the match.
    await expect(page.getByRole('button', { name: /ייבוא עכשיו/ })).toContainText('אין פעילויות חדשות')
    await page.goto('./#/history')
    await expect(tennisRows(page)).toHaveCount(1)
    await expect(tennisRows(page)).toContainText(/6–4 3–6 10–8\s*·\s*ניצחון/)
    // Its heart rate came with the record.
    await tennisRows(page).click()
    await expect(page.getByRole('region', { name: 'דופק', exact: true })).toBeVisible()
    await expect(detailRow(page, 'מערכה 1')).toContainText('6–4')
    await page.goto('./#/history')
    // A resend of the same summary changes nothing and is acknowledged again.
    await deliver(page, s)
    await expect.poll(() => acks(page)).toEqual([
      [s.m, 1],
      [s.m, 1],
    ])
    await expect(tennisRows(page)).toHaveCount(1)
  })

  test('en: the row reads "· Won"; the detail shows sets, points and format', async ({ page }) => {
    const s = match()
    await installTennisWatch(page)
    await onboard(page, { locale: 'en' })
    await deliver(page, s)
    await page.goto('./#/history')
    const row = tennisRows(page)
    await expect(row).toContainText(/6–4 3–6 10–8\s*·\s*Won/)
    await row.click()
    await expect(detailRow(page, 'Set 1')).toContainText('6–4')
    await expect(detailRow(page, 'Match tiebreak')).toContainText('10–8')
    await expect(detailRow(page, 'Points won')).toContainText('78 of 143 (55%)')
    await expect(detailRow(page, 'Format')).toContainText(/Best of 3.*Ad.*Tiebreak at 6–6.*Match tiebreak to 10/)
    await expect(page.getByRole('main')).toContainText('Watch')
  })

  test('he: Start › Tennis offers Spotter on the watch when Garmin is on', async ({ page }) => {
    await installTennisWatch(page)
    await installWatchMetrics(page)
    await onboard(page)
    await patchSettings(page, { garminEnabled: true })
    await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
    await page.getByRole('dialog', { name: 'הוספת פעילות' }).getByRole('button', { name: /^התחלת פעילות/ }).click()
    await page.getByRole('dialog', { name: 'התחלת פעילות' }).getByRole('button', { name: 'טניס', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'טניס' })
    await sheet.getByRole('button', { name: 'בשעון עם ניקוד · ספוטר' }).click()
    const steps = page.getByRole('dialog', { name: 'טניס בשעון' })
    await expect(steps).toContainText('בשעון: START ← טניס')
    await expect(steps.getByRole('status')).toHaveText('בשעון מופיעה בקשה לפתוח את ספוטר')
    expect(await page.evaluate(() => (window as unknown as { __watchMock: { asks: number } }).__watchMock.asks)).toBe(1)
    await steps.getByRole('button', { name: 'סיום' }).click()
    await expect(steps).toBeHidden()
  })
})

/* ───────────────────────── the gallery (TJ_SHOTS=<dir>) ───────────────────────── */

const SHOTS = process.env.TJ_SHOTS
for (const locale of ['he', 'en'] as const)
  for (const scheme of ['dark', 'light'] as const)
    for (const [width, height] of [
      [360, 640],
      [412, 915],
    ] as const) {
      test(`gallery ${locale} ${scheme} ${width}`, async ({ page }) => {
        test.skip(!SHOTS, 'TJ_SHOTS is not set')
        // Recorded in two parts (a restore mid-match), so the detail says so.
        const m = match()
        const s = { ...m, ps: [[m.a, m.a + 2700, 1, 1], [m.a + 2800, m.b, 2, 1]] }
        await page.setViewportSize({ width, height })
        await page.emulateMedia({ colorScheme: scheme, reducedMotion: 'reduce' })
        await installTennisWatch(page)
        await installWatchMetrics(page)
        await onboard(page, { locale })
        await patchSettings(page, { garminEnabled: true, theme: scheme })
        await deliver(page, s)
        await expect.poll(() => acks(page)).toHaveLength(1)
        // A second, imported entry still waiting for its score (the open-on-watch hint).
        await putPendingMatch(page, (s.a - 3 * 24 * 3600) * 1000)
        const shot = async (name: string) => {
          await expectNoHorizontalScroll(page)
          await page.waitForTimeout(250)
          await page.screenshot({ path: `${SHOTS}/${locale}-${scheme}-${width}-${name}.png` })
        }

        await page.goto('./#/history')
        await page.reload()
        await expect(tennisRows(page).first()).toBeVisible()
        await tennisRows(page).first().scrollIntoViewIfNeeded()
        await shot('1-history-row')

        const heading = page.getByRole('heading', { level: 1, name: locale === 'he' ? 'טניס' : 'Tennis' })
        await page.goto(`./#/history/activity/${s.m}`)
        await expect(heading).toBeVisible()
        await page.evaluate(() => window.scrollTo(0, 0))
        await shot('2-detail-top')
        await detailRow(page, /נקודות שזכיתי|Points won/).scrollIntoViewIfNeeded()
        await page.evaluate(() => window.scrollBy(0, 120))
        await shot('3-detail-sets')

        await page.goto('./#/history/activity/pending-1')
        await expect(heading).toBeVisible()
        await page.evaluate(() => window.scrollTo(0, 0))
        await shot('4-detail-pending')

        await page.goto('./#/')
        await page.getByRole('button', { name: locale === 'he' ? 'הוספת פעילות' : 'Add activity', exact: true }).click()
        await page.getByRole('dialog').getByRole('button', { name: locale === 'he' ? /^התחלת פעילות/ : /^Start activity/ }).click()
        await page.getByRole('dialog').getByRole('button', { name: locale === 'he' ? 'טניס' : 'Tennis', exact: true }).click()
        await expect(page.locator('[data-watch-score]')).toBeVisible()
        await shot('5-start-sheet')
        await page.locator('[data-watch-score]').click()
        await expect(page.locator('[data-watch-steps] [role="status"]')).toHaveAttribute('data-watch-ask', 'prompt-shown')
        await shot('6-start-steps')
      })
    }
