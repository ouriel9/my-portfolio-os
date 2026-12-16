/**
 * Garmin phase 2b on the app side and the live activity's notification card, with the native
 * plugins replaced by stand-ins (`window.__spotterWatchMetrics`, `window.__spotterLiveActivity`;
 * web builds read them, the Android build never does):
 *  - the workout screen: the watch strip while the watch app is silent and its sheet's open
 *    request, the heart-rate chip with its zone, Garmin's kcal without the resting share, the
 *    recovery line in REST, DONE's heart-rate line and "recording on the watch";
 *  - History: the heart-rate card with set marks (peak and a minute later) and Garmin's calories;
 *  - the live activity: start / update / stop of the card, a Resume pressed on the card, and the
 *    Start sheet's "watch only" default for a type Health Connect imports.
 */
import { expect, test, type Page } from '@playwright/test'
import { activitySheet, onboard, skipEffort } from './support'

test.use({ reducedMotion: 'reduce' })

const ZONES = [95, 114, 133, 152, 171, 190]

/* ───────────────────────── stand-ins ───────────────────────── */

async function installWatchMock(page: Page) {
  await page.addInitScript(() => {
    type Line = Record<string, unknown> & { sid: string; n: number; t: string; g: number; at: number }
    const m = {
      lines: [] as Line[],
      n: 0,
      latest: null as null | Record<string, unknown>,
      rec: null as null | Record<string, unknown>,
      listeners: [] as Array<(d: unknown) => void>,
      status: { state: 'connected', device: 'Forerunner 965', appOpen: false, watchApp: 'v3', openRequest: { sid: null, status: 'prompt-shown', at: Date.now(), auto: true } } as Record<string, unknown>,
      recording: null as boolean | null,
      asks: 0,
      push(sid: string, line: Record<string, unknown>) {
        const l = { ...line, sid, n: ++m.n, at: (line.at as number) ?? Date.now() } as Line
        m.lines.push(l)
        const h = (l.h as number[] | undefined) ?? []
        const bpm = [...h].reverse().find((x) => x > 0) ?? null
        if (l.t === 'hr') m.latest = { at: l.at, g: l.g, bpm, kcal: l.kc ?? null }
        if (l.t === 'rec') m.rec = l
        for (const cb of m.listeners) cb({ sid, g: l.g, at: l.at, bpm, kcal: l.kc ?? null, rec: l.t === 'rec' ? l.st : null })
      },
    }
    const w = window as unknown as Record<string, unknown>
    w.__watchMock = m
    w.__spotterWatchMetrics = {
      async getWatchMetrics({ sid }: { sid: string }) {
        const lines = m.lines.filter((l) => l.sid === sid)
        return { sid, lines, segments: [], latest: m.latest, rec: m.rec, upTo: lines.length ? lines[lines.length - 1].n : 0 }
      },
      async ackWatchMetrics({ sid, upToLine }: { sid: string; upToLine: number }) {
        m.lines = m.lines.filter((l) => !(l.sid === sid && l.n <= upToLine))
        return { left: m.lines.filter((l) => l.sid === sid).length }
      },
      async dropWatchMetrics() {
        return { dropped: 0 }
      },
      async setGarminRecording({ on }: { on: boolean }) {
        m.recording = on
      },
      async openWatchApp() {
        m.asks++
        return { status: 'prompt-shown' }
      },
      async getGarminStatus() {
        return m.status
      },
      async addListener(_e: string, cb: (d: unknown) => void) {
        m.listeners.push(cb)
        return { remove: async () => undefined }
      },
    }
  })
}

async function installActivityMock(page: Page) {
  await page.addInitScript(() => {
    const m = {
      calls: [] as Array<{ m: string; a: Record<string, unknown> }>,
      queue: [] as Array<{ sid: string; c: string; at: number }>,
      listeners: [] as Array<(d: unknown) => void>,
      press(sid: string, c: string) {
        const cmd = { sid, c, at: Date.now() }
        m.queue.push(cmd)
        for (const cb of m.listeners) cb({ commands: [cmd] })
      },
    }
    const w = window as unknown as Record<string, unknown>
    w.__laMock = m
    w.__spotterLiveActivity = {
      async activityStart(a: Record<string, unknown>) {
        m.calls.push({ m: 'start', a })
      },
      async activityUpdate(a: Record<string, unknown>) {
        m.calls.push({ m: 'update', a })
      },
      async activityStop(a: Record<string, unknown>) {
        m.calls.push({ m: 'stop', a })
      },
      async activityDrain() {
        return { commands: m.queue.splice(0) }
      },
      async addListener(_e: string, cb: (d: unknown) => void) {
        m.listeners.push(cb)
        return { remove: async () => undefined }
      },
    }
  })
}

const push = (page: Page, sid: string, line: Record<string, unknown>) =>
  page.evaluate(([s, l]) => (window as unknown as { __watchMock: { push(s: string, l: unknown): void } }).__watchMock.push(s as string, l), [sid, line] as const)

/** The open session's id, straight from IndexedDB. */
const openSessionId = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<string>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const req = open.result.transaction('sessions').objectStore('sessions').getAll()
          req.onsuccess = () => {
            open.result.close()
            const s = (req.result as Array<{ id: string; endedAt: number | null }>).find((x) => x.endedAt == null)
            if (s) resolve(s.id)
            else reject(new Error('no open session'))
          }
        }
      }),
  )

/** Patches Settings (IndexedDB) and reloads, like support's setStartMode. */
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

const root = (page: Page) => page.locator('[data-focus-state]')
const primary = (page: Page) => page.locator('[data-focus-primary]')
const strip = (page: Page) => page.locator('[data-watch-strip]')
const hrChip = (page: Page) => page.locator('[data-hr-chip]')

/* ───────────────────────── the workout screen ───────────────────────── */

test('the workout screen with the watch: strip, open request, heart rate, kcal, recovery, DONE and History', async ({ page }) => {
  test.setTimeout(90_000)
  await installWatchMock(page)
  await page.clock.install()
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  const sid = await openSessionId(page)

  // The watch app is silent: the strip asks to open Spotter; its sheet shows the automatic request and asks again.
  await expect(strip(page)).toHaveAttribute('data-watch-strip', 'waiting')
  await expect(strip(page)).toHaveText('כדי להקליט, צריך לפתוח את ספוטר בשעון')
  await strip(page).click()
  const help = page.getByRole('dialog', { name: 'הקלטה בשעון' })
  await expect(help).toBeVisible()
  await expect(help.locator('[data-watch-ask]')).toContainText('בשעון מופיעה בקשה לפתוח את ספוטר')
  await help.getByRole('button', { name: 'פתיחת ספוטר בשעון' }).click()
  await expect.poll(() => page.evaluate(() => (window as unknown as { __watchMock: { asks: number } }).__watchMock.asks)).toBe(1)
  await page.keyboard.press('Escape')
  await expect(help).toBeHidden()

  // The watch starts recording and streams two minutes of heart rate, peaking at 160 (zone 4 of the watch's zones).
  const now = await page.evaluate(() => Date.now())
  const a = now - 120_000
  const h = Array.from({ length: 120 }, (_, i) => (i < 90 ? 120 : 160))
  await push(page, sid, { t: 'rec', g: 1, st: 'started', z: ZONES })
  await push(page, sid, { t: 'hr', g: 1, o: 0, e: 120_000, a, h, kc: 40 })
  await expect(strip(page)).toHaveCount(0)
  await expect(hrChip(page)).toHaveAccessibleName('דופק 160, אזור 4')
  await expect(hrChip(page)).toHaveAttribute('data-zone', '4')

  // 412 px wide: Garmin's kcal sit in the top bar, resting removed (40 − 75 kg × 2 min = 38).
  await page.setViewportSize({ width: 412, height: 915 })
  await expect(page.locator('[data-kcal-chip]')).toHaveAccessibleName('עד עכשיו 38 קק״ל פעילות (Garmin, בלי מנוחה)')
  await page.setViewportSize({ width: 360, height: 780 })
  await expect(page.locator('[data-kcal-chip]')).toHaveCount(0)

  // "▶ התחלת סט 1", ten seconds of the set at 160, then "✓ סט 1 בוצע" (3.0.1: two presses); 20 s into
  // the rest the heart rate is 130: the recovery line reads 160 ← 130, and under 400 px the kcal follow it there.
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await page.clock.fastForward(10_000)
  await push(page, sid, { t: 'hr', g: 1, o: 120, e: 130_000, a, h: Array(10).fill(160), kc: 41 })
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
  await page.clock.fastForward(20_000)
  const later = await page.evaluate(() => Date.now())
  const o = Math.floor((later - a) / 1000) - 3
  await push(page, sid, { t: 'hr', g: 1, o, e: later - a, a, h: [130, 130, 130], kc: 42 })
  const recovery = page.locator('[data-recovery]')
  await expect(recovery).toContainText('התאוששות')
  await expect(recovery).toContainText('160 ← 130')
  await expect(recovery).toContainText('קק״ל')

  // Skip the rest of the workout: DONE shows the heart rate, Garmin's kcal and that the watch records.
  for (let i = 0; i < 12; i++) {
    if ((await root(page).getAttribute('data-focus-state')) === 'done') break
    await page.clock.fastForward(4_100)
    await page.getByRole('button', { name: 'עוד', exact: true }).click()
    const menu = page.locator('[data-focus-menu]')
    await menu.getByRole('button', { name: 'דילוג על התרגיל' }).click()
    await expect(menu).toBeHidden()
  }
  await expect(root(page)).toHaveAttribute('data-focus-state', 'done')
  const done = page.locator('[data-done-garmin]')
  await expect(done).toContainText('מרבי 160')
  await expect(done).toContainText('Garmin, בלי מנוחה')
  await expect(done).toContainText('מקליט בשעון')

  // Save; the watch saves its recording afterwards (the drain runs on every route).
  await page.locator('[data-done-save]').click()
  await skipEffort(page)
  await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
  await push(page, sid, { t: 'rec', g: 1, st: 'saved', dur: 140_000, kc: 45, ha: 138, hm: 160 })
  // V3 row 19: the summary says how the recording ended; the watch restarted once, so it is two parts.
  await expect(page.locator('[data-recording-outcome]')).toHaveText('נשמר ב‑Garmin Connect')
  await push(page, sid, { t: 'rec', g: 2, st: 'saved', dur: 30_000, kc: 8, ha: 120, hm: 140, partial: true })
  await expect(page.locator('[data-recording-outcome]')).toHaveText('נשמר בשני חלקים')

  // History: the heart-rate card, a set's peak and the reading a minute later, Garmin's calories first.
  await page.goto(`./#/history/${sid}`)
  const card = page.locator('[data-session-hr]')
  await expect(card).toBeVisible()
  await expect(card.locator('[data-hr-readout]')).toContainText('ממוצע')
  await expect(card).toContainText('מהשעון: ספוטר ב‑Garmin')
  const mark = card.locator('[data-set-mark]').first()
  const box = (await mark.boundingBox())!
  await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2)
  await expect(card.locator('[data-hr-readout]')).toContainText('שיא בסט 160')
  await expect(page.getByRole('main')).toContainText('אזור 4')
  const energy = page.getByRole('button', { name: 'קלוריות, פרטים' })
  await expect(energy).toBeVisible()
  await energy.click()
  const sheet = page.getByRole('dialog', { name: 'קלוריות' })
  await expect(sheet).toContainText('Garmin (בלי מנוחה)')
  await expect(sheet).toContainText('Garmin, כולל מנוחה')
  // W3-A11: the note says "compares with the estimate" only when the sheet has an estimate (this session logged none).
  await expect(sheet.locator('[data-garmin-note]')).toContainText('האפליקציה מורידה אותה')
  await expect(sheet).not.toContainText('להשוות')
})

test('Garmin recording off (Garmin Strength instead): no strip, no nagging', async ({ page }) => {
  await installWatchMock(page)
  await onboard(page, { startMode: 'focus' })
  await patchSettings(page, { garminRecord: false })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await page.waitForTimeout(1_000)
  await expect(strip(page)).toHaveCount(0)
})

/* ───────────────────────── the live activity's card ───────────────────────── */

type Call = { m: string; a: Record<string, unknown> }
const calls = (page: Page) => page.evaluate(() => (window as unknown as { __laMock: { calls: Call[] } }).__laMock.calls)

test('the live activity card: start, a pause in the app, a Resume pressed on the card, stop on End', async ({ page }) => {
  await installActivityMock(page)
  await onboard(page)
  await (await activitySheet(page, 'start')).getByRole('button', { name: 'ריצה', exact: true }).click()
  await expect(page).toHaveURL(/#\/activity\/live$/)
  // No Garmin companion on this phone: no Garmin line.
  await expect(page.locator('[data-garmin-note]')).toHaveCount(0)

  await expect.poll(async () => (await calls(page)).filter((c) => c.m === 'start').length).toBe(1)
  const start = (await calls(page)).find((c) => c.m === 'start')!.a
  const sid = start.sid as string
  expect(start).toMatchObject({ type: 'run', label: 'ריצה', pausedMs: 0, locale: 'he' })
  // No past runs: "Still going?" at the type's maximum (6 h).
  expect(start.checkAt).toBe((start.startedAt as number) + 360 * 60_000)

  await page.getByRole('button', { name: 'השהיה', exact: true }).click()
  await expect(page.getByText('מושהה', { exact: true })).toBeVisible()
  await expect.poll(async () => (await calls(page)).some((c) => c.m === 'update' && typeof c.a.pausedAt === 'number')).toBe(true)

  // Resume pressed on the card: applied at once, and the card follows.
  await page.evaluate((s) => (window as unknown as { __laMock: { press(s: string, c: string): void } }).__laMock.press(s, 'resume'), sid)
  await expect(page.getByText('בתהליך', { exact: true })).toBeVisible()
  await expect.poll(async () => (await calls(page)).at(-1)).toMatchObject({ m: 'update', a: { sid, pausedAt: null } })

  // Discard: the card goes.
  await page.getByRole('button', { name: 'מחיקת הפעילות' }).click()
  await expect(page).toHaveURL(/#\/$/)
  await expect.poll(async () => (await calls(page)).at(-1)).toEqual({ m: 'stop', a: { sid } })
})

test('with Garmin, an activity on the phone says Garmin counts only what starts on the watch (D73)', async ({ page }) => {
  await installWatchMock(page)
  await installActivityMock(page)
  await onboard(page)
  const note = page.locator('[data-garmin-note]')
  const line = 'רק פעילות שמתחילים בשעון נספרת ב‑Garmin.'
  await (await activitySheet(page, 'log')).getByRole('button', { name: 'ריצה', exact: true }).click()
  await expect(page).toHaveURL(/#\/activity\/new\/run/)
  await expect(note).toHaveText(line)
  await page.goto('./#/')
  await (await activitySheet(page, 'start')).getByRole('button', { name: 'ריצה', exact: true }).click()
  await expect(page).toHaveURL(/#\/activity\/live$/)
  await expect(note).toHaveText(line)
})

test('Start for a type Health Connect imports defaults to the watch only; "Also on the phone" starts the stopwatch', async ({ page }) => {
  await installActivityMock(page)
  await onboard(page)
  await patchSettings(page, { healthConnectImport: { enabled: true, auto: ['run', 'treadmill', 'tennis'], walks: false } })
  const openStart = async () => {
    await (await activitySheet(page, 'start')).getByRole('button', { name: 'טניס', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: 'טניס' })
    await expect(sheet.locator('[data-start-source]')).toBeVisible()
    return sheet
  }
  let sheet = await openStart()
  const buttons = sheet.locator('[data-start-source] button')
  await expect(buttons.first()).toHaveText('רק בשעון · ייבוא אוטומטי')
  await buttons.first().click()
  await expect(sheet).toBeHidden()
  await expect(page.getByText('ההקלטה ב‑Garmin. הפעילות תיכנס לכאן אחרי הסנכרון.')).toBeVisible()
  await expect(page).toHaveURL(/#\/$/)
  expect(await calls(page)).toEqual([])

  sheet = await openStart()
  await sheet.getByRole('button', { name: 'גם בטלפון' }).click()
  await expect(page).toHaveURL(/#\/activity\/live$/)
  await expect.poll(async () => (await calls(page)).filter((c) => c.m === 'start').length).toBe(1)
})
