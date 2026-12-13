/**
 * The 3D demo on the workout screen (3.0.1): a "הדגמה" button in GO and REST opens a full-height
 * sheet with the viewer; closing it leaves the very same set current and the rest running; the
 * same viewer is at the top of "פרטים".
 */
import { expect, test, type Page } from '@playwright/test'
import { BENCH, clockToSec, expectNoHorizontalScroll, onboard } from './support'

test.use({ reducedMotion: 'reduce' })

const root = (page: Page) => page.locator('[data-focus-state]')
const demoButton = (page: Page) => page.locator('[data-demo-button]')
const progress = (page: Page) => page.getByRole('progressbar', { name: /^(התקדמות האימון|Workout progress)/ })

/**
 * One set, 3.0.1 style (§2.5): "▶ התחלת סט" starts it, the 3 s set guard is waited out, then
 * "✓ סט בוצע" logs it and the rest starts. `wait` is the fake clock when the test installed one.
 */
async function doSet(page: Page, wait: (ms: number) => Promise<void>, check?: () => Promise<void>) {
  const primary = page.locator('[data-focus-primary]')
  await expect(primary).toHaveAttribute('data-primary-action', 'start')
  await primary.click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await expect(demoButton(page)).toBeVisible()
  if (check) await check()
  await wait(3_100)
  await expect(primary).not.toHaveAttribute('data-settling', /.*/)
  await primary.click()
}

async function startFocus(page: Page) {
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(BENCH)
}

test('Demo opens the viewer in a sheet, closing it returns to the same set and the rest goes on', async ({ page }) => {
  await startFocus(page)
  await expect(demoButton(page)).toBeVisible()
  await expect.poll(() => demoProblems(page), { timeout: 3_000 }).toEqual([])
  await expectNoHorizontalScroll(page)

  // GO: the sheet is titled with the exercise and shows the viewer's canvas.
  await demoButton(page).click()
  const sheet = page.getByRole('dialog', { name: BENCH })
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-focus-demo] [data-anatomy] canvas')).toBeVisible()
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(BENCH)
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '0')

  // REST: start and log the set, open the sheet over the countdown, close it: still the same rest, nothing logged twice.
  await doSet(page, (ms) => page.waitForTimeout(ms))
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '1')
  await expect(demoButton(page)).toBeVisible()
  const before = clockToSec(await page.locator('[data-hero="clock"]').innerText())
  await demoButton(page).click()
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-anatomy] canvas')).toBeVisible()
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
  await expect(progress(page)).toHaveAttribute('aria-valuenow', '1')
  const after = clockToSec(await page.locator('[data-hero="clock"]').innerText())
  expect(after).toBeLessThanOrEqual(before)
  expect(before - after).toBeLessThanOrEqual(15)
})

test('the viewer is also at the top of the details (one tap opens it); Sets and Previous sessions are open', async ({ page }) => {
  await startFocus(page)
  await page.locator('[data-utility="details"]').click()
  await expect(page).toHaveURL(/#\/focus\/details$/)
  const details = page.locator('[data-focus-details]')
  const row = (name: string) => details.getByRole('button', { name, exact: true })
  // The accordion: the sets and the last sessions open, the rest closed.
  await expect(row('סטים')).toHaveAttribute('aria-expanded', 'true')
  await expect(row('אימונים קודמים')).toHaveAttribute('aria-expanded', 'true')
  for (const name of ['הדגמה', 'טכניקה', 'כיוון והתמקמות', 'הערות']) await expect(row(name)).toHaveAttribute('aria-expanded', 'false')
  await expect(details.locator('canvas')).toHaveCount(0)
  await row('הדגמה').click()
  const viewer = details.locator('[data-focus-details-demo]')
  await expect(viewer.locator('[data-anatomy] canvas')).toBeVisible()
  // It comes before the technique cues and the setup card.
  const sections = details.locator('section')
  await expect(sections.first().locator('[data-focus-details-demo]')).toHaveCount(1)
})

test('the sheet and the details open on the whole figure (Clay) whatever mode the device remembers, and leave it alone', async ({ page }) => {
  await startFocus(page)
  // The device remembers the work map (it also is the default): the exercise page opens on it.
  await page.evaluate(() => localStorage.setItem('forma.demo3d.mode', 'work'))
  const modes = (scope: ReturnType<Page['locator']>) => scope.getByRole('group', { name: 'תצוגת הדמות' })

  await demoButton(page).click()
  const sheet = page.getByRole('dialog', { name: BENCH })
  await expect(sheet.locator('[data-anatomy] canvas')).toBeVisible()
  await expect(modes(sheet).getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await expect(modes(sheet).getByRole('button', { name: 'מפת עבודה', exact: true })).toHaveAttribute('aria-pressed', 'false')
  // No work-map legend over the whole figure, and the controls still work (a pick holds for this viewer only).
  await expect(sheet.getByRole('region', { name: 'מקרא מפת העבודה' })).toHaveCount(0)
  await modes(sheet).getByRole('button', { name: 'שרירים', exact: true }).click()
  await expect(modes(sheet).getByRole('button', { name: 'שרירים', exact: true })).toHaveAttribute('aria-pressed', 'true')
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBe('work')
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()

  // Opened again it is back on the whole figure.
  await demoButton(page).click()
  await expect(modes(sheet).getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute('aria-pressed', 'true')
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()

  // The viewer in the details: the same.
  await page.locator('[data-utility="details"]').click()
  await expect(page).toHaveURL(/#\/focus\/details$/)
  await page.getByRole('button', { name: 'הדגמה', exact: true }).click()
  const viewer = page.locator('[data-focus-details-demo]')
  await expect(viewer.locator('[data-anatomy] canvas')).toBeVisible()
  await expect(modes(viewer).getByRole('button', { name: 'חימר', exact: true })).toHaveAttribute('aria-pressed', 'true')
  expect(await page.evaluate(() => localStorage.getItem('forma.demo3d.mode'))).toBe('work')

  // The exercise page still opens on what the device remembers.
  await page.goto('./#/exercises/barbell-bench-press')
  await expect(page.getByRole('heading', { level: 1, name: BENCH })).toBeVisible()
  await page.getByRole('button', { name: 'הדגמה', exact: true }).click()
  await expect(modes(page.locator('main')).getByRole('button', { name: 'מפת עבודה', exact: true })).toHaveAttribute('aria-pressed', 'true')
})

/**
 * What would stop the Demo button from working or sitting cleanly: fewer than 44 rows that take the tap
 * (the pill is 34 px, its touch area reaches 5 px past it each way; a toast passing over is not
 * counted), the pill running into the blocks above or below it, and the overlaps a short screen can
 * cause (the hero over the state-label row, the late line under "עוד 30 שנ׳").
 */
function demoProblems(page: Page) {
  return page.evaluate(() => {
    const out: string[] = []
    const btn = document.querySelector('[data-demo-button]')
    if (!btn) return ['no Demo button']
    const b = btn.getBoundingClientRect()
    for (const fx of [0.2, 0.5, 0.8]) {
      let rows = 0
      let lost = ''
      for (let y = Math.floor(b.top) - 10; y < Math.ceil(b.bottom) + 10; y++) {
        const el = document.elementFromPoint(b.left + b.width * fx, y)
        if (el && (btn.contains(el) || el.closest('[data-sonner-toaster]'))) rows++
        else if (el && y >= b.top && y < b.bottom) lost ||= `${el.tagName.toLowerCase()} "${(el.textContent ?? '').trim().slice(0, 16)}" at ${Math.round(y - b.top)} px`
      }
      if (rows < 44) out.push(`at ${Math.round(fx * 100)}% only ${rows} px take the tap${lost ? `; the pill loses it to ${lost}` : ''}`)
    }
    const row = btn.parentElement!.getBoundingClientRect()
    for (const sib of [btn.parentElement!.previousElementSibling, btn.parentElement!.nextElementSibling]) {
      const r = sib?.getBoundingClientRect()
      if (r && r.height > 0 && Math.min(r.bottom, b.bottom) - Math.max(r.top, b.top) > 0.5) out.push(`the pill runs into ${sib!.getAttribute('class')?.slice(0, 24) ?? sib!.tagName}`)
    }
    if (b.top < row.top - 8 || b.bottom > row.bottom + 8) out.push('the pill is taller than its row and the gaps')
    const overlap = (a: Element | null, c: Element | null) => {
      if (!a || !c) return false
      const r = a.getBoundingClientRect()
      const q = c.getBoundingClientRect()
      return Math.min(r.bottom, q.bottom) - Math.max(r.top, q.top) > 1 && Math.min(r.right, q.right) - Math.max(r.left, q.left) > 1
    }
    if (overlap(document.querySelector('[data-hero]'), btn.parentElement)) out.push('the hero overlaps the state-label row')
    if (overlap(document.querySelector('[data-late-line]'), document.querySelector('[data-rest-pills]'))) out.push('the late line runs under the rest pills')
    return out
  })
}

test.describe('a short phone, 360 × 640', () => {
  test.use({ viewport: { width: 360, height: 640 } })

  test('the Demo button takes the tap on all of its 44 px and nothing runs over it: GO, REST and GO · late with a load', async ({ page }) => {
    await page.clock.install()
    await startFocus(page)
    // A load, as in a real session: the GO hero is then fitted to the full width.
    await page.locator('[data-change]').click()
    const pad = page.getByRole('dialog', { name: 'שינוי משקל וחזרות' })
    for (const ch of '102.5') await pad.getByRole('button', { name: ch === '.' ? 'נקודה עשרונית' : ch, exact: true }).click()
    await pad.getByRole('button', { name: 'שמירה', exact: true }).last().click()
    await expect(pad).toBeHidden()
    // The screen fits itself to the height one shrink step per frame: poll until it settles.
    await expect.poll(() => demoProblems(page), { timeout: 3_000 }).toEqual([])

    // In the set (GO · started) the button takes the tap too, then the set is logged and the rest starts.
    await doSet(page, (ms) => page.clock.fastForward(ms), () => expect.poll(() => demoProblems(page), { timeout: 3_000 }).toEqual([]))
    await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
    await expect.poll(() => demoProblems(page), { timeout: 3_000 }).toEqual([])

    await page.clock.fastForward((clockToSec(await page.locator('[data-hero="clock"]').innerText()) + 6) * 1000)
    await expect(root(page)).toHaveAttribute('data-late', 'true')
    await expect.poll(() => demoProblems(page), { timeout: 3_000 }).toEqual([])
    await expectNoHorizontalScroll(page)

    // And it still opens the sheet from there.
    await demoButton(page).click()
    await expect(page.getByRole('dialog', { name: BENCH })).toBeVisible()
  })
})

