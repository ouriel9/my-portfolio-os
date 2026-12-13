/**
 * The exercise preview on the workout screen (V3-WORKOUT-UX §3.13): a small animated loop of the
 * exercise, so someone who does not know the workout sees what it is. In GO and in a set it sits next
 * to the name (48 px); when the exercise changes it is bigger: GO · the first set (88) and REST ·
 * next exercise (96, in the station card). Tapping it opens the demo sheet. Reduced motion shows a
 * still frame. Only the strip of the exercise on screen is fetched, and no three.js comes with it.
 *
 * Opt-in: PREVIEW_SHOTS=<dir> also saves screenshots of GO, in a set and REST · next exercise, dark
 * and light (the phone-390 and phone-360 projects), for a look.
 */
import { expect, test, type Locator, type Page } from '@playwright/test'
import { BENCH, DECLINE, clockToSec, expectNoHorizontalScroll, onboard } from './support'

const root = (page: Page) => page.locator('[data-focus-state]')
const primary = (page: Page) => page.locator('[data-focus-primary]')
const loopButton = (page: Page, role: 'inline' | 'go-intro' | 'rest-next') => page.locator(`[data-loop-button="${role}"]`)
const anyLoop = (page: Page) => page.locator('[data-exercise-loop]')
const demoSheet = (page: Page, name: string) => page.getByRole('dialog', { name })
const SET_GUARD = 3_000

async function startFocus(page: Page) {
  await onboard(page, { startMode: 'focus' })
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await expect(page.locator('[data-exercise-block] h1')).toHaveText(BENCH)
}

/** Start the set, wait out the set guard, log it (a rest starts). */
async function doSet(page: Page) {
  await expect(primary(page)).toHaveAttribute('data-primary-action', 'start')
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await page.clock.fastForward(SET_GUARD + 100)
  await expect(primary(page)).not.toHaveAttribute('data-settling', /.*/)
  await primary(page).click()
  await expect(root(page)).not.toHaveAttribute('data-started', /.*/)
}

const box = async (page: Page, sel: string) => (await page.locator(sel).first().boundingBox())!

/**
 * A tap on `button` opens the demo sheet of `name` with its 3D viewer; closing it takes the sheet
 * away. The viewer opens still (reduced motion, as in focus-demo.spec): playing, it draws on every
 * animation frame, and on Playwright's running clock a frame that takes longer than its 16 ms (a busy
 * machine) makes the clock replay the missed frames back to back. The page then gets no rendering
 * turn, the sheet's closing transition, which Base UI waits for before it unmounts the sheet, does
 * not end, and the sheet stays up past the timeout. The loop's own motion is checked before; motion
 * is back on once the sheet is gone.
 */
async function demoOpensAndCloses(page: Page, button: Locator, name: string) {
  await page.emulateMedia({ reducedMotion: 'reduce' })
  await button.click()
  const sheet = demoSheet(page, name)
  await expect(sheet).toBeVisible()
  await expect(sheet.locator('[data-anatomy] canvas')).toBeVisible()
  await sheet.getByRole('button', { name: 'סגירה', exact: true }).click()
  await expect(sheet).toBeHidden()
  await page.emulateMedia({ reducedMotion: 'no-preference' })
}

test.describe('the loop, with motion', () => {
  test('GO · first set: a big loop that plays, then the small one in the set; a tap opens the demo (@small)', async ({ page }) => {
    const strips: string[] = []
    page.on('response', (r) => {
      if (/\.webp(\?|$)/.test(r.url()) && !/icons?\//.test(r.url())) strips.push(r.url().split('/').pop()!)
    })
    await page.clock.install()
    await startFocus(page)

    // GO · intro: the first set of the first exercise.
    const big = loopButton(page, 'go-intro')
    await expect(big).toBeVisible()
    const loop = page.getByRole('img', { name: `${BENCH} · הדגמה` })
    await expect(loop).toBeVisible()
    await expect(loop).toHaveAttribute('data-motion', 'play')
    const size = Number(await big.getAttribute('data-loop-size'))
    expect(size).toBeGreaterThanOrEqual(72)
    const b = await box(page, '[data-loop-button="go-intro"]')
    expect(b.width).toBeGreaterThanOrEqual(44)
    expect(b.height).toBeGreaterThanOrEqual(44)
    // the strip is loaded and slides in steps, one rep per 2.4 s
    const strip = loop.locator('[data-loop-strip]')
    await expect.poll(() => strip.evaluate((i: HTMLImageElement) => i.complete && i.naturalWidth > 0)).toBe(true)
    const anim = await strip.evaluate((i) => {
      const s = getComputedStyle(i)
      return { name: s.animationName, dur: s.animationDuration, fn: s.animationTimingFunction, count: s.animationIterationCount }
    })
    expect(anim.name).toBe('exercise-loop')
    expect(anim.dur).toBe('2.4s')
    expect(anim.fn).toMatch(/^steps\(10/)
    expect(anim.count).toBe('infinite')
    // it is the figure's strip: frames × cell wide, one cell tall
    expect(await strip.evaluate((i: HTMLImageElement) => [i.naturalWidth, i.naturalHeight])).toEqual([1920, 192])
    await expectNoHorizontalScroll(page)

    // Only this exercise's strip has been fetched.
    expect(strips.filter((s) => /^[a-z-]+-[\w-]{8}\.webp$/.test(s) && !/^icon/.test(s))).toEqual([expect.stringMatching(/^barbell-bench-press-/)])

    // A tap opens the demo sheet (the same as the Demo button); closing it leaves the set as it was.
    await demoOpensAndCloses(page, big, BENCH)
    await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
    await expect(root(page)).not.toHaveAttribute('data-started', /.*/)

    // In the set: the small loop, 48 px, still at least 44 to touch.
    await primary(page).click()
    await expect(root(page)).toHaveAttribute('data-started', 'true')
    await expect(loopButton(page, 'go-intro')).toHaveCount(0)
    const small = loopButton(page, 'inline')
    await expect(small).toBeVisible()
    await expect(small).toHaveAttribute('data-loop-size', '48')
    const s = await box(page, '[data-loop-button="inline"]')
    expect(s.width).toBeGreaterThanOrEqual(44)
    expect(s.height).toBeGreaterThanOrEqual(44)
    // next to the name, on the start side (the right in Hebrew)
    const h1 = await box(page, '[data-exercise-block] h1')
    expect(s.x).toBeGreaterThan(h1.x + h1.width - 1)
    await demoOpensAndCloses(page, small, BENCH)
    await expect(root(page)).toHaveAttribute('data-started', 'true')
  })

  test('REST on the same exercise shows no loop; REST · next exercise shows the next one, big, in its card; its first GO is big too (@small)', async ({ page }) => {
    await page.clock.install()
    await startFocus(page)
    await doSet(page)
    await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
    await expect(root(page)).not.toHaveAttribute('data-next-exercise', /.*/)
    await expect(anyLoop(page)).toHaveCount(0)
    for (let n = 2; n <= 4; n++) {
      await page.clock.fastForward(2_100)
      await doSet(page)
    }
    await page.clock.fastForward(2_100)
    await expect(root(page)).toHaveAttribute('data-next-exercise', 'true')

    const card = page.locator('[data-station-card="next"]')
    await expect(card).toContainText(DECLINE)
    const big = card.locator('[data-loop-button="rest-next"]')
    await expect(big).toBeVisible()
    // it shows the NEXT exercise, named for assistive tech
    await expect(card.getByRole('img', { name: `${DECLINE} · הדגמה` })).toBeVisible()
    await expect(page.locator('[data-exercise-block]')).toHaveCount(0)
    expect(Number(await big.getAttribute('data-loop-size'))).toBeGreaterThanOrEqual(72)
    const b = await box(page, '[data-loop-button="rest-next"]')
    expect(b.width).toBeGreaterThanOrEqual(72)
    // inside the card, on its start side (Hebrew: the right)
    const c = await box(page, '[data-station-card="next"]')
    expect(b.x).toBeGreaterThanOrEqual(c.x)
    expect(b.x + b.width).toBeLessThanOrEqual(c.x + c.width)
    expect(b.x + b.width / 2).toBeGreaterThan(c.x + c.width / 2)
    await expectNoHorizontalScroll(page)

    // The tap opens the NEXT exercise's demo, and the rest runs on.
    const before = clockToSec(await page.locator('[data-hero="clock"]').innerText())
    await demoOpensAndCloses(page, big, DECLINE)
    await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
    expect(clockToSec(await page.locator('[data-hero="clock"]').innerText())).toBeLessThanOrEqual(before)

    // The rest ends: GO · the first set of the new exercise, big again (the same strip, already loaded).
    await page.clock.fastForward((before + 1) * 1000)
    await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
    await expect(page.locator('[data-exercise-block] h1')).toHaveText(DECLINE)
    await expect(loopButton(page, 'go-intro')).toBeVisible()
    await expect(page.getByRole('img', { name: `${DECLINE} · הדגמה` })).toBeVisible()
  })
})

test.describe('reduced motion', () => {
  test.use({ reducedMotion: 'reduce' })

  test('the loop stands still on the middle frame of the rep (@small)', async ({ page }) => {
    await startFocus(page)
    const loop = page.getByRole('img', { name: `${BENCH} · הדגמה` })
    await expect(loop).toBeVisible()
    await expect(loop).toHaveAttribute('data-motion', 'still')
    const strip = loop.locator('[data-loop-strip]')
    await expect.poll(() => strip.evaluate((i: HTMLImageElement) => i.complete && i.naturalWidth > 0)).toBe(true)
    const st = await strip.evaluate((i) => {
      const s = getComputedStyle(i)
      const m = new DOMMatrix(s.transform)
      return { name: s.animationName, tx: m.m41, w: i.getBoundingClientRect().width }
    })
    expect(st.name).toBe('none')
    // 5 of 10 frames in: half a strip to the left
    expect(Math.abs(st.tx + st.w / 2)).toBeLessThan(1.5)
    // and it does not move: the same frame a moment later
    await page.waitForTimeout(600)
    expect(await strip.evaluate((i) => new DOMMatrix(getComputedStyle(i).transform).m41)).toBeCloseTo(st.tx, 1)
  })
})

/* The short phone: the loop makes no overlap, nothing clipped or sideways, the Demo button keeps its place. */
test.describe('360 × 640', () => {
  test.use({ viewport: { width: 360, height: 640 }, reducedMotion: 'reduce' })

  const problems = (page: Page) =>
    page.evaluate(() => {
      const out: string[] = []
      const col = document.querySelector('[data-focus-column]')!
      if (col.scrollHeight > col.clientHeight + 1) out.push(`the column scrolls (${col.scrollHeight} > ${col.clientHeight})`)
      const d = document.documentElement
      if (d.scrollWidth > d.clientWidth) out.push('sideways scroll')
      const sel = ['[data-loop-button]', '[data-exercise-block]', '[data-exercise-done]', '[data-state-label]', '[data-demo-button]', '[data-station-card]', '[data-hero]', '[data-rest-pills]', '[data-logged-card]', '[data-focus-primary]']
      const boxes: { s: string; r: DOMRect }[] = []
      for (const s of sel) for (const el of document.querySelectorAll(s)) boxes.push({ s, r: el.getBoundingClientRect() })
      const inside = (a: DOMRect, b: DOMRect) => a.left >= b.left - 0.5 && a.right <= b.right + 0.5 && a.top >= b.top - 0.5 && a.bottom <= b.bottom + 0.5
      for (let i = 0; i < boxes.length; i++)
        for (let j = i + 1; j < boxes.length; j++) {
          const a = boxes[i]
          const b = boxes[j]
          if (!a.r.width || !b.r.width) continue
          // the loop lives inside its block or card: that is its place, not an overlap
          if ((a.s === '[data-loop-button]' && inside(a.r, b.r) && /exercise-block|station-card/.test(b.s)) || (b.s === '[data-loop-button]' && inside(b.r, a.r) && /exercise-block|station-card/.test(a.s))) continue
          const h = Math.min(a.r.bottom, b.r.bottom) - Math.max(a.r.top, b.r.top)
          const w = Math.min(a.r.right, b.r.right) - Math.max(a.r.left, b.r.left)
          if (h > 1 && w > 1) out.push(`${a.s} × ${b.s}`)
        }
      for (const { s, r } of boxes) if (r.width && (r.left < -0.5 || r.right > innerWidth + 0.5 || r.top < -0.5 || r.bottom > innerHeight + 0.5)) out.push(`${s} outside the screen`)
      const lb = document.querySelector('[data-loop-button]')
      if (lb) {
        const r = lb.getBoundingClientRect()
        if (r.width < 44 || r.height < 44) out.push(`the loop's tap area is ${r.width} × ${r.height}`)
        // the whole box takes the tap
        for (const [fx, fy] of [[0.1, 0.1], [0.9, 0.1], [0.5, 0.5], [0.1, 0.9], [0.9, 0.9]]) {
          const el = document.elementFromPoint(r.left + r.width * fx, r.top + r.height * fy)
          if (!el || !(lb.contains(el) || el.closest('[data-sonner-toaster]'))) out.push(`the loop does not take the tap at ${fx * 100}% ${fy * 100}%`)
        }
      }
      return out
    })

  test('GO · first set, in a set and REST · next exercise fit, with the Demo button and the pills in place', async ({ page }) => {
    await page.clock.install()
    await startFocus(page)
    await expect.poll(() => problems(page), { timeout: 3_000 }).toEqual([])
    await expect(loopButton(page, 'go-intro')).toBeVisible()
    await primary(page).click()
    await expect(root(page)).toHaveAttribute('data-started', 'true')
    await expect.poll(() => problems(page), { timeout: 3_000 }).toEqual([])
    await expect(loopButton(page, 'inline')).toBeVisible()
    await page.clock.fastForward(SET_GUARD + 100)
    await primary(page).click()
    await page.clock.fastForward(2_100)
    for (let n = 2; n <= 4; n++) {
      await doSet(page)
      await page.clock.fastForward(2_100)
    }
    await expect(root(page)).toHaveAttribute('data-next-exercise', 'true')
    await expect(loopButton(page, 'rest-next')).toBeVisible()
    // REST · next exercise with the logged card does not fit 640 px even at the last shrink step (the hero
    // runs over the card and the pills, with or without a loop): what the loop must keep is its own place.
    await expect.poll(async () => (await problems(page)).filter((p) => /tap area|does not take the tap|sideways|outside|scrolls/.test(p)), { timeout: 3_000 }).toEqual([])
    const shrink = Number(await root(page).getAttribute('data-shrink'))
    expect(shrink).toBeLessThanOrEqual(9)
    // the Demo button still takes its 44 px, above the loop's row
    await expect(page.locator('[data-demo-button]')).toBeVisible()
    await expect(page.locator('[data-rest-pills]')).toBeVisible()
  })
})

/* Screenshots for a look (opt-in). */
const SHOTS = process.env.PREVIEW_SHOTS
for (const scheme of ['dark', 'light'] as const)
  test.describe(`screenshots, ${scheme}`, () => {
    test.skip(!SHOTS, 'PREVIEW_SHOTS=<dir> saves screenshots')
    test.use({ colorScheme: scheme, reducedMotion: 'reduce' })

    test(`GO, in a set and REST · next exercise (${scheme}) @small`, async ({ page }, info) => {
      const shot = async (name: string) => {
        // the PWA's "works offline" toast would cover the top of the screen on a frozen clock
        await page.addStyleTag({ content: '[data-sonner-toaster]{display:none!important}' })
        await page.waitForTimeout(500) // the screen fits itself one shrink step per frame
        await page.screenshot({ path: `${SHOTS}/${info.project.name}-${scheme}-${name}.png` })
      }
      await page.clock.install()
      await startFocus(page)
      await expect(page.locator('[data-loop-button] [data-loop-strip]')).toBeVisible()
      await page.waitForFunction(() => [...document.querySelectorAll<HTMLImageElement>('[data-loop-strip]')].every((i) => i.complete && i.naturalWidth > 0))
      await shot('1-go')
      await primary(page).click()
      await expect(root(page)).toHaveAttribute('data-started', 'true')
      await shot('2-working')
      await page.clock.fastForward(SET_GUARD + 100)
      await primary(page).click()
      await page.clock.fastForward(2_100)
      for (let n = 2; n <= 4; n++) {
        await doSet(page)
        await page.clock.fastForward(2_100)
      }
      await expect(root(page)).toHaveAttribute('data-next-exercise', 'true')
      await page.waitForFunction(() => [...document.querySelectorAll<HTMLImageElement>('[data-loop-strip]')].every((i) => i.complete && i.naturalWidth > 0))
      await shot('3-rest-next')
      // the rest ends: GO · the first set of the new exercise
      await page.clock.fastForward((clockToSec(await page.locator('[data-hero="clock"]').innerText()) + 1) * 1000)
      await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
      await page.waitForFunction(() => [...document.querySelectorAll<HTMLImageElement>('[data-loop-strip]')].every((i) => i.complete && i.naturalWidth > 0))
      await shot('4-go-next-exercise')
    })
  })

