/**
 * Navigation / history robustness (src/app/navigation.ts): deep links right after a reload,
 * onboarding leaving no history step behind, focused controls clear of the fixed bottom chrome.
 */
import { expect, test } from '@playwright/test'
import { onboard } from './support'

const EXERCISE = '#/exercises/cable-reverse-fly'

test('a deep link that lands while the app steps off a stale sheet entry is kept', async ({ page }) => {
  await onboard(page)
  // A sheet open on the web keeps one history entry above the page; a reload leaves it stale.
  await page.getByRole('button', { name: 'בחירת אימון אחר' }).click()
  await expect(page.getByRole('dialog', { name: 'בחירת אימון' })).toBeVisible()
  await expect.poll(() => page.evaluate(() => (history.state as { __fo?: number } | null)?.__fo)).toBe(1)
  // The race, made certain: the moment the reloaded app starts stepping back off that entry, a
  // deep link (notification tap, typed URL) changes the fragment before the step lands.
  await page.addInitScript((target) => {
    const back = history.back.bind(history)
    let fired = false
    history.back = () => {
      back()
      if (fired) return
      fired = true
      location.hash = target
    }
  }, EXERCISE)
  await page.reload()
  await expect(page.getByRole('heading', { level: 1, name: 'פרפר הפוך בפולי' })).toBeVisible()
  await page.waitForTimeout(1200)
  expect(new URL(page.url()).hash).toBe(EXERCISE)
  await expect(page.getByRole('heading', { level: 1, name: 'פרפר הפוך בפולי' })).toBeVisible()
  // Back from there is Train, as after any link.
  await page.goBack()
  await expect(page).toHaveURL(/#\/$/)
  await expect(page.getByRole('button', { name: 'בחירת אימון אחר' })).toBeVisible()
})

test('finishing onboarding leaves no sheet entry in history', async ({ page }) => {
  // Every overlay entry pushed over the Train page (none should be: the onboarding layer goes
  // with the onboarding page, it never gets an entry of its own over Train).
  await page.addInitScript(() => {
    const push = history.pushState.bind(history)
    const w = window as unknown as { __overTrain: number }
    w.__overTrain = 0
    history.pushState = (state: unknown, unused: string, url?: string | URL | null) => {
      push(state, unused, url)
      if ((state as { __fo?: number } | null)?.__fo && /^#?\/?$/.test(location.hash)) w.__overTrain++
    }
  })
  await onboard(page, { startMode: 'focus' })
  await page.waitForTimeout(800)
  expect(await page.evaluate(() => (window as unknown as { __overTrain: number }).__overTrain)).toBe(0)
  expect(await page.evaluate(() => (history.state as { __fo?: number } | null)?.__fo)).toBeUndefined()
  // So a deep link right away is not undone by a late step back.
  await page.goto(`./${EXERCISE}`)
  await page.waitForTimeout(800)
  expect(new URL(page.url()).hash).toBe(EXERCISE)
})

test('a control brought into view by focus or scrollIntoView lands clear of the tab bar', async ({ page }) => {
  await onboard(page)
  // A long settings page on a short screen (3.2.0, D59: each group is its own page, none longer than
  // a 390 × 844 screen on the web, where the native rows are hidden).
  await page.setViewportSize({ width: 390, height: 600 })
  await page.goto('./#/settings/watch')
  await expect(page.getByRole('heading', { level: 1 })).toBeVisible()
  const tabs = page.getByRole('navigation', { name: 'ניווט ראשי' })
  const barTop = (await tabs.boundingBox())!.y
  // Every focusable control below the fold, one by one: focused from the top of the page, and
  // scrolled to with block 'nearest' (the cue editor, keyboards, switch access do this).
  const below = await page.evaluate(() => {
    const els = [...document.querySelectorAll<HTMLElement>('main button, main [role="switch"], main a[href]')]
    return els.map((el, i) => ({ i, top: el.getBoundingClientRect().top + scrollY })).filter((x) => x.top > innerHeight).map((x) => x.i)
  })
  expect(below.length).toBeGreaterThan(0)
  for (const i of below.slice(0, 6)) {
    for (const how of ['focus', 'nearest'] as const) {
      const bottom = await page.evaluate(
        ([i, how]) => {
          scrollTo(0, 0)
          const el = [...document.querySelectorAll<HTMLElement>('main button, main [role="switch"], main a[href]')][i as number]
          if (how === 'focus') el.focus()
          else el.scrollIntoView({ block: 'nearest' })
          return el.getBoundingClientRect().bottom
        },
        [i, how] as const,
      )
      expect(bottom, `control ${i} (${how})`).toBeLessThanOrEqual(barTop)
    }
  }
})
