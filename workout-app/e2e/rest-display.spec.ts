/**
 * The rest display on the phone (3.2.0, requests §9, DECISIONS D57 and D64): Settings.restCountUp
 * and Settings.restShowTotal on focus mode's rest hero, the workout screen's rest dock, the keypad
 * strip and the workout bar. The bar and the colours keep the time left; past the end the count
 * reads "+0:26" in both directions.
 *
 * REST_SHOTS=<dir> also writes the screens (he) there; REST_SCHEME=light|dark picks the theme.
 */
import { expect, test, type Page } from '@playwright/test'
import { clockToSec, enterSet, onboard, setStartMode, tickSet } from './support'

const SHOTS = process.env.REST_SHOTS

// No slide-in: the dock is drawn in place under the fake clock.
test.use({ reducedMotion: 'reduce' })
const SCHEME = process.env.REST_SCHEME
if (SCHEME === 'light' || SCHEME === 'dark') test.use({ colorScheme: SCHEME })
const BENCH = 'לחיצת חזה במוט על ספסל שטוח'

async function setRestDisplay(page: Page, restCountUp: boolean, restShowTotal: boolean) {
  await page.evaluate(
    ([up, total]) =>
      new Promise<void>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const idb = open.result
          const tx = idb.transaction('settings', 'readwrite')
          const store = tx.objectStore('settings')
          const get = store.get('app')
          get.onsuccess = () => store.put({ ...(get.result ?? { id: 'app' }), restCountUp: up, restShowTotal: total })
          tx.oncomplete = () => {
            idb.close()
            resolve()
          }
          tx.onerror = () => reject(tx.error)
        }
      }),
    [restCountUp, restShowTotal] as const,
  )
  await page.reload()
  await expect(page.getByRole('main')).toBeVisible()
}

const shot = async (page: Page, name: string) => {
  if (!SHOTS) return
  // The fake clock holds the dock's fade-in: draw it as it ends.
  await page.addStyleTag({ content: '[data-sonner-toaster]{display:none!important} [data-rest-dock]{opacity:1!important}' })
  await page.waitForTimeout(300)
  await page.screenshot({ path: `${SHOTS}/${test.info().project.name}-${SCHEME ?? 'default'}-${name}.png` })
}

const root = (page: Page) => page.locator('[data-focus-state]')
const primary = (page: Page) => page.locator('[data-focus-primary]')
const hero = (page: Page) => page.locator('[data-hero="clock"]')

/** Focus mode: one set (start, the guard, done), so the rest runs. */
async function focusRest(page: Page) {
  await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
  await expect(page).toHaveURL(/#\/focus$/)
  await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-started', 'true')
  await page.clock.fastForward(3_100)
  await primary(page).click()
  await expect(root(page)).toHaveAttribute('data-focus-state', 'rest')
}

test.describe('rest display', () => {
  test('default: the time left, no total @small', async ({ page }) => {
    await page.clock.install()
    await onboard(page, { startMode: 'focus' })
    await focusRest(page)
    await page.clock.fastForward(5_000)
    const left = clockToSec(await hero(page).innerText())
    expect(left).toBeGreaterThan(150)
    await expect(page.locator('[data-rest-total]')).toHaveCount(0)
    await shot(page, 'focus-rest-default')
  })

  test('focus mode: counts up from 0:00, the total under it; the overtime reads +m:ss @small', async ({ page }) => {
    await page.clock.install()
    await onboard(page, { startMode: 'focus' })
    await setRestDisplay(page, true, true)
    await focusRest(page)
    await page.clock.fastForward(12_000)
    const up = clockToSec(await hero(page).innerText())
    expect(up).toBeGreaterThanOrEqual(10)
    expect(up).toBeLessThan(20)
    await expect(hero(page)).toHaveAttribute('aria-label', 'זמן מנוחה שעבר')
    await expect(page.locator('[data-rest-total]')).toHaveText(/^מתוך\s*3:00$/)
    await shot(page, 'focus-rest-up-total')
    // Past the end: GO, with the time since the rest ended as "+m:ss".
    await page.clock.fastForward(200_000)
    await expect(root(page)).toHaveAttribute('data-focus-state', 'go')
    await expect(page.locator('[data-late-line]')).toContainText(/\+\d+:\d\d/)
    await shot(page, 'focus-late')
  })

  test('the workout screen: the dock and the keypad strip read "0:12 / 3:00" @small', async ({ page }) => {
    await page.clock.install()
    await onboard(page)
    await setStartMode(page, 'classic')
    await setRestDisplay(page, true, true)
    await page.getByRole('button', { name: 'התחלת אימון A', exact: true }).click()
    await expect(page).toHaveURL(/#\/workout$/)
    await enterSet(page, BENCH, 1, '60', '8')
    await tickSet(page, BENCH, 1)
    const dock = page.getByRole('region', { name: 'טיימר מנוחה', exact: true })
    await expect(dock).toBeVisible()
    await page.clock.fastForward(12_000)
    const timer = dock.getByRole('timer').first()
    await expect(timer).toContainText(/^\s*0:1\d\s*\/\s*3:00\s*$/)
    await shot(page, 'workout-dock-up-total')
    // Past the end: the green dock counts the overtime as "+m:ss".
    await page.clock.fastForward(200_000)
    await expect(page.locator('[data-rest-late]')).toContainText(/\+\d+:\d\d/)
    await shot(page, 'workout-dock-late')
  })
})
