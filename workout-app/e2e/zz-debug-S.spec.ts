import { expect, test } from '@playwright/test'
import { benchSession, onboard } from './support'
test('debug settings link after a session', async ({ page }) => {
  await page.addInitScript(() => {
    const p = history.pushState.bind(history), r = history.replaceState.bind(history), b = history.back.bind(history)
    ;(window as any).__log = []
    history.pushState = (...a: any[]) => { (window as any).__log.push('push ' + JSON.stringify(a[0]) + ' ' + a[2]); return (p as any)(...a) }
    history.replaceState = (...a: any[]) => { (window as any).__log.push('replace ' + JSON.stringify(a[0]) + ' ' + a[2]); return (r as any)(...a) }
    history.back = () => { (window as any).__log.push('back'); return b() }
    addEventListener('popstate', (e) => (window as any).__log.push('popstate ' + JSON.stringify(e.state)))
    addEventListener('hashchange', () => (window as any).__log.push('hashchange ' + location.hash))
    addEventListener('click', (e) => (window as any).__log.push('click-capture ' + (e.target as Element).tagName + ' prevented=' + e.defaultPrevented), true)
    addEventListener('click', (e) => (window as any).__log.push('click-bubble prevented=' + e.defaultPrevented + ' btn=' + e.button + ' detail=' + e.detail))
    addEventListener('pointerdown', (e) => (window as any).__log.push('pointerdown ' + (e.target as Element).tagName), true)
  })
  await onboard(page)
  const settings = page.getByRole('link', { name: 'הגדרות' })
  if (!process.env.NOSESSION) {
    await benchSession(page, '60', '8')
    await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
  }
  await page.evaluate(() => ((window as any).__log.length = 0))
  await settings.click()
  await page.waitForTimeout(1000)
  console.log('LOG', JSON.stringify(await page.evaluate(() => (window as any).__log)))
  console.log('AFTER', await page.evaluate(() => location.hash))
})
