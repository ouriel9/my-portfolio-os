import { expect, test } from '@playwright/test'
import { benchSession, onboard } from './support'
test('debug settings link after a session', async ({ page }) => {
  page.on('console', (m) => console.log('CONSOLE', m.type(), m.text()))
  await onboard(page)
  await benchSession(page, '60', '8')
  await expect(page.getByRole('heading', { level: 1, name: 'אימון B' })).toBeVisible()
  const info = await page.evaluate(async () => {
    const o = await import('/src/app/overlays.ts')
    return { count: o.overlayCount(), any: o.anyOverlayOpen(), hash: location.hash, histLen: history.length, state: JSON.stringify(history.state) }
  })
  console.log('INFO', JSON.stringify(info))
  const link = page.getByRole('link', { name: 'הגדרות' })
  const box = await link.boundingBox()
  console.log('BOX', JSON.stringify(box))
  console.log('HIT', await page.evaluate(({ x, y }) => { const el = document.elementFromPoint(x, y); return el ? el.outerHTML.slice(0, 200) : 'none' }, { x: box!.x + box!.width / 2, y: box!.y + box!.height / 2 }))
  console.log('TOASTS', await page.evaluate(() => [...document.querySelectorAll('[data-sonner-toast]')].map((t) => t.textContent + ' ' + JSON.stringify(t.getBoundingClientRect())).join(' | ')))
  console.log('VARS', await page.evaluate(() => document.documentElement.getAttribute('style')))
  await link.click()
  await page.waitForTimeout(1000)
  console.log('AFTER', await page.evaluate(() => ({ hash: location.hash, state: JSON.stringify(history.state) })))
})
