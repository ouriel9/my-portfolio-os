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
  await page.getByRole('link', { name: 'הגדרות' }).click()
  await page.waitForTimeout(1000)
  console.log('AFTER', await page.evaluate(() => ({ hash: location.hash, state: JSON.stringify(history.state) })))
})
