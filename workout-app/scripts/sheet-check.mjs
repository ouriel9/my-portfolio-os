// Dev check: does ?sheet= mode finish? Usage: node scripts/sheet-check.mjs <baseUrl> <clipId> [timeoutSec]
import { chromium } from 'playwright'
const [,, base, id, tsec = '240'] = process.argv
const b = await chromium.launch()
const p = await b.newPage({ viewport: { width: 1200, height: 1200 } })
const logs = []
p.on('console', (m) => logs.push(`${m.type()}: ${m.text()}`))
p.on('pageerror', (e) => logs.push(`pageerror: ${e.message}`))
const t0 = Date.now()
await p.goto(`${base}/dev-demo.html?sheet=${id}`)
try {
  await p.waitForFunction(() => window.__demoReady === true, null, { timeout: Number(tsec) * 1000 })
  console.log('READY in', Math.round((Date.now() - t0) / 1000), 's')
} catch {
  console.log('NOT READY after', tsec, 's')
}
console.log(logs.filter((l) => !/vite|HMR|DevTools/.test(l)).slice(-15).join('\n'))
await b.close()
