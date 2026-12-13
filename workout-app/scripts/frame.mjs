// Dev helper: render one clip frame from the static harness. Usage: node scripts/frame.mjs <base> <clip> <t> <az> <el> <out.png>
import { chromium } from 'playwright'
const [, , base, clip, t, az, el, out] = process.argv
const b = await chromium.launch()
const p = await b.newPage({ viewport: { width: 640, height: 480 } })
await p.goto(`${base}/dev-demo.html?clip=${clip}&t=${t}&az=${az}&el=${el}`)
await p.waitForFunction(() => window.__demoReady === true, null, { timeout: 180000 })
await p.waitForTimeout(500)
await p.screenshot({ path: out })
await b.close()
