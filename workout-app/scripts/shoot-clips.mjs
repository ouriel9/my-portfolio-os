#!/usr/bin/env node
/**
 * Contact-sheet shooter for the 3D exercise clips.
 *
 *   npx vite --port 5199 --strictPort &              # dev server
 *   node scripts/shoot-clips.mjs --url http://localhost:5199 [--out ./.shots] [--cell 300] [clip-id ...]
 *   node scripts/shoot-clips.mjs --url ... --frame barbell-bench-press:0.5:30:12   # single frame (id:t:az:el)
 *
 * With no ids, every registered clip is shot. Each sheet is saved as
 * <out>/<clip-id>.png and the validator report is printed. Exit code 1 if any
 * clip fails validation.
 */
import { chromium } from 'playwright'
import { mkdirSync } from 'node:fs'
import { resolve, join } from 'node:path'

const argv = process.argv.slice(2)
const opt = (name, def) => {
  const i = argv.indexOf(`--${name}`)
  if (i < 0) return def
  const v = argv[i + 1]
  argv.splice(i, 2)
  return v
}
const url = (opt('url', 'http://localhost:5173') || '').replace(/\/$/, '')
const out = resolve(opt('out', './.shots'))
const cell = Number(opt('cell', '300'))
const frames = []
for (let f = opt('frame'); f; f = opt('frame')) frames.push(f)
const ids = argv.filter((a) => !a.startsWith('--'))

mkdirSync(out, { recursive: true })
const browser = await chromium.launch({ args: ['--enable-unsafe-swiftshader', '--ignore-gpu-blocklist'] })
const page = await browser.newPage({ viewport: { width: 4 * cell + 48, height: 900 }, deviceScaleFactor: 1 })
page.on('pageerror', (e) => console.error('[page error]', e.message))
page.on('console', (m) => {
  if (m.type() === 'error') console.error('[console]', m.text())
})

async function waitReady(timeout = 180_000) {
  await page.waitForFunction(() => window.__demoReady === true, null, { timeout, polling: 250 })
}

let failed = false
try {
  let list = ids
  if (!list.length && !frames.length) {
    await page.goto(`${url}/dev-demo.html?list`)
    await waitReady()
    list = await page.$$eval('[data-clip]', (els) => els.map((e) => e.getAttribute('data-clip')))
  }
  for (const id of list) {
    const t0 = Date.now()
    await page.goto(`${url}/dev-demo.html?sheet=${encodeURIComponent(id)}&cell=${cell}`)
    await waitReady()
    const file = join(out, `${id}.png`)
    await page.screenshot({ path: file, fullPage: true })
    const report = await page.evaluate(() => window.__demoReport ?? '')
    if (!report.includes(': OK')) failed = true
    console.log(`${file}  (${((Date.now() - t0) / 1000).toFixed(1)} s)\n${report}\n`)
  }
  for (const f of frames) {
    const [id, t = '0', az = '30', el = '10'] = f.split(':')
    await page.setViewportSize({ width: 900, height: 900 })
    await page.goto(`${url}/dev-demo.html?clip=${encodeURIComponent(id)}&t=${t}&az=${az}&el=${el}&diag=0`)
    await waitReady()
    await page.waitForTimeout(300)
    const file = join(out, `${id}_t${t}_az${az}_el${el}.png`)
    await page.screenshot({ path: file })
    console.log(file)
  }
} finally {
  await browser.close()
}
process.exit(failed ? 1 : 0)
