#!/usr/bin/env node
/**
 * Contact-sheet shooter for the 3D exercise clips.
 *
 *   # against a running dev server
 *   node scripts/shoot-clips.mjs --url http://localhost:5199 [--out ./.shots] [--cell 300] [clip-id ...]
 *
 *   # self-contained: starts its own Vite with HMR and the file watcher OFF, so
 *   # edits by other people/agents cannot reload the page mid-render
 *   node scripts/shoot-clips.mjs --no-hmr [--port 5199] [clip-id ...]
 *
 *   # single frames (id:t:az:el)
 *   node scripts/shoot-clips.mjs --url ... --frame barbell-bench-press:0.5:30:12
 *
 * Options:
 *   --out <dir>        output folder (default ./.shots — scratch, do not commit)
 *   --cell <px>        contact-sheet cell size (default 300)
 *   --timeout <sec>    max wait for a page to finish rendering (default 180; one retry)
 *   --no-hmr / --serve start a private Vite (hmr: false, watch: null) instead of using --url
 *   --port <n>         port for --no-hmr (default 5199; the next free one if taken)
 *   --query <qs>       extra sheet params, e.g. "ts=0,end,0.8&views=front,side,top,200:30&el=15"
 *
 * With no ids, every registered clip is shot. Each sheet is saved as
 * <out>/<clip-id>.png and the validator report is printed. Exit code 1 if any
 * clip fails validation.
 */
import { chromium } from 'playwright'
import { mkdirSync } from 'node:fs'
import { resolve, join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const argv = process.argv.slice(2)
const opt = (name, def) => {
  const i = argv.indexOf(`--${name}`)
  if (i < 0) return def
  const v = argv[i + 1]
  argv.splice(i, 2)
  return v
}
const flag = (...names) => {
  let on = false
  for (const n of names) {
    const i = argv.indexOf(`--${n}`)
    if (i >= 0) {
      argv.splice(i, 1)
      on = true
    }
  }
  return on
}
const selfServe = flag('no-hmr', 'serve')
let url = (opt('url', 'http://localhost:5173') || '').replace(/\/$/, '')
const out = resolve(opt('out', './.shots'))
const cell = Number(opt('cell', '300'))
const timeoutMs = Number(opt('timeout', '180')) * 1000
const port = Number(opt('port', '5199'))
const extra = opt('query', '')
const frames = []
for (let f = opt('frame'); f; f = opt('frame')) frames.push(f)
const ids = argv.filter((a) => !a.startsWith('--'))

let server = null
if (selfServe) {
  const { createServer } = await import('vite')
  const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  server = await createServer({
    root,
    configFile: join(root, 'vite.config.ts'),
    logLevel: 'warn',
    server: { port, strictPort: false, hmr: false, watch: null },
  })
  await server.listen()
  url = (server.resolvedUrls?.local?.[0] ?? `http://localhost:${port}/`).replace(/\/$/, '')
  console.log(`[shoot-clips] private Vite (HMR off) at ${url}`)
}

mkdirSync(out, { recursive: true })
const browser = await chromium.launch({ args: ['--enable-unsafe-swiftshader', '--ignore-gpu-blocklist'] })
const page = await browser.newPage({ viewport: { width: 4 * cell + 48, height: 900 }, deviceScaleFactor: 1 })
page.on('pageerror', (e) => console.error('[page error]', e.message))
page.on('console', (m) => {
  if (m.type() === 'error') console.error('[console]', m.text())
})

/** Navigate and wait for window.__demoReady; one retry on timeout (e.g. a reload mid-render). */
async function openReady(href) {
  for (let attempt = 0; attempt < 2; attempt++) {
    await page.goto(href)
    try {
      await page.waitForFunction(() => window.__demoReady === true, null, { timeout: timeoutMs, polling: 250 })
      return
    } catch (e) {
      if (attempt === 1) throw e
      console.warn(`[shoot-clips] timeout after ${timeoutMs / 1000}s on ${href} — retrying once`)
    }
  }
}

let failed = false
try {
  let list = ids
  if (!list.length && !frames.length) {
    await openReady(`${url}/dev-demo.html?list`)
    list = await page.$$eval('[data-clip]', (els) => els.map((e) => e.getAttribute('data-clip')))
  }
  for (const id of list) {
    const t0 = Date.now()
    await openReady(`${url}/dev-demo.html?sheet=${encodeURIComponent(id)}&cell=${cell}${extra ? `&${extra}` : ''}`)
    const file = join(out, `${id}.png`)
    await page.screenshot({ path: file, fullPage: true })
    const report = await page.evaluate(() => window.__demoReport ?? '')
    if (!report.includes(': OK')) failed = true
    console.log(`${file}  (${((Date.now() - t0) / 1000).toFixed(1)} s)\n${report}\n`)
  }
  for (const f of frames) {
    const [id, t = '0', az = '30', el = '10'] = f.split(':')
    await page.setViewportSize({ width: 900, height: 900 })
    await openReady(`${url}/dev-demo.html?clip=${encodeURIComponent(id)}&t=${t}&az=${az}&el=${el}&diag=0`)
    await page.waitForTimeout(300)
    const file = join(out, `${id}_t${t}_az${az}_el${el}.png`)
    await page.screenshot({ path: file })
    console.log(file)
  }
} finally {
  await browser.close()
  if (server) await server.close()
}
process.exit(failed ? 1 : 0)
