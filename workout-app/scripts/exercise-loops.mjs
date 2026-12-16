#!/usr/bin/env node
/**
 * Renders the exercise loops (V3-WORKOUT-UX §3.13): for every registered lifting clip (src/demo3d,
 * stretches excluded) one rep as a horizontal strip of frames from the clip's hero camera, the whole
 * figure in clay on a transparent background, into src/assets/exercise-loops/<clip-id>.webp, and
 * writes the manifest src/demo3d/still/exerciseLoops.data.ts (frames, cell px, bytes).
 *
 *   node scripts/exercise-loops.mjs [--port 5321 | --url <dev server>] [--frames 10] [--cell 192] [--render 480] [--q 0.66]
 *                                   [--alpha 16] [--only id,id] [--review <png>] [--dump <dir>] [--out <app dir>] [--dry]
 *
 * It starts its own Vite (HMR and the file watcher off, so other edits cannot reload the page
 * mid-render) on --port, opens scripts/exercise-loops.html in headless Chromium and saves what the
 * page returns. --cell is the cell's pixel size: the largest CSS size the app shows a loop at (96)
 * times 2 (dpr 2). --render is the size the renderer draws a frame at before it is scaled down to the
 * cell. --review <png> saves a contact sheet of every strip; --dump <dir> also saves the strips there;
 * --dry renders without writing the assets. With --only, the manifest keeps the other clips' entries.
 * Prints the size of every strip and the total (the budget is 1.5 MB).
 */
import { chromium } from 'playwright'
import { mkdirSync, readFileSync, writeFileSync, existsSync, readdirSync, unlinkSync } from 'node:fs'
import { resolve, join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const argv = process.argv.slice(2)
const opt = (name, def) => {
  const i = argv.indexOf(`--${name}`)
  return i < 0 ? def : argv[i + 1]
}
const flag = (name) => argv.includes(`--${name}`)
const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const port = Number(opt('port', '5321'))
const frames = Number(opt('frames', '10'))
const cell = Number(opt('cell', '192'))
const render = Number(opt('render', '480'))
const q = Number(opt('q', '0.66'))
const alpha = Number(opt('alpha', '16'))
const only = opt('only', '')
const reviewPng = opt('review', '')
const dump = opt('dump', '')
const dry = flag('dry')
const BUDGET = 1.5 * 1024 * 1024
const outRoot = resolve(opt('out', root))
const outDir = join(outRoot, 'src/assets/exercise-loops')
const manifestFile = join(outRoot, 'src/demo3d/still/exerciseLoops.data.ts')

// --url <base>: use a running dev server (Vite allows one per project) instead of a private one
const external = opt('url', '')
let server = null
if (!external) {
  const { createServer } = await import('vite')
  server = await createServer({
    root,
    configFile: join(root, 'vite.config.ts'),
    logLevel: 'warn',
    server: { port, strictPort: true, hmr: false, watch: null },
  })
  await server.listen()
}
const base = external ? external.replace(/\/$/, '') : `http://localhost:${port}`
console.log(`[exercise-loops] ${external ? 'dev server' : 'private Vite'} at ${base}`)

const browser = await chromium.launch({ args: ['--enable-unsafe-swiftshader', '--ignore-gpu-blocklist'] })
let failed = false
try {
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 }, deviceScaleFactor: 1 })
  page.on('pageerror', (e) => console.error('[page error]', e.message))
  page.on('console', (m) => {
    if (m.type() === 'error') console.error('[console]', m.text())
  })
  const qs = new URLSearchParams({ frames: String(frames), cell: String(cell), render: String(render), q: String(q), alpha: String(alpha), ...(only ? { only } : {}) })
  await page.goto(`${base}/scripts/exercise-loops.html?${qs}`)
  await page.waitForFunction(() => window.__demoReady === true, null, { timeout: 30 * 60_000, polling: 500 })
  const errors = await page.evaluate(() => window.__loopErrors ?? [])
  const loops = await page.evaluate(() => window.__loops ?? [])
  for (const e of errors) console.error('[loop error]', e)
  if (errors.length) failed = true

  let total = 0
  for (const s of loops) {
    total += s.bytes
    const m = Math.min(s.margin.left, s.margin.right, s.margin.top, s.margin.bottom)
    console.log(`${s.id.padEnd(36)} ${(s.bytes / 1024).toFixed(1).padStart(6)} KB  joint margin ${(m * 100).toFixed(1)}% (centre off by ${(Math.abs(s.margin.left - s.margin.right) * 50).toFixed(1)}% x, ${(Math.abs(s.margin.top - s.margin.bottom) * 50).toFixed(1)}% y)${m < 0.03 ? '  <-- clipped' : ''}`)
  }
  console.log(`${loops.length} strips, ${(total / 1024).toFixed(0)} KB in all (${frames} frames of ${cell} px, q ${q}, alpha step ${alpha}); budget ${(BUDGET / 1024).toFixed(0)} KB`)
  if (!only && total > BUDGET) {
    console.error('over the budget')
    failed = true
  }

  if (reviewPng) {
    await page.evaluate(
      ({ loops, cell }) => {
        const root = document.getElementById('root')
        root.innerHTML = ''
        for (const [bg, ink] of [
          ['#161212', '#f0eeea'],
          ['#ffffff', '#1c1716'],
        ]) {
          const sec = document.createElement('section')
          sec.style.cssText = `background:${bg};color:${ink};padding:8px;display:flex;flex-direction:column;gap:6px`
          for (const s of loops) {
            const row = document.createElement('div')
            row.style.cssText = 'display:flex;align-items:center;gap:8px'
            const img = document.createElement('img')
            img.src = s.data
            img.style.cssText = `width:${s.frames * cell}px;height:${cell}px;flex:none;outline:1px solid ${ink}22`
            const cap = document.createElement('span')
            cap.style.cssText = 'font:11px ui-monospace,monospace;white-space:nowrap'
            cap.textContent = `${s.id} ${(s.bytes / 1024).toFixed(1)} KB`
            row.append(img, cap)
            sec.appendChild(row)
          }
          root.appendChild(sec)
        }
      },
      { loops, cell },
    )
    await page.setViewportSize({ width: frames * cell + 300, height: 900 })
    await page.screenshot({ path: reviewPng, fullPage: true })
    console.log(`review sheet: ${reviewPng}`)
  }
  if (dump) {
    mkdirSync(dump, { recursive: true })
    for (const s of loops) writeFileSync(join(dump, `${s.id}.webp`), Buffer.from(s.data.split(',')[1], 'base64'))
    console.log(`dumped to ${dump}`)
  }
  if (!dry && !failed) {
    mkdirSync(outDir, { recursive: true })
    const prev = existsSync(manifestFile) ? JSON.parse(readFileSync(manifestFile, 'utf8').split('/* data */')[1].split('/* end */')[0]) : []
    const keep = only ? prev.filter((e) => !only.split(',').includes(e.id)) : []
    if (!only) for (const f of readdirSync(outDir)) if (f.endsWith('.webp')) unlinkSync(join(outDir, f))
    const entries = [...keep]
    for (const s of loops) {
      const file = `${s.id}.webp`
      writeFileSync(join(outDir, file), Buffer.from(s.data.split(',')[1], 'base64'))
      entries.push({ id: s.id, file, frames: s.frames, cell: s.cell, bytes: s.bytes })
    }
    entries.sort((a, b) => a.id.localeCompare(b.id))
    const body = `/**
 * GENERATED by scripts/exercise-loops.mjs from the clips in src/demo3d/clips: do not edit by hand.
 * One entry per strip in src/assets/exercise-loops: the clip id, the file, the frames in the strip
 * (one rep, t = k / frames), the square cell's pixel size and the file's bytes.
 */
import type { ExerciseLoopEntry } from './exerciseLoops'

export const EXERCISE_LOOP_DATA: readonly ExerciseLoopEntry[] = /* data */ ${JSON.stringify(entries, null, 1)} /* end */
`
    writeFileSync(manifestFile, body)
    const all = entries.reduce((n, e) => n + e.bytes, 0)
    console.log(`wrote ${loops.length} strips to ${outDir}; manifest has ${entries.length} entries, ${(all / 1024).toFixed(0)} KB in all`)
  }
} catch (e) {
  console.error(e)
  failed = true
} finally {
  await browser.close()
  await server?.close()
}
process.exit(failed ? 1 : 0)
