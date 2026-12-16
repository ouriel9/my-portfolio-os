#!/usr/bin/env node
/**
 * Renders the stretch stills (V3-SPEC §9.7) from the rig poses in src/demo3d/clips/stretch into
 * src/assets/stretch-stills/*.webp and writes their manifest (src/demo3d/still/stretchStills.data.ts):
 * frames, the motion arrows in image units, the look (work map or clay) and what is tinted.
 *
 *   node scripts/stretch-stills.mjs [--port 5235 | --url <dev server>] [--size 320] [--dpr 2] [--q 0.72] [--alpha 4] [--only slug,slug]
 *                                   [--review <png>] [--dump <dir>] [--out <app dir>] [--dry]
 *
 * It starts its own Vite (HMR and the file watcher off, so other edits cannot reload the page
 * mid-render) on --port, opens scripts/stretch-stills.html in headless Chromium and saves what the
 * page returns. --review <png> also saves a screenshot of every still on a dark and a light surface
 * at its CSS size; --dump <dir> saves each image there too; --dry renders without writing the assets. With --only, the manifest keeps the
 * other items' entries.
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
const port = Number(opt('port', '5235'))
const size = Number(opt('size', '320'))
const dpr = Number(opt('dpr', '2'))
const q = Number(opt('q', '0.72'))
const alpha = Number(opt('alpha', '4'))
const only = opt('only', '')
const reviewPng = opt('review', '')
const dry = flag('dry')
const dump = opt('dump', '')
// --out: the app folder the images and the manifest are written to (default: this one). Rendering
// from a clean export of the committed tree while writing into the working copy keeps other work in
// progress out of the images.
const outRoot = resolve(opt('out', root))
const outDir = join(outRoot, 'src/assets/stretch-stills')
const manifestFile = join(outRoot, 'src/demo3d/still/stretchStills.data.ts')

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
console.log(`[stretch-stills] ${external ? 'dev server' : 'private Vite'} at ${base}`)

const browser = await chromium.launch({ args: ['--enable-unsafe-swiftshader', '--ignore-gpu-blocklist'] })
let failed = false
try {
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 }, deviceScaleFactor: 1 })
  page.on('pageerror', (e) => console.error('[page error]', e.message))
  page.on('console', (m) => {
    if (m.type() === 'error') console.error('[console]', m.text())
  })
  const qs = new URLSearchParams({ size: String(size), dpr: String(dpr), q: String(q), alpha: String(alpha), ...(only ? { only } : {}), ...(reviewPng ? { review: '1' } : {}) })
  await page.goto(`${base}/scripts/stretch-stills.html?${qs}`)
  await page.waitForFunction(() => window.__demoReady === true, null, { timeout: 15 * 60_000, polling: 500 })
  const errors = await page.evaluate(() => window.__stretchErrors ?? [])
  const stills = await page.evaluate(() => window.__stretchStills ?? [])
  for (const e of errors) console.error('[still error]', e)
  if (errors.length) failed = true
  if (reviewPng) {
    await page.screenshot({ path: reviewPng, fullPage: true })
    console.log(`review sheet: ${reviewPng}`)
  }
  let total = 0
  for (const s of stills) total += s.bytes
  console.log(`${stills.length} stills, ${(total / 1024).toFixed(0)} KB (${size} css px at ${dpr}x, q ${q})`)
  if (dump) {
    mkdirSync(dump, { recursive: true })
    for (const s of stills) writeFileSync(join(dump, `${s.item}-${s.slug}-${s.side}-${s.frame + 1}.webp`), Buffer.from(s.data.split(',')[1], 'base64'))
    console.log(`dumped to ${dump}`)
  }
  if (!dry && !failed) {
    mkdirSync(outDir, { recursive: true })
    const prev = existsSync(manifestFile) ? JSON.parse(readFileSync(manifestFile, 'utf8').split('/* data */')[1].split('/* end */')[0]) : []
    const keep = only ? prev.filter((e) => !only.split(',').includes(e.slug)) : []
    if (!only) for (const f of readdirSync(outDir)) if (f.endsWith('.webp')) unlinkSync(join(outDir, f))
    const entries = [...keep]
    for (const s of stills) {
      const file = `${s.slug}-${s.side}-${s.frame + 1}.webp`
      writeFileSync(join(outDir, file), Buffer.from(s.data.split(',')[1], 'base64'))
      entries.push({ slug: s.slug, item: s.item, side: s.side, frame: s.frame, frames: s.frames, file, px: s.pixels, bytes: s.bytes, mode: s.mode, tinted: s.tinted, arrows: s.arrows })
    }
    entries.sort((a, b) => a.item - b.item || a.side.localeCompare(b.side) || a.frame - b.frame)
    const body = `/**
 * GENERATED by scripts/stretch-stills.mjs from the rig poses in src/demo3d/clips/stretch: do not
 * edit by hand. One entry per image in src/assets/stretch-stills (item, side, frame), with the
 * motion arrows in image units (x, y in 0..1, y down) and what the image tints.
 */
import type { StretchStillEntry } from './stretchStills'

export const STRETCH_STILL_DATA: readonly StretchStillEntry[] = /* data */ ${JSON.stringify(entries, null, 1)} /* end */
`
    writeFileSync(manifestFile, body)
    const all = entries.reduce((n, e) => n + e.bytes, 0)
    console.log(`wrote ${stills.length} images to ${outDir}; manifest has ${entries.length} entries, ${(all / 1024).toFixed(0)} KB in all`)
  }
} catch (e) {
  console.error(e)
  failed = true
} finally {
  await browser.close()
  await server?.close()
}
process.exit(failed ? 1 : 0)
