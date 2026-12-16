// D65: measures how many lines each rich-cue text takes in the app's cue row at 360 px
// (Noto Sans Hebrew Variable 16/24, weight 500, column 252 px = 360 - 2*16 pad - 24 number - 12 gap - 12 gap - 28 "?").
// French lines (3.2) are measured too, from docs/research/fr/<id>.json.
// Usage (from workout-app/; needs the Playwright Chromium of the e2e tests):
//   node scripts/cue-lines.mjs [cue-file-or-dir ...]     default: docs/research/cues
// Prints every cue text that needs more than 2 lines, and a summary. Exit 1 if any.
import { existsSync, readFileSync, readdirSync, statSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { createRequire } from 'node:module'
const { chromium } = createRequire(process.cwd() + '/package.json')('playwright')

const APP = process.cwd()
const args = process.argv.slice(2)
const targets = args.length ? args : ['docs/research/cues']
const files = []
for (const t of targets) {
  const p = resolve(APP, t)
  if (statSync(p).isDirectory()) for (const f of readdirSync(p)) { if (f.endsWith('.json') && !f.startsWith('_')) files.push(join(p, f)) }
  else files.push(p)
}
const items = []
for (const f of files) {
  const j = JSON.parse(readFileSync(f, 'utf8'))
  // 3.2 (D74): the French cue lines live in docs/research/fr/<id>.json (scripts/fr-content.mjs).
  const frFile = resolve(APP, 'docs/research/fr', `${j.id}.json`)
  const fr = existsSync(frFile) ? JSON.parse(readFileSync(frFile, 'utf8')) : {}
  for (const c of j.cues ?? []) {
    for (const lang of ['he', 'en']) items.push({ key: `${j.id}.${c.id}.${lang}`, lang, text: c.text[lang] })
    const frText = fr[`content.richCues.${c.id}.text`]
    if (typeof frText === 'string') items.push({ key: `${j.id}.${c.id}.fr`, lang: 'fr', text: frText })
  }
}
const fontDir = pathToFileURL(resolve(APP, 'node_modules/@fontsource-variable/noto-sans-hebrew/files')).href
const html = `<!doctype html><html><head><meta charset="utf-8"><style>
@font-face{font-family:N;font-weight:100 900;src:url(${fontDir}/noto-sans-hebrew-hebrew-wght-normal.woff2) format('woff2-variations');unicode-range:U+0307-0308,U+0590-05FF,U+200C-2010,U+20AA,U+25CC,U+FB1D-FB4F}
@font-face{font-family:N;font-weight:100 900;src:url(${fontDir}/noto-sans-hebrew-latin-wght-normal.woff2) format('woff2-variations');unicode-range:U+0000-00FF,U+0131,U+0152-0153,U+02BB-02BC,U+02C6,U+02DA,U+02DC,U+0304,U+0308,U+0329,U+2000-206F,U+20AC,U+2122,U+2191,U+2193,U+2212,U+2215,U+FEFF,U+FFFD}
body{margin:0;font-family:N,system-ui,sans-serif}
.c{width:252px;font-size:16px;line-height:24px;font-weight:500;text-wrap:pretty;word-break:normal}
</style></head><body><div id=root></div></body></html>`
const tmp = join(tmpdir(), `cue-lines-${process.pid}.html`)
writeFileSync(tmp, html)
const browser = await chromium.launch()
const page = await browser.newPage()
await page.goto(pathToFileURL(tmp).href)
const res = await page.evaluate(async (items) => {
  const root = document.getElementById('root')
  const els = items.map((it) => {
    const d = document.createElement('div')
    d.className = 'c'
    d.dir = it.lang === 'he' ? 'rtl' : 'ltr'
    d.lang = it.lang
    d.textContent = it.text
    root.appendChild(d)
    return d
  })
  await document.fonts.ready
  await new Promise((r) => setTimeout(r, 200))
  return els.map((d) => Math.round(d.getBoundingClientRect().height / 24))
}, items)
await browser.close()
rmSync(tmp, { force: true })
let bad = 0
const hist = {}
items.forEach((it, i) => {
  hist[res[i]] = (hist[res[i]] ?? 0) + 1
  if (res[i] > 2) {
    bad++
    console.log(`${res[i]} lines  ${it.key}  (${[...it.text].length} chars): ${it.text}`)
  }
})
console.log(`measured ${items.length} cue texts; lines histogram ${JSON.stringify(hist)}; over 2 lines: ${bad}`)
process.exitCode = bad ? 1 : 0
