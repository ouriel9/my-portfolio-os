#!/usr/bin/env node
// Renders the screenshot gallery (source/Gallery.mc) without the Connect IQ simulator: the real
// Session, MainView, Ui and Menus code, translated to JavaScript (tools/mc-class.mjs,
// tools/mc-module.mjs), draws on an HTML canvas in headless Chromium (Playwright) through a
// Graphics.Dc stand-in (tools/watch-render-page.js). The gallery's own steps run on a virtual
// clock, so every screen is the one the workflow photographs (tools/watch-shots.sh), in
// seconds instead of minutes.
//
//   node workout-app/garmin/tools/watch-render.mjs [--device epix2pro51mm] [--lang en,he,fr]
//        [--steps 20-working,21] [--out DIR] [--log]
//
// Each language is the gallery built for it (shots.jungle, shots-he.jungle, shots-fr.jungle): its
// LangCode string, and the words from the tables of resources/txt, as the app loads them (Words in
// source/Txt.mc; the gallery's states carry that language as `lg`).
// Writes <out>/<lang>-<step>.png for every step (or those named, by name or number prefix) and
// <out>/contact-<lang>.png. Default out: %TEMP%/spotter-watch-render. --log prints what the app
// printed (System.println).
//
// The box check (spec §10.0) writes <out>/check-<lang>.txt (every box: <out>/boxes-<lang>.json)
// and prints its count: every text's
// ink box that comes within 12 px of a round screen's rim, and every two boxes (texts, filled
// rounded rectangles: the menu's pill, the menu sign's bars, the brand bar) that share columns and
// are less than 6 / 5 / 4 px apart (454 / 416 / 390) or overlap.
// The ink is the stand-in fonts' (Noto Sans Hebrew is wider than the watch's Hebrew), so it is a
// guide with a margin, not the device.
//
// The device's size, shape and font table are read from the SDK's Device_Reference page
// (%APPDATA%/Garmin/ConnectIQ/Sdks/<newest>/doc/docs/Device_Reference/<device>.html; CIQ_SDK
// names another SDK folder). A font's size there is its line height (getFontHeight). The text
// fonts are Roboto Condensed (the OFL file from github.com/google/fonts, downloaded once into
// tools/.font-cache, git-ignored), with Noto Sans Hebrew (@fontsource-variable) for Hebrew.
// Bionic, the number fonts, is not free: Roboto Condensed SemiBold stands in, its digits as high
// as the face's name says (BIONIC_SEMI_BOLD_NUMBER_81: 81 px, as ROBOTO_28B gives the letters'
// height) and centred in the line box, so the widths of numbers, the glyph shapes and the
// digits' place in the box are estimates. (Ui.inkH takes 72% of the line box for digits; the
// names say about 51%, and the screens' spacing fits the names.)

import { mkdirSync, readFileSync, readdirSync, existsSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { GARMIN, moduleJs } from './mc-module.mjs'
import { divisions, installLib, translateClass, translateModule } from './mc-class.mjs'

const TOOLS = dirname(fileURLToPath(import.meta.url))
const ORDER = ['FONT_XTINY', 'FONT_TINY', 'FONT_SMALL', 'FONT_MEDIUM', 'FONT_LARGE', 'FONT_NUMBER_MILD',
  'FONT_NUMBER_MEDIUM', 'FONT_NUMBER_HOT', 'FONT_NUMBER_THAI_HOT'] // Graphics.FONT_* values 0 to 8
const RC_URL = 'https://raw.githubusercontent.com/google/fonts/main/ofl/robotocondensed/RobotoCondensed%5Bwght%5D.ttf'

function args(argv) {
  const o = { device: 'epix2pro51mm', lang: ['en', 'he', 'fr'], steps: null, out: join(tmpdir(), 'spotter-watch-render'), log: false }
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--log') {
      o.log = true
      continue
    }
    const [k, v] = argv[i].includes('=') ? argv[i].split(/=(.*)/s) : [argv[i], argv[++i]]
    if (v == null) throw new Error(`watch-render: ${k} needs a value`)
    if (k === '--device') o.device = v
    else if (k === '--lang') o.lang = v.split(',').filter(Boolean)
    else if (k === '--steps') o.steps = v.split(',').filter(Boolean)
    else if (k === '--out') o.out = v
    else throw new Error(`watch-render: unknown option ${k}`)
  }
  for (const l of o.lang) if (!['en', 'he', 'fr'].includes(l)) throw new Error(`watch-render: --lang takes en, he and fr, not ${l}`)
  return o
}

/** Size, shape and fonts of `device`, from the SDK's Device_Reference page. */
export function readDevice(device) {
  let sdk = process.env.CIQ_SDK
  if (!sdk) {
    const root = join(process.env.APPDATA ?? join(process.env.HOME ?? '', 'AppData', 'Roaming'), 'Garmin', 'ConnectIQ', 'Sdks')
    const all = existsSync(root) ? readdirSync(root).filter((d) => d.startsWith('connectiq-sdk')).sort() : []
    if (!all.length) throw new Error(`watch-render: no Connect IQ SDK under ${root} (set CIQ_SDK)`)
    sdk = join(root, all[all.length - 1])
  }
  const page = join(sdk, 'doc', 'docs', 'Device_Reference', `${device}.html`)
  if (!existsSync(page)) throw new Error(`watch-render: no device page ${page}`)
  const html = readFileSync(page, 'utf8').replace(/<nav[\s\S]*?<\/nav>/g, '')
  const text = (s) => s.replace(/<[^>]*>/g, '').replace(/&amp;/g, '&').trim()
  const d = { device, fonts: [] }
  for (const [, row] of html.matchAll(/<tr class="row">([\s\S]*?)<\/tr>/g)) {
    const cells = [...row.matchAll(/<td[^>]*>([\s\S]*?)<\/td>/g)].map((m) => text(m[1]))
    if (cells[0] === 'Screen Size') [, d.w, d.h] = /(\d+)\s*x\s*(\d+)/.exec(cells[1]).map(Number)
    else if (cells[0] === 'Screen Shape') d.shape = cells[1]
    else if (/^FONT_[A-Z_]+$/.test(cells[0]) && cells.length === 4 && !d.fonts.some((f) => f.sym === cells[0])) {
      const [sym, face, size, file] = cells
      d.fonts.push({ sym, face, height: Number(size), file })
    }
  }
  if (!d.w || !d.shape) throw new Error(`watch-render: no screen size or shape in ${page}`)
  for (const f of ORDER) if (!d.fonts.some((x) => x.sym === f)) throw new Error(`watch-render: no ${f} in ${page}`)
  let id = ORDER.length
  d.fonts = d.fonts.map((f) => ({
    sym: f.sym,
    id: ORDER.includes(f.sym) ? ORDER.indexOf(f.sym) : id++,
    height: f.height,
    number: f.face === 'Bionic',
    // BIONIC_SEMI_BOLD_NUMBER_81: digits 81 px high (as ROBOTO_28B names the letters' height).
    digits: f.face === 'Bionic' ? Number(/NUMBER_([0-9]+)$/.exec(f.file)?.[1] ?? Number.NaN) : null,
    // The face's file names its weight: ROBOTO_21B (bold), BIONIC_..._SEMI_BOLD.
    weight: /SEMI_BOLD/.test(f.file) ? 600 : /\d+B$/.test(f.file) ? 700 : 400,
    face: f.face,
  }))
  for (const f of d.fonts) {
    if (f.face !== 'Roboto Condensed' && f.face !== 'Bionic') throw new Error(`watch-render: no stand-in for the font face ${f.face}`)
    if (Number.isNaN(f.digits)) throw new Error(`watch-render: no digit height in the name of ${f.sym}`)
  }
  return d
}

const RIM = 12

/**
 * What the box check finds on one shot: texts within RIM px of a round screen's rim, and boxes
 * that share columns with less than `gap` px between them (a text inside a rectangle is its label).
 */
export function checkBoxes(boxes, w, h, round) {
  const out = []
  const gap = w >= 450 ? 6 : w >= 410 ? 5 : 4
  const q = (b) => (b.k === 'rect' ? `rect@${Math.round(b.x0)},${Math.round(b.y0)}` : JSON.stringify(b.t))
  if (round) {
    const cx = w / 2
    const cy = h / 2
    for (const b of boxes) {
      if (b.k !== 'text') continue
      const far = Math.max(...[[b.x0, b.y0], [b.x1, b.y0], [b.x0, b.y1], [b.x1, b.y1]].map(([x, y]) => Math.hypot(x - cx, y - cy)))
      const room = Math.round(w / 2 - far)
      if (room < RIM) out.push(`rim ${room}px ${q(b)} (${b.f})`)
    }
  }
  const inside = (a, p) => a.x0 >= p.x0 - 1 && a.x1 <= p.x1 + 1 && a.y0 >= p.y0 - 1 && a.y1 <= p.y1 + 1
  for (let i = 0; i < boxes.length; i++) {
    for (let j = i + 1; j < boxes.length; j++) {
      const a = boxes[i]
      const b = boxes[j]
      if (a.k === 'rect' && b.k === 'rect') continue
      if ((a.k === 'rect' && inside(b, a)) || (b.k === 'rect' && inside(a, b))) continue
      const xo = Math.min(a.x1, b.x1) - Math.max(a.x0, b.x0)
      const yg = Math.max(a.y0, b.y0) - Math.min(a.y1, b.y1)
      if (xo > 0 && yg < gap) out.push(`${yg < 0 ? 'overlap' : `gap ${yg}px`} ${q(a)} / ${q(b)}`)
    }
  }
  return out
}

/** Roboto Condensed and Noto Sans Hebrew, as base64. */
async function fonts() {
  const cache = join(TOOLS, '.font-cache')
  const rc = join(cache, 'RobotoCondensed[wght].ttf')
  if (!existsSync(rc)) {
    mkdirSync(cache, { recursive: true })
    console.log(`watch-render: downloading Roboto Condensed (OFL) into ${cache}`)
    const res = await fetch(RC_URL)
    if (!res.ok) throw new Error(`watch-render: ${RC_URL}: HTTP ${res.status}`)
    writeFileSync(rc, Buffer.from(await res.arrayBuffer()))
  }
  const require = createRequire(import.meta.url)
  const heb = join(dirname(require.resolve('@fontsource-variable/noto-sans-hebrew/package.json')), 'files', 'noto-sans-hebrew-hebrew-wght-normal.woff2')
  return { rc: readFileSync(rc).toString('base64'), heb: readFileSync(heb).toString('base64') }
}

/** The app's word tables (Rez.JsonData.TxtEn ...: resources/txt, made by tools/gen-txt.mjs). */
function tables() {
  return Object.fromEntries([['TxtEn', 'en'], ['TxtHe', 'he'], ['TxtFr', 'fr']]
    .map(([id, code]) => [id, JSON.parse(readFileSync(join(GARMIN, 'resources', 'txt', `txt-${code}.json`), 'utf8'))]))
}

/**
 * The translated app, as window.__build(T): T holds the Toybox stand-ins of the page. A
 * TypeError or ReferenceError met inside the app's own try / catch is the harness's (a stand-in
 * missing, a construct translated wrong; on the watch it would not be catchable): it is thrown on.
 */
function bundle() {
  const div = { div: true }
  const plain = (file, name, deps) => `(function (${deps.join(', ')}) {\n${moduleJs(file, name, deps, { fix: divisions })}\n})(${deps.join(', ')})`
  const toybox = ['Graphics', 'WatchUi', 'System', 'Time', 'Timer', 'Application', 'Communications', 'Feedback', 'Recorder',
    'Activity', 'Math', 'Lang', 'Rez', 'View', 'MenuDelegate', 'EndConfirmDelegate', 'ExitConfirmDelegate',
    'Attention', 'BehaviorDelegate', 'UserProfile', 'Sensor']
  const app = `(${installLib})();
window.__div = (a, b) => {
  if (!Number.isInteger(a) || !Number.isInteger(b)) return a / b;
  if (b === 0) throw new Error('Division by zero');
  return Math.trunc(a / b);
};
window.__build = function (T) {
"use strict";
const { ${toybox.join(', ')} } = T;
const __div = window.__div;
const Proto = ${translateModule('source/Protocol.mc', 'Proto', div)};
const ButtonMap = ${plain('source/ButtonMap.mc', 'ButtonMap', ['Proto'])};
const MenuModel = ${plain('source/MenuModel.mc', 'MenuModel', ['Proto', 'ButtonMap'])};
const AutoEdge = ${plain('source/AutoEdge.mc', 'AutoEdge', [])};
const Clock = ${plain('source/Clock.mc', 'Clock', [])};
const Sync = ${plain('source/Sync.mc', 'Sync', ['Clock'])};
const Cycle = ${plain('source/Cycle.mc', 'Cycle', ['Proto', 'Sync', 'Clock'])};
const Ui = ${translateModule('source/Ui.mc', 'Ui', div)};
const Modal = ${translateModule('source/Menus.mc', 'Modal', div)};
const Words = ${translateModule('source/Txt.mc', 'Words', div)};
const Shots = ${translateModule('source/MainView.mc', 'Shots', div)};
${translateClass('source/Ui.mc', 'Row', div)}
${translateClass('source/Txt.mc', 'Txt', div)}
${translateClass('source/Link.mc', 'Link', div)}
${translateClass('source/Link.mc', 'LinkListener', div)}
${translateClass('source/Link.mc', 'ByeListener', div)}
${translateClass('source/RepCount.mc', 'RepCount', div)}
${translateClass('source/RepSensor.mc', 'RepSensor', div)}
${translateClass('source/Session.mc', 'Session', div)}
${translateClass('source/MainView.mc', 'MainView', div)}
${translateClass('source/Gallery.mc', 'GalleryLink', { ...div, extendsJs: 'Link' })}
${translateClass('source/Gallery.mc', 'GalleryCal', div)}
${translateClass('source/Gallery.mc', 'GallerySteps', div)}
const Tennis = ${plain('source/Tennis.mc', 'Tennis', [])};
const TennisMap = ${plain('source/TennisMap.mc', 'TennisMap', [])};
${translateClass('source/TennisTxt.mc', 'TennisTxt', div)}
${translateClass('source/TennisRun.mc', 'TennisRec', div)}
${translateClass('source/TennisRun.mc', 'GalleryTennisRec', { ...div, extendsJs: 'TennisRec' })}
${translateClass('source/TennisDelegate.mc', 'TennisDelegate', { ...div, extendsJs: 'BehaviorDelegate' })}
${translateClass('source/TennisView.mc', 'TennisView', div)}
${translateClass('source/TennisRun.mc', 'TennisShots', div)}
const TennisFeedback = ${translateModule('source/TennisRun.mc', 'TennisFeedback', div)};
const TennisRun = ${translateModule('source/TennisRun.mc', 'TennisRun', div)};
const TennisDraw = ${translateModule('source/TennisView.mc', 'TennisDraw', div)};
return { Proto, Ui, Modal, Shots, Session, MainView, GalleryLink, GalleryCal, GallerySteps, TennisRun };
};
`
  return app.replace(/\bcatch\s*\(\s*(\w+)\s*\)\s*\{/g, 'catch ($1) { if ($1 instanceof TypeError || $1 instanceof ReferenceError) throw $1;')
}

async function main() {
  const o = args(process.argv.slice(2))
  const started = Date.now()
  const device = readDevice(o.device)
  const { chromium } = await import('playwright')
  const browser = await chromium.launch()
  try {
    const page = await browser.newPage()
    const errors = []
    page.on('pageerror', (e) => errors.push(e))
    await page.setContent('<!doctype html><meta charset="utf-8"><body style="margin:0;background:#000">')
    await page.addScriptTag({ content: readFileSync(join(TOOLS, 'watch-render-page.js'), 'utf8') })
    await page.addScriptTag({ content: bundle() })
    if (errors.length) throw errors[0]
    await page.evaluate((f) => window.loadFonts(f), await fonts())
    mkdirSync(o.out, { recursive: true })
    const phDone = Number(/\bconst\s+PH_DONE\s*=\s*(\d+)/.exec(readFileSync(join(GARMIN, 'source', 'Protocol.mc'), 'utf8'))[1])
    for (const lang of o.lang) {
      const t = Date.now()
      const cfg = { w: device.w, h: device.h, round: device.shape === 'round', fonts: device.fonts, lang, tables: tables(), phDone, capture: o.steps }
      const r = await page.evaluate((c) => window.watchRender(c), cfg)
      const report = []
      for (const s of r.shots) {
        writeFileSync(join(o.out, `${lang}-${s.name}.png`), Buffer.from(s.url.split(',')[1], 'base64'))
        if (s.name === '00-cal') continue
        for (const line of checkBoxes(s.boxes, device.w, device.h, device.shape === 'round')) report.push(`${s.name}: ${line}`)
      }
      writeFileSync(join(o.out, `check-${lang}.txt`), report.map((l) => `${l}\n`).join(''))
      writeFileSync(join(o.out, `boxes-${lang}.json`), JSON.stringify(Object.fromEntries(r.shots.map((s) => [s.name, s.boxes]))))
      if (o.log) for (const line of r.log) console.log(line)
      if (r.contact) writeFileSync(join(o.out, `contact-${lang}.png`), Buffer.from(r.contact.split(',')[1], 'base64'))
      if (o.steps && r.shots.length === 0) throw new Error(`watch-render: no step matches ${o.steps.join(',')}`)
      console.log(`watch-render: ${lang} ${device.device} ${device.w}x${device.h}: ${r.shots.length} shots in ${((Date.now() - t) / 1000).toFixed(1)} s, box check ${report.length}`)
    }
    console.log(`watch-render: ${o.out} (${((Date.now() - started) / 1000).toFixed(1)} s)`)
  } finally {
    await browser.close()
  }
}

if (process.argv[1] && resolve(process.argv[1]).toLowerCase() === fileURLToPath(import.meta.url).toLowerCase()) {
  main().catch((e) => {
    console.error(e.stack ?? e)
    process.exit(1)
  })
}
