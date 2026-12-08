#!/usr/bin/env node
// Regression test for tools/check.mjs: each mutation below is a mistake the
// Monkey C compiler would reject, and the self-check must catch it too (it is the
// only gate when CI has no Garmin login). Copies the app into a temp directory,
// applies one mutation at a time and expects check.mjs to fail; the unmutated
// copy must pass.
//
// Usage: node workout-app/garmin/tools/check-mutations.mjs   (exit code 1 on a miss)

import { cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const GARMIN = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const APP = resolve(GARMIN, '..')

// [file under garmin/, text to find (first occurrence), replacement]
const MUTATIONS = [
  // Toybox members and symbols
  ['source/MainView.mc', 'dc.drawArc(', 'dc.drawArcc('],
  ['source/MainDelegate.mc', 'evt.getKey()', 'evt.getKeys()'],
  ['source/Menus.mc', 'item.getId()', 'item.getIdd()'],
  ['source/Feedback.mc', 'ds.vibrateOn', 'ds.vibrateOnn'],
  ['source/Session.mc', 'msg.data', 'msg.dat'],
  ['source/Session.mc', 'System.getDeviceSettings().phoneConnected;', 'System.getDeviceSettings().phoneConected;'],
  ['source/Session.mc', 'Time.now().value()', 'Time.now().valu()'],
  ['source/Session.mc', '_timer.start(', '_timer.begin('],
  ['source/Session.mc', 'menu.addItem(', 'menu.additem('],
  ['source/MainDelegate.mc', 'WatchUi.KEY_UP', 'WatchUi.KEY_UPP'],
  // Lang methods, including the last step of a chain
  ['source/Ui.mc', 'text.substring(0, cut)', 'text.substrng(0, cut)'],
  ['source/MainView.mc', 's.reps.toString()', 's.reps.toStrin()'],
  // This app's members, classes and resources
  ['source/MainDelegate.mc', '_s.escKey()', '_s.escKeyy()'],
  ['source/Txt.mc', 'Rez.Strings.Rtl', 'Rez.Strings.RTL'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListenr(self, seq)'],
  ['source/MainView.mc', 's.txt.rtl', 's.txt.rtll'],
  ['source/MainView.mc', 'Ui.twoLines(', 'Ui.twoLine('],
  // method(:name) symbols and the arguments their Toybox caller passes
  ['source/Session.mc', 'method(:onTick)', 'method(:onTik)'],
  ['source/Session.mc', 'method(:onPhone)', 'method(:onPhon)'],
  ['source/Session.mc', 'function onTick() as Void {', 'function onTick(now as Number) as Void {'],
  // Argument counts of this app's functions
  ['source/Session.mc', 'Ui.absN(key - oldKey)', 'Ui.absN(key - oldKey, 1)'],
  ['source/Session.mc', 'hold(now);', 'hold();'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListener(self)'],
  ['source/MainDelegate.mc', '_s.repsDelta(1)', '_s.repsDelta()'],
  ['source/MainView.mc', 'Ui.startCue(dc, Ui.ACCENT)', 'Ui.startCue(dc)'],
  // Resources, manifest, brackets
  ['resources-heb/strings/strings.xml', '<string id="SecsUnit">', '<string id="SecUnit">'],
  ['manifest.xml', 'd486cfd7-3e24-43ad-9edf-33c6edf910d5', 'd486cfd7-3e24-43ad-9edf-33c6edf910d6'],
  ['source/Protocol.mc', 'return PH_IDLE;\n    }', 'return PH_IDLE;\n'],
]

function copyApp() {
  const root = mkdtempSync(join(tmpdir(), 'forma-garmin-check-'))
  cpSync(GARMIN, join(root, 'garmin'), { recursive: true })
  mkdirSync(join(root, 'src/native'), { recursive: true })
  mkdirSync(join(root, 'docs'), { recursive: true })
  cpSync(join(APP, 'src/native/workoutSession.ts'), join(root, 'src/native/workoutSession.ts'))
  cpSync(join(APP, 'docs/V2-CONTRACTS.md'), join(root, 'docs/V2-CONTRACTS.md'))
  return root
}

function check(root) {
  const r = spawnSync(process.execPath, [join(root, 'garmin/tools/check.mjs')], { encoding: 'utf8' })
  const first = (r.stderr.split('\n').find((l) => l.includes('✗')) || '').trim()
  return { ok: r.status === 0, first }
}

let failed = false
const base = copyApp()
try {
  if (!check(base).ok) {
    console.error('the unmutated copy fails the check: fix that first')
    process.exit(1)
  }
} finally {
  rmSync(base, { recursive: true, force: true })
}

for (const [file, from, to] of MUTATIONS) {
  const root = copyApp()
  try {
    const path = join(root, 'garmin', file)
    const text = readFileSync(path, 'utf8')
    if (!text.includes(from)) {
      console.error(`SETUP: "${from}" not found in ${file} (update the mutation)`)
      failed = true
      continue
    }
    writeFileSync(path, text.replace(from, to))
    const { ok, first } = check(root)
    if (ok) {
      console.error(`MISSED  ${file}: ${JSON.stringify(from)} -> ${JSON.stringify(to)}`)
      failed = true
    } else {
      console.log(`caught  ${file}: ${JSON.stringify(to)}  ${first}`)
    }
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}
console.log(failed ? '\nsome mutations were missed' : `\nall ${MUTATIONS.length} mutations caught`)
process.exit(failed ? 1 : 0)
