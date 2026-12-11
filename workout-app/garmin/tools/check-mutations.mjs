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
  ['source/Ui.mc', 'dc.drawArc(', 'dc.drawArcc('],
  ['source/MainDelegate.mc', 'evt.getKey()', 'evt.getKeys()'],
  ['source/Menus.mc', 'item.getId()', 'item.getIdd()'],
  // monkeyc: "Invalid explicit typing of a local variable" (CI on e58fe8f).
  ['source/Session.mc', '        var sub = null;', '        var sub as String or Null = null;'],
  ['source/Feedback.mc', 'ds.vibrateOn', 'ds.vibrateOnn'],
  ['source/Session.mc', 'msg.data', 'msg.dat'],
  ['source/Session.mc', 'System.getDeviceSettings().phoneConnected;', 'System.getDeviceSettings().phoneConected;'],
  ['source/Session.mc', 'Time.now().value()', 'Time.now().valu()'],
  ['source/Session.mc', '_timer.start(', '_timer.begin('],
  ['source/Session.mc', 'menu.addItem(', 'menu.additem('],
  ['source/Recorder.mc', 's.addLap()', 's.addLapp()'],
  ['source/Recorder.mc', 'Sensor.SENSOR_HEARTRATE', 'Sensor.SENSOR_HEART_RATE'],
  ['source/Recorder.mc', 'ai.currentHeartRate', 'ai.currentHeartrate'],
  ['source/Recorder.mc', 'Application.Storage.getValue("hrSid")', 'Application.Storage.getValu("hrSid")'],
  ['source/MainDelegate.mc', 'WatchUi.KEY_UP', 'WatchUi.KEY_UPP'],
  // Lang methods, including the last step of a chain
  ['source/Ui.mc', 'text.substring(0, cut)', 'text.substrng(0, cut)'],
  ['source/MainView.mc', 's.reps.toString()', 's.reps.toStrin()'],
  // This app's members, classes and resources
  ['source/MainDelegate.mc', '_s.escKey()', '_s.escKeyy()'],
  ['source/Txt.mc', 'Rez.Strings.Rtl', 'Rez.Strings.RTL'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListenr(self, seq)'],
  ['source/MainView.mc', 's.txt.rtl', 's.txt.rtll'],
  ['source/MainView.mc', 'Ui.lines(', 'Ui.linez('],
  ['source/MainView.mc', 's.goReps()', 's.goRep()'],
  ['source/MainDelegate.mc', 'ButtonMap.B_DOWN', 'ButtonMap.B_DOWNN'],
  // method(:name) symbols and the arguments their Toybox caller passes
  ['source/Session.mc', 'method(:onTick)', 'method(:onTik)'],
  ['source/Session.mc', 'method(:onPhone)', 'method(:onPhon)'],
  ['source/Session.mc', 'function onTick() as Void {', 'function onTick(now as Number) as Void {'],
  // Argument counts of this app's functions
  ['source/Session.mc', 'Ui.absN(key - oldKey)', 'Ui.absN(key - oldKey, 1)'],
  ['source/Session.mc', 'hold(now);', 'hold();'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListener(self)'],
  ['source/MainDelegate.mc', '_s.press(ButtonMap.B_DOWN)', '_s.press()'],
  ['source/Session.mc', 'ButtonMap.cmd(button, phase, overtime(now), oneTap, autoPace)', 'ButtonMap.cmd(button, phase, overtime(now), oneTap)'],
  ['source/Link.mc', 'rec.onHrSent(ok)', 'rec.onHrSent()'],
  ['source/MainView.mc', 'Ui.action(dc, _aIcon, _aText, _aCol, _r, _rtl)', 'Ui.action(dc, _aIcon, _aText, _aCol, _r)'],
  // The recording (V3-SPEC §5.6, §7.1, §7.2)
  ['source/Recorder.mc', 's.start(); // heal', 's.stop(); // heal'],
  ['source/Recorder.mc', 'ok = save ? s.save() : s.discard();', 'ok = true;'],
  ['source/Recorder.mc', 'const NAME = "Spotter";', 'const NAME = "ספוטר";'],
  ['source/Recorder.mc', 'const F_VOLUME = 12;', 'const F_VOLUME = 13;'],
  ['source/Session.mc', 'private var _rec as Recorder;', 'private var _rec as Recorder;\n    private var _x as ActivityRecording.Session or Null = null;'],
  ['resources/fit_contributions/fit_contributions.xml', 'sortOrder="12"', 'sortOrder="11"'],
  ['resources/fit_contributions/fit_contributions.xml', '<string id="FitVolume">Volume</string>', '<string id="FitVolume">נפח</string>'],
  ['resources/fit_contributions/fit_contributions.xml', 'displayInActivityLaps="false" displayInActivitySummary="true"\n            sortOrder="12"', 'displayInActivityLaps="true" displayInActivitySummary="true"\n            sortOrder="12"'],
  ['resources-heb/strings/strings.xml', '<string id="Undo">ביטול</string>', '<string id="Undo">ביטול</string>\n    <string id="FitSets">סטים</string>'],
  ['manifest.xml', '<iq:uses-permission id="Sensor"/>', ''],
  // The button map (V3-WORKOUT-UX §2.8)
  // D38: the first tap starts the set, the second is done; the one-press log is never a button
  ['source/ButtonMap.mc', 'return A_START; // the first tap', 'return A_LOG; // the first tap'],
  ['source/ButtonMap.mc', 'return A_DONE; // the second tap', 'return A_FINISH; // the second tap'],
  ['source/ButtonMap.mc', 'if (au && phase != Proto.PH_DONE) {', 'if (au) {'],
  // Owner directive 2: the menu model, the START labels, UP by press and release
  ['source/MenuModel.mc', 'out.add(I_END);\n        out.add(recording ? I_EXIT_REC : I_EXIT_ON);', 'out.add(recording ? I_EXIT_REC : I_EXIT_ON);\n        out.add(I_END);'],
  ['source/MenuModel.mc', 'if (au && phase != Proto.PH_DONE) {', 'if (au) {'],
  ['source/MenuModel.mc', 'out.add(paused ? I_RESUME : I_PAUSE);', 'out.add(I_PAUSE);'],
  ['source/MenuModel.mc', 'return L_END_SET;', 'return L_FINISH;'],
  ['source/MenuModel.mc', 'if (logged && !(oneTap && phase == Proto.PH_WORKING)) {', 'if (logged) {'],
  ['source/MenuModel.mc', 'out.add(recording ? I_EXIT_REC : I_EXIT_ON);', 'out.add(I_EXIT);'],
  ['source/MainDelegate.mc', 'return _s.upReleased();', 'return _s.press(ButtonMap.B_UP);'],
  ['source/MainDelegate.mc', 'return _s.upPressed();', 'return false;'],
  ['source/Session.mc', 'var ids = MenuModel.items(', 'var ids = MenuModel.itemz('],
  ['source/Session.mc', 'MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap, stepKey != null && goReps() != null)', 'MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap)'],
  ['source/Session.mc', 'var ids = MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap, stepKey != null && goReps() != null);\n        for (var i = 0; i < ids.size(); i++) {\n            menu.addItem(menuItem(ids[i]));\n        }', 'menu.addItem(new WatchUi.MenuItem(txt.exitApp, null, :exitApp, null));'],
  ['source/Menus.mc', 'MenuModel.I_EXIT_REC', 'MenuModel.I_EXIT_RECC'],
  ['source/MainView.mc', 'Ui.menuSign(dc, sign, signColor);', 'Ui.menuSign(dc, signColor);'],
  ['source/MainView.mc', 'Ui.flow(dc, y(0.53), row, _hN, _hU, _hU, _r, _rtl)', 'Ui.flow(dc, y(0.53), row, _hN, _hU, _hU, _r)'],
  ['resources-heb/strings/strings.xml', '<string id="StartEndSet">סיום סט</string>', '<string id="StartEndSet">סיום הסט הנוכחי</string>'],
  ['resources/strings/strings.xml', '<string id="KeysNote">Presses act at once</string>', ''],
  // Sync v4: the pure modules (their tests and the pure-module rules)
  ['source/Clock.mc', 'return (a - a % b) / b;', 'return a / b;'],
  ['source/Clock.mc', 'gap > JUMP_MS || gap < -JUMP_MS', 'gap > JUMP_MS'],
  ['source/Sync.mc', 'const CAP = 16;', 'const CAP = 17;'],
  ['source/Sync.mc', 'Clock.pressTime(c, e[E_PL])', 'Clock.presTime(c, e[E_PL])'],
  ['source/Cycle.mc', 'pn - ps < DONE_GUARD_MS', 'pn - ps <= DONE_GUARD_MS'],
  ['source/Cycle.mc', 'Sync.C_LOG', 'Sync.C_LOGG'],
  ['source/Cycle.mc', 'gn != null && gn > 0', 'd.hasKey("gn") && gn > 0'],
  ['source/Cycle.mc', 'return s["k"] == 1 ? s : done(s, pt);', 'return done(s, pt);'],
  ['source/Cycle.mc', '(sa != sb && sa != -1 && sb != -1)', '(sa != sb)'],
  // Link and Session run as JavaScript (tools/link.test.mjs, session.test.mjs): a broken
  // press rule must fail check.mjs too (D38).
  ['source/Link.mc', 'const LOG_GAP_MS = 2200;', 'const LOG_GAP_MS = 200;'],
  ['source/Session.mc', 'const SET_GUARD_MS = 3000;', 'const SET_GUARD_MS = 2000;'],
  // Resources, manifest, brackets
  ['resources-heb/strings/strings.xml', '<string id="SecsUnit">', '<string id="SecUnit">'],
  // The bidi lint (redesign spec §8.5): a sign at the end, a digit at the start, an unknown set
  // number that leaves a stray space, a Latin word.
  ['resources-heb/strings/strings.xml', '<string id="ConfirmEnd">לסיים ולשמור את האימון</string>', '<string id="ConfirmEnd">לסיים ולשמור את האימון?</string>'],
  ['resources-heb/strings/strings.xml', '<string id="KeyMore10">עוד 10 שניות</string>', '<string id="KeyMore10">10 שניות עוד</string>'],
  ['resources-heb/strings/strings.xml', '<string id="StartSetFmt">התחלת סט #</string>', '<string id="StartSetFmt">התחלת סט  #</string>'],
  ['resources-heb/strings/strings.xml', '<string id="UndoHint">ביטול סט: בתפריט</string>', '<string id="UndoHint">ביטול: החזקת BACK</string>'],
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
