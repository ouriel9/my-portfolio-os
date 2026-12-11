#!/usr/bin/env node
// The watch button map (docs/V3-WORKOUT-UX.md section 2.8, decision D38), every cell. There is no
// Monkey C test runner, so this runs source/ButtonMap.mc itself as JavaScript
// (tools/mc-module.mjs strips its types and the module wrapper). tools/check.mjs runs
// this file too.
//
// Usage: node workout-app/garmin/tools/button-map.test.mjs   (exit code 1 on a failure)

import { loadModule, phases } from './mc-module.mjs'

/** ButtonMap.mc as a JavaScript object, with Proto's phase constants from Protocol.mc. */
export function loadButtonMap() {
  return loadModule('source/ButtonMap.mc', 'ButtonMap', { Proto: phases() })
}

const failures = []
let checked = 0
const M = loadButtonMap()
const P = phases()
const actionName = Object.fromEntries(Object.entries(M).filter(([k]) => k.startsWith('A_')).map(([k, v]) => [v, k]))
const buttonName = Object.fromEntries(Object.entries(M).filter(([k]) => k.startsWith('B_')).map(([k, v]) => [v, k]))
const phaseName = Object.fromEntries(Object.entries(P).map(([k, v]) => [v, k]))

function expect(button, phase, countdownOver, ot, want, why, au = false) {
  checked++
  const got = M.cmd(button, phase, countdownOver, ot, au)
  if (got !== want) {
    failures.push(`${why}: cmd(${buttonName[button]}, ${phaseName[phase]}, over=${countdownOver}, ot=${ot}, au=${au}) = ${actionName[got] ?? got}, want ${actionName[want]}`)
  }
}

// Distinct values, so no two actions or buttons can be confused.
for (const prefix of ['A_', 'B_']) {
  const values = Object.entries(M).filter(([k]) => k.startsWith(prefix)).map(([, v]) => v)
  if (new Set(values).size !== values.length) failures.push(`${prefix}* constants are not distinct`)
}

const { B_START, B_LAP, B_UP, B_DOWN, B_LONG_BACK } = M
const { A_NONE, A_START, A_FINISH, A_LOG, A_UNDO, A_REPS, A_NREPS, A_CONFIRM_END, A_MENU, A_UNDO_HINT, A_PAUSE, A_HOLD, A_DONE } = M
const { PH_IDLE, PH_READY, PH_WORKING, PH_REST, PH_DONE } = P
const BUTTONS = [B_START, B_LAP, B_UP, B_DOWN, B_LONG_BACK]
const PHASES = [PH_IDLE, PH_READY, PH_WORKING, PH_REST, PH_DONE]

// ---- With `ot`: the table of section 2.8 (D38), column by column ----------------
// D38: START (a tap, LAP) is the phone card's two taps (D33): start the set, then done. The old
// one-press log is the menu's "Set N already done" (MenuModel), never a button.
// REST, the watch's count still running
expect(B_START, PH_REST, false, true, A_START, 'START in a rest: start the set (the rest cut short)')
expect(B_LAP, PH_REST, false, true, A_START, 'LAP in a rest: start the set')
expect(B_UP, PH_REST, false, true, A_REPS, 'UP in a rest: reps of the logged set')
expect(B_DOWN, PH_REST, false, true, A_REPS, 'DOWN in a rest: reps of the logged set')
expect(B_LONG_BACK, PH_REST, false, true, A_MENU, 'long BACK: the menu')
// GO: the count at 0
expect(B_START, PH_REST, true, true, A_START, 'START on GO: start the set')
expect(B_LAP, PH_REST, true, true, A_START, 'LAP on GO: start the set')
expect(B_UP, PH_REST, true, true, A_NREPS, 'UP on GO: nreps of the GO target')
expect(B_DOWN, PH_REST, true, true, A_NREPS, 'DOWN on GO: nreps of the GO target')
expect(B_LONG_BACK, PH_REST, true, true, A_MENU, 'long BACK on GO: the menu')
// GO: phase ready (the workout's first set, or after an undo)
expect(B_START, PH_READY, false, true, A_START, 'START on READY: start the set')
expect(B_LAP, PH_READY, false, true, A_START, 'LAP on READY: start the set')
expect(B_UP, PH_READY, false, true, A_NREPS, 'UP on READY: nreps')
expect(B_DOWN, PH_READY, false, true, A_NREPS, 'DOWN on READY: nreps')
expect(B_LONG_BACK, PH_READY, false, true, A_MENU, 'long BACK on READY: the menu')
// WORKING
expect(B_START, PH_WORKING, false, true, A_DONE, 'START in a set: done')
expect(B_LAP, PH_WORKING, false, true, A_DONE, 'LAP in a set: done (the same as START)')
expect(B_UP, PH_WORKING, false, true, A_NONE, 'UP in a set: nothing')
expect(B_DOWN, PH_WORKING, false, true, A_NONE, 'DOWN in a set: nothing')
expect(B_LONG_BACK, PH_WORKING, false, true, A_MENU, 'long BACK in a set: the menu')
// DONE
expect(B_START, PH_DONE, false, true, A_CONFIRM_END, 'START in DONE: confirm the end')
expect(B_LAP, PH_DONE, false, true, A_UNDO_HINT, 'LAP in DONE: "Undo: hold BACK"')
expect(B_UP, PH_DONE, false, true, A_NONE, 'UP in DONE: nothing')
expect(B_LONG_BACK, PH_DONE, false, true, A_MENU, 'long BACK in DONE: the menu')

// ---- Without `ot`: the v2 map --------------------------------------------------
expect(B_START, PH_READY, false, false, A_START, 'v2 START on READY: start')
expect(B_START, PH_REST, false, false, A_START, 'v2 START in a rest: start')
expect(B_START, PH_REST, true, false, A_START, 'v2 START in overtime: start')
expect(B_START, PH_WORKING, false, false, A_FINISH, 'v2 START in a set: finish')
expect(B_START, PH_DONE, false, false, A_CONFIRM_END, 'v2 START in DONE: confirm the end')
for (const ph of [PH_READY, PH_WORKING, PH_REST, PH_DONE]) expect(B_LAP, ph, false, false, A_UNDO, 'v2 BACK: undo')
expect(B_UP, PH_REST, false, false, A_REPS, 'v2 UP in a rest: reps')
expect(B_DOWN, PH_REST, true, false, A_REPS, 'v2 DOWN in overtime: reps')
expect(B_UP, PH_READY, false, false, A_NONE, 'v2 UP on READY: nothing')
expect(B_UP, PH_WORKING, false, false, A_NONE, 'v2 UP in a set: nothing')
expect(B_LONG_BACK, PH_REST, false, false, A_MENU, 'v2 long BACK: the menu')

// ---- With `au`: auto pace (V3-SPEC section 9.6), unchanged by D38 --------------------
for (const ot of [true, false]) {
  for (const ph of [PH_READY, PH_WORKING, PH_REST]) {
    for (const over of [false, true]) {
      const ready = ph === PH_READY
      expect(B_START, ph, over, ot, ready ? A_START : A_PAUSE, ready ? 'auto pace: START on READY starts the first hold' : 'auto pace: START pauses or resumes', true)
      expect(B_LAP, ph, over, ot, A_UNDO, 'auto pace: BACK undoes', true)
      expect(B_UP, ph, over, ot, ready ? A_NONE : A_HOLD, ready ? 'auto pace: UP on READY: nothing to lengthen' : 'auto pace: UP adds 10 s (cmd hold)', true)
      expect(B_LONG_BACK, ph, over, ot, A_MENU, 'auto pace: long BACK is the menu', true)
    }
  }
  expect(B_DOWN, PH_WORKING, false, ot, A_FINISH, 'auto pace: DOWN in a hold skips (finish)', true)
  expect(B_DOWN, PH_REST, false, ot, A_START, 'auto pace: DOWN in a countdown skips (start)', true)
  expect(B_DOWN, PH_READY, false, ot, A_START, 'auto pace: DOWN in the first countdown skips (start)', true)
  expect(B_START, PH_DONE, false, ot, A_CONFIRM_END, 'auto pace ends like any workout: START in DONE confirms the end', true)
  expect(B_START, PH_IDLE, false, ot, A_NONE, 'auto pace outside a workout: nothing', true)
}

// ---- Every input -----------------------------------------------------------------
for (const au of [false, true]) {
  for (const ot of [true, false]) {
    for (const button of BUTTONS) {
      for (const ph of PHASES) {
        for (const over of [false, true]) {
          checked++
          const a = M.cmd(button, ph, over, ot, au)
          const at = `cmd(${buttonName[button]}, ${phaseName[ph]}, over=${over}, ot=${ot}, au=${au})`
          if (!(a in actionName)) failures.push(`${at} = ${a}: not an action`)
          if (ph === PH_IDLE && a !== A_NONE) failures.push(`${at}: outside a workout the buttons are the watch's`)
          // Why both buttons (section 2.8): with `ot` no short press undoes or logs twice.
          if (ot && !au && a === A_UNDO) failures.push(`${at}: with ot no short press undoes`)
          // D38: no button logs in one press; that is the menu's "Set N already done".
          if (a === A_LOG) failures.push(`${at}: no button logs in one press (D38: the menu's "Set N already done")`)
          // D38: START and LAP are the card's two taps: start, then done, the same on both buttons.
          if (ot && !au && (button === B_START || button === B_LAP) && ph !== PH_DONE && ph !== PH_IDLE) {
            const want = ph === PH_WORKING ? A_DONE : A_START
            if (a !== want) failures.push(`${at}: START and LAP are start before a set and done in one (D38)`)
          }
          if (a === A_DONE && !(ot && !au && ph === PH_WORKING)) failures.push(`${at}: done is the one-tap map's, in a set`)
          if (ot && !au && a === A_FINISH) failures.push(`${at}: with ot a set ends with log {sk} (done), never finish`)
          if (!ot && !au && (a === A_NREPS || a === A_UNDO_HINT || a === A_DONE)) failures.push(`${at}: a v2 phone knows no ${actionName[a]}`)
          if (!au && a === A_PAUSE) failures.push(`${at}: only auto pace pauses`)
          if ((!au || ph === PH_DONE) && a === A_HOLD) failures.push(`${at}: only an auto-paced hold or countdown takes +10 s`)
          if (au && a === A_HOLD && button !== B_UP) failures.push(`${at}: +10 s is UP's alone`)
          if (au && (a === A_LOG || a === A_NREPS || a === A_REPS)) failures.push(`${at}: auto pace has no ${actionName[a]}`)
          if (button === B_LONG_BACK && ph !== PH_IDLE && a !== A_MENU) failures.push(`${at}: long BACK is the menu`)
        }
      }
    }
  }
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`button map: ${checked} cells checked`)
