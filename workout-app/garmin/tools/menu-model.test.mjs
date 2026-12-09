#!/usr/bin/env node
// The watch menu and the START hint (docs/V3-WORKOUT-UX.md, owner directive 2): every
// row of the menu and every START label. Runs source/MenuModel.mc (with ButtonMap.mc,
// whose START action the hint names) as JavaScript; tools/check.mjs runs this file too.
//
// Usage: node workout-app/garmin/tools/menu-model.test.mjs   (exit code 1 on a failure)

import { loadModule, phases, read } from './mc-module.mjs'

const P = phases()
const ButtonMap = loadModule('source/ButtonMap.mc', 'ButtonMap', { Proto: P })
const M = loadModule('source/MenuModel.mc', 'MenuModel', { Proto: P, ButtonMap })

const failures = []
let checked = 0
const { PH_IDLE, PH_READY, PH_WORKING, PH_REST, PH_DONE } = P
const PHASES = [PH_IDLE, PH_READY, PH_WORKING, PH_REST, PH_DONE]
const phaseName = Object.fromEntries(Object.entries(P).map(([k, v]) => [v, k]))
const named = (prefix) => Object.fromEntries(Object.entries(M).filter(([k]) => k.startsWith(prefix)).map(([k, v]) => [v, k]))
const itemName = named('I_')
const labelName = named('L_')
const { I_UNDO, I_END_REST, I_PAUSE, I_RESUME, I_END, I_EXIT, I_EXIT_ON, I_EXIT_REC } = M
const { L_NONE, L_START, L_DONE, L_END_SET, L_FINISH, L_PAUSE, L_RESUME } = M

for (const prefix of ['I_', 'L_']) {
  const values = Object.entries(M).filter(([k]) => k.startsWith(prefix)).map(([, v]) => v)
  if (new Set(values).size !== values.length) failures.push(`${prefix}* constants are not distinct`)
}

const show = (ids) => `[${ids.map((i) => itemName[i] ?? i).join(', ')}]`

function menu(active, phase, logged, au, paused, recording, want, why) {
  checked++
  const got = M.items(active, phase, logged, au, paused, recording)
  if (JSON.stringify(got) !== JSON.stringify(want)) {
    failures.push(`${why}: items(active=${active}, ${phaseName[phase]}, logged=${logged}, au=${au}, paused=${paused}, rec=${recording}) = ${show(got)}, want ${show(want)}`)
  }
}

function label(phase, over, sd, ot, au, paused, want, why) {
  checked++
  const got = M.startLabel(phase, over, sd, ot, au, paused)
  if (got !== want) {
    failures.push(`${why}: startLabel(${phaseName[phase]}, over=${over}, sd=${sd}, ot=${ot}, au=${au}, paused=${paused}) = ${labelName[got] ?? got}, want ${labelName[want]}`)
  }
}

// ---- The menu, row by row ------------------------------------------------------------
// Outside a workout (idle, connecting, no phone, the update screen): Exit app alone.
for (const ph of PHASES) menu(false, ph, false, false, false, false, [I_EXIT], 'outside a workout: Exit app alone')
menu(false, PH_IDLE, true, true, true, true, [I_EXIT], 'outside a workout nothing else applies')
menu(true, PH_IDLE, true, false, false, false, [I_EXIT], 'an idle phase is outside a workout')
// 1. Undo last set: a set was logged.
menu(true, PH_READY, false, false, false, false, [I_END, I_EXIT_ON], 'the first set: nothing to undo')
menu(true, PH_READY, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'a set was logged: Undo last set first')
menu(true, PH_WORKING, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'in a set: Undo last set, End workout, Exit app')
// 2. End rest: REST.
menu(true, PH_REST, true, false, false, false, [I_UNDO, I_END_REST, I_END, I_EXIT_ON], 'REST: Undo last set, End rest, End workout, Exit app')
menu(true, PH_REST, false, false, false, false, [I_END_REST, I_END, I_EXIT_ON], 'REST with nothing logged (undone): End rest first')
// 3. Pause / Resume: auto pace only.
menu(true, PH_WORKING, true, true, false, false, [I_UNDO, I_PAUSE, I_END, I_EXIT_ON], 'auto pace: Pause')
menu(true, PH_WORKING, true, true, true, false, [I_UNDO, I_RESUME, I_END, I_EXIT_ON], 'auto pace, paused: Resume')
menu(true, PH_REST, true, true, false, false, [I_UNDO, I_END_REST, I_PAUSE, I_END, I_EXIT_ON], 'auto pace in a countdown: the full menu, in order')
menu(true, PH_READY, false, true, true, false, [I_RESUME, I_END, I_EXIT_ON], 'auto pace, paused before the first item')
menu(true, PH_DONE, true, true, false, false, [I_UNDO, I_END, I_EXIT_ON], 'DONE: nothing left to pause')
menu(true, PH_WORKING, true, false, true, false, [I_UNDO, I_END, I_EXIT_ON], 'paused without auto pace: no Resume')
// 4. End workout, 5. Exit app with its sub-label; recording asks before Exit.
menu(true, PH_DONE, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'DONE: Undo last set, End workout, Exit app')
menu(true, PH_DONE, true, false, false, true, [I_UNDO, I_END, I_EXIT_REC], 'DONE while recording: one End workout, Exit asks first')
menu(true, PH_REST, true, true, true, true, [I_UNDO, I_END_REST, I_RESUME, I_END, I_EXIT_REC], 'everything at once, in order')

// ---- Every input -----------------------------------------------------------------------
const ORDER = [I_UNDO, I_END_REST, I_PAUSE, I_RESUME, I_END, I_EXIT, I_EXIT_ON, I_EXIT_REC]
for (const active of [false, true]) {
  for (const ph of PHASES) {
    for (const logged of [false, true]) {
      for (const au of [false, true]) {
        for (const paused of [false, true]) {
          for (const rec of [false, true]) {
            checked++
            const got = M.items(active, ph, logged, au, paused, rec)
            const at = `items(active=${active}, ${phaseName[ph]}, logged=${logged}, au=${au}, paused=${paused}, rec=${rec}) = ${show(got)}`
            const inWorkout = active && ph !== PH_IDLE
            if (got.some((i) => !(i in itemName))) failures.push(`${at}: not an item`)
            if (new Set(got).size !== got.length) failures.push(`${at}: an item twice`)
            const pos = got.map((i) => ORDER.indexOf(i))
            if (pos.some((p, k) => k > 0 && p < pos[k - 1])) failures.push(`${at}: out of the directive's order`)
            const exits = got.filter((i) => i === I_EXIT || i === I_EXIT_ON || i === I_EXIT_REC)
            if (exits.length !== 1 || got[got.length - 1] !== exits[0]) failures.push(`${at}: exactly one Exit app, last`)
            if (!inWorkout && got.length !== 1) failures.push(`${at}: outside a workout only Exit app`)
            if (inWorkout) {
              if (!got.includes(I_END)) failures.push(`${at}: a workout can always be ended from the watch`)
              if (got.includes(I_UNDO) !== logged) failures.push(`${at}: Undo last set exactly when a set was logged`)
              if (got.includes(I_END_REST) !== (ph === PH_REST)) failures.push(`${at}: End rest exactly in REST`)
              const pause = got.includes(I_PAUSE) || got.includes(I_RESUME)
              if (pause !== (au && ph !== PH_DONE)) failures.push(`${at}: Pause / Resume exactly in auto pace before DONE`)
              if (got.includes(I_RESUME) && !paused) failures.push(`${at}: Resume only when paused`)
              if (exits[0] !== (rec ? I_EXIT_REC : I_EXIT_ON)) failures.push(`${at}: Exit app says the workout goes on (and asks first while recording)`)
            }
          }
        }
      }
    }
  }
}

// ---- The START hint, label by label ---------------------------------------------------
label(PH_READY, false, 0, true, false, false, L_START, 'the first set: Start')
label(PH_READY, false, 3, true, false, false, L_DONE, 'GO (ready): Done')
label(PH_REST, true, 3, true, false, false, L_DONE, 'GO (the count at 0): Done')
label(PH_REST, false, 3, true, false, false, L_DONE, 'REST: Done (a rest cut short)')
label(PH_WORKING, false, 3, true, false, false, L_END_SET, 'WORKING: End set')
label(PH_DONE, false, 9, true, false, false, L_FINISH, 'DONE: Finish')
label(PH_IDLE, false, 0, true, false, false, L_NONE, 'outside a workout: no hint')
label(PH_IDLE, false, 0, false, true, true, L_NONE, 'outside a workout: no hint, whatever the keys')
label(PH_WORKING, false, 3, true, true, false, L_PAUSE, 'auto pace: Pause')
label(PH_REST, false, 3, true, true, true, L_RESUME, 'auto pace, paused: Resume')
label(PH_READY, false, 0, false, true, false, L_START, 'auto pace, READY: START starts the first hold')
label(PH_DONE, false, 9, true, true, false, L_FINISH, 'auto pace, DONE: Finish')
// A v2 phone (no ot): the v2 map's START.
label(PH_READY, false, 3, false, false, false, L_START, 'v2 READY: Start')
label(PH_REST, false, 3, false, false, false, L_START, 'v2 REST: Start')
label(PH_REST, true, 3, false, false, false, L_START, 'v2 overtime: Start')
label(PH_WORKING, false, 3, false, false, false, L_END_SET, 'v2 WORKING: End set')
label(PH_DONE, false, 9, false, false, false, L_FINISH, 'v2 DONE: Finish')

// Every input: the label always names what START does.
const ACTION_LABEL = {
  [ButtonMap.A_START]: [L_START],
  [ButtonMap.A_LOG]: [L_DONE],
  [ButtonMap.A_FINISH]: [L_END_SET],
  [ButtonMap.A_CONFIRM_END]: [L_FINISH],
  [ButtonMap.A_PAUSE]: [L_PAUSE, L_RESUME],
  [ButtonMap.A_NONE]: [L_NONE],
}
for (const ph of PHASES) {
  for (const over of [false, true]) {
    for (const sd of [0, 4]) {
      for (const ot of [false, true]) {
        for (const au of [false, true]) {
          for (const paused of [false, true]) {
            checked++
            const got = M.startLabel(ph, over, sd, ot, au, paused)
            const a = ButtonMap.cmd(ButtonMap.B_START, ph, over, sd, ot, au)
            const at = `startLabel(${phaseName[ph]}, over=${over}, sd=${sd}, ot=${ot}, au=${au}, paused=${paused}) = ${labelName[got] ?? got}`
            const ok = ACTION_LABEL[a]
            if (!ok || !ok.includes(got)) failures.push(`${at}: START does ${a}`)
            if (a === ButtonMap.A_PAUSE && got !== (paused ? L_RESUME : L_PAUSE)) failures.push(`${at}: Pause, or Resume when paused`)
            if ((ph === PH_IDLE) !== (got === L_NONE)) failures.push(`${at}: a hint in every workout state, none outside`)
          }
        }
      }
    }
  }
}

// ---- The words: at most 8 characters per START label, in both languages ---------------
const LABEL_IDS = ['StartStart', 'StartDone', 'StartEndSet', 'StartFinish', 'Pause', 'Resume']
for (const dir of ['resources', 'resources-heb']) {
  const xml = read(`${dir}/strings/strings.xml`)
  for (const id of LABEL_IDS) {
    checked++
    const m = xml.match(new RegExp(`<string id="${id}">([^<]*)</string>`))
    if (!m) failures.push(`${dir}: string ${id} is missing`)
    else if ([...m[1]].length > 8) failures.push(`${dir}: ${id} "${m[1]}" is longer than 8 characters`)
  }
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`menu model: ${checked} rows and labels checked`)
