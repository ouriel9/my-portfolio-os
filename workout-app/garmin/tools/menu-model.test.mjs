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
const { I_UNDO, I_END_REST, I_PAUSE, I_RESUME, I_END, I_EXIT, I_EXIT_ON, I_EXIT_REC, I_ALREADY_DONE, I_CANCEL_SET, I_TENNIS, I_DROP_SAVED } = M
const { L_NONE, L_START, L_DONE, L_END_SET, L_FINISH, L_PAUSE, L_RESUME } = M

for (const prefix of ['I_', 'L_']) {
  const values = Object.entries(M).filter(([k]) => k.startsWith(prefix)).map(([, v]) => v)
  if (new Set(values).size !== values.length) failures.push(`${prefix}* constants are not distinct`)
}

const show = (ids) => `[${ids.map((i) => itemName[i] ?? i).join(', ')}]`

// ot / repsSet default to a v3 phone whose next set is counted in reps (the common case).
function menu(active, phase, logged, au, paused, recording, want, why, ot = true, repsSet = true) {
  checked++
  const got = M.items(active, phase, logged, au, paused, recording, ot, repsSet)
  if (JSON.stringify(got) !== JSON.stringify(want)) {
    failures.push(`${why}: items(active=${active}, ${phaseName[phase]}, logged=${logged}, au=${au}, paused=${paused}, rec=${recording}, ot=${ot}, repsSet=${repsSet}) = ${show(got)}, want ${show(want)}`)
  }
}

function label(phase, over, ot, au, paused, want, why) {
  checked++
  const got = M.startLabel(phase, over, ot, au, paused)
  if (got !== want) {
    failures.push(`${why}: startLabel(${phaseName[phase]}, over=${over}, ot=${ot}, au=${au}, paused=${paused}) = ${labelName[got] ?? got}, want ${labelName[want]}`)
  }
}

// ---- The menu, row by row ------------------------------------------------------------
// Outside a workout (idle, connecting, no phone, the update screen): Tennis, then Exit app.
for (const ph of PHASES) menu(false, ph, false, false, false, false, [I_TENNIS, I_EXIT], 'outside a workout: Tennis, Exit app')
menu(false, PH_IDLE, true, true, true, true, [I_TENNIS, I_EXIT], 'outside a workout nothing else applies')
menu(true, PH_IDLE, true, false, false, false, [I_TENNIS, I_EXIT], 'an idle phase is outside a workout')
// 1. Undo last set: a set was logged (not in a set of the one-tap map: Cancel set there).
// 2. Set N already done (D38): the one-tap map before a set, a set counted in reps.
menu(true, PH_READY, false, false, false, false, [I_ALREADY_DONE, I_END, I_EXIT_ON], 'the first set: nothing to undo; already done')
menu(true, PH_READY, true, false, false, false, [I_UNDO, I_ALREADY_DONE, I_END, I_EXIT_ON], 'a set was logged: Undo last set first')
menu(true, PH_READY, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'a timed set: no one-press log (the phone would only start it)', true, false)
// 3. Cancel set N (D38): the one-tap map in a set; no Undo there (it would undo the start).
menu(true, PH_WORKING, true, false, false, false, [I_CANCEL_SET, I_END, I_EXIT_ON], 'in a set: Cancel set, End workout, Exit app')
menu(true, PH_WORKING, false, false, false, false, [I_CANCEL_SET, I_END, I_EXIT_ON], 'the first set: Cancel set too')
// 4. End rest: REST.
menu(true, PH_REST, true, false, false, false, [I_UNDO, I_ALREADY_DONE, I_END_REST, I_END, I_EXIT_ON], 'REST: Undo last set, Set N already done, End rest, End workout, Exit app')
menu(true, PH_REST, false, false, false, false, [I_ALREADY_DONE, I_END_REST, I_END, I_EXIT_ON], 'REST with nothing logged (undone): already done first')
menu(true, PH_REST, true, false, false, false, [I_UNDO, I_END_REST, I_END, I_EXIT_ON], 'REST before a timed set: no already done', true, false)
// 5. Pause / Resume: auto pace only. Auto pace keeps its own map: no set items.
menu(true, PH_WORKING, true, true, false, false, [I_UNDO, I_PAUSE, I_END, I_EXIT_ON], 'auto pace: Pause')
menu(true, PH_WORKING, true, true, true, false, [I_UNDO, I_RESUME, I_END, I_EXIT_ON], 'auto pace, paused: Resume')
menu(true, PH_REST, true, true, false, false, [I_UNDO, I_END_REST, I_PAUSE, I_END, I_EXIT_ON], 'auto pace in a countdown: the full menu, in order')
menu(true, PH_READY, false, true, true, false, [I_RESUME, I_END, I_EXIT_ON], 'auto pace, paused before the first item')
menu(true, PH_DONE, true, true, false, false, [I_UNDO, I_END, I_EXIT_ON], 'DONE: nothing left to pause')
menu(true, PH_WORKING, true, false, true, false, [I_CANCEL_SET, I_END, I_EXIT_ON], 'paused without auto pace: no Resume')
// A v2 phone (no ot): the menu of before D38.
menu(true, PH_WORKING, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'v2 in a set: Undo last set', false)
menu(true, PH_REST, true, false, false, false, [I_UNDO, I_END_REST, I_END, I_EXIT_ON], 'v2 REST: no already done', false)
menu(true, PH_READY, false, false, false, false, [I_END, I_EXIT_ON], 'v2 READY: no already done', false)
// 6. End workout, 7. Exit app with its sub-label; recording asks before Exit.
menu(true, PH_DONE, true, false, false, false, [I_UNDO, I_END, I_EXIT_ON], 'DONE: Undo last set, End workout, Exit app')
menu(true, PH_DONE, true, false, false, true, [I_UNDO, I_END, I_EXIT_REC], 'DONE while recording: one End workout, Exit asks first')
menu(true, PH_REST, true, true, true, true, [I_UNDO, I_END_REST, I_RESUME, I_END, I_EXIT_REC], 'auto pace: everything at once, in order')
menu(true, PH_REST, true, false, false, true, [I_UNDO, I_ALREADY_DONE, I_END_REST, I_END, I_EXIT_REC], 'one-tap REST while recording, in order')

// ---- Every input -----------------------------------------------------------------------
const ORDER = [I_TENNIS, I_UNDO, I_ALREADY_DONE, I_CANCEL_SET, I_END_REST, I_PAUSE, I_RESUME, I_END, I_EXIT, I_EXIT_ON, I_EXIT_REC]
const BOOLS = [false, true]
for (const active of BOOLS) for (const ph of PHASES) for (const logged of BOOLS) for (const au of BOOLS) {
  for (const paused of BOOLS) for (const rec of BOOLS) for (const ot of BOOLS) for (const repsSet of BOOLS) {
    checked++
    const got = M.items(active, ph, logged, au, paused, rec, ot, repsSet)
    const at = `items(active=${active}, ${phaseName[ph]}, logged=${logged}, au=${au}, paused=${paused}, rec=${rec}, ot=${ot}, repsSet=${repsSet}) = ${show(got)}`
    const oneTap = ot && !au
    const inWorkout = active && ph !== PH_IDLE
    if (got.some((i) => !(i in itemName))) failures.push(`${at}: not an item`)
    if (new Set(got).size !== got.length) failures.push(`${at}: an item twice`)
    const pos = got.map((i) => ORDER.indexOf(i))
    if (pos.some((p, k) => k > 0 && p < pos[k - 1])) failures.push(`${at}: out of the directive's order`)
    const exits = got.filter((i) => i === I_EXIT || i === I_EXIT_ON || i === I_EXIT_REC)
    if (exits.length !== 1 || got[got.length - 1] !== exits[0]) failures.push(`${at}: exactly one Exit app, last`)
    if (!inWorkout && (got.length !== 2 || got[0] !== I_TENNIS)) failures.push(`${at}: outside a workout only Tennis and Exit app`)
    if (inWorkout && got.includes(I_TENNIS)) failures.push(`${at}: no Tennis during a phone workout`)
    if (!inWorkout) continue
    if (!got.includes(I_END)) failures.push(`${at}: a workout can always be ended from the watch`)
    const undo = logged && !(oneTap && ph === PH_WORKING)
    if (got.includes(I_UNDO) !== undo) failures.push(`${at}: Undo last set exactly when a set was logged, except in a set of the one-tap map`)
    const already = oneTap && repsSet && (ph === PH_READY || ph === PH_REST)
    if (got.includes(I_ALREADY_DONE) !== already) failures.push(`${at}: Set N already done exactly before a reps set of the one-tap map (D38)`)
    if (got.includes(I_CANCEL_SET) !== (oneTap && ph === PH_WORKING)) failures.push(`${at}: Cancel set exactly in a set of the one-tap map (D38)`)
    if (got.includes(I_END_REST) !== (ph === PH_REST)) failures.push(`${at}: End rest exactly in REST`)
    const pause = got.includes(I_PAUSE) || got.includes(I_RESUME)
    if (pause !== (au && ph !== PH_DONE)) failures.push(`${at}: Pause / Resume exactly in auto pace before DONE`)
    if (got.includes(I_RESUME) && !paused) failures.push(`${at}: Resume only when paused`)
    if (exits[0] !== (rec ? I_EXIT_REC : I_EXIT_ON)) failures.push(`${at}: Exit app says the workout goes on (and asks first while recording)`)
  }
}

// ---- The START hint, label by label (D38) ---------------------------------------------
label(PH_READY, false, true, false, false, L_START, 'READY: Start')
label(PH_REST, true, true, false, false, L_START, 'GO (the count at 0): Start')
label(PH_REST, false, true, false, false, L_START, 'REST: Start (a rest cut short)')
label(PH_WORKING, false, true, false, false, L_DONE, 'WORKING: Done')
label(PH_DONE, false, true, false, false, L_FINISH, 'DONE: Finish')
label(PH_IDLE, false, true, false, false, L_NONE, 'outside a workout: no hint')
label(PH_IDLE, false, false, true, true, L_NONE, 'outside a workout: no hint, whatever the keys')
label(PH_WORKING, false, true, true, false, L_PAUSE, 'auto pace: Pause')
label(PH_REST, false, true, true, true, L_RESUME, 'auto pace, paused: Resume')
label(PH_READY, false, false, true, false, L_START, 'auto pace, READY: START starts the first hold')
label(PH_DONE, false, true, true, false, L_FINISH, 'auto pace, DONE: Finish')
// A v2 phone (no ot): the v2 map's START.
label(PH_READY, false, false, false, false, L_START, 'v2 READY: Start')
label(PH_REST, false, false, false, false, L_START, 'v2 REST: Start')
label(PH_REST, true, false, false, false, L_START, 'v2 overtime: Start')
label(PH_WORKING, false, false, false, false, L_END_SET, 'v2 WORKING: End set')
label(PH_DONE, false, false, false, false, L_FINISH, 'v2 DONE: Finish')

// Every input: the label always names what START does.
const ACTION_LABEL = {
  [ButtonMap.A_START]: [L_START],
  [ButtonMap.A_DONE]: [L_DONE],
  [ButtonMap.A_FINISH]: [L_END_SET],
  [ButtonMap.A_CONFIRM_END]: [L_FINISH],
  [ButtonMap.A_PAUSE]: [L_PAUSE, L_RESUME],
  [ButtonMap.A_NONE]: [L_NONE],
}
for (const ph of PHASES) {
  for (const over of [false, true]) {
    for (const ot of [false, true]) {
      for (const au of [false, true]) {
        for (const paused of [false, true]) {
          checked++
          const got = M.startLabel(ph, over, ot, au, paused)
          const a = ButtonMap.cmd(ButtonMap.B_START, ph, over, ot, au)
          const at = `startLabel(${phaseName[ph]}, over=${over}, ot=${ot}, au=${au}, paused=${paused}) = ${labelName[got] ?? got}`
          const ok = ACTION_LABEL[a]
          if (!ok || !ok.includes(got)) failures.push(`${at}: START does ${a}`)
          if (a === ButtonMap.A_PAUSE && got !== (paused ? L_RESUME : L_PAUSE)) failures.push(`${at}: Pause, or Resume when paused`)
          if ((ph === PH_IDLE) !== (got === L_NONE)) failures.push(`${at}: a hint in every workout state, none outside`)
        }
      }
    }
  }
}

// ---- The drawn menu (redesign spec §4.2 to §4.4): rows(), role(), step() ----------------
const { I_BACK, I_KEYS, I_FINISH, I_UNDO_HOLD, R_SAFE, R_DANGER, MAX_ROWS } = M
function rows(active, phase, logged, au, paused, recording, ot, repsSet, over, want, why, savedBad = false) {
  checked++
  const got = M.rows(active, phase, logged, au, paused, recording, ot, repsSet, over, savedBad)
  if (JSON.stringify(got) !== JSON.stringify(want)) {
    failures.push(`${why}: rows(active=${active}, ${phaseName[phase]}, logged=${logged}, au=${au}, paused=${paused}, rec=${recording}, ot=${ot}, repsSet=${repsSet}, over=${over}) = ${show(got)}, want ${show(want)}`)
  }
}
// The states of §4.3.
for (const ph of PHASES) rows(false, ph, false, false, false, false, true, true, false, [I_BACK, I_TENNIS, I_KEYS, I_EXIT], 'idle, connecting, update: Back, Tennis, Keys, Exit app')
rows(false, PH_IDLE, false, false, false, false, true, true, false, [I_BACK, I_TENNIS, I_KEYS, I_EXIT, I_DROP_SAVED], 'a stored match not loaded: Delete the saved match, last', true)
rows(true, PH_REST, true, false, false, false, true, true, false, [I_BACK, I_END_REST, I_ALREADY_DONE, I_END, I_EXIT_ON, I_UNDO], 'a workout: no tennis rows, even with a stored match not loaded', true)
rows(true, PH_READY, true, false, false, false, true, true, false, [I_BACK, I_ALREADY_DONE, I_KEYS, I_END, I_EXIT_ON, I_UNDO], 'GO (READY): no End rest, Keys fits, undo last')
rows(true, PH_REST, true, false, false, false, true, true, true, [I_BACK, I_ALREADY_DONE, I_KEYS, I_END, I_EXIT_ON, I_UNDO], 'GO (a rest whose count reached 0): no End rest')
rows(true, PH_REST, true, false, false, false, true, true, false, [I_BACK, I_END_REST, I_ALREADY_DONE, I_END, I_EXIT_ON, I_UNDO], 'REST, count running: End rest; Keys dropped by the cap')
rows(true, PH_REST, true, false, false, true, true, false, false, [I_BACK, I_END_REST, I_KEYS, I_END, I_EXIT_REC, I_UNDO], 'REST before a timed set, recording: Keys fits again')
rows(true, PH_WORKING, true, false, false, false, true, true, false, [I_BACK, I_KEYS, I_END, I_EXIT_ON, I_CANCEL_SET], 'WORKING: Cancel set last')
rows(true, PH_WORKING, true, false, false, false, false, true, false, [I_BACK, I_KEYS, I_END, I_EXIT_ON, I_UNDO], 'v2 WORKING: Undo last set')
rows(true, PH_REST, true, false, false, false, false, false, true, [I_BACK, I_END_REST, I_KEYS, I_END, I_EXIT_ON, I_UNDO], 'v2 overtime still ends the rest')
rows(true, PH_DONE, true, false, false, true, true, true, false, [I_BACK, I_KEYS, I_FINISH, I_EXIT_REC, I_UNDO], 'DONE: Back, Keys, Finish and save, Exit, Undo')
rows(true, PH_DONE, false, false, false, false, true, true, false, [I_BACK, I_KEYS, I_FINISH, I_EXIT_ON], 'DONE with nothing logged: no undo')
rows(true, PH_WORKING, true, true, false, false, true, true, false, [I_BACK, I_PAUSE, I_KEYS, I_END, I_EXIT_ON, I_UNDO_HOLD], 'stretch hold: Pause, Undo last hold')
rows(true, PH_REST, true, true, true, false, true, true, false, [I_BACK, I_RESUME, I_KEYS, I_END, I_EXIT_ON, I_UNDO_HOLD], 'stretch countdown, paused: Resume; no End rest')
rows(true, PH_READY, false, true, false, false, true, true, false, [I_BACK, I_PAUSE, I_KEYS, I_END, I_EXIT_ON], 'stretch GO: nothing to undo yet')
// The rules, over every input.
for (const active of [false, true]) for (const ph of PHASES) for (const logged of [false, true]) for (const au of [false, true])
  for (const paused of [false, true]) for (const rec of [false, true]) for (const ot of [false, true]) for (const rs of [false, true])
    for (const over of [false, true]) for (const bad of [false, true]) {
      checked++
      const got = M.rows(active, ph, logged, au, paused, rec, ot, rs, over, bad)
      const at = `rows(active=${active}, ${phaseName[ph]}, logged=${logged}, au=${au}, paused=${paused}, rec=${rec}, ot=${ot}, rs=${rs}, over=${over}) = ${show(got)}`
      if (got[0] !== I_BACK) failures.push(`${at}: the first row is Back`)
      if (got.length > MAX_ROWS) failures.push(`${at}: more than ${MAX_ROWS} rows`)
      if (new Set(got).size !== got.length) failures.push(`${at}: a row twice`)
      const firstDanger = got.findIndex((id) => M.role(id) === R_DANGER)
      if (firstDanger >= 0 && got.slice(firstDanger).some((id) => M.role(id) !== R_DANGER)) failures.push(`${at}: an undo row before a safe one`)
      if (got.includes(I_END_REST) && (ph !== PH_REST || au || (ot && over))) failures.push(`${at}: End rest only while a rest counts`)
      if (got.includes(I_UNDO) && au) failures.push(`${at}: auto pace undoes a hold`)
      if (!got.includes(I_EXIT) && !got.includes(I_EXIT_ON) && !got.includes(I_EXIT_REC)) failures.push(`${at}: Exit app always`)
      const idle = !active || ph === PH_IDLE
      if (got.includes(I_TENNIS) !== idle) failures.push(`${at}: Tennis exactly outside a workout`)
      if (got.includes(I_DROP_SAVED) !== (idle && bad)) failures.push(`${at}: Delete the saved match exactly outside a workout with a stored match not loaded`)
      // The drawn menu offers what the system menu offered, plus Back, Keys and Finish.
      const old = M.items(active, ph, logged, au, paused, rec, ot, rs).filter((id) => id !== I_END_REST && !(ph === PH_DONE && id === I_END))
        .map((id) => (au && id === I_UNDO ? I_UNDO_HOLD : id))
      for (const id of old) if (!got.includes(id) && id !== I_KEYS) failures.push(`${at}: lost ${itemName[id]}`)
    }
for (const id of [I_BACK, I_KEYS]) { checked++; if (M.role(id) !== R_SAFE) failures.push(`role(${itemName[id]}) is safe`) }
for (const id of [I_UNDO, I_UNDO_HOLD, I_CANCEL_SET, I_DROP_SAVED]) { checked++; if (M.role(id) !== R_DANGER) failures.push(`role(${itemName[id]}) is danger`) }
// step(): no wrap.
for (const [sel, n, dir, want] of [[0, 5, -1, 0], [0, 5, 1, 1], [4, 5, 1, 4], [4, 5, -1, 3], [2, 3, 1, 2], [0, 1, 1, 0], [0, 0, 1, 0]]) {
  checked++
  const got = M.step(sel, n, dir)
  if (got !== want) failures.push(`step(${sel}, ${n}, ${dir}) = ${got}, want ${want}`)
}
// first(): the window of VISIBLE rows keeps the highlight in view, with a row above it and
// two below while there are more, and stays inside the list.
const VISIBLE = M.VISIBLE
checked++
if (VISIBLE !== 4) failures.push(`VISIBLE is ${VISIBLE}, want 4 (spec §4.1)`)
for (const [sel, n, want] of [[0, 6, 0], [1, 6, 0], [2, 6, 1], [3, 6, 2], [4, 6, 2], [5, 6, 2], [0, 3, 0], [2, 3, 0], [0, 4, 0], [3, 4, 0], [3, 5, 1], [4, 5, 1], [0, 0, 0]]) {
  checked++
  const got = M.first(sel, n)
  if (got !== want) failures.push(`first(${sel}, ${n}) = ${got}, want ${want}`)
}
for (let n = 0; n <= MAX_ROWS; n++) {
  let sel = 0
  const walk = (dir) => {
    for (let k = 0; k < n + 1; k++) {
      sel = M.step(sel, n, dir)
      checked++
      const top = M.first(sel, n)
      if (top < 0 || top > Math.max(0, n - VISIBLE)) failures.push(`first(${sel}, ${n}) = ${top} leaves the list`)
      if (n > 0 && (sel < top || sel >= top + VISIBLE)) failures.push(`first(${sel}, ${n}) = ${top} hides the highlight`)
      if (sel + 2 < n && sel + 2 >= top + VISIBLE) failures.push(`first(${sel}, ${n}) = ${top}: the next two rows are not in view`)
    }
  }
  walk(1)
  walk(-1)
}

// ---- The words: at most 8 characters per START label, in every language --------------
const LABEL_IDS = ['StartStart', 'StartDone', 'StartEndSet', 'StartFinish', 'Pause', 'Resume']
for (const dir of ['resources', 'resources-heb', 'resources-fre']) {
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
