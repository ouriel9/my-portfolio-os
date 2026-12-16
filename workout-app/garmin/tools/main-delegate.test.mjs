#!/usr/bin/env node
// The workout screen's keys and touch (source/MainDelegate.mc) run as JavaScript over the real
// Session, Link, Modal and tennis (tools/watch-sim.mjs), with the firmware's event order.
//
//   D53: touch never acts. A tap, a touch and hold and a release on the screen send nothing, buzz
//        nothing, redraw nothing and open nothing, in every state, menus and confirms included.
//   D54: START acts on key-down during a workout: the set starts or is done, with its buzz and its
//        frame, before the key is let go, and the release events of that press never act again.
//        Idle and update keep START on its onKey (the release); a firmware without key-down gets
//        the whole press on onKey; BACK (LAP) still acts on its release, so a hold is the menu.
//
// Usage: node workout-app/garmin/tools/main-delegate.test.mjs   (exit code 1 on a failure)

import { makeSim, ready, rest, runner, working } from './watch-sim.mjs'

const t = runner('main delegate')
const START = { getKey: () => 4 }

const hold = { ph: 'working', ex: 'Hamstrings', sn: 1, sc: 2, en: 1, ec: 6, r: 0, k: 'time', d: 30, sd: 0, st: 6, rv: 5, ot: 1, au: 1, sk: 0, sid: 's1', nrs: 10, nx: 'Quads', el: 4 }
const done = { ph: 'done', rv: 30, sd: 12, st: 12, wt: 3000, ot: 1, sid: 's1' }

/** Every state a touch can land on: [name, a watch showing it]. */
const STATES = [
  ['connecting', () => makeSim()],
  ['idle', () => makeSim().deliver().state({ ph: 'idle', rv: 1 })],
  ['update (an older phone)', () => { const x = makeSim().deliver(); x.s.onPhone({ data: { t: 'state', p: 0 } }); return x }],
  ['READY', () => makeSim().deliver().state(ready())],
  ['WORKING', () => makeSim().deliver().state(working({ el: 20 }))],
  ['REST', () => makeSim().deliver().state(rest()).wait(3000)],
  ['GO (the rest ran out)', () => makeSim().deliver().state(rest({ rl: 2 })).wait(4000)],
  ['DONE', () => makeSim().deliver().state(done)],
  ['a v2 phone, READY', () => makeSim().deliver().state(ready({ ot: 0, sk: undefined }))],
  ['a stretch hold', () => makeSim().deliver().state(hold)],
  ['the menu', () => { const x = makeSim().deliver().state(rest()).wait(3000); x.mainKey('UP', 900); return x }],
  ['the End confirm', () => { const x = makeSim().deliver().state(done); x.mainKey('START'); return x }],
  ['the key map', () => { const x = makeSim().deliver().state(rest()).wait(3000); x.mainKey('UP', 900); x.Modal.choose(x.s, x.MenuModel.I_KEYS, x.env.now); return x }],
]

/** What a touch must not change. */
const look = (x) => JSON.stringify({
  sent: x.env.sent.length, pending: x.env.pending.length, vib: x.env.vib.length, draws: x.env.updates,
  modal: [x.Modal.mode, x.Modal.sel, x.Modal.kind], ph: x.s.phase, sk: x.s.stepKey, pend: x.s._pend.length,
  toast: x.s.toast, tennis: x.TennisRun.onTop(), hint: x.s.hintShown(),
})

t.test('D53: a tap, a touch and hold and a release do nothing in any state', () => {
  for (const [name, make] of STATES) {
    const x = make()
    x.wait(500) // the state settled (a toast, the first-run hint)
    const before = look(x)
    const used = []
    for (let i = 0; i < 3; i++) used.push(x.touch('tap'))
    used.push(x.touch('hold'), x.touch('release'), x.touch('tap'))
    t.eq(`${name}: every touch is taken (none passes on to the system)`, used, [true, true, true, true, true, true])
    t.eq(`${name}: nothing sent, felt, drawn or opened`, look(x), before)
    t.eq(`${name}: onSelect never acts`, x.main.onSelect(), false)
  }
})

t.test('D53: swipes do nothing during a workout', () => {
  const x = makeSim().deliver().state(rest()).wait(3000)
  const before = look(x)
  t.eq('used', x.touch('swipe'), true)
  t.eq('unchanged', look(x), before)
})

t.test('D54: START acts on key-down, before the release, and once', () => {
  const x = makeSim().deliver().state(ready()).clear()
  const draws = x.env.updates
  t.eq('key-down used', x.main.onKeyPressed(START), true)
  t.eq('the set started at once', [x.s.phase, x.vibs(), x.sentCmds()], [x.P.PH_WORKING, ['start'], ['start:0']])
  t.ok('the frame asked for at once', x.env.updates > draws)
  t.eq('the buzz before anything is sent, the frame in the same handler', x.env.seq.filter((e) => e !== 'tx:hello').slice(0, 3), ['vib:start', 'tx:cmd', 'draw'])
  x.wait(120)
  t.eq('the release is passed on', x.main.onKeyReleased(START), false)
  t.eq('its behaviour too', x.main.onSelect(), false)
  t.eq('its onKey is used up', x.main.onKey(START), true)
  t.eq('nothing more', [x.vibs(), x.sentCmds(), x.s.phase], [['start'], ['start:0'], x.P.PH_WORKING])
})

t.test('D54: done on key-down 3 s into the set; a held START acts once', () => {
  const x = makeSim().deliver().state(working({ el: 0 })).wait(3100).clear()
  const got = x.mainKey('START', 2000) // held 2 s
  t.eq('the events', got, { pressed: true, released: false, behaviour: false, key: true })
  t.eq('done once', [x.vibs(), x.sentCmds(), x.s.phase], [['done'], ['log:1'], x.P.PH_REST])
})

t.test('D54: the behaviour and onKey before the release (another firmware order): still once', () => {
  const x = makeSim().deliver().state(rest()).wait(3000).clear()
  x.mainKey('START', 80, { order: 'keyFirst' })
  t.eq('started once', [x.vibs(), x.sentCmds(), x.s.phase], [['start'], ['start:1'], x.P.PH_WORKING])
})

t.test('D54: a firmware without key-down: the whole press on onKey, once', () => {
  const x = makeSim().deliver().state(rest()).wait(3000).clear()
  const got = x.mainKey('START', 80, { down: false })
  t.eq('behaviour passed on, onKey used', [got.behaviour, got.key], [false, true])
  t.eq('started once', [x.vibs(), x.sentCmds(), x.s.phase], [['start'], ['start:1'], x.P.PH_WORKING])
})

t.test('D54: the bounce guards still hold on key-down', () => {
  const x = makeSim().deliver().state(rest()).wait(3000).clear()
  x.mainKey('START')
  x.wait(300).mainKey('START')
  t.eq('the second START 0.4 s later is refused', [x.vibs(), x.sentCmds()], [['start', 'nope'], ['start:1']])
})

t.test('D54, sync v4: buzz, frame, then the entry goes out, all in the key-down', () => {
  const x = makeSim({ tx: 'ok' }).deliver()
  x.state({ ...ready(), cy: 1, tp: 60_000, ps: 55_000 }).clear()
  x.main.onKeyPressed(START)
  t.eq('order', x.env.seq.filter((e) => e !== 'tx:hello').slice(0, 3), ['vib:start', 'draw', 'tx:cmd'])
  t.eq('shown', x.s.phase, x.P.PH_WORKING)
})

t.test('idle: START opens tennis on its onKey, on SETUP (the release never reaches tennis)', () => {
  const x = makeSim().deliver().state({ ph: 'idle', rv: 1 }).wait(400)
  t.eq('key-down passed on', x.main.onKeyPressed(START), false)
  t.eq('not yet', x.TennisRun.onTop(), false)
  x.wait(80)
  x.main.onKeyReleased(START)
  x.main.onSelect()
  t.eq('onKey used', x.main.onKey(START), true)
  t.eq('tennis on SETUP', [x.TennisRun.onTop(), x.TennisRun.screen], [true, x.TennisMap.SC_SETUP])
})

t.test('DONE: START on key-down asks; that press never confirms; a fresh one after 0.5 s does', () => {
  const x = makeSim().deliver().state(done).clear()
  x.mainKey('START', 900)
  t.eq('the confirm, nothing sent', [x.Modal.mode, x.Modal.kind, x.sentCmds()], [x.Modal.CONFIRM, x.Modal.CF_END, []])
  x.wait(600).mainKey('START')
  t.eq('confirmed', [x.Modal.mode, x.sentCmds()], [x.Modal.NONE, ['end']])
})

t.test('DONE: START, START within 0.5 s does not save', () => {
  const x = makeSim().deliver().state(done).clear()
  x.mainKey('START')
  x.wait(150).mainKey('START')
  t.eq('still asking', [x.Modal.mode, x.sentCmds()], [x.Modal.CONFIRM, []])
})

t.test('the menu: START chooses on its onKey, never acting on the workout', () => {
  const x = makeSim().deliver().state(rest()).wait(3000).clear()
  x.mainKey('UP', 900)
  t.eq('hold UP: the menu, nothing sent', [x.Modal.mode, x.sentCmds()], [x.Modal.MENU, []])
  t.eq('key-down kept for the menu', x.main.onKeyPressed(START), true)
  t.eq('not chosen yet', x.Modal.mode, x.Modal.MENU)
  x.wait(80)
  x.main.onKeyReleased(START)
  x.main.onSelect()
  x.main.onKey(START)
  t.eq('"Back to workout" chosen: closed, no set started', [x.Modal.mode, x.s.phase, x.sentCmds()], [x.Modal.NONE, x.P.PH_REST, []])
})

t.test('hold BACK: the menu, no LAP; a short BACK is LAP on its release', () => {
  const x = makeSim().deliver().state(rest()).wait(3000).clear()
  x.mainKey('BACK', 900)
  t.eq('held: the menu, no start', [x.Modal.mode, x.sentCmds()], [x.Modal.MENU, []])
  x.mainKey('BACK')
  t.eq('BACK closes it', x.Modal.mode, x.Modal.NONE)
  x.wait(700).clear().mainKey('BACK')
  t.eq('a short BACK: LAP starts the set', [x.vibs(), x.sentCmds(), x.s.phase], [['start'], ['start:1'], x.P.PH_WORKING])
})

t.done()
