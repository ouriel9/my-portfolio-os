#!/usr/bin/env node
// What a press does on the watch and what the watch shows while the phone answers: the press
// table of decision D38 (docs/V3-WORKOUT-UX.md section 2.8) with a 3.0.x phone, which names no
// cycle. There is no Monkey C test runner, so this runs source/Session.mc and source/Link.mc
// themselves as JavaScript (tools/mc-class.mjs) with a stand-in phone, clock and vibration
// motor (tools/watch-sim.mjs).
//
// Usage: node workout-app/garmin/tools/session.test.mjs   (exit code 1 on a failure)

import { makeSim, ready, rest, runner, working } from './watch-sim.mjs'
import { batches, makeSet } from './rep-fixtures.mjs'

const t = runner('session')
const view = (x) => ({ ph: x.s.phase, sn: x.s.setNo, known: x.s.restKnown(), toast: x.s.toast })

/** A watch that showed the phone's REST before set 2 (sk 1) for 3 s. */
const inRest = () => makeSim().deliver().state(rest()).wait(3000).clear()

t.test('the cycle: START starts, START again after 3 s is done', () => {
  const x = inRest()
  const { PH_WORKING, PH_REST } = x.P
  x.press('B_START')
  x.deliver()
  t.eq('start sent, start felt, the set shown at once', [x.sentCmds(), x.vibs(), x.s.phase], [['start:1'], ['start'], PH_WORKING])
  x.wait(100).clear().press('B_START')
  t.eq('a bounce 0.1 s later is refused', [x.sentCmds(), x.vibs()], [[], ['nope']])
  x.state(rest({ rv: 11 }))
  t.eq('a REST sent before the phone saw the start is ignored', x.s.phase, PH_WORKING)
  x.state(working({ rv: 12, el: 0 }))
  x.wait(3100).clear().press('B_START')
  t.eq('the rest shown at once, its length not known yet', view(x), { ph: PH_REST, sn: 0, known: false, toast: 'Set 2 done' })
  x.wait(2500).deliver()
  t.eq('done: log sent, done felt', [x.sentCmds(), x.vibs()], [['log:1'], ['done']])
  t.eq('rest clock', x.s.restShown(x.env.now), -1)
  x.state(working({ rv: 13, el: 4 }))
  t.eq('a WORKING sent before the phone saw the done is ignored', x.s.phase, PH_REST)
  x.state(rest({ rv: 14, sk: 2, sn: 3, gn: 2, sd: 2, el: 0 }))
  t.eq("the phone's REST", [x.s.phase, x.s.setNo, x.s.restKnown()], [PH_REST, 3, true])
})

t.test('REST: start is refused for 2 s after the log (the rest on screen began)', () => {
  const x = makeSim().deliver().state(rest({ el: 0 })).wait(1000).clear()
  x.press('B_START')
  t.eq('1 s in: refused', [x.sentCmds(), x.vibs(), x.s.phase], [[], ['nope'], x.P.PH_REST])
  x.wait(1100).press('B_START')
  x.deliver()
  t.eq('2.1 s in: started', [x.sentCmds(), x.s.phase], [['start:1'], x.P.PH_WORKING])
})

t.test('WORKING: done is refused until the set on screen has run 3 s', () => {
  const x = makeSim().deliver().state(working({ el: 0 })).wait(2900).clear()
  x.press('B_START')
  x.deliver()
  t.eq('2.9 s in: refused', [x.sentCmds(), x.vibs(), x.s.phase], [[], ['nope'], x.P.PH_WORKING])
  x.wait(100).clear().press('B_START')
  x.deliver()
  t.eq('3.0 s in: done', [x.sentCmds(), x.vibs(), x.s.phase], [['log:1'], ['done'], x.P.PH_REST])
})

t.test('READY: start is never refused; done is, for 3 s', () => {
  const x = makeSim().deliver().state(ready()).clear()
  x.press('B_START')
  x.wait(50).press('B_LAP')
  t.eq('start sent, the LAP bounce refused', [x.sentCmds(), x.vibs(), x.s.phase], [['start:0'], ['start', 'nope'], x.P.PH_WORKING])
})

t.test('no phone answer for 8 s: hello, then the phone wins and says so', () => {
  const x = inRest()
  x.press('B_START')
  x.deliver().wait(8300).deliver()
  t.ok('hello after 8 s', x.sentTypes().includes('hello'), JSON.stringify(x.sentTypes()))
  x.clear().state(rest({ rv: 12 }))
  t.eq('the REST applies, with the override buzz', [x.s.phase, x.vibs()], [x.P.PH_REST, ['override']])
  t.eq('and the toast', x.toast(), 'Phone: Rest')
})

t.test('undo from the menu: presses wait for its answer', () => {
  const x = inRest()
  x.s.undo()
  x.deliver().wait(200).press('B_START')
  t.eq('START refused while the undo waits', [x.sentCmds(), x.vibs(), x.toast()], [['undo'], ['nope'], 'Undoing...'])
  x.clear().press('B_UP')
  x.press('B_DOWN')
  t.eq('UP and DOWN too', [x.sentCmds(), x.vibs()], [[], ['nope', 'nope']])
  x.clear().state(working({ rv: 12, sk: 0, sn: 1, sd: 0, el: 40 }))
  t.eq('the phone shows it: undone', [x.toast(), x.vibs(), x.s.pendingUndo(x.env.now)], ['Undone', ['tap'], false])
})

t.test('the same screen 3 s after an undo: not undone', () => {
  const x = inRest()
  x.s.undo()
  x.deliver().clear().wait(1000).state(rest({ rv: 11 }))
  t.eq('1 s: still waiting', [x.toast(), x.vibs()], ['Undoing...', []])
  x.wait(2200).state(rest({ rv: 12 }))
  t.eq('3.2 s: not undone', [x.toast(), x.vibs(), x.s.pendingUndo(x.env.now)], ['Not undone', ['nope'], false])
})

t.test('a second undo while the first waits is refused', () => {
  const x = inRest()
  x.s.undo()
  x.deliver().wait(1000).s.undo()
  t.eq('one undo, nope, still undoing', [x.sentCmds(), x.vibs(), x.toast()], [['undo'], ['nope'], 'Undoing...'])
})

t.test('a second undo within 0.5 s is refused', () => {
  const x = inRest()
  x.s.undo()
  x.deliver().state(working({ rv: 12, sk: 1, el: 30 }))
  x.wait(300).s.undo()
  t.eq('one undo', x.sentCmds(), ['undo'])
})

t.test('REST menu: "Set 2 already done" logs the set', () => {
  const x = inRest()
  t.eq('menu', x.menu(), ['Undo last set', 'Set 2 already done', 'End rest', 'End workout', 'Exit app (The workout goes on on the phone)'])
  x.s.menuAction(x.MenuModel.I_ALREADY_DONE)
  x.wait(2500).deliver()
  t.eq('log sent, done felt', [x.sentCmds(), x.vibs()], [['log:1'], ['done']])
})

t.test('WORKING menu: "Cancel set 2" sends a plain undo', () => {
  const x = makeSim().deliver().state(working({ el: 20 })).clear()
  t.eq('menu', x.menu()[0], 'Cancel set 2')
  x.s.menuAction(x.MenuModel.I_CANCEL_SET)
  x.deliver()
  t.eq('undo sent', [x.sentCmds(), x.toast()], [['undo'], 'Undoing...'])
})

t.test('the drawn menu (menuOpened): "Set 2 already done" logs, a later phase refuses', () => {
  const x = inRest()
  x.s.menuOpened()
  x.s.menuAction(x.MenuModel.I_ALREADY_DONE)
  x.wait(2500).deliver()
  t.eq('log sent, done felt', [x.sentCmds(), x.vibs()], [['log:1'], ['done']])
  const y = inRest()
  y.s.menuOpened()
  y.state(working({ rv: 12 })) // the phone's card started the set: its buzz (D54)
  y.s.menuAction(y.MenuModel.I_ALREADY_DONE)
  t.eq('refused', [y.sentCmds(), y.vibs(), y.toast()], [[], ['start', 'nope'], 'Not now'])
})

t.test('a menu item for a phase that has passed does nothing', () => {
  const x = inRest()
  x.s.openMenu()
  x.env.views.pop()
  x.state(working({ rv: 12 })) // the phone's card started the set meanwhile (its buzz, D54)
  x.s.menuAction(x.MenuModel.I_ALREADY_DONE)
  t.eq('refused', [x.sentCmds(), x.vibs(), x.toast()], [[], ['start', 'nope'], 'Not now'])
})

t.test('a 2.x phone (no ot): the old map', () => {
  const v2 = (o) => {
    const d = { ...o }
    for (const k of ['ot', 'sk', 'gn', 'nr', 'sid']) delete d[k]
    return d
  }
  const x = makeSim().deliver().state(v2(rest())).wait(3000).clear()
  x.press('B_START')
  x.deliver().state(v2(rest({ rv: 11 })))
  t.eq('start, then the stale REST ignored', [x.sentCmds(), x.s.phase], [['start:-1'], x.P.PH_WORKING])
  x.wait(3100).press('B_START')
  x.deliver()
  t.eq('END set is finish', x.sentCmds(), ['start:-1', 'finish'])
})

t.test('the last set: done, then the phone shows the workout over', () => {
  const x = makeSim().deliver().state(working({ el: 30, sd: 11, st: 12 })).clear()
  x.press('B_START')
  x.deliver().wait(1500).state({ ph: 'done', rv: 12, sd: 12, st: 12, ot: 1, sid: 's1' })
  t.eq('DONE', x.s.phase, x.P.PH_DONE)
})

t.test('ignored states still keep the link alive', () => {
  const x = inRest()
  x.press('B_START')
  x.deliver()
  for (let i = 0; i < 3; i++) x.wait(2000).state(rest({ rv: 12 + i }))
  t.eq('not lost', x.s.linkLost(x.env.now), false)
})

// The rest guessed after a done (no state from the phone yet) names no set: nothing on the
// watch may read "set 0".
t.test('a start and a done made on the guessed rest never show set 0', () => {
  const x = makeSim().deliver().state(working({ el: 10 })).clear()
  x.press('B_START') // done: the rest is guessed
  x.deliver().wait(2100).press('B_START') // start from the guessed rest
  x.deliver()
  x.wait(3100)
  t.eq('the set is going, its start names no set (sk -1)', [x.sentCmds(), x.s.phase], [['log:1', 'start:-1'], x.P.PH_WORKING])
  const menu = x.menu()
  t.ok('menu: "Cancel set" without a number', menu[0] === 'Cancel set', JSON.stringify(menu))
  x.press('B_START') // done again, still no state from the phone
  t.ok('toast: "Set done" without a number', x.toast() === 'Set done', JSON.stringify(x.toast()))
})

// An undo made on the guessed rest: the phone's REST for the done (sent before it saw the
// undo) is not the undo's answer.
t.test('an undo on the guessed rest waits for its own answer', () => {
  const x = makeSim().deliver().state(working({ el: 30 })).clear()
  x.press('B_START') // done
  x.deliver().wait(800)
  x.s.undo()
  x.deliver().clear()
  x.wait(400).state(rest({ rv: 12, sk: 2, sn: 3, gn: 2, sd: 2, el: 0 })) // the done's REST
  t.eq('still undoing', [x.toast(), x.s.pendingUndo(x.env.now), x.vibs()], ['Undoing...', true, []])
  x.wait(700).state(working({ rv: 13, el: 31 })) // the undo's answer: back in the set
  t.eq('then undone', [x.toast(), x.s.pendingUndo(x.env.now), x.vibs()], ['Undone', false, ['tap']])
})

t.test('an undo on the guessed rest that the phone did not take: not undone', () => {
  const x = makeSim().deliver().state(working({ el: 30 })).clear()
  x.press('B_START') // done
  x.deliver().wait(800)
  x.s.undo()
  x.deliver().clear()
  x.wait(400).state(rest({ rv: 12, sk: 2, sn: 3, gn: 2, sd: 2, el: 0 })) // the done's REST
  x.wait(2700).state(rest({ rv: 13, sk: 2, sn: 3, gn: 2, sd: 2, el: 3 })) // the same rest again
  t.eq('not undone', [x.toast(), x.s.pendingUndo(x.env.now), x.vibs()], ['Not undone', false, ['nope']])
})

// Design §6.6 item 4: with the link's queue full of presses the phone must see, a new press is
// refused, never dropped in silence.
t.test('the queue full of presses: every press is refused out loud', () => {
  const full = () => {
    const x = inRest()
    for (let i = 0; i < 6; i++) x.link._queue.push({ t: 'cmd', p: 1, c: i % 2 ? 'log' : 'start', rv: 10, sk: 1 })
    return x
  }
  const refused = (x, what) => t.eq(what, [x.vibs(), x.toast(), x.link._queue.length], [['nope'], 'Phone not connected', 6])
  let x = full()
  x.press('B_START')
  refused(x, 'START')
  x = full()
  x.s.endRest()
  refused(x, 'End rest')
  x = full()
  x.s.endWorkout()
  refused(x, 'End workout')
  x = full()
  x.s.undo()
  refused(x, 'Undo')
})

// ---- Sync v4 (V3-CONTRACTS §15, design §6.5, §8): a phone whose states carry `cy` ------------
// The shared fixture's cases run in watch-cases.test.mjs; these cover what they do not: the
// resend, the late dot, the batch gate, the undo's cap, syncP, auto pace through `cs`, and the
// way back to the legacy path.

const OFF = -4_940_000 // phone session ms − watch ms
const WS = 482_113_907
const pn = (x) => x.env.now + OFF
const NN3 = { sk: 2, ex: 'Bench', sn: 3, sc: 4, en: 1, w: '80 kg', nr: 8, nx: 'Bench · 80 kg × 8', rl: 90 }
/** A watch of run WS at watch time 5 000 000 (phone session 60 000). */
const v4sim = (accel = null) => {
  const x = makeSim({ tx: 'ok', accel }) // the phone takes every message at once
  x.s._ws = WS
  x.s._sync = x.Sync.make(WS, 1)
  x.s._link.ws = WS
  x.env.now = 5_000_000
  return x.deliver().clear()
}
/** A v4 state sent now: `cy`, `tp`, and the echo and ack of this run (aq: the last q handled). */
const v4 = (x, d, aq = 0, o = {}) => ({ ...d, cy: 1, tp: pn(x), aw: WS, aq, tw: x.env.now - 300, tr: pn(x) - 300, ...o })
const cmds = (x) => x.env.sent.filter((m) => m.msg.t === 'cmd' && m.msg.cs).map((m) => m.msg)
const lastCs = (x) => cmds(x).at(-1)?.cs.map((e) => `${e[0]}:${e[1]}:${e[2]}${e[5] ? `:${e[5]}` : ''}`)
const inWorking = () => {
  const x = v4sim()
  return x.state(v4(x, working({ ps: pn(x) - 20_000, nn: NN3 }))).clear()
}

t.test('v4: hello names the run (av 4, ws, t0)', () => {
  const x = makeSim()
  const h = x.env.sent.find((m) => m.msg.t === 'hello').msg
  t.eq('hello', [h.av, h.ws === x.s._ws, h.ws > 0 && h.ws < 2 ** 31, h.t0], [4, true, true, x.env.sent[0].at])
})

t.test('v4: START in READY is an entry sent at once, the set shown at once', () => {
  const x = v4sim()
  x.state(v4(x, ready({ ps: pn(x) - 5000, nn: NN3 }))).clear()
  const at = x.env.now
  x.press('B_START')
  const m = cmds(x)[0]
  t.eq('the message', [m.ws, m.sid, m.rv, m.t0, m.cs], [WS, 's1', 1, at, [[1, 'start', 0, 0, at + OFF, '', at]]])
  t.eq('felt and shown', [x.vibs(), x.s.phase, x.s.elapsed(x.env.now), x.rec.laps], [['start'], x.P.PH_WORKING, 0, [0]])
  x.wait(4200)
  t.eq('its timer runs from the press, on the phone clock', x.s.elapsed(x.env.now), 4)
})

t.test('v4: done is refused for 3 s of the set on screen, then shows the REST nn previews', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 1000, nn: NN3 }))).clear()
  t.eq('START reads "Done" dimmed', x.s.startHintDim(x.env.now), true)
  x.press('B_START')
  t.eq('too soon: nope, nothing sent', [x.vibs(), cmds(x).length, x.s.phase], [['nope'], 0, x.P.PH_WORKING])
  x.wait(2000).clear().press('B_START')
  t.eq('done', [x.vibs(), lastCs(x), x.toast()], [['done'], ['1:log:1'], 'Set 2 done'])
  t.eq('the REST before set 3, its countdown from the press', [x.s.phase, x.s.setNo, x.s.restKnown(), x.s.restShown(x.env.now), x.s.loggedNo], [x.P.PH_REST, 3, true, 90, 2])
})

t.test('v4: a state the phone sent before it saw the press keeps the prediction; the ack ends it', () => {
  const x = inWorking()
  x.press('B_START')
  x.wait(400).state(v4(x, working({ ps: pn(x) - 20_400, nn: NN3, rv: 12 }), 0))
  t.eq('still the predicted REST', [x.s.phase, x.s.setNo, x.vibs()], [x.P.PH_REST, 3, ['done']])
  x.wait(400).state(v4(x, rest({ sk: 2, sn: 3, gn: 2, sd: 2, ps: pn(x) - 800, re: pn(x) + 89_200, rv: 13 }), 1))
  t.eq('acknowledged: nothing pending, no buzz', [x.s._pend.length, x.vibs(), x.s.syncLate(x.env.now)], [0, ['done'], false])
})

t.test('v4: tw and tr bound the clock only when aw names this run', () => {
  const x = v4sim()
  x.state(v4(x, ready({ nn: NN3 }), 0, { aw: WS + 1 }))
  t.eq('another run: the lower bound only', [x.Clock.known(x.s._clock), x.s._clock[x.Clock.HAS_U]], [true, 0])
  x.wait(1000).state(v4(x, ready({ nn: NN3, rv: 2 })))
  t.eq('this run: the upper bound too', x.s._clock[x.Clock.HAS_U], 1)
})

t.test('v4: with no answer the list goes again after 1, 2, 4, then every 5 s', () => {
  const x = inWorking()
  x.press('B_START')
  const t0 = x.env.now
  x.wait(16_100)
  const at = cmds(x).map((m) => m.t0 - t0)
  t.ok('resends', JSON.stringify(at.map((a) => Math.round(a / 250) * 250)) === JSON.stringify([0, 1000, 3000, 7000, 12000]), JSON.stringify(at))
  t.ok('each carries the press', cmds(x).every((m) => m.cs.length === 1 && m.cs[0][1] === 'log'))
})

t.test('v4: the late dot after 5 s, the heart-rate gate for 10 s', () => {
  const x = inWorking()
  x.press('B_START')
  x.wait(4900)
  t.eq('at 4.9 s', [x.s.syncLate(x.env.now), x.link.cmdWaits], [false, true])
  x.wait(250)
  t.eq('at 5.15 s', [x.s.syncLate(x.env.now), x.link.cmdWaits], [true, true])
  x.wait(5000)
  t.eq('after 10 s: batches may go again, the dot stays', [x.s.syncLate(x.env.now), x.link.cmdWaits], [true, false])
  x.state(v4(x, rest({ sk: 2, sn: 3, gn: 2, sd: 2, ps: pn(x) - 10_000, re: pn(x) + 80_000, rv: 13 }), 1))
  x.wait(250)
  t.eq('acknowledged', [x.s.syncLate(x.env.now), x.link.cmdWaits], [false, false])
})

// The drawn menu (Menus.mc: Modal) chooses through Session as the system menu did: its last
// row in a set is "Cancel set" (undo x "s", not the last set's "l"), and "Set N already done"
// logs (Session.menuOpened records the set the menu opened on).
const choose = (x, id) => {
  const M = x.Modal
  M.openMenu(x.s, x.env.now)
  const ids = [...M.ids]
  while (M.ids[M.sel] !== id && M.sel < ids.length - 1) M.move(1, x.env.now)
  t.eq(`drawn menu has ${id}`, M.ids[M.sel], id)
  M.enter(x.s, x.env.now)
  return ids
}

t.test('v4 drawn menu: "Cancel set" is undo x "s"', () => {
  const x = inWorking()
  const ids = choose(x, x.MenuModel.I_CANCEL_SET)
  t.eq('last row', ids.at(-1), x.MenuModel.I_CANCEL_SET)
  t.eq('sent, closed', [lastCs(x), x.toast(), x.Modal.isOpen()], [['1:undo:1:s'], 'Undoing...', false])
})

t.test('drawn menu: "Set 2 already done" logs the set', () => {
  const x = inRest()
  choose(x, x.MenuModel.I_ALREADY_DONE)
  x.wait(2500).deliver()
  t.eq('log sent, done felt', [x.sentCmds(), x.vibs()], [['log:1'], ['tap', 'done']])
})

t.test('v4: "Cancel set" is undo x "s"; presses wait for its answer; "Undone"', () => {
  const x = inWorking()
  t.eq('menu', x.menu()[0], 'Cancel set 2')
  x.s.menuAction(x.MenuModel.I_CANCEL_SET)
  t.eq('sent, not predicted', [lastCs(x), x.s.phase, x.toast()], [['1:undo:1:s'], x.P.PH_WORKING, 'Undoing...'])
  x.clear().press('B_START')
  t.eq('START waits', [x.vibs(), cmds(x).length], [['nope'], 0])
  x.wait(600).state(v4(x, rest({ ps: pn(x) - 50_000, re: pn(x) + 70_000, rv: 14 }), 1))
  t.eq('the answer', [x.toast(), x.s.pendingUndo(x.env.now), x.vibs()], ['Undone', false, ['nope', 'tap']])
})

t.test('v4: "Undo last set" in DONE is undo sk -1 (the phone binds it to the last logged set)', () => {
  const x = v4sim()
  x.state(v4(x, { ...working(), ph: 'done', sd: 2, ps: null })).clear()
  x.s.undo()
  t.eq('sent', [lastCs(x), x.toast()], [['1:undo:-1:l'], 'Undoing...'])
})

t.test('v4: an undo the phone defers: presses wait 10 s at most, then go on', () => {
  const x = v4sim()
  x.state(v4(x, rest({ ps: pn(x) - 20_000, re: pn(x) + 100_000, nn: NN3 }))).clear()
  x.s.undo()
  t.eq('undo x "l" of the logged set', lastCs(x), ['1:undo:1:l'])
  x.wait(500).state(v4(x, rest({ ps: pn(x) - 20_500, re: pn(x) + 99_500, nn: NN3, rv: 11 }), 1, { ad: 1 }))
  t.eq('deferred: still undoing', [x.s.pendingUndo(x.env.now), x.vibs()], [true, []])
  x.wait(9_900)
  t.eq('10 s: the presses are free', [x.s.pendingUndo(x.env.now), x.toast()], [false, 'Undo waits for phone'])
  x.clear().press('B_START')
  t.eq('START works', [x.vibs(), x.s.phase], [['start'], x.P.PH_WORKING])
})

t.test('v4: syncP keeps the presses across an exit, with the run (ws)', () => {
  const x = inWorking()
  x.press('B_START')
  x.s.stop()
  const kept = x.env.storage.syncP
  t.eq('stored', [kept?.[0], kept?.[1], kept?.[2], kept?.[3]?.length], [WS, 2, 's1', 1])
  // The next run: the same storage, a new Session.
  const y = makeSim({ tx: 'ok' })
  y.env.storage.syncP = JSON.parse(JSON.stringify(kept))
  const s2 = new y.s.constructor()
  s2.viewVisible = true
  s2.start()
  y.env.now += 1000
  t.eq('restored', [s2._ws, s2._pend.length, s2._sync[y.Sync.S_NEXT_Q]], [WS, 1, 2])
  s2.onTick()
  t.eq('nothing sent before a state decides the format', y.env.sent.filter((m) => m.msg.cs).length, 0)
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...working({ ps: 1000, nn: NN3 }), cy: 1, tp: 70_000 } })
  y.env.now += 250
  s2.onTick()
  const sent = y.env.sent.filter((m) => m.msg.cs).map((m) => [m.msg.ws, m.msg.cs.length, m.msg.cs[0][1]])
  t.eq('then sent again, as the same run', sent, [[WS, 1, 'log']])
  t.eq('and shown on the state', s2.phase, y.P.PH_REST)
  s2.onPhone({ data: { t: 'state', p: 1, ts: 2, ...rest({ sk: 2, sn: 3, gn: 2, sd: 2, ps: 70_000, re: 160_000 }), cy: 1, tp: 71_000, aw: WS, aq: 1 } })
  t.eq('acknowledged: syncP gone', 'syncP' in y.env.storage, false)
})

t.test('v4: presses kept for another plan (sid) are dropped', () => {
  const y = makeSim({ tx: 'ok' })
  y.env.storage.syncP = [WS, 2, 's-old', [[1, 2, 1, 0, 64_000, 0, 4_000_000]]]
  const s2 = new y.s.constructor()
  s2.start()
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...ready({ ps: 0, nn: NN3 }), cy: 1, tp: 1000 } })
  y.env.now += 2000
  s2.onTick()
  t.eq('nothing pending, nothing sent', [s2._pend.length, y.env.sent.filter((m) => m.msg.cs).length], [0, 0])
})

t.test('v4: back to a phone without cy: the legacy path, presses pending dropped', () => {
  const x = inWorking()
  x.press('B_START')
  x.wait(1000).state(working({ rv: 20, el: 25 })) // no cy: maybe a v4 phone that lost this watch's level
  t.eq('first kept', [x.s._v4, x.s._pend.length, x.s.phase], [true, 1, x.P.PH_REST])
  x.wait(10_000).state(working({ rv: 21, el: 35 })) // still none 10 s later: a phone before sync v4
  t.eq('legacy', [x.s._v4, x.s._pend.length, x.s.phase], [false, 0, x.P.PH_WORKING])
  x.wait(3000).clear().press('B_START')
  t.eq('a legacy log', x.sentCmds(), ['log:1'])
})

// A v4 phone whose process restarted forgets each watch's level (GarminLink.Levels lives in memory)
// and sends its first state without the v4 keys, before this watch's next message names its run
// (ws). The presses the phone has not acknowledged must survive it (design §9 F13, T7).
t.test('v4: one state without cy (a restarted phone) keeps the presses and sends them again', () => {
  const x = inWorking()
  x.press('B_START') // done: the REST nn previews
  x.wait(1000).clear()
  x.state(working({ rv: 3, el: 25 })) // the phone, restarted: no cy, no ack
  t.eq('the presses stay, the screen too', [x.s._v4, x.s._pend.length, x.s.phase, x.s.setNo, x.vibs()], [true, 1, x.P.PH_REST, 3, []])
  t.eq('the list goes again at once (its ws tells the phone the level)', lastCs(x), ['1:log:1'])
  x.wait(400).state(v4(x, rest({ sk: 2, sn: 3, gn: 2, sd: 2, ps: pn(x) - 900, re: pn(x) + 89_100, rv: 4 }), 1))
  t.eq('the phone applied it: acknowledged, no buzz', [x.s._pend.length, x.s.phase, x.s.setNo, x.vibs()], [0, x.P.PH_REST, 3, []])
  // A v4 state in between starts the wait again: a second restart later keeps the presses too.
  x.wait(11_000).press('B_START')
  x.wait(300).state(rest({ rv: 5, sk: 2, sn: 3, gn: 2, el: 40 }))
  t.eq('a later restart: kept again', [x.s._v4, x.s._pend.length], [true, 1])
})

t.test('v4: without presses pending, a state without cy is the legacy path at once, and a hello asks again', () => {
  const x = inWorking()
  x.wait(1000).clear().state(working({ rv: 3, el: 25 })) // (a restarted phone: a later second than the last state)
  t.eq('legacy', [x.s._v4, x.s.phase], [false, x.P.PH_WORKING])
  t.eq('a hello (it names the run)', x.sentTypes().filter((y) => y === 'hello').length, 1)
})

t.test('v4: leaving v4 ends the heart-rate gate (Link.cmdWaits)', () => {
  const x = inWorking()
  x.press('B_START') // done
  x.wait(250)
  t.eq('a press waits: no batch', x.link.cmdWaits, true)
  x.wait(1000).state(working({ rv: 20, el: 25 })) // no cy (kept 10 s)
  x.wait(9_000).press('B_START') // start set 3 on the predicted REST: a young press
  x.wait(1_100).state(working({ rv: 21, el: 35 })) // still no cy: a phone before sync v4
  x.wait(250)
  t.eq('legacy, and the batches go again', [x.s._v4, x.link.cmdWaits], [false, false])
})

t.test('v4: syncP survives an exit before the phone answered (a second restart)', () => {
  const y = makeSim({ tx: 'ok' })
  const kept = [WS, 2, 's1', [[1, 2, 1, 0, 64_000, 0, 4_000_000]]]
  y.env.storage.syncP = JSON.parse(JSON.stringify(kept))
  const s2 = new y.s.constructor()
  s2.start()
  y.env.now += 3000
  s2.onTick()
  s2.stop() // no state came: the phone is still away
  t.eq('still stored', y.env.storage.syncP, kept)
})

// ---- Found by the radio simulation (src/features/focus/watchCycle.sim.test.ts) ------------------

/** A new run of the app on `y`'s storage (what stop() or the exit saved comes back). */
const nextRun = (y) => {
  const s2 = new y.s.constructor()
  s2.viewVisible = true
  s2.start()
  return s2
}

t.test('v4: a run that starts with presses restored: the first state shows them without the override buzz', () => {
  const y = makeSim({ tx: 'ok' })
  y.env.storage.syncP = [WS, 2, 's1', [[1, 2, 1, 0, 64_000, 0, 4_000_000]]] // done of set 2, unsent
  const s2 = nextRun(y)
  y.env.now += 1000
  y.clear()
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...rest({ sk: 2, sn: 3, gn: 2, sd: 2, ps: 64_000, re: 154_000, nn: NN3 }), cy: 1, tp: 70_000, aw: WS, aq: 1 } })
  t.eq('acknowledged and shown, no buzz', [s2._pend.length, s2.phase, y.vibs()], [0, y.P.PH_REST, []])
})

t.test('v4: a restored undo still waits for its answer (presses refused, at most 10 s)', () => {
  const y = makeSim({ tx: 'ok' })
  y.env.now = 5_000_000
  y.env.storage.syncP = [WS, 2, 's1', [[1, 6, 1, 0, 64_000, 1, 4_999_000]]] // undo x "l", pressed 1 s ago
  const s2 = nextRun(y)
  t.eq('the undo waits', [y.Sync.undoBusy(s2._sync, y.env.now), s2._sync[y.Sync.S_UNDO_Q]], [true, 1])
  y.env.now += 300
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...rest({ ps: 40_000, re: 160_000, nn: NN3 }), cy: 1, tp: 5_000_300 + OFF, aw: WS, aq: 0 } })
  y.clear()
  s2.press(y.ButtonMap.B_START)
  t.eq('a state that has not seen it: presses refused', [s2.pendingUndo(y.env.now), y.vibs()], [true, ['nope']])
  y.env.now += 8_800
  t.eq('10 s after the press: free', s2.pendingUndo(y.env.now), false)
})

t.test('v4: a stale state without cy (it crossed the last one) neither shows nor leaves v4', () => {
  const x = inWorking()
  const ts = x.s._lastTs
  x.wait(2000).clear()
  x.s.onPhone({ data: { t: 'state', p: 1, ts: ts - 1, ...ready({ rv: 2 }) } })
  t.eq('ignored', [x.s._v4, x.s.phase, x.sentTypes()], [true, x.P.PH_WORKING, []])
  x.state(working({ rv: 3, el: 25 })) // a newer one without cy: the legacy path, as before
  t.eq('a newer one still decides', x.s._v4, false)
})

t.test('v4: press times go to the phone only from a tight clock; restored ones are dated again', () => {
  const x = v4sim()
  x.state(v4(x, ready({ ps: pn(x) - 5000, nn: NN3 }), 0, { aw: WS + 1, tp: pn(x) - 10_000 })) // a mailbox state, no echo
  x.clear()
  const at = x.env.now
  x.press('B_START')
  t.eq('only a lower bound, 10 s low: pt -1', cmds(x)[0].cs[0][4], -1)
  x.wait(500).state(v4(x, working({ ps: pn(x) - 500, nn: NN3, rv: 2 })))
  x.wait(1000)
  t.eq('tight now: the resend carries the press on the phone clock', cmds(x).at(-1).cs[0][4], at + OFF)
  // A press of the last run kept the loose time it got there: dated again once tight.
  const y = makeSim({ tx: 'ok' })
  y.env.now = 5_000_000
  y.env.storage.syncP = [WS, 2, 's1', [[1, 2, 1, 0, 50_000, 0, 4_999_000]]] // pt 10 s early
  const s2 = nextRun(y)
  y.env.now += 400
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...working({ ps: 55_000, nn: NN3 }), cy: 1, tp: 5_000_400 + OFF, aw: WS, aq: 0, tw: 5_000_100, tr: 5_000_100 + OFF } })
  y.env.now += 250
  s2.onTick()
  const sent = y.env.sent.filter((m) => m.msg.cs).at(-1)
  t.eq('sent with its time from this clock', sent?.msg.cs[0][4], 4_999_000 + OFF)
})

t.test('v4: a press made while bye goes out is kept for the next run', () => {
  const x = inWorking()
  x.s.leave()
  x.wait(250).press('B_START') // done, while bye is on its way
  const q = x.s._pend.length
  x.wait(1000)
  t.eq('exited, the press stored', [x.env.exited, q, x.env.storage.syncP?.[3]?.length], [true, 1, 1])
})

t.test('v4: the next run skips a state older than the last one shown (syncT)', () => {
  const x = inWorking()
  const tp = x.s._sync[x.Sync.S_LAST_TP]
  x.s.stop()
  t.eq('stored', x.env.storage.syncT, ['s1', tp])
  delete x.env.storage.lastSt // syncT alone here; the state kept at exit: the §11 tests
  const s2 = nextRun(x)
  x.env.now += 300
  s2.onPhone({ data: { t: 'state', p: 1, ts: 1, ...ready({ nn: NN3 }), cy: 1, tp: tp - 2_000, aw: WS, aq: 0 } })
  t.eq('the older state is not shown', s2.hasState, false)
  s2.onPhone({ data: { t: 'state', p: 1, ts: 2, ...working({ ps: tp - 20_000, nn: NN3, rv: 12 }), cy: 1, tp: tp + 500, aw: WS, aq: 0 } })
  t.eq('a newer one is', [s2.hasState, s2.phase], [true, x.P.PH_WORKING])
  const z = makeSim({ tx: 'ok' })
  z.env.storage.syncT = ['s-old', 90_000]
  const s3 = nextRun(z)
  s3.onPhone({ data: { t: 'state', p: 1, ts: 1, ...ready({ nn: NN3 }), cy: 1, tp: 1_000 } })
  t.eq('another plan: its tp means nothing', s3.hasState, true)
})

t.test('v4: End workout waits until the phone has every press (it would end the plan first)', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: { ph: 'done' } }))).clear()
  x.press('B_START') // the last set done: DONE at once
  t.eq('DONE', [x.s.phase, lastCs(x)], [x.P.PH_DONE, ['1:log:1']])
  x.s.endWorkout()
  t.eq('end waits for the acknowledgement; the list goes again', [x.sentCmds().filter((c) => c === 'end'), lastCs(x)], [[], ['1:log:1']])
  x.wait(600).state(v4(x, { ...working(), ph: 'done', sd: 2, ps: null, rv: 12 }, 1))
  t.eq('acknowledged: end goes now', x.sentCmds().filter((c) => c === 'end'), ['end'])
  x.wait(2000).state(v4(x, { ...working(), ph: 'done', sd: 2, rv: 13 }, 1))
  t.eq('once', x.sentCmds().filter((c) => c === 'end'), ['end'])
})

t.test('v4: End workout waiting, then a phone without sync v4: the presses are lost, the end still goes', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: { ph: 'done' } }))).clear()
  x.press('B_START')
  x.s.endWorkout()
  x.wait(1000).state(working({ ph: 'done', rv: 20 }))
  t.eq('first state without cy: still waiting', x.sentCmds().filter((c) => c === 'end'), [])
  x.wait(10_000).state(working({ ph: 'done', rv: 21 }))
  t.eq('legacy: end', [x.s._v4, x.sentCmds().filter((c) => c === 'end')], [false, ['end']])
})

t.test('v4: End workout with nothing pending goes at once', () => {
  const x = inWorking()
  x.s.endWorkout()
  t.eq('end', x.sentCmds(), ['end'])
})

t.test('v4: End workout waiting for presses of a plan the phone replaced: no end for the new plan', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: { ph: 'done' } }))).clear()
  x.press('B_START')
  x.s.endWorkout()
  x.wait(600).state(v4(x, ready({ sid: 's2', ps: pn(x) - 1000, rv: 30 }), 0, { aw: WS + 5 }))
  x.wait(600).state(v4(x, ready({ sid: 's2', ps: pn(x) - 1600, rv: 31 }), 1))
  t.eq('no end', x.sentCmds().filter((c) => c === 'end'), [])
})

// Offline beyond one cycle (no `nn`): the degraded REST knows no set (sk -1), and the phone takes
// an entry with sk -1 only as a start, a done in WORKING, or the undo in DONE (V3-CONTRACTS §15.4).
// A reps edit, End rest or an undo there would go out and be dropped by the phone: refused at once.
t.test('v4: the degraded REST refuses what the phone could not bind (reps, End rest, undo)', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 20_000 }))).clear() // no nn
  x.press('B_START') // done: the degraded REST
  t.eq('degraded', [x.s.phase, x.s.restKnown(), x.s.stepKey], [x.P.PH_REST, false, null])
  x.wait(2100).clear()
  x.press('B_UP')
  t.eq('UP: refused, nothing sent', [x.vibs(), cmds(x).length, x.s.reps, x.toast()], [['nope'], 0, 8, 'Not now'])
  x.clear().s.endRest()
  t.eq('End rest: refused', [x.vibs(), cmds(x).length], [['nope'], 0])
  x.clear().s.undo()
  t.eq('Undo: refused, not "Undoing..."', [x.vibs(), cmds(x).length, x.s.pendingUndo(x.env.now)], [['nope'], 0, false])
  x.clear().press('B_START') // a start still goes, for "the cursor"
  t.eq('START: sk -1', [x.vibs(), lastCs(x)], [['start'], ['1:log:1', '2:start:-1']])
  x.menu() // the menu opened on this set, then "Cancel set"
  x.clear().s.menuAction(x.MenuModel.I_CANCEL_SET)
  t.eq('Cancel set on "the cursor": refused', [x.vibs(), cmds(x).length], [['nope'], 0])
  x.wait(3100).clear().press('B_START') // a done still goes
  t.eq('done: sk -1', [x.vibs(), lastCs(x)], [['done'], ['1:log:1', '2:start:-1', '3:log:-1']])
})

// A state the phone malformed must not crash the watch (Monkey C throws on arithmetic with a
// String): only the record's text keys keep text, and only `nn` may be a dictionary.
t.test('v4: a malformed state keeps numbers numbers', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: 'x', re: '5', sd: '1', nn: { rl: '90', sk: 2, ph: 'done' }, sk: { a: 1 } })))
  const d = x.s._disp
  const text = ['ex', 'w', 'nx', 'mm']
  const bad = Object.entries(d).filter(([k, v]) => !text.includes(k) && k !== 'nn' && typeof v !== 'number')
  t.eq('no text or dictionary where a number belongs', bad, [])
  t.eq('nor in nn', d.nn, { sk: 2, ph: x.P.PH_DONE })
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: 'oops', rv: 12 })))
  t.eq('an nn that is no dictionary is none', x.s._disp.nn, undefined)
  x.wait(4000).clear().press('B_START')
  t.eq('done still works', [x.vibs(), x.s.phase], [['done'], x.P.PH_REST])
})

t.test('v4: End rest is skip {sk}; GO at once, no rest-end buzz', () => {
  const x = v4sim()
  x.state(v4(x, rest({ ps: pn(x) - 20_000, re: pn(x) + 100_000, nn: NN3 }))).clear()
  x.s.endRest()
  t.eq('skip', [lastCs(x), x.vibs(), x.s.overtime(x.env.now)], [['1:skip:1'], ['tap'], true])
  x.wait(2000)
  t.eq('no buzz', x.vibs(), ['tap'])
  x.s.endRest()
  t.eq('again, now over: not now', [x.vibs(), x.toast()], [['tap', 'nope'], 'Not now'])
})

t.test('v4: the rest end buzzes once, on the phone clock', () => {
  const x = v4sim()
  x.state(v4(x, rest({ ps: pn(x) - 20_000, re: pn(x) + 1_100, nn: NN3 }))).clear()
  x.wait(1000)
  t.eq('not yet', x.vibs(), [])
  x.wait(500)
  t.eq('at 0', x.vibs(), ['restEnd'])
  x.state(v4(x, rest({ ps: pn(x) - 21_500, re: pn(x) - 400, nn: NN3, rv: 11 })))
  x.wait(2000)
  t.eq('once', x.vibs(), ['restEnd'])
})

t.test('v4: UP in REST edits the logged reps as one entry (a newer value replaces it)', () => {
  const x = v4sim()
  x.state(v4(x, rest({ ps: pn(x) - 20_000, re: pn(x) + 100_000, nn: NN3 }))).clear()
  x.press('B_UP')
  x.press('B_UP')
  t.eq('one reps entry, the newest value', [cmds(x).at(-1).cs.map((e) => [e[0], e[1], e[3]]), x.s.reps], [[[2, 'reps', 10]], 10])
})

t.test('v4: End workout stays the legacy end', () => {
  const x = inWorking()
  x.s.endWorkout()
  t.eq('end', x.sentCmds(), ['end'])
})

// Auto pace (V3-CONTRACTS §14.5) with a v4 phone: the edges, pause and +10 s travel in `cs`.
const hold = (x, o = {}) => ({ ph: 'working', ex: 'Hamstrings', sn: 1, sc: 1, en: 1, ec: 6, r: 0, k: 'time', d: 30, sd: 0, st: 6, rv: 5, ot: 1, au: 1, sk: 0, sid: 's1', nrs: 10, nx: 'Quads', ps: pn(x) - 29_000, ...o })

t.test('v4 auto pace: the hold\'s 0 sends ae once; the phone\'s state moves on', () => {
  const x = v4sim()
  x.state(v4(x, hold(x))).clear()
  x.wait(1000)
  t.eq('0: the buzz (done: 2 short)', x.vibs(), ['done'])
  x.wait(1600)
  t.eq('ae after the wait', lastCs(x), ['1:ae:0'])
  x.wait(400).state(v4(x, hold(x, { rv: 6, ps: pn(x) - 32_000 }), 0)) // sent before the phone saw it
  x.wait(4000)
  t.eq('no second ae entry (Sync resends the one list)', cmds(x).every((m) => m.cs.length === 1), true)
  x.state(v4(x, { ...hold(x, { rv: 7 }), ph: 'rest', sk: 1, ex: 'Quads', ps: pn(x) - 4000, re: pn(x) + 6000, nd: 30 }, 1))
  t.eq('the countdown', [x.s.phase, x.s._pend.length], [x.P.PH_REST, 0])
})

t.test('v4 auto pace: pause and +10 s are entries, shown at once', () => {
  const x = v4sim()
  x.state(v4(x, hold(x, { ps: pn(x) - 10_000 }))).clear()
  x.press('B_START') // pause
  t.eq('paused', [lastCs(x), x.s.paused, x.vibs()], [['1:pause:0'], true, ['tap']])
  const left = x.s.autoLeft(x.env.now)
  x.wait(3000)
  t.eq('the hold stands still', x.s.autoLeft(x.env.now), left)
  x.press('B_UP') // +10 s
  t.eq('hold 40 s in the hold', [cmds(x).at(-1).cs.at(-1).slice(1, 6), x.s.secs], [['hold', 0, 40, cmds(x).at(-1).cs.at(-1)[4], 'w'], 40])
  x.press('B_START') // resume
  x.wait(1000)
  t.eq('resumed, counting again', [x.s.paused, x.s.autoLeft(x.env.now)], [false, left + 10 - 1])
})


// The recorder (FIT laps and the session totals, keyed exercise × 1000 + set) hears of a logged set
// from the phone's REST state. With sync v4 the watch shows that REST before the phone does: the
// set's exercise is the one on screen when it was done, and a phone state that has not seen the
// watch's presses yet records nothing for the set the watch shows.
const NN_CURL = { sk: 200, ex: 'Curl', sn: 1, sc: 3, en: 3, w: '20 kg', nr: 12, nx: 'Curl · 20 kg × 12', rl: 90 }
t.test('v4: the recorder gets the exercise of the set done on the watch, not of the next one', () => {
  const x = v4sim()
  x.state(v4(x, working({ ex: 'Row', en: 2, sn: 3, sc: 3, sk: 102, sd: 5, ps: pn(x) - 20_000, nn: NN_CURL }))).clear()
  x.press('B_START') // done: the last set of Row; the REST before Curl at once
  x.wait(400).state(v4(x, rest({ ex: 'Curl', en: 3, sn: 1, sc: 3, sk: 200, gn: 3, sd: 6, r: 8, nr: 12, wkg: 60, ps: pn(x) - 400, re: pn(x) + 89_600, rv: 13 }), 1))
  t.eq('Row set 3, its reps and load', x.rec.logged.at(-1), [2, 3, 8, 60, 0])
  // the next set, done in the same exercise: still Curl's number
  const NN_C2 = { ...NN_CURL, sk: 201, sn: 2 }
  x.wait(60_000).press('B_START')
  x.wait(400).state(v4(x, working({ ex: 'Curl', en: 3, sn: 1, sc: 3, sk: 200, sd: 6, r: 12, ps: pn(x) - 400, nn: NN_C2, rv: 14 }), 2))
  x.wait(30_000).press('B_START')
  x.wait(400).state(v4(x, rest({ ex: 'Curl', en: 3, sn: 2, sc: 3, sk: 201, gn: 1, sd: 7, r: 12, wkg: 20, ps: pn(x) - 400, re: pn(x) + 89_600, rv: 15 }), 3))
  t.eq('Curl set 1', x.rec.logged.at(-1), [3, 1, 12, 20, 0])
})

t.test('v4: a phone REST that has not seen the watch\'s set yet records nothing for the set on screen', () => {
  const NN4 = { sk: 3, ex: 'Bench', sn: 4, sc: 4, en: 1, w: '80 kg', nr: 8, nx: 'Bench · 80 kg × 8', rl: 90 }
  const x = v4sim()
  // REST before set 3 (sk 2), set 2 logged with 8 reps; the GO target of set 3 is 10 reps
  const before = (o) => v4(x, rest({ sk: 2, sn: 3, gn: 2, sd: 2, r: 8, nr: 10, wkg: 80, ps: pn(x) - 60_000, re: pn(x) + 30_000, nn: NN4, ...o }))
  x.state(before({}))
  t.eq('set 2 recorded', x.rec.logged.at(-1), [1, 2, 8, 80, 0])
  x.wait(1000).press('B_START') // set 3 starts
  x.wait(30_000).press('B_START') // and is done: REST before set 4, 10 reps logged
  x.rec.logged.length = 0
  x.wait(300).state(before({ rv: 12 })) // sent before the phone saw either press
  t.eq('on screen: set 3 logged', [x.s.phase, x.s.loggedNo, x.s.reps], [x.P.PH_REST, 3, 10])
  t.eq('nothing recorded from it', x.rec.logged, [])
  x.wait(300).state(v4(x, rest({ sk: 3, sn: 4, gn: 3, sd: 3, r: 10, wkg: 80, ps: pn(x) - 600, re: pn(x) + 89_400, rv: 13 }), 2))
  t.eq('the phone\'s answer records set 3', x.rec.logged, [[1, 3, 10, 80, 0]])
})

t.test('v4: one-set exercises: a set logged from a REST is recorded under its own exercise', () => {
  // Each exercise has one set, so every logged set is "set 1" and gn does not change from one
  // REST to the next: the count of sets done tells a new set apart.
  const NN_B = { sk: 200, ex: 'B', sn: 1, sc: 1, en: 2, w: '50 kg', nr: 10, nx: 'B · 50 kg × 10', rl: 60 }
  const NN_C = { sk: 300, ex: 'C', sn: 1, sc: 1, en: 3, w: '20 kg', nr: 12, nx: 'C · 20 kg × 12', rl: 60 }
  const one = (o) => ({ sn: 1, sc: 1, ec: 3, ...o })
  const x = v4sim()
  x.state(v4(x, working(one({ ex: 'A', en: 1, sk: 100, sd: 0, st: 3, ps: pn(x) - 20_000, nn: NN_B })))).clear()
  x.press('B_START') // A done: the REST before B
  x.wait(400).state(v4(x, rest(one({ ex: 'B', en: 2, sk: 200, gn: 1, sd: 1, st: 3, r: 8, wkg: 80, nr: 10, ps: pn(x) - 400, re: pn(x) + 59_600, nn: NN_C, rv: 12 })), 1))
  t.eq('A set 1', x.rec.logged.at(-1), [1, 1, 8, 80, 0])
  x.wait(30_000).clear().s.openMenu()
  x.env.views.pop()
  x.s.menuAction(x.MenuModel.I_ALREADY_DONE) // B, done off the watch: the REST before C
  t.eq('shown at once', [x.s.phase, x.s.stepKey, x.vibs()], [x.P.PH_REST, 300, ['done']])
  x.wait(400).state(v4(x, rest(one({ ex: 'C', en: 3, sk: 300, gn: 1, sd: 2, st: 3, r: 10, wkg: 50, nr: 12, ps: pn(x) - 400, re: pn(x) + 59_600, rv: 13 })), 2))
  t.eq('B set 1, not A again', x.rec.logged.at(-1), [2, 1, 10, 50, 0])
  // the phone logs C while the watch shows that REST: still a new set
  x.wait(40_000).state(v4(x, rest(one({ ex: 'C', en: 3, sk: -1, gn: 1, sd: 3, st: 3, r: 12, wkg: 20, ps: pn(x) - 1000, rv: 15 })), 2))
  t.eq('C set 1', x.rec.logged.at(-1), [3, 1, 12, 20, 0])
})

// A new plan's states start their `tp` from 0, so fresh() cannot order them against the old
// plan's. A state of the previous plan that crossed the new plan's on the way (the phone's `ts`
// is older) must not take the watch back to it: that voided the new plan's presses, reset the
// clock and, in the recorder, closed the new plan's recording.
t.test('v4: a state of the previous plan that arrives after the new plan\'s is ignored', () => {
  const x = v4sim()
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: NN3 })))
  const tsOld = x.s._lastTs
  const stale = v4(x, working({ ps: pn(x) - 20_000, nn: NN3, rv: 12 }))
  x.wait(2000).state({ ...ready({ sid: 's2', rv: 1, nn: NN3 }), cy: 1, tp: 1000, aw: WS, aq: 0 })
  x.wait(500).clear().press('B_START')
  t.eq('the new plan, its set started', [x.s._sid, x.s.phase, x.s._pend.length, x.vibs()], ['s2', x.P.PH_WORKING, 1, ['start']])
  const bounds = () => x.s._clock.slice(0, x.Clock.HAS_D + 2) // L, U and the offset
  const clock = bounds()
  x.wait(300).state({ ...stale, ts: tsOld })
  t.eq('still the new plan, the press pending', [x.s._sid, x.s.phase, x.s._pend.length, x.s.rev], ['s2', x.P.PH_WORKING, 1, 1])
  t.eq('the clock kept', bounds(), clock)
  x.wait(1000).state({ ...stale, ts: tsOld + 3 })
  t.eq('a later state of the old plan is the phone\'s plan again', [x.s._sid, x.s.rev], ['s1', 12])
})

// Requests §8, D54: a set the phone starts or marks done buzzes the same as the watch's own press.
t.test('the phone starts and finishes the set: start, then done (legacy)', () => {
  const x = inRest()
  x.state(working({ rv: 11 }))
  t.eq('the card started it: one short', x.vibs(), ['start'])
  x.clear().wait(20_000).state(rest({ rv: 12, sk: 2, sn: 3, gn: 2, sd: 2, el: 0 }))
  t.eq('the card logged it: two short', x.vibs(), ['done'])
  x.clear().wait(3000).state(rest({ rv: 13, sk: 2, sn: 3, gn: 2, sd: 2, el: 3 }))
  t.eq('a refresh: nothing', x.vibs(), [])
})

t.test('the phone undoes a start, ends the workout, or is heard after a silence: no set buzz', () => {
  const x = makeSim().deliver().state(working({ el: 30 })).wait(2000).clear()
  x.state(rest({ rv: 12 }))
  t.eq('WORKING back to REST, no set more done: an undo, no buzz', x.vibs(), [])
  const y = makeSim().deliver().state(rest()).wait(2000).clear()
  y.state({ ph: 'done', rv: 12, sd: 1, st: 12, ot: 1, sid: 's1' })
  t.eq('REST to DONE: no set buzz', y.vibs(), [])
  const z = makeSim().deliver().state(rest()).wait(80_000).clear()
  z.state(working({ rv: 15 }))
  t.eq('after 80 s without the phone: no buzz for what happened meanwhile', z.vibs(), [])
})

t.test('v4: the phone starts and finishes the set: start, then done; its ack of a watch press: none', () => {
  const x = v4sim()
  x.state(v4(x, rest({ ps: pn(x) - 30_000, re: pn(x) + 60_000, nn: NN3 }))).clear()
  x.wait(1000).state(v4(x, working({ rv: 11, ps: pn(x) - 200, nn: NN3 })))
  t.eq('the card started it', x.vibs(), ['start'])
  x.clear().wait(20_000).state(v4(x, rest({ rv: 12, sk: 2, sn: 3, gn: 2, sd: 2, ps: pn(x) - 300, re: pn(x) + 89_700, nn: NN3 })))
  t.eq('the card logged it', x.vibs(), ['done'])
  x.clear().wait(3000).press('B_START')
  t.eq("the watch's own start: one short", x.vibs(), ['start'])
  x.clear().wait(300).state(v4(x, working({ rv: 13, sk: 2, sn: 3, sd: 2, ps: pn(x) - 300, nn: NN3 }), 1))
  t.eq('the phone acknowledges it: no second buzz', x.vibs(), [])
})

t.test('v4 auto pace: a hold the phone ends buzzes done once, not twice', () => {
  const x = v4sim()
  const hold = { ph: 'working', ex: 'Hamstrings', sn: 1, sc: 1, en: 1, ec: 6, r: 0, k: 'time', d: 30, sd: 0, st: 6, rv: 5, ot: 1, au: 1, sk: 0, sid: 's1', nrs: 10, nx: 'Quads' }
  x.state(v4(x, { ...hold, ps: pn(x) - 10_000 })).clear()
  x.wait(500).state(v4(x, { ...hold, rv: 6, ph: 'rest', sk: 1, ex: 'Quads', sd: 1, ps: pn(x) - 100, re: pn(x) + 9900, nd: 30 }))
  t.eq('one done', x.vibs(), ['done'])
})

// ---- 3.2.0: the state kept at exit (requests §11, D58) ----------------------------------------

t.test('§11: a workout left in a rest comes back at the next start, counted on, before the phone answers', () => {
  const x = makeSim().deliver().state(rest({ rl: 100, el: 20 }))
  x.wait(2000)
  x.s.stop()
  t.ok('kept at exit', x.env.storage.lastSt?.ph === 'rest')
  x.env.now += 30_000 // 30 s away
  x.env.sent.length = 0
  x.env.vib.length = 0
  const ts0 = x.env.storage.lastSt.ts
  const s2 = nextRun(x)
  t.eq('the same rest on screen at once, no phone needed', [s2.isActive(), s2.phase, s2.exName, s2.setNo], [true, x.P.PH_REST, 'Bench', 2])
  const left = s2.restShown(x.env.now)
  t.ok('counted on by the time away (about 68 s left)', left >= 66 && left <= 70, `left ${left}`)
  t.eq('not "Phone not connected" yet', s2.linkLost(x.env.now), false)
  t.eq('the kept state is used once', x.env.storage.lastSt, undefined)
  s2.onPhone({ data: { t: 'state', p: 1, ts: ts0 + 32, ...working({ el: 25, rv: 20 }) } })
  t.eq('the phone\'s state replaces it', s2.phase, x.P.PH_WORKING)
  t.eq('a set the phone started meanwhile: no buzz', x.env.vib.length, 0)
})

t.test('§11: a stretch hold comes back too; nothing kept from idle; nothing older than 3 h', () => {
  const hold = { ph: 'working', ex: 'Hamstrings', sn: 1, sc: 2, en: 1, ec: 6, r: 0, k: 'time', d: 30, sd: 0, st: 6, rv: 5, ot: 1, au: 1, sk: 0, sid: 's1', nrs: 10, nx: 'Quads', el: 4 }
  const x = makeSim().deliver().state(hold)
  x.s.stop()
  x.env.now += 5_000
  const s2 = nextRun(x)
  t.eq('the hold, on auto pace', [s2.phase, s2.autoPace, s2.exName], [x.P.PH_WORKING, true, 'Hamstrings'])
  const y = makeSim().deliver().state({ ph: 'idle', rv: 1 })
  y.s.stop()
  t.eq('idle: nothing kept', y.env.storage.lastSt, undefined)
  const z = makeSim().deliver().state(rest())
  z.s.stop()
  z.env.now += 3 * 3600_000 + 60_000
  const s3 = nextRun(z)
  t.eq('3 h later: not shown', s3.isActive(), false)
})

t.test('§11: sync v4: the kept state shows, and the phone\'s next state still passes', () => {
  const x = inWorking()
  x.s.stop()
  t.ok('kept', x.env.storage.lastSt?.cy === 1)
  x.env.now += 10_000
  const ts0 = x.env.storage.lastSt.ts
  const s2 = nextRun(x)
  t.eq('the set on screen', [s2.isActive(), s2.phase], [true, x.P.PH_WORKING])
  // The phone's clock 1.5 s behind the watch's date: older than the guess, newer than the last shown.
  s2.onPhone({ data: { t: 'state', p: 1, ts: ts0 + 10, ...working({ ps: pn(x) - 30_000, nn: NN3, rv: 30, ex: 'Squat' }), cy: 1, tp: pn(x) - 1_500, aw: WS, aq: 0 } })
  t.eq('a phone state a little older than the guessed clock still shows', [s2.phase, s2.exName], [x.P.PH_WORKING, 'Squat'])
})

// ---- 3.2.0: the rest display and the fields (requests §9, §15; D56, D57) ------------------------

t.test('§9, §15: rd and wf are read; wf is kept for the next start; a state without wf keeps it', () => {
  const x = makeSim().deliver().state(rest({ rd: 3, wf: [2, 1, 6] }))
  t.eq('rest display: up and total', x.s.restMode, 3)
  x.state(rest({ rv: 12 }))
  t.eq('rd absent: as before', x.s.restMode, 0)
  t.eq('wf kept in storage', x.env.storage.wf, [2, 1, 6])
  x.state(rest({ rv: 13, wf: [] }))
  t.eq('wf []: every field off', x.env.storage.wf, [])
  x.state(rest({ rv: 14, wf: [4, 99, 4, 2] }))
  t.eq('unknown and repeated codes dropped', x.env.storage.wf, [4, 2])
})

t.test('§15: the previous set of this exercise: load of the set, reps logged after it', () => {
  const x = makeSim().deliver().state(working({ w: '80 kg', sn: 1, sk: 0, rv: 2 }))
  x.state(rest({ sn: 2, sk: 1, gn: 1, r: 9, w: '82.5 kg', rv: 3 }))
  x.state(working({ sn: 2, sk: 1, w: '82.5 kg', rv: 4 }))
  t.eq('set 2 shows set 1: 80 kg × 9', [x.s.prevLoad, x.s.prevReps], ['80 kg', 9])
  x.state(rest({ sn: 1, en: 2, ex: 'Row', sk: 100, gn: 2, r: 8, rv: 5 }))
  x.state(working({ sn: 1, en: 2, ex: 'Row', sk: 100, rv: 6 }))
  t.eq('a new exercise: none', x.s.prevReps, 0)
})

// ---- 3.2.0: rep counting (requests §7, D71) ------------------------------------------------------

/** A v4 watch with an accelerometer, READY on a counted set (mv 1), started. */
const counting = (accel = {}, o = {}) => {
  const x = v4sim(accel)
  x.state(v4(x, ready({ ps: pn(x) - 5000, nn: { ...NN3, mv: 1 }, mv: 1, ...o }))).clear()
  x.press('B_START')
  x.wait(250)
  return x
}
/** A set of `reps` bench reps fed to the watch, a second at a time (the ticks run between). */
const feedSet = (x, reps, seed = 4) => {
  const set = makeSet('bench', { seed, reps, edges: false })
  for (const [a, b, c] of batches(set)) {
    x.env.accel.feed(a, b, c)
    x.wait(1000)
  }
  return set
}

t.test('§7: a counted set: the sensor runs from the start, the count shows, done logs it', () => {
  const x = counting()
  t.eq('the sensor on at 25 Hz, once a second', [x.env.accel.on, x.env.accel.opts.period, x.env.accel.opts.accelerometer.sampleRate], [true, 1, 25])
  feedSet(x, 7)
  t.eq('the count on the set screen', x.s.repLive(), 7)
  x.press('B_START')
  t.eq('done sends the count as the log value', cmds(x).at(-1).cs.at(-1).slice(1, 4), ['log', 0, 7])
  t.eq('the rest shows it as the reps logged, the sensor off', [x.s.phase, x.s.reps, x.env.accel.on], [x.P.PH_REST, 7, false])
})

t.test('§7: not counted: no mv, a timed set, a late start, no sensor, a count far from the target', () => {
  let x = v4sim({})
  x.state(v4(x, ready({ ps: pn(x) - 5000, nn: NN3 }))).clear()
  x.press('B_START')
  x.wait(250)
  t.eq('no mv: the sensor stays off', x.env.accel.regs ?? 0, 0)
  x = v4sim({})
  x.state(v4(x, ready({ ps: pn(x) - 5000, nn: NN3, mv: 1, k: 'time', d: 30 }))).clear()
  x.press('B_START')
  x.wait(250)
  t.eq('a timed set: off', x.env.accel.regs ?? 0, 0)
  x = v4sim({})
  x.state(v4(x, working({ ps: pn(x) - 20_000, nn: NN3, mv: 1 }))).clear()
  x.wait(250)
  t.eq('the app opened 20 s into the set: off, no count', [x.env.accel.on ?? false, x.s.repLive()], [false, 0])
  x.wait(2000).press('B_START')
  t.eq('... done logs the target', cmds(x).at(-1).cs.at(-1).slice(1, 4), ['log', 1, 0])
  x = counting({ refuse: true })
  t.eq('the system refuses the listener: no count', [x.s.repLive(), x.env.accel.on ?? false], [0, false])
  x = makeSim({ tx: 'ok' })
  t.ok('a watch without the API: RepSensor.begin is false', x.s._reps.begin(1) === false)
  x = counting()
  feedSet(x, 2)
  x.press('B_START')
  t.eq('2 counted of 8: under a third, the target is logged', cmds(x).at(-1).cs.at(-1).slice(1, 4), ['log', 0, 0])
})

t.test('§7: the sensor stops with the set: cancel, the app closing; a slower watch', () => {
  let x = counting({ max: 20 })
  t.eq('the watch\'s most is 20 Hz: 20', x.env.accel.opts.accelerometer.sampleRate, 20)
  x.state(v4(x, ready({ ps: pn(x), nn: { ...NN3, mv: 1 }, mv: 1, rv: 5 }), 1))
  x.wait(250)
  t.eq('back in READY (the set cancelled): off', x.env.accel.on, false)
  x = counting()
  x.s.stop()
  t.eq('the app closing: off', x.env.accel.on, false)
})

t.test('§15: the heart-rate zone by the watch\'s zones', () => {
  const x = makeSim()
  t.eq('zones', [99, 100, 120, 121, 159, 200, 230].map((b) => x.s.hrZone(b)), [0, 1, 1, 2, 3, 5, 5])
})

t.done()
