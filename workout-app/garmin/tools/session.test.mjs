#!/usr/bin/env node
// What a press does on the watch and what the watch shows while the phone answers: the press
// table of decision D38 (docs/V3-WORKOUT-UX.md section 2.8) with a 3.0.x phone, which names no
// cycle. There is no Monkey C test runner, so this runs source/Session.mc and source/Link.mc
// themselves as JavaScript (tools/mc-class.mjs) with a stand-in phone, clock and vibration
// motor (tools/watch-sim.mjs).
//
// Usage: node workout-app/garmin/tools/session.test.mjs   (exit code 1 on a failure)

import { makeSim, ready, rest, runner, working } from './watch-sim.mjs'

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

t.test('a menu item for a phase that has passed does nothing', () => {
  const x = inRest()
  x.s.openMenu()
  x.env.views.pop()
  x.state(working({ rv: 12 })) // the phone's card started the set meanwhile
  x.s.menuAction(x.MenuModel.I_ALREADY_DONE)
  t.eq('refused', [x.sentCmds(), x.vibs(), x.toast()], [[], ['nope'], 'Not now'])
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
  t.eq('start, then the stale REST ignored', [x.sentCmds(), x.s.phase], [['start'], x.P.PH_WORKING])
  x.wait(3100).press('B_START')
  x.deliver()
  t.eq('END set is finish', x.sentCmds(), ['start', 'finish'])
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
  t.eq('the set is going', [x.sentCmds(), x.s.phase], [['log:1', 'start'], x.P.PH_WORKING])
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

t.done()
