#!/usr/bin/env node
// The shared fixture's watch cases (src/features/focus/__fixtures__/liveView.json, `watch`:
// design §10.2, written by liveViewCases.ts) replayed through the watch's own code: source/
// Session.mc with Link, Clock, Sync and Cycle, run as JavaScript (tools/watch-sim.mjs). Each
// case gives the phone's state, the presses (watch ms) and the states the phone sent back; the
// watch must refuse the same presses, send the same entries (`cs`, or the legacy `cmd`), show
// the same record after every press and every state, and buzz the override or answer the undo
// as the fixture says. The phone's side of the same cases runs in vitest and JUnit.
//
// Usage: node workout-app/garmin/tools/watch-cases.test.mjs   (exit code 1 on a failure)

import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { GARMIN } from './mc-module.mjs'
import { makeSim, runner } from './watch-sim.mjs'

const FIXTURE = join(GARMIN, '../src/features/focus/__fixtures__/liveView.json')
const t = runner('watch cases')
if (!existsSync(FIXTURE)) {
  console.error(`watch cases: ${FIXTURE} is missing`)
  process.exit(1)
}
const { constants: K, cases } = JSON.parse(readFileSync(FIXTURE, 'utf8')).watch
const PH = ['idle', 'ready', 'working', 'rest', 'done']

/**
 * A display record (the fixture's, or Cycle's on the watch) in one form: phase names, k 'time'.
 * What reads the same on the screen is the same: an empty text or a 0 count where the other has
 * none (Session reads them with a default), and DONE's exercise number (DONE shows none).
 */
const EMPTY_SAME = new Set(['ex', 'w', 'sn', 'sc', 'r'])
function canon(d) {
  const out = {}
  const done = d.ph === 'done' || d.ph === 4
  for (const k of K.DISPLAY_KEYS) {
    let v = d[k] ?? null
    if (k === 'ph' && typeof v === 'number') v = PH[v]
    if (k === 'k') v = v === 1 || v === 'time' ? 'time' : null
    if (EMPTY_SAME.has(k) && (v === '' || v === 0)) v = null
    if (k === 'en' && done) v = null
    if (k === 'nn' && v != null) {
      v = Object.fromEntries(Object.keys(v).sort().map((n) => [n, n === 'ph' && typeof v[n] === 'number' ? PH[v[n]] : v[n]]))
    }
    out[k] = v
  }
  return out
}
const diff = (a, b) => K.DISPLAY_KEYS.filter((k) => JSON.stringify(a[k]) !== JSON.stringify(b[k])).map((k) => `${k}: ${JSON.stringify(a[k])} != ${JSON.stringify(b[k])}`)

/** The legacy screen as the fixture models it: phase, set (-1 unknown), sets done, a rest's end known. */
const legacyView = (s) => ({ ph: PH[s.phase], sk: s.stepKey ?? -1, sd: s.setsDone, rk: PH[s.phase] === 'rest' ? (s.restKnown() ? 1 : 0) : null })
const legacyOf = (d) => ({ ph: d.ph, sk: d.sk ?? -1, sd: d.sd, rk: d.ph === 'rest' ? d.rk : null })
const named = (x, e) => [e[0], x.Proto.C_NAMES[e[1]], e[2], e[3], e[4], x.Proto.X_NAMES[e[5]], e[6]]
const sortKeys = (m) => JSON.stringify(Object.fromEntries(Object.keys(m).sort().map((k) => [k, m[k]])))

function runCase(c) {
  const id = c.id
  const x = makeSim({ tx: 'ok' })
  const s = x.s
  const legacy = c.legacy === true
  const st = c.state
  // This run is the fixture's (ws), from q0; the phone's first state arrives the moment it is sent.
  s._ws = c.ws
  s._sync = x.Sync.make(c.ws, c.q0)
  s._link.ws = c.ws
  const t3 = st.tp != null ? st.tp - K.OFF : 5_000_000
  x.env.now = t3
  s.onPhone({ data: st })
  // The real clock, from `tp` and the echo of this run's `t0`: exact when both are there.
  if (st.aw === c.ws && st.tw != null && c.off === K.OFF) t.eq(`${id}: the clock after the first state`, x.Clock.phoneNow(s._clock, t3) - t3, c.off)
  // The case assumes the screen's offset converged (`off`, OFF + its `err`): set it so.
  const converged = () => {
    if (!legacy) {
      s._clock[x.Clock.HAS_D] = 1
      s._clock[x.Clock.OFF] = c.off
    }
  }
  converged()

  const events = [
    ...c.presses.map((p, i) => ({ at: p.at, o: 0, i, run: () => press(p, i) })),
    ...c.inbox.map((b, i) => ({ at: b.at, o: 2, i, run: () => receive(b, i) })),
  ].sort((a, b) => a.at - b.at || a.o - b.o || a.i - b.i)
  let lastSent = null
  const press = (p, i) => {
    converged()
    const want = c.trace[i]
    const vib = x.env.vib.length
    const sent = x.env.sent.length
    const q = s._sync[x.Sync.S_NEXT_Q]
    s._menuShownAt = null
    const menu = () => {
      s.openMenu()
      x.env.views.pop()
    }
    if (p.b === 'start') x.press('B_START')
    else if (p.b === 'lap') x.press('B_LAP')
    else if (p.b === 'up') x.press('B_UP')
    else if (p.b === 'down') x.press('B_DOWN')
    else if (p.b === 'menu:done') { menu(); s.menuAction(x.MenuModel.I_ALREADY_DONE) }
    else if (p.b === 'menu:cancel') { menu(); s.menuAction(x.MenuModel.I_CANCEL_SET) }
    else if (p.b === 'menu:undo') { menu(); s.undo() }
    else if (p.b === 'menu:endRest') { menu(); s.endRest() }
    else throw new Error(`${id}: no button ${p.b}`)
    while (x.env.views.length) x.env.views.pop() // a confirmation (DONE's START)
    const vibs = x.env.vib.slice(vib)
    t.eq(`${id} press ${i} (${p.b}): refused`, vibs.includes('nope'), want.blocked)
    const cmds = x.env.sent.slice(sent).filter((m) => m.msg.t === 'cmd').map((m) => m.msg)
    if (legacy) {
      const w = want.entry
      t.eq(`${id} press ${i} (${p.b}): the cmd`, cmds.map((m) => sortKeys(m)), w ? [sortKeys(w)] : [])
      if (w) lastSent = (lastSent ?? []).concat([w])
      t.eq(`${id} press ${i} (${p.b}): the screen`, legacyView(s), legacyOf(want.display))
      return
    }
    const added = s._sync[x.Sync.S_NEXT_Q] > q ? named(x, s._pend[s._pend.length - 1]) : null
    t.eq(`${id} press ${i} (${p.b}): the entry`, added, want.blocked ? null : want.entry)
    if (added) {
      t.eq(`${id} press ${i} (${p.b}): sent at once`, cmds.length, 1)
      lastSent = cmds.length ? cmds[cmds.length - 1].cs : null
    }
    const d = diff(canon(s._disp), canon(want.display))
    t.ok(`${id} press ${i} (${p.b}): the screen`, d.length === 0, d.join('; '))
  }
  const receive = (b, i) => {
    const vib = x.env.vib.length
    s._stateAt = -1
    s.toast = null
    s.onPhone({ data: b.state })
    const vibs = x.env.vib.slice(vib)
    t.eq(`${id} state ${i}: ignored`, s._stateAt !== x.env.now, b.ignored)
    t.eq(`${id} state ${i}: the override`, vibs.includes('override'), b.override)
    const undo = s.toast === 'Undone' && vibs.includes('tap') ? 'undone' : s.toast === 'Not undone' && vibs.includes('nope') ? 'not undone' : null
    t.eq(`${id} state ${i}: the undo's answer`, undo, b.undo)
    if (legacy) t.eq(`${id} state ${i}: the screen`, legacyView(s), legacyOf(b.display))
    else {
      const d = diff(canon(s._disp), canon(b.display))
      t.ok(`${id} state ${i}: the screen`, d.length === 0, d.join('; '))
    }
  }
  for (const e of events) {
    if (e.at > x.env.now) x.wait(e.at - x.env.now)
    e.run()
  }
  if (legacy) t.eq(`${id}: the cmds sent`, (lastSent ?? []).map(sortKeys), c.sent.map(sortKeys))
  else t.eq(`${id}: the last message's cs`, lastSent ?? [], c.sent)
}

let ran = 0
for (const c of cases) {
  if (c.phoneOnly) continue // a hand-written message: the phone's side only
  t.test(c.id, () => runCase(c))
  ran++
}
t.ok('every watch case ran', ran >= 25, `${ran} cases`)
t.done()
