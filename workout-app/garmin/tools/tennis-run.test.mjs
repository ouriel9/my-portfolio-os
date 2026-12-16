#!/usr/bin/env node
// Acceptance of tennis on the watch (tennis design §7.4) in the Node harness: TennisRun,
// TennisRec, TennisDelegate, Recorder (over FIT stand-ins that keep laps and session values),
// Session and Link run as JavaScript (tools/watch-sim.mjs). The golden run plays the shared
// fixture's log (tools/fixtures/tennis-golden.json) key by key and must produce its summary
// exactly: that file is the one source the phone's tests (vitest, JUnit, e2e) read.
//
// Usage: node workout-app/garmin/tools/tennis-run.test.mjs   (exit code 1 on a failure)

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { performance } from 'node:perf_hooks'
import { GARMIN } from './mc-module.mjs'
import { makeSim, runner } from './watch-sim.mjs'

const t = runner('tennis run')
const G = JSON.parse(readFileSync(join(GARMIN, 'tools/fixtures/tennis-golden.json'), 'utf8'))
const A = G.summary.a
const MID = G.summary.m
const B = G.summary.b
const [PZ_A, PZ_B] = G.summary.pz[0]
const H = 3600

/** Objects with their keys sorted, so two dictionaries compare by content. */
const canon = (v) => (Array.isArray(v) ? v.map(canon) : v && typeof v === 'object'
  ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, canon(v[k])])) : v)
const copy = (o) => JSON.parse(JSON.stringify(o))

/** A watch with the real recorder and a date the test moves itself (`w.ep`, epoch seconds). */
function watch(o = {}) {
  const w = { ep: o.ep ?? A - 30 }
  const sim = makeSim({ tx: 'ok', recorder: 'real', epochS: () => w.ep, ...o })
  Object.assign(w, { sim, T: sim.TennisRun, M: sim.TennisMap, env: sim.env })
  w.wait = (ms) => { sim.wait(ms); return w }
  w.key = (k, ms = 80) => { sim.key(k, ms); sim.wait(170); return w }
  w.top = () => w.env.views.at(-1)?.kind
  /** Idle START: tennis opens on SETUP (Session.press, as MainDelegate sends it). */
  w.open = () => { sim.wait(300); sim.press('B_START'); sim.wait(500); return w }
  /** The menu (START held), `down` rows down, chosen. */
  w.menu = (down) => {
    w.key('START', 800)
    for (let i = 0; i < down; i++) w.key('DOWN')
    return w.key('START')
  }
  /** START on CONFIRM, after its guard against a double press. */
  w.confirm = () => w.wait(300).key('START')
  w.point = (code) => w.key(code === 0 ? 'UP' : 'DOWN')
  w.sent = (type) => w.env.sent.filter((x) => x.msg.t === type).map((x) => x.msg)
  return w
}

const SC = (w, name) => w.M[`SC_${name}`]

// ---- 1. The golden run: result, FIT (sport 8, a lap per set), the summary = the fixture ----
let golden = null
t.test('golden run', () => {
  const w = watch()
  w.open()
  t.eq('golden: SETUP after idle START', [w.top(), w.T.screen], ['tennis', SC(w, 'SETUP')])
  w.ep = A
  w.key('UP') // I serve: the match starts now
  t.eq('golden: PLAY, the match id from the start', [w.T.screen, w.T.mid, w.T.fmt], [SC(w, 'PLAY'), MID, G.fmt])
  const half = 70
  const pointMs = []
  const evt = (k) => ({ getKey: () => k })
  for (let i = 0; i < G.log.length; i++) {
    if (i === half) {
      w.ep = PZ_A
      w.menu(2) // Pause
      t.eq('golden: PAUSED from the menu', w.T.screen, SC(w, 'PAUSED'))
      w.ep = PZ_B
      w.key('START')
      t.eq('golden: resumed', w.T.screen, SC(w, 'PLAY'))
    }
    w.ep = i < half ? A + 20 * i : PZ_B + 10 + Math.floor((i - half) * (B - 20 - PZ_B - 10) / (G.log.length - half))
    // The press itself, timed (onKeyPressed is where the point is scored).
    const k = G.log[i] === 0 ? 13 : 8
    const d = w.sim.del
    const t0 = performance.now()
    d.onKeyPressed(evt(k))
    pointMs.push(performance.now() - t0)
    w.sim.wait(80)
    if (!d.onKeyReleased(evt(k))) d[k === 13 ? 'onPreviousPage' : 'onNextPage']()
    d.onKey(evt(k))
    w.wait(170)
  }
  t.eq('golden: RESULT after the deciding point', w.T.screen, SC(w, 'RESULT'))
  t.eq('golden: the result screen\'s sets and result', [w.sim.Tennis.sets(w.T.st), w.T.resultNow()], [G.sets, G.result])
  t.eq('golden: points won', [w.T.st[w.sim.Tennis.S_TPM], w.T.st[w.sim.Tennis.S_TPO]], G.points)
  w.ep = B
  w.key('START') // save
  t.eq('golden: SAVED', w.T.screen, SC(w, 'SAVED'))
  w.wait(3000)
  const sums = w.sent('tennis')
  t.ok('golden: the summary went out', sums.length >= 1)
  const s = sums.at(-1)
  if (s) {
    const { ws, t0, ...rest } = s
    t.eq('golden: the summary equals the fixture', canon(rest), canon(G.summary))
    t.eq('golden: this run\'s ws and a transmit time', [ws, typeof t0], [w.sim.link.ws, 'number'])
    golden = s
  }
  // FIT: one recording of sport tennis, a lap per set with its games, the session totals.
  const fit = w.env.fit
  t.eq('golden: one FIT recording', fit.length, 1)
  const f = fit[0]
  t.eq('golden: FIT sport 8, sub-sport generic, name', [f.opts.sport, f.opts.subSport, f.opts.name], [8, 0, 'Spotter Tennis'])
  t.eq('golden: FIT saved', f.saved, true)
  t.eq('golden: a lap per set', f.laps.map((l) => [l.games_me, l.games_opp, l.tb_me, l.tb_opp]), G.sets.map((r) => r.slice(0, 4)))
  t.eq('golden: FIT session fields', f.final, { sets_me: 2, sets_opp: 1, result: 1, points_me: 78, points_opp: 65, match_id: A, format: 1113 })
  t.eq('golden: only the tennis fields', f.fields.map((x) => x.id).sort((a, b) => a - b), [20, 21, 22, 23, 30, 31, 32, 33, 34, 35, 36])
  // The phone hears the recording and the heart rate under the match id; never a live score.
  const recs = w.sent('rec').map((m) => [m.sid, m.g, m.st])
  t.eq('golden: rec started and saved, sid = the match id', recs, [[MID, 1, 'started'], [MID, 1, 'saved']])
  t.eq('golden: the recording says sport 8', w.sent('rec')[0]?.sp, 8)
  const hr = w.sent('hr')
  t.ok('golden: heart rate streamed', hr.length > 0)
  t.ok('golden: every hr batch has sid = the match id', hr.every((m) => m.sid === MID && m.g === 1))
  t.ok('golden: no st "live" ever', w.env.sent.every((x) => x.msg.st !== 'live'))
  t.ok('golden: point handler ≤ 20 ms (harness)', Math.max(...pointMs.slice(5)) <= 20, `max ${Math.max(...pointMs).toFixed(2)} ms`)
  console.log(`  · point handler: median ${pointMs.sort((a, b) => a - b)[pointMs.length >> 1].toFixed(3)} ms, max ${pointMs.at(-1).toFixed(3)} ms (Node)`)
  // tn:1 on what Session sends while tennis is on top; none after it left.
  w.sim.s.hello(w.env.now)
  t.eq('golden: a hello while tennis is on top says tn:1', w.sent('hello').at(-1)?.tn, 1)
  w.key('START') // SAVED: any key leaves
  w.wait(2000)
  t.eq('golden: SAVED → idle', [w.top(), w.T.onTop()], [undefined, false])
  w.sim.s.hello(w.env.now)
  t.eq('golden: a hello at idle has no tn', w.sent('hello').at(-1)?.tn, undefined)
  t.eq('golden: the app did not exit', w.env.exited, undefined)
})

// ---- 2. Handler timing: undo ≤ 60 ms --------------------------------------------------------
t.test('undo timing', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  for (const c of G.log.slice(0, 120)) w.point(c)
  const evt = { getKey: () => 5 }
  const ms = []
  for (let i = 0; i < 20; i++) {
    const t0 = performance.now()
    w.sim.del.onKeyPressed(evt)
    ms.push(performance.now() - t0)
    w.sim.wait(80)
    if (!w.sim.del.onKeyReleased(evt)) w.sim.del.onBack()
    w.sim.del.onKey(evt)
    w.wait(300)
  }
  t.eq('undo: 20 entries undone', w.T._n, 100)
  t.ok('undo handler ≤ 60 ms (harness)', Math.max(...ms.slice(2)) <= 60, `max ${Math.max(...ms).toFixed(2)} ms`)
  console.log(`  · undo handler: max ${Math.max(...ms).toFixed(3)} ms (Node)`)
})

// ---- 3. Restart: RESTORE, "continue" is part 2 with g = 2, the summary lists both parts ----
for (const how of ['killed', 'closed']) {
  t.test(`restart (${how})`, () => {
    const w = watch().open()
    w.ep = A
    w.key('UP')
    for (const c of G.log.slice(0, 60)) { w.ep += 20; w.point(c) }
    w.wait(1500) // tnLive written
    const fit1 = w.env.fit[0]
    if (how === 'closed') w.sim.s.stop() // the app closes (BACK out, the watch face): the part is saved
    const end1 = w.T._parts[0][1]
    // The next launch, 40 minutes later, on the same storage.
    const w2 = watch({ storage: copy(w.env.storage), ep: w.ep + 2400 })
    w2.wait(600)
    t.eq(`restart ${how}: RESTORE at launch`, [w2.top(), w2.T.screen], ['tennis', SC(w2, 'RESTORE')])
    t.eq(`restart ${how}: "continue" offered first`, w2.T.restoreRows()[w2.T.sel], w2.T.RI_CONTINUE)
    t.eq(`restart ${how}: part 1's FIT flag`, w2.T._parts[0][3], how === 'closed' ? 1 : 0)
    if (how === 'closed') {
      t.eq('restart closed: part 1 saved with its sets so far', [fit1.saved, fit1.final.points_me + fit1.final.points_opp], [true, 60])
      t.eq('restart closed: the phone heard the part saved, partial', w.sent('rec').map((m) => [m.g, m.st, m.partial]), [[1, 'started', undefined], [1, 'saved', true]])
    }
    w2.key('START') // continue
    t.eq(`restart ${how}: part 2, g = 2`, [w2.T.screen, w2.T._parts.length, w2.T._parts[1][2]], [SC(w2, 'PLAY'), 2, 2])
    t.eq(`restart ${how}: rec started for g 2`, w2.sent('rec').map((m) => [m.sid, m.g, m.st]), [[MID, 2, 'started']])
    for (const c of G.log.slice(60)) { w2.ep += 20; w2.point(c) }
    t.eq(`restart ${how}: RESULT`, w2.T.screen, SC(w2, 'RESULT'))
    w2.ep += 30
    w2.key('START')
    w2.wait(3000)
    const s = w2.sent('tennis').at(-1)
    t.eq(`restart ${how}: the summary lists both parts`, s?.ps?.map((p) => [p[2], p[3]]), [[1, how === 'closed' ? 1 : 0], [2, 1]])
    t.eq(`restart ${how}: part 1 ends where it was left`, s?.ps?.[0]?.[1], end1)
    t.eq(`restart ${how}: the whole log and score`, [s?.pn, s?.g, s?.r], [G.log.length, G.sets, 1])
    t.ok(`restart ${how}: each part within 12 h`, s?.ps?.every((p) => p[1] >= p[0] && p[1] - p[0] <= 12 * H))
    t.eq(`restart ${how}: the second FIT has the remaining sets' laps`, w2.env.fit[0]?.laps.length, 3 - w.sim.Tennis.sets(w.T.st).filter((r) => r[4] !== 3).length)
  })
}

// ---- 3b. A short exit (D58): straight back into the match, a new part, no question ----------
t.test('short exit', () => {
  for (const [away, back] of [[120, true], [599, true], [601, false]]) {
    const w = watch().open()
    w.ep = A
    w.key('UP')
    for (const c of G.log.slice(0, 20)) { w.ep += 20; w.point(c) }
    w.wait(1500)
    w.sim.s.stop() // the app closes: part 1 saved
    const w2 = watch({ storage: copy(w.env.storage), ep: w.ep + away })
    w2.wait(600)
    if (back) {
      t.eq(`short exit ${away} s: PLAY at launch, part 2 recording`, [w2.top(), w2.T.screen, w2.T._parts.length, w2.T._parts[1][2], w2.T.recOn], ['tennis', SC(w2, 'PLAY'), 2, 2, true])
      t.eq(`short exit ${away} s: the score as it was`, w2.T._n, 20)
      t.eq(`short exit ${away} s: rec started for g 2`, w2.sent('rec').map((m) => [m.g, m.st]), [[2, 'started']])
    } else {
      t.eq(`exit ${away} s: RESTORE asks, "continue" first`, [w2.T.screen, w2.T.restoreRows()[w2.T.sel]], [SC(w2, 'RESTORE'), w2.T.RI_CONTINUE])
    }
  }
})

// ---- 4. "Continue" never stretches a part or the match past the phone's limits -------------
t.test('continue limits', () => {
  const live = (o) => ({ m: MID, v: 1, f: G.fmt, a: A, pl: [], pn: 0, ps: [[A, A + 600, 1, 1]], pz: [], g: 1, ro: -1, sc: 'play', ...o })
  const at = (o, ep) => { const w = watch({ storage: { tnLive: live(o) }, ep }); w.wait(600); return w }
  let w = at({}, A + 3 * H)
  t.eq('limits: 3 h later: continue, save, delete', w.T.restoreRows(), [w.T.RI_CONTINUE, w.T.RI_SAVE, w.T.RI_DELETE])
  const eight = Array.from({ length: 8 }, (_, i) => [A + i * 1000, A + i * 1000 + 600, i + 1, 1])
  w = at({ ps: eight, g: 8 }, A + 3 * H)
  t.eq('limits: 8 parts: no continue', w.T.restoreRows(), [w.T.RI_SAVE, w.T.RI_DELETE])
  t.eq('limits: 8 parts: save highlighted', w.T.restoreRows()[w.T.sel], w.T.RI_SAVE)
  w.key('START')
  w.wait(1000)
  t.eq('limits: 8 parts: saved, the last part not stretched', w.sent('tennis').at(-1)?.ps?.at(-1), eight.at(-1))
  w = at({}, A + 6 * 24 * H + 13 * H)
  t.eq('limits: 6.5 days later: no continue (a part more would pass 7 days)', w.T.restoreRows(), [w.T.RI_SAVE, w.T.RI_DELETE])
  w.key('DOWN')
  w.key('DOWN')
  t.eq('limits: the restore list stops at its end', w.T.sel, 1)
  // A part that reaches 12 h is saved as it stands.
  w = watch().open()
  w.ep = A
  w.key('UP')
  w.point(0)
  w.ep = A + 12 * H
  w.wait(1000)
  t.eq('limits: 12 h into a part: saved', w.T.screen, SC(w, 'SAVED'))
  w.wait(3000)
  const s = w.sent('tennis').at(-1)
  t.eq('limits: the part is 12 h at most', s && s.ps[0][1] - s.ps[0][0], 12 * H)
})

// ---- 5. Phone absent: tnPend across restarts, out when a state arrives, tk clears it --------
t.test('phone absent', () => {
  const w = watch({ tx: 'error' }).open()
  w.ep = A
  w.key('UP')
  for (const c of G.log) { w.ep += 20; w.point(c) }
  w.key('START')
  w.wait(5000)
  t.eq('absent: the summary waits in tnPend', w.env.storage.tnPend?.map((d) => d.m), [MID])
  const w2 = watch({ tx: 'error', storage: copy(w.env.storage), ep: w.ep + 600 })
  w2.wait(120000)
  t.eq('absent: still in tnPend after a restart', w2.env.storage.tnPend?.map((d) => d.m), [MID])
  w2.env.tx = 'ok'
  w2.env.sent.length = 0
  w2.sim.state({ ph: 'idle' })
  w2.wait(500)
  t.eq('absent: a state brings it out at once', w2.sent('tennis').map((m) => m.m), [MID])
  // A phone that sends states every second still gets at most one round per PHONE_RESEND_MS.
  w2.env.sent.length = 0
  for (let i = 0; i < 30; i++) { w2.sim.state({ ph: 'idle' }); w2.wait(1000) }
  t.ok('absent: resend bounded by PHONE_RESEND_MS', w2.sent('tennis').length <= 4, `${w2.sent('tennis').length} in 30 s`)
  w2.sim.state({ ph: 'idle', tk: [MID, 1, -1, -1] })
  w2.wait(1000)
  t.eq('absent: tk clears tnPend', w2.env.storage.tnPend, [])
  w2.env.sent.length = 0
  w2.wait(120000)
  t.eq('absent: nothing more after tk', w2.sent('tennis').length, 0)
})

// ---- 5b. tk's heart-rate ack (hg, hn) reaches the recorder: the stream resends what was lost --
t.test('tk heart-rate ack', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  for (const c of G.log.slice(0, 30)) { w.ep += 4; w.point(c); w.wait(3000) }
  const r = w.sim.rec
  const to = r._sentTo
  t.ok('tk: the heart rate went out', to > 60, `sent to ${to} s`)
  w.sim.state({ ph: 'idle', ts: w.ep, tk: [MID, 1, 1, to - 40] })
  t.eq('tk: hg 1, hn behind: the stream goes back to hn', r._sentTo, to - 40)
  w.env.sent.length = 0
  w.wait(6000)
  t.eq('tk: the next batch starts at hn', w.sent('hr')[0]?.o, to - 40)
  const now = r._sentTo
  w.sim.state({ ph: 'idle', ts: w.ep, tk: [MID, 1, -1, -1] })
  t.eq('tk: -1, -1 (nothing stored yet) changes nothing', r._sentTo, now)
})

// ---- 6. Touch: taps and swipes on PLAY change nothing ----------------------------------------
t.test('touch', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  for (const c of G.log.slice(0, 9)) w.point(c)
  const before = JSON.stringify([w.T.st, w.T._n, w.T.screen])
  const d = w.sim.del
  const used = [d.onTap({}), d.onSwipe({}), d.onHold({}), d.onRelease({}), d.onMenu()]
  w.wait(1000)
  t.eq('touch: every touch is taken', used, [true, true, true, true, true])
  t.eq('touch: the match unchanged', JSON.stringify([w.T.st, w.T._n, w.T.screen]), before)
})

// ---- 7. Exit leak: BACK on SETUP, START and BACK on SAVED reach idle and stay there -----------
t.test('exit leak', () => {
  const stays = (w, what) => {
    w.wait(1500)
    t.eq(`exit: ${what} → idle`, [w.top(), w.T.onTop()], [undefined, false])
    w.wait(5000)
    t.eq(`exit: ${what}: still idle, the app open`, [w.top(), w.env.exited], [undefined, undefined])
  }
  let w = watch().open()
  w.key('BACK')
  stays(w, 'BACK on SETUP')
  for (const k of ['START', 'BACK']) {
    w = watch().open()
    w.ep = A
    w.key('DOWN') // the opponent serves
    for (const c of G.log.slice(0, 4)) w.point(c)
    w.menu(4) // End match
    w.confirm()
    t.eq(`exit: RESULT after End match (${k})`, w.T.screen, SC(w, 'RESULT'))
    w.key('START') // save
    t.eq(`exit: SAVED (${k})`, w.T.screen, SC(w, 'SAVED'))
    w.key(k)
    stays(w, `${k} on SAVED`)
  }
})

// ---- 8. Corrupt restore and the crash guard ----------------------------------------------------
t.test('corrupt restore', () => {
  const idleAt = (storage, what) => {
    const w = watch({ storage })
    w.wait(1000)
    t.eq(`corrupt: ${what} → idle`, [w.top(), w.T.onTop()], [undefined, false])
    return w
  }
  let w = idleAt({ tnLive: 'not a dictionary' }, 'tnLive of a wrong type')
  t.eq('corrupt: moved to tnBad', [w.env.storage.tnBad, w.env.storage.tnLive], ['not a dictionary', undefined])
  const ok = { m: MID, v: 1, f: G.fmt, a: A, pl: G.summary.pl.slice(0, 2), pn: 31, ps: [[A, A + 600, 1, 1]], pz: [], g: 1, ro: -1, sc: 'play' }
  w = idleAt({ tnLive: ok }, 'pn beyond pl')
  t.eq('corrupt: pn beyond pl moved to tnBad', w.env.storage.tnLive, undefined)
  // A restore that crashes twice: the third start skips it and idle says so.
  const good = { ...ok, pn: 30 }
  let storage = { tnLive: good }
  const T = makeSim().Tennis
  const unpack = T.unpack
  T.unpack = () => { throw new Error('forced crash') }
  try {
    for (let i = 0; i < 2; i++) {
      const c = watch({ storage })
      let crashed = false
      try { c.wait(600) } catch { crashed = true }
      t.ok(`corrupt: start ${i + 1} crashes in restore`, crashed)
      storage = copy(c.env.storage)
    }
  } finally {
    T.unpack = unpack
  }
  w = idleAt(storage, 'the third start after two crashes')
  t.ok('corrupt: the crash-guard line on idle', w.T.idleNote().length > 0)
  t.ok('corrupt: the idle menu offers Delete saved match', w.sim.Modal != null && w.T.savedBad())
  w.T.dropSaved()
  t.eq('corrupt: deleted: no line, no stored match', [w.T.idleNote(), w.env.storage.tnLive], ['', undefined])
})

// ---- 9. A match owns the recorder; a phone workout takes the screen only before a match ------
t.test('recorder guards', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  w.point(0)
  w.sim.state({ ph: 'working', ex: 'Bench', sn: 1, sc: 4, sk: 0, rv: 3, sid: 's1', rec: 1, hs: 1, ot: 1, ts: w.ep })
  w.sim.state({ ph: 'working', ex: 'Bench', sn: 1, sc: 4, sk: 0, rv: 4, sid: 's1', rec: 1, hs: 1, ot: 1, ts: w.ep })
  w.wait(500)
  const busy = w.sent('rec').filter((m) => m.err === 'busy')
  t.eq('guards: a phone session is refused once (rec failed, busy)', busy.map((m) => [m.sid, m.st]), [['s1', 'failed']])
  t.eq('guards: no phone recording started', w.env.fit.length, 1)
  t.eq('guards: tennis keeps the screen during a match', w.T.onTop(), true)
  t.eq('guards: no vibration of the phone workout while tennis shows', w.env.vib.filter((v) => !v.startsWith('tennis:')), [])
  const x = watch().open()
  x.sim.state({ ph: 'ready', ex: 'Bench', sn: 1, sc: 4, sk: 0, rv: 1, sid: 's2', ot: 1 })
  x.wait(2000)
  t.eq('guards: on SETUP a phone workout takes the screen', x.T.onTop(), false)
})

// ---- 10. "Later" on RESTORE keeps the match: idle START brings RESTORE back, never a new match --
t.test('later keeps the match', () => {
  const live = { m: MID, v: 1, f: G.fmt, a: A, pl: G.summary.pl.slice(0, 2), pn: 30, ps: [[A, A + 600, 1, 1]], pz: [], g: 1, ro: -1, sc: 'play' }
  const w = watch({ storage: { tnLive: copy(live) }, ep: A + H })
  w.wait(600)
  t.eq('later: RESTORE at launch', w.T.screen, SC(w, 'RESTORE'))
  w.key('BACK') // later
  w.wait(1500)
  t.eq('later: idle, the match still stored', [w.top(), w.env.storage.tnLive?.m], [undefined, MID])
  w.open()
  t.eq('later: idle START shows RESTORE again, not SETUP', [w.top(), w.T.screen, w.T.restoreRows()[w.T.sel]], ['tennis', SC(w, 'RESTORE'), w.T.RI_CONTINUE])
  w.key('UP') // a press that would start a new match on SETUP
  w.wait(1500)
  t.eq('later: the stored match is not overwritten', [w.env.storage.tnLive?.m, w.env.storage.tnLive?.pn], [MID, 30])
  w.key('DOWN')
  w.key('DOWN')
  w.key('START') // delete
  w.wait(1500)
  w.open()
  t.eq('later: after delete, START opens SETUP', [w.top(), w.T.screen, w.env.storage.tnLive], ['tennis', SC(w, 'SETUP'), undefined])
})

// ---- 11. The UPDATE screen: START asks the phone again (its line says so); tennis is in the menu --
t.test('update screen', () => {
  const w = watch()
  w.wait(300)
  w.sim.s.onPhone({ data: { t: 'state', p: 0 } }) // an older phone
  t.eq('update: the watch shows UPDATE', w.sim.s.proto, w.sim.Proto.PHONE_OLD)
  w.sim.press('B_START')
  w.wait(500)
  t.eq('update: START does not open tennis', w.top(), undefined)
  t.ok('update: the idle menu offers Tennis', w.sim.Modal.rowsNow(w.sim.s, w.env.now).includes(w.sim.MenuModel.I_TENNIS))
})

// ---- 12. A summary that cannot be stored keeps its match in tnLive; a continued match is v + 1 --
t.test('storage full at save', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  for (const c of G.log.slice(0, 20)) { w.ep += 20; w.point(c) }
  w.wait(1500)
  w.env.full = ['tnPend']
  w.menu(4) // End match
  w.confirm()
  w.ep += 10
  w.key('START') // save
  w.wait(1500)
  t.eq('full: tnPend not written, the match stays in tnLive', [w.env.storage.tnPend, w.env.storage.tnLive?.m], [undefined, MID])
  // The app closes before the storage frees up: the next launch offers the match again.
  w.sim.s.stop()
  const w2 = watch({ storage: copy(w.env.storage), ep: w.ep + 600 })
  w2.wait(600)
  t.eq('full: after a restart the match is on RESTORE', [w2.top(), w2.T.screen, w2.T.mid], ['tennis', SC(w2, 'RESTORE'), MID])
  w.env.full = []
  const w3 = watch({ storage: copy(w.env.storage), ep: w.ep + 600 })
  w3.wait(600)
  w3.key('START') // continue: part 2
  for (const c of G.log.slice(20, 24)) { w3.ep += 20; w3.point(c) }
  w3.menu(4)
  w3.confirm()
  w3.key('START') // save
  w3.wait(1500)
  t.eq('full: freed: tnPend written, then tnLive cleared', [w3.env.storage.tnPend?.map((d) => [d.m, d.v, d.pn]), w3.env.storage.tnLive], [[[MID, 2, 24]], undefined])
})

// ---- 13. The log stops at 960 entries: the summary and the restore still take the match -------
t.test('log cap', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  // Ad scoring, the points alternating: deuce for ever, the match never ends.
  for (let i = 0; i < 1000; i++) w.T.score(i % 2, w.env.now)
  t.eq('cap: 960 entries kept, the rest refused', [w.T._n, w.T.st[w.sim.Tennis.S_TPM] + w.T.st[w.sim.Tennis.S_TPO]], [960, 960])
  w.T.sel = w.T.MI_SWAP
  w.T.screen = SC(w, 'MENU')
  w.T.choose(w.env.now)
  t.eq('cap: a server switch is refused too', [w.T._n, w.T.screen], [960, SC(w, 'PLAY')])
  w.ep += 600
  w.wait(1500)
  const w2 = watch({ storage: copy(w.env.storage), ep: w.ep + 60 })
  w2.wait(600)
  // A minute later: straight back into the match (D58).
  t.eq('cap: the stored match restores', [w2.T.screen, w2.T._n], [SC(w2, 'PLAY'), 960])
  w.menu(4)
  w.confirm()
  w.key('START') // save
  w.wait(1500)
  const s = w.sent('tennis').at(-1)
  t.eq('cap: the summary within the phone\'s limits', [s?.pn, s?.pl?.length <= 64], [960, true])
})

// ---- 14. kcal and heart rate cover every part; unknown ones are left out, never sent as 0 -------
t.test('kcal over parts', () => {
  const play = (killed) => {
    const w = watch().open()
    w.ep = A
    w.key('UP')
    for (const c of G.log.slice(0, 20)) { w.ep += 20; w.point(c) }
    w.wait(61000) // tnLive rewritten without a change (LIVE_KEEP_MS), with the samples so far
    if (!killed) w.sim.s.stop()
    return watch({ storage: copy(w.env.storage), ep: w.ep + 600 }).wait(600)
  }
  let w = play(false)
  w.key('START') // continue: part 2
  for (const c of G.log.slice(20, 24)) { w.ep += 20; w.point(c) }
  w.menu(4)
  w.confirm()
  w.key('START') // save
  w.wait(1500)
  let s = w.sent('tennis').at(-1)
  t.eq('parts: kcal of both parts', [s?.kc, s?.hm], [812 * 2, 178])
  t.ok('parts: the heart-rate average of the samples', s?.ha > 0 && s?.ha <= 178, `ha ${s?.ha}`)
  w = play(true) // a crash: part 1's kcal is unknown
  w.key('DOWN')
  w.key('START') // end and save, no part open
  w.wait(1500)
  s = w.sent('tennis').at(-1)
  t.eq('parts: unknown kcal left out, not 0', [s?.pn, 'kc' in (s ?? {})], [20, false])
  t.ok('parts: the heart rate of part 1 from tnLive', s?.ha > 0, `ha ${s?.ha}`)
})

// ---- 15. CONFIRM: a double START on "Delete match" does not delete -----------------------------
t.test('confirm guard', () => {
  const w = watch().open()
  w.ep = A
  w.key('UP')
  for (const c of G.log.slice(0, 6)) w.point(c)
  w.menu(5) // Delete match
  t.eq('guard: CONFIRM', [w.T.screen, w.T.confirm], [SC(w, 'CONFIRM'), w.T.CF_DELETE])
  w.key('START') // the second press of a double START, 250 ms on
  t.eq('guard: still CONFIRM, the match kept', [w.T.screen, w.T._n, w.env.fit[0]?.saved], [SC(w, 'CONFIRM'), 6, null])
  w.confirm()
  w.wait(1500)
  t.eq('guard: a deliberate START deletes', [w.top(), w.env.storage.tnLive], [undefined, undefined])
})

if (golden) console.log(`  · golden summary: ${golden.pn} points, points won ${golden.pw.join('-')}`)
t.done()
