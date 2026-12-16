#!/usr/bin/env node
// The watch's display record and its predictions (sync v4, docs/V3-CONTRACTS.md §15, D38): runs
// source/Cycle.mc (with Sync.mc's codes and Clock.mc) as JavaScript. Every guard boundary
// (3 s for done, 2 s for a start after a log, never in READY, every press while an undo waits),
// every prediction of the press table (manual pace with a v4 phone, and the auto-pace map),
// the degraded rest and DONE, replaying the pending presses on a newer phone state (at most once
// each, never on the wrong set), key, and a guard measured on the screen's clock being the gap
// of the two presses' phone times. tools/check.mjs runs this file too.
//
// Usage: node workout-app/garmin/tools/cycle.test.mjs   (exit code 1 on a failure)

import { loadModule, phases } from './mc-module.mjs'

const P = phases()
const Sync = loadModule('source/Sync.mc', 'Sync')
const Clock = loadModule('source/Clock.mc', 'Clock')
const Y = loadModule('source/Cycle.mc', 'Cycle', { Proto: P, Sync, Clock })
const { PH_IDLE, PH_READY, PH_WORKING, PH_REST, PH_DONE } = P
const { C_START, C_LOG, C_REPS, C_NREPS, C_SKIP, C_UNDO, C_PAUSE, C_RESUME, C_HOLD, C_AE, C_AS, C_FINISH } = Sync
const { X_NONE, X_LOGGED, X_STARTED, X_HOLD, X_COUNT } = Sync
const { G_OK, G_EARLY, G_BUSY } = Y

const failures = []
let checked = 0
// Records compare by their keys that have a value (a key set to null equals an absent one).
const norm = (d) => (d == null ? d : Object.fromEntries(Object.entries(d).filter(([, v]) => v != null).sort(([a], [b]) => (a < b ? -1 : 1))))
const show = (v) => JSON.stringify(typeof v === 'object' && v !== null && !Array.isArray(v) ? norm(v) : v)
const expect = (got, want, what) => {
  checked++
  const g = typeof want === 'object' && want !== null ? show(got) : got
  const w = typeof want === 'object' && want !== null ? show(want) : want
  if (g !== w) failures.push(`${what}: got ${show(got)}, want ${show(want)}`)
}
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}
const pick = (d, keys) => Object.fromEntries(keys.filter((k) => d[k] != null).map((k) => [k, d[k]]))
// Every key the phone's own state would show the same (nn, pr: the phone adds them later).
const SHOWN = ['ph', 'sk', 'ex', 'sn', 'sc', 'en', 'ec', 'w', 'r', 'nr', 'nx', 'gn', 'sd', 'st', 'mm', 'ps', 're', 'nd', 'k', 'd', 'pz', 'pu', 'rk']
const freeze = (o) => {
  if (o && typeof o === 'object') {
    Object.values(o).forEach(freeze)
    Object.freeze(o)
  }
  return o
}
let nextQ = 1
const entry = (c, sk, { v = 0, pt = -1, x = X_NONE, pl = 0 } = {}) => freeze([nextQ++, c, sk, v, pt, x, pl])
const apply = (d, e) => Y.apply(d, e)

ok(Y.KEYS.length === 26 && new Set(Y.KEYS).size === 26, 'the record has the 25 keys of the design and mv (D71)')
for (const k of ['ph', 'sk', 'ex', 'sn', 'sc', 'en', 'ec', 'w', 'r', 'nr', 'nx', 'gn', 'sd', 'st', 'mm', 'ps', 're', 'nd', 'k', 'd', 'pr', 'nn', 'pz', 'pu', 'rk']) {
  ok(Y.KEYS.includes(k), `KEYS has ${k}`)
}
expect([G_OK, G_EARLY, G_BUSY].length, new Set([G_OK, G_EARLY, G_BUSY]).size, 'guard codes are distinct')
expect(Y.DONE_GUARD_MS, 3_000, 'done: 3 s (the phone\'s SET_GUARD_MS)')
expect(Y.START_GUARD_MS, 2_000, 'start after a log: 2 s (START_GUARD_MS, LOG_GUARD_MS)')

// ---- the plan: Bench (warm-up w1, b1-b3), then Row (r1, r2, the last set); 120 s rests ------
// Session ms = epoch - T0. w1 was logged at 30 000; the cursor is b1 (sk 1).
const NN = (sk, sn, extra = {}) => ({ sk, ex: 'Bench', sn, sc: 4, en: 1, w: '80 kg', nr: 8, nx: 'Bench · 80 kg × 8', rl: 120, ...extra })
const NN_ROW1 = { sk: 100, ex: 'Row', sn: 1, sc: 2, en: 2, w: '60 kg', nr: 10, nx: 'Row · 60 kg × 10', mm: 'Bench 3', rl: 120 }
const NN_DONE = { ph: PH_DONE }
const plan = { ec: 2, st: 6 }
const READY_W1 = freeze({ ph: PH_READY, sk: 0, ex: 'Bench', sn: 1, sc: 4, en: 1, w: '40 kg', r: 10, sd: 0, ps: 0, k: 0, rk: 1, ...plan, nn: NN(1, 2) })
const REST_B1 = freeze({ ph: PH_REST, sk: 1, ex: 'Bench', sn: 2, sc: 4, en: 1, w: '80 kg', r: 10, nr: 8, nx: 'Bench · 80 kg × 8',
  gn: 1, sd: 1, ps: 30_000, re: 150_000, k: 0, rk: 1, ...plan, nn: NN(2, 3) })
const WORKING_B1 = freeze({ ph: PH_WORKING, sk: 1, ex: 'Bench', sn: 2, sc: 4, en: 1, w: '80 kg', r: 8, sd: 1, ps: 60_000, k: 0, rk: 1, ...plan, nn: NN(2, 3) })
// The phone's REST after b1 is logged at 64 000 (what NN(2, 3) previews).
const REST_B2 = freeze({ ph: PH_REST, sk: 2, ex: 'Bench', sn: 3, sc: 4, en: 1, w: '80 kg', r: 8, nr: 8, nx: 'Bench · 80 kg × 8',
  gn: 2, sd: 2, ps: 64_000, re: 184_000, k: 0, rk: 1, ...plan, nn: NN(3, 4, { nx: 'Row · 60 kg × 10', mm: 'Bench 3' }) })
const WORKING_B3 = freeze({ ph: PH_WORKING, sk: 3, ex: 'Bench', sn: 4, sc: 4, en: 1, w: '80 kg', r: 8, sd: 3, ps: 300_000, k: 0, rk: 1, ...plan, nn: NN_ROW1 })
const WORKING_R2 = freeze({ ph: PH_WORKING, sk: 101, ex: 'Row', sn: 2, sc: 2, en: 2, w: '60 kg', r: 10, sd: 5, ps: 900_000, k: 0, rk: 1, ...plan, nn: NN_DONE })

// ---- guards -----------------------------------------------------------------------------------
// WC3: done at 62 999 (2.999 s into a set started at 60 000) nopes; at 63 000 it goes.
expect(Y.guard(WORKING_B1, C_LOG, 62_999, false), G_EARLY, 'done 2 999 ms into the set: early')
expect(Y.guard(WORKING_B1, C_LOG, 63_000, false), G_OK, 'done 3 000 ms into the set: ok')
expect(Y.guard(WORKING_B1, C_LOG, 59_000, false), G_EARLY, 'done before the set start (clock slack): early')
// WC4: a start 1 999 ms after the log on screen nopes; 2 000 ms goes.
expect(Y.guard(REST_B1, C_START, 31_999, false), G_EARLY, 'start 1 999 ms after the log: early')
expect(Y.guard(REST_B1, C_START, 32_000, false), G_OK, 'start 2 000 ms after the log: ok')
expect(Y.guard(REST_B1, C_LOG, 31_999, false), G_EARLY, '"already done" 1 999 ms after the log: early')
expect(Y.guard(REST_B1, C_LOG, 32_000, false), G_OK, '"already done" 2 000 ms after the log: ok')
// GO (the rest's count at 0) is REST as well: the same 2 s.
const GO_B1 = freeze({ ...REST_B1, re: 30_500 })
expect(Y.guard(GO_B1, C_START, 31_000, false), G_EARLY, 'GO 1 s after the log (a rest under 2 s): early')
// READY is never refused.
expect(Y.guard(READY_W1, C_START, 0, false), G_OK, 'start in READY at its very start: ok')
expect(Y.guard(READY_W1, C_LOG, 1, false), G_OK, '"already done" in READY: ok')
// Edits are never early.
for (const c of [C_REPS, C_NREPS, C_SKIP, C_UNDO]) expect(Y.guard(REST_B1, c, 30_001, false), G_OK, `code ${c} 1 ms after the log: ok`)
expect(Y.guard(WORKING_B1, C_UNDO, 60_001, false), G_OK, 'Cancel set at once: ok')
// No phase start known: nothing to measure.
expect(Y.guard(freeze({ ...WORKING_B1, ps: null }), C_LOG, 60_001, false), G_OK, 'no ps: ok')
// An undo waiting for the phone: every press but the auto edges.
for (const c of [C_START, C_LOG, C_REPS, C_NREPS, C_SKIP, C_UNDO, C_PAUSE, C_RESUME, C_HOLD, C_FINISH]) {
  expect(Y.guard(REST_B1, c, 200_000, true), G_BUSY, `code ${c} while an undo waits: busy`)
}
expect(Y.guard(READY_W1, C_START, 0, true), G_BUSY, 'even READY while an undo waits')
expect(Y.guard(REST_B1, C_AS, 200_000, true), G_OK, 'an auto edge is not a press')
expect(Y.guard(WORKING_B1, C_AE, 200_000, true), G_OK, 'an auto edge is not a press')

// WC5: START twice, 300 ms apart, in REST: the first starts, the second would be a done 300 ms in.
{
  const d = apply(REST_B1, entry(C_START, 1, { pt: 60_000 }))
  expect(Y.guard(d, C_LOG, 60_300, false), G_EARLY, 'a second START 300 ms after a start: early')
}

// A guard measured on the screen (Clock.phoneNow) is the gap between the two presses' pt, even
// while the screen's offset slews.
{
  const c = Clock.make()
  Clock.onState(c, 60_000, 5_000_000, false, 0, 0)
  Clock.slew(c, 5_000_000)
  const pt1 = Clock.pressTime(c, 5_000_000)
  const d = apply(REST_B1, entry(C_START, 1, { pt: pt1 }))
  c[Clock.L] += 1_000 // an echo moves the estimate: the screen slews 100 ms a second
  for (let now = 5_000_250; now <= 5_003_000; now += 250) Clock.slew(c, now)
  for (const at of [5_002_600, 5_002_700, 5_002_800]) {
    const pn = Clock.phoneNow(c, at)
    const pt2 = Clock.pressTime(c, at)
    expect(pn, pt2, 'the screen and the press read the same phone time')
    expect(Y.guard(d, C_LOG, pn, false) === G_EARLY, pt2 - pt1 < 3_000, `guard on screen = phone gap (${pt2 - pt1} ms)`)
  }
}

// ---- the press table: manual pace with a v4 phone (press-table.md §1, §2) ---------------------
// READY: START (and LAP, a tap) starts set N at once, timer from 0, the target reps.
{
  const d = apply(READY_W1, entry(C_START, 0, { pt: 5_000 }))
  expect(pick(d, SHOWN), { ph: PH_WORKING, sk: 0, ex: 'Bench', sn: 1, sc: 4, en: 1, w: '40 kg', r: 10, sd: 0, ps: 5_000, k: 0, rk: 1, ...plan },
    'READY START: WORKING set 1 from the press, READY\'s target')
  expect(d.nn, READY_W1.nn, 'the preview of its done stays')
  expect(Clock.elapsedS(d.ps, 5_000), 0, 'elapsed 0:00 at the press')
}
// READY UP / DOWN: the next set's reps (READY's own target).
{
  const up = apply(READY_W1, entry(C_NREPS, 0, { v: 11, pt: 1_000 }))
  expect(up.r, 11, 'READY UP: target reps 11')
  const down = apply(READY_W1, entry(C_NREPS, 0, { v: 9, pt: 1_000 }))
  expect(down.r, 9, 'READY DOWN: target reps 9')
  expect(apply(up, entry(C_START, 0, { pt: 2_000 })).r, 11, 'a start after the edit shows the edited target')
  ok(apply(READY_W1, entry(C_NREPS, 1, { v: 11 })) === READY_W1, 'nreps of another set: unchanged')
}
// READY menu "already done": the REST after it at once.
{
  const d = apply(READY_W1, entry(C_LOG, 0, { pt: 20_000 }))
  expect(pick(d, SHOWN), { ph: PH_REST, sk: 1, ex: 'Bench', sn: 2, sc: 4, en: 1, w: '80 kg', r: 10, nr: 8, nx: 'Bench · 80 kg × 8', gn: 1, sd: 1,
    ps: 20_000, re: 140_000, k: 0, rk: 1, ...plan }, 'READY "already done": REST before b1 from the log')
}
// WC1 REST START: set b1 at once.
{
  const d = apply(REST_B1, entry(C_START, 1, { pt: 60_000 }))
  expect(pick(d, SHOWN), pick(WORKING_B1, SHOWN), 'REST START (WC1): the phone\'s WORKING b1, ps 60 000')
  for (const k of ['re', 'nx', 'gn', 'pr', 'nr', 'nd']) ok(d[k] == null, `start clears ${k}`)
  expect(d.nn, REST_B1.nn, 'start keeps the preview of the done')
  expect(Clock.leftMs(150_000, 60_000) > 0, true, '(the countdown was still running)')
  // Without GO reps (nr) the reps on screen stay until the phone's WORKING comes (design §6.4,
  // `r = nr ?? r`, as the shared fixture's model): a guess, and the phone's state corrects it.
  const noGo = freeze({ ...REST_B1, nr: null })
  expect(apply(noGo, entry(C_START, 1, { pt: 60_000 })).r, REST_B1.r, 'a start from a rest without GO reps keeps the reps on screen')
  expect(apply(noGo, entry(C_LOG, 1, { pt: 40_000 })).r, REST_B1.r, '"already done" from it logs them')
  expect(apply(freeze({ ...REST_B1, mm: 'Bench 3' }), entry(C_START, 1, { pt: 60_000 })).mm, 'Bench 3',
    'the memo stays while the set runs (the phone keeps it on its WORKING, WC21)')
}
// REST UP / DOWN: the logged set's reps.
{
  const up = apply(REST_B1, entry(C_REPS, 1, { v: 11, pt: 40_000 }))
  expect(up.r, 11, 'REST UP (WC14): logged reps 11')
  expect(Y.key(up), Y.key(REST_B1), 'a reps edit keeps the key')
  expect(apply(REST_B1, entry(C_REPS, 1, { v: 9, pt: 40_000 })).r, 9, 'REST DOWN: logged reps 9')
  ok(apply(REST_B1, entry(C_REPS, 2, { v: 11 })) === REST_B1, 'reps of another set: unchanged')
  const undone = freeze({ ...REST_B1, gn: null, r: 0 })
  ok(apply(undone, entry(C_REPS, 1, { v: 11 })) === undone, 'reps with nothing logged (undone): unchanged')
  ok(apply(WORKING_B1, entry(C_REPS, 1, { v: 11 })) === WORKING_B1, 'reps in WORKING: unchanged')
}
// REST menu: Undo (not predicted), "already done", End rest.
{
  ok(apply(REST_B1, entry(C_UNDO, 1, { x: X_LOGGED, pt: 40_000 })) === REST_B1, 'REST Undo: the display waits for the phone')
  ok(Y.valid(REST_B1, C_UNDO, 1, X_LOGGED), 'REST Undo is valid while a set is logged')
  ok(!Y.valid(freeze({ ...REST_B1, gn: null }), C_UNDO, 1, X_LOGGED), 'REST Undo with nothing logged: stale')
  // WC15: "already done" at 40 000 is start + done at the same time.
  const d = apply(REST_B1, entry(C_LOG, 1, { pt: 40_000 }))
  expect(pick(d, SHOWN), { ...pick(REST_B2, SHOWN), ps: 40_000, re: 160_000, nn: undefined },
    'REST "already done" (WC15): REST b2 from the log at 40 000')
  // End rest: GO at once, same key.
  const go = apply(REST_B1, entry(C_SKIP, 1, { pt: 45_000 }))
  expect(go.re, 45_000, 'End rest: the countdown ends at the press')
  ok(Clock.leftMs(go.re, 45_000) <= 0, '... so GO shows at once')
  expect(Y.key(go), Y.key(REST_B1), 'End rest keeps the key')
  ok(apply(REST_B1, entry(C_SKIP, 2, { pt: 45_000 })) === REST_B1, 'End rest of another set: unchanged')
  // The phone ends a countdown that still runs, nothing else (WorkoutMirror.endRest and
  // machine.ts endRest: restEndsAt <= at → nothing). The menu offers End rest in GO as well, and
  // the overtime count must not restart at the press and jump back on confirmation.
  ok(apply(GO_B1, entry(C_SKIP, 1, { pt: 45_000 })) === GO_B1, 'End rest in overtime: unchanged, the phone keeps its end')
  ok(apply(REST_B1, entry(C_SKIP, 1, { pt: 150_000 })) === REST_B1, 'End rest at the countdown\'s very end: unchanged')
  expect(apply(REST_B1, entry(C_SKIP, 1, { pt: 149_999 })).re, 149_999, 'End rest 1 ms before its end: ends now')
  const open = freeze({ ...REST_B1, re: null })
  ok(apply(open, entry(C_SKIP, 1, { pt: 45_000 })) === open, 'End rest of a rest without an end: unchanged')
  ok(apply(go, entry(C_SKIP, 1, { pt: 46_000 })) === go, 'a second End rest: unchanged')
}
// GO: START starts; UP / DOWN change the GO target (nr).
{
  const up = apply(GO_B1, entry(C_NREPS, 1, { v: 9, pt: 40_000 }))
  expect([up.nr, up.r], [9, 10], 'GO UP: the GO target 9, the logged reps unchanged')
  expect(apply(GO_B1, entry(C_NREPS, 1, { v: 7, pt: 40_000 })).nr, 7, 'GO DOWN: 7')
  const d = apply(up, entry(C_START, 1, { pt: 41_000 }))
  expect([d.ph, d.r, d.ps], [PH_WORKING, 9, 41_000], 'GO START: WORKING with the edited target')
  // The phone's SET_NEXT applies in every phase of the cursor set (setNext and machine.ts: done
  // or another set → nothing; working → the pending reps). A GO edit still pending when the card
  // started the set is replayed on the card's WORKING as the set's reps, as the phone applies it.
  const w = apply(WORKING_B1, entry(C_NREPS, 1, { v: 9, pt: 61_000 }))
  expect([w.ph, w.r, w.nr], [PH_WORKING, 9, undefined], 'nreps on the running set: its reps')
  ok(Y.valid(WORKING_B1, C_NREPS, 1, X_NONE), 'nreps is valid in WORKING')
  ok(apply(WORKING_B1, entry(C_NREPS, 2, { v: 9 })) === WORKING_B1, 'nreps of another set in WORKING: unchanged')
  const card = Y.replay(WORKING_B1, [entry(C_NREPS, 1, { v: 9, pt: 59_000 }), entry(C_START, 1, { pt: 59_500 })])
  expect([card.ph, card.r, card.ps], [PH_WORKING, 9, 60_000], 'GO edit and start replayed on the card\'s WORKING: the edit holds, the start is a no-op')
  ok(apply(freeze({ ph: PH_DONE, sd: 6 }), entry(C_NREPS, 101, { v: 9 })).r == null, 'nreps in DONE (no set): unchanged')
}
// WC2 WORKING START (done, 3.5 s in): REST b2 from the preview, counting down from the press.
{
  const d = apply(WORKING_B1, entry(C_LOG, 1, { pt: 63_500 }))
  expect(pick(d, SHOWN), { ...pick(REST_B2, SHOWN), ps: 63_500, re: 183_500 }, 'WORKING done (WC2): REST b2, gn = sn(b1), re = ps + 120 s, sd + 1')
  ok(d.nn == null, 'the preview is used up: the next done would be degraded')
  ok(d.pr == null, 'no PR badge predicted')
  expect(Clock.ceilS(Clock.leftMs(d.re, 63_500)), 120, 'the countdown starts at the rest\'s seconds')
  ok(apply(WORKING_B1, entry(C_LOG, 2, { pt: 63_500 })) === WORKING_B1, 'done of another set: unchanged')
  ok(apply(WORKING_B1, entry(C_START, 1, { pt: 63_500 })) === WORKING_B1, 'a start in WORKING: unchanged')
  // The last set of an exercise: the next exercise's first set, with its memo.
  const r = apply(WORKING_B3, entry(C_LOG, 3, { pt: 340_000 }))
  expect(pick(r, ['ph', 'sk', 'ex', 'sn', 'sc', 'en', 'w', 'nr', 'mm', 'gn', 'sd', 'ps', 're']), { ph: PH_REST, sk: 100, ex: 'Row', sn: 1, sc: 2, en: 2,
    w: '60 kg', nr: 10, mm: 'Bench 3', gn: 4, sd: 4, ps: 340_000, re: 460_000 }, 'done on the last Bench set: REST before Row 1')
}
// D71: a counted set's done carries the count (v > 0): the rest shows it as the reps logged; the
// movement class rides with the set (mv), into the rest from the preview, and on through a start.
{
  const w = freeze({ ...WORKING_B1, mv: 1, nn: NN(2, 3, { mv: 1 }) })
  const d = apply(w, entry(C_LOG, 1, { v: 7, pt: 63_500 }))
  expect([d.ph, d.r, d.gn, d.mv], [PH_REST, 7, 2, 1], 'done with a count of 7: REST, the reps logged 7, mv of the next set')
  expect(apply(w, entry(C_LOG, 1, { pt: 63_500 })).r, 8, 'done without a count: the target is logged')
  expect(apply(WORKING_B1, entry(C_LOG, 1, { pt: 63_500 })).mv, undefined, 'a next set not counted: no mv')
  const s = apply(d, entry(C_START, 2, { pt: 200_000 }))
  expect([s.ph, s.sk, s.mv], [PH_WORKING, 2, 1], 'a start from that rest: the set runs with its mv')
  const t = freeze({ ...WORKING_B1, k: 1, d: 30, r: 0 })
  expect(apply(t, entry(C_LOG, 1, { v: 7, pt: 63_500 })).r, 0, 'a timed set never takes a count')
  const g = apply(READY_W1, entry(C_LOG, 0, { v: 9, pt: 20_000 }))
  expect(g.r, 9, '"already done" with a value: the value (the watch sends none there)')
}
// WC7: the last set: DONE at once; START then confirms the end, nothing predicted.
{
  const d = apply(WORKING_R2, entry(C_LOG, 101, { pt: 950_000 }))
  expect(norm(d), { ph: PH_DONE, sd: 6, rk: 1, ...plan }, 'done on the last set (WC7): DONE, sets done + 1')
  ok(apply(d, entry(C_START, 101, { pt: 951_000 })) === d, 'START on DONE: unchanged')
  ok(apply(d, entry(C_LOG, 101, { pt: 951_000 })) === d, 'a second done on DONE: unchanged')
  ok(Y.guard(d, C_START, 950_001, false) === G_OK, 'DONE has no guard (START confirms the end)')
}
// WORKING menu: Cancel set (not predicted).
{
  ok(apply(WORKING_B1, entry(C_UNDO, 1, { x: X_STARTED, pt: 61_000 })) === WORKING_B1, 'Cancel set: the display waits for the phone')
  ok(Y.valid(WORKING_B1, C_UNDO, 1, X_STARTED), 'Cancel set is valid in WORKING')
  ok(!Y.valid(REST_B1, C_UNDO, 1, X_STARTED), 'Cancel set in REST: stale')
  ok(!Y.valid(WORKING_B1, C_UNDO, 2, X_STARTED), 'Cancel set of another set: stale')
}
// WC21: superset, 0 s rest: GO at once; a start 1 999 ms later nopes, 2 000 ms goes.
{
  const w = freeze({ ...WORKING_B1, nn: NN(2, 3, { rl: 0 }) })
  const d = apply(w, entry(C_LOG, 1, { pt: 70_000 }))
  expect([d.ph, d.ps, d.re], [PH_REST, 70_000, 70_000], 'a 0 s rest: re = ps')
  ok(Clock.leftMs(d.re, 70_000) <= 0, '... GO at once')
  expect(Y.guard(d, C_START, 71_999, false), G_EARLY, 'start 1 999 ms after the done: early')
  expect(Y.guard(d, C_START, 72_000, false), G_OK, 'start 2 000 ms after the done: ok')
  // A preview without rl (no rest timer): GO as well.
  const n = apply(freeze({ ...WORKING_B1, nn: NN(2, 3, { rl: null }) }), entry(C_LOG, 1, { pt: 70_000 }))
  expect(n.re, 70_000, 'no rl: GO at once')
}
// WC22: a timed set: start from REST takes its seconds.
{
  const rest = freeze({ ...REST_B1, nd: 45 })
  const d = apply(rest, entry(C_START, 1, { pt: 60_000 }))
  expect([d.k, d.d, d.nd], [1, 45, undefined], 'a timed cursor set: k 1, d = nd')
  // The logged set was timed (k / d of the rest describe it), the next is not.
  const loggedTimed = freeze({ ...REST_B1, k: 1, d: 40 })
  const e = apply(loggedTimed, entry(C_START, 1, { pt: 60_000 }))
  expect([e.k, e.d], [0, undefined], 'the logged set\'s seconds do not carry over')
  // READY keeps its own k / d (no nd: auto pace, an older phone).
  const ready = freeze({ ...READY_W1, k: 1, d: 30 })
  const f = apply(ready, entry(C_START, 0, { pt: 1_000 }))
  expect([f.k, f.d], [1, 30], 'READY\'s own timed target')
  // A timed set done: the rest after it shows the seconds held (the phone logs
  // round((at - phaseStartedAt) / 1000): WorkoutMirror.finishLogged, machine.ts logValues), not
  // the target.
  const timedWork = freeze({ ...WORKING_B1, k: 1, d: 45 })
  const g = apply(timedWork, entry(C_LOG, 1, { pt: 106_000 }))
  expect([g.k, g.d], [1, 46], 'a timed set done 46 s in: 46 s held in the rest')
  expect(apply(timedWork, entry(C_LOG, 1, { pt: 105_499 })).d, 45, 'held 45.499 s: 45')
  expect(apply(timedWork, entry(C_LOG, 1, { pt: 105_500 })).d, 46, 'held 45.5 s: 46 (half up, as Math.round)')
  expect(apply(timedWork, entry(C_LOG, 1, { pt: 63_000 })).d, 3, 'held 3 s: 3, below the target')
  expect(apply(timedWork, entry(C_LOG, 1, { pt: -1 })).d, 45, 'no phone time: the target stays the best guess')
  // "Set N already done" on a timed set: the phone's LOG starts its hold and logs nothing
  // (logSet: "a timed set in ready / rest → TAP's start"; machine.ts log() row 5).
  const timedRest = freeze({ ...REST_B1, nd: 45 })
  const s = apply(timedRest, entry(C_LOG, 1, { pt: 40_000 }))
  expect(pick(s, ['ph', 'sk', 'sn', 'sd', 'ps', 'k', 'd', 'gn', 're']), { ph: PH_WORKING, sk: 1, sn: 2, sd: 1, ps: 40_000, k: 1, d: 45 },
    'REST "already done" on a timed set: its hold starts, nothing logged')
  ok(s.nn != null, '... and its done still has the preview')
  const sr = apply(ready, entry(C_LOG, 0, { pt: 1_000 }))
  expect(pick(sr, ['ph', 'sk', 'sd', 'ps', 'k', 'd']), { ph: PH_WORKING, sk: 0, sd: 0, ps: 1_000, k: 1, d: 30 },
    'READY "already done" on a timed set: its hold starts, nothing logged')
  const twice = Y.replay(timedRest, [entry(C_LOG, 1, { pt: 40_000 }), entry(C_LOG, 1, { pt: 86_000 })])
  expect([twice.ph, twice.sk, twice.sd, twice.d], [PH_REST, 2, 2, 46], 'a second LOG (the done) then ends the hold, 46 s held')
  // The next set timed: the preview's nd.
  const h = apply(freeze({ ...WORKING_B1, nn: NN(2, 3, { nd: 60 }) }), entry(C_LOG, 1, { pt: 64_000 }))
  expect(h.nd, 60, 'the next set timed: nd from the preview')
  expect(apply(h, entry(C_START, 2, { pt: 190_000 })).d, 60, 'and its start takes it')
}
// IDLE (no workout): nothing.
{
  const idle = freeze({ ph: PH_IDLE })
  for (const c of [C_START, C_LOG, C_REPS, C_NREPS, C_SKIP, C_UNDO, C_PAUSE, C_RESUME, C_HOLD, C_FINISH, C_AE, C_AS]) {
    ok(apply(idle, entry(c, -1, { pt: 1 })) === idle, `IDLE: code ${c} changes nothing`)
  }
}

// ---- offline beyond one cycle: the degraded rest -----------------------------------------------
{
  // b1 done (preview) -> REST b2 with no preview -> start b2 -> done: degraded.
  const rest2 = apply(WORKING_B1, entry(C_LOG, 1, { pt: 64_000 }))
  const work2 = apply(rest2, entry(C_START, 2, { pt: 184_000 }))
  expect([work2.ph, work2.sk, work2.r], [PH_WORKING, 2, 8], 'the second cycle still starts the right set')
  const deg = apply(work2, entry(C_LOG, 2, { pt: 220_000 }))
  expect(norm(deg), norm({ ph: PH_REST, sk: -1, gn: 3, r: 8, sd: 3, ps: 220_000, rk: 0, k: 0, ...plan }),
    'done without a preview: a degraded REST (sk -1, rk 0, no next set, no end)')
  ok(deg.re == null && deg.ex == null && deg.sn == null, 'the rest\'s end and the next set are unknown')
  // The next start and done go out for "the cursor".
  ok(apply(deg, entry(C_START, 3, { pt: 300_000 })) === deg, 'a start bound to a set does not apply to a degraded rest')
  const work3 = apply(deg, entry(C_START, -1, { pt: 300_000 }))
  expect(pick(work3, ['ph', 'sk', 'r', 'ps', 'rk']), { ph: PH_WORKING, sk: -1, r: 8, ps: 300_000, rk: 0 },
    'start -1: WORKING on "the cursor", the last reps as the guess, the set still unknown (rk 0)')
  expect(Y.guard(work3, C_LOG, 302_999, false), G_EARLY, 'the done guard still holds')
  const deg2 = apply(work3, entry(C_LOG, -1, { pt: 340_000 }))
  expect(pick(deg2, ['ph', 'sk', 'sd', 'ps', 'rk']), { ph: PH_REST, sk: -1, sd: 4, ps: 340_000, rk: 0 }, 'done -1: degraded again, sets done + 1')
  // What the phone would refuse is not predicted either.
  ok(apply(deg, entry(C_LOG, -1, { pt: 300_000 })) === deg, '"already done" -1 in a rest: not applied (the phone logs -1 in WORKING only)')
  ok(apply(deg, entry(C_REPS, -1, { v: 9 })) === deg, 'reps -1: not applied (the phone needs the set)')
  ok(apply(deg, entry(C_SKIP, -1, { pt: 300_000 })) === deg, 'End rest -1: not applied')
  ok(apply(deg, entry(C_UNDO, -1, { x: X_LOGGED })) === deg, 'Undo -1: not valid')
  ok(!Y.valid(deg, C_LOG, -1, X_NONE), '"already done" is stale in a degraded rest')
  // A degraded start from READY (sk -1) is applied too (the phone starts the cursor).
  expect(apply(READY_W1, entry(C_START, -1, { pt: 1_000 })).ph, PH_WORKING, 'start -1 in READY applies')
  ok(apply(READY_W1, entry(C_LOG, -1, { pt: 1_000 })) === READY_W1, 'log -1 in READY: not applied (WC20)')
}

// ---- the clock unknown (pt -1): no times are invented -----------------------------------------
{
  const d = apply(REST_B1, entry(C_START, 1, { pt: -1 }))
  expect([d.ph, d.ps], [PH_WORKING, undefined], 'start without a phone time: WORKING, no ps')
  const r = apply(WORKING_B1, entry(C_LOG, 1, { pt: -1 }))
  expect([r.ph, r.sk, r.ps, r.re, r.rk], [PH_REST, 2, undefined, undefined, 0], 'done without a phone time: the rest end unknown')
  expect(apply(REST_B1, entry(C_SKIP, 1, { pt: -1 })).re, REST_B1.ps, 'End rest without a phone time: over at once')
}

// ---- the auto-pace map (press-table.md §4): unchanged buttons, predictions where safe ----------
{
  const AUTO_READY = freeze({ ph: PH_READY, sk: 0, ex: 'Hamstrings', sn: 1, sc: 1, en: 1, ec: 6, r: 0, sd: 0, st: 6, ps: 0, k: 1, d: 60, rk: 1, pz: 0 })
  const AUTO_HOLD = freeze({ ph: PH_WORKING, sk: 0, ex: 'Hamstrings', sn: 1, sc: 1, en: 1, ec: 6, r: 0, sd: 0, st: 6, ps: 10_000, k: 1, d: 60, rk: 1, pz: 0 })
  const AUTO_COUNT = freeze({ ph: PH_REST, sk: 1, ex: 'Quads', sn: 1, sc: 1, en: 2, ec: 6, r: 0, sd: 1, st: 6, ps: 70_000, re: 75_000, nd: 45, k: 1, d: 60, rk: 1, pz: 0 })
  // READY: START starts the first hold, DOWN too (skip the countdown).
  const h = apply(AUTO_READY, entry(C_START, 0, { pt: 2_000 }))
  expect(pick(h, ['ph', 'sk', 'ps', 'k', 'd']), { ph: PH_WORKING, sk: 0, ps: 2_000, k: 1, d: 60 }, 'auto READY START: the hold from the press, its target')
  // LAP: undo, not predicted.
  ok(apply(AUTO_HOLD, entry(C_UNDO, 0, { pt: 12_000 })) === AUTO_HOLD, 'auto LAP (undo): waits for the phone')
  // WORKING: START pauses, START again resumes and moves the hold by the pause.
  const paused = apply(AUTO_HOLD, entry(C_PAUSE, 0, { pt: 20_000 }))
  expect([paused.pz, paused.pu, paused.ps], [1, 20_000, 10_000], 'auto hold START: paused at the press')
  ok(apply(paused, entry(C_PAUSE, 0, { pt: 21_000 })) === paused, 'a second pause: unchanged')
  const resumed = apply(paused, entry(C_RESUME, 0, { pt: 26_000 }))
  expect([resumed.pz, resumed.pu, resumed.ps], [0, undefined, 16_000], 'resume: the hold\'s start moves by the 6 s paused')
  ok(apply(AUTO_HOLD, entry(C_RESUME, 0, { pt: 26_000 })) === AUTO_HOLD, 'resume when not paused: unchanged')
  // WORKING UP: +10 s on the hold.
  const longer = apply(AUTO_HOLD, entry(C_HOLD, 0, { v: 70, x: X_HOLD, pt: 30_000 }))
  expect([longer.k, longer.d, longer.ps], [1, 70, 10_000], 'auto hold UP: the target 70 s')
  ok(apply(AUTO_HOLD, entry(C_HOLD, 0, { v: 70, x: X_COUNT, pt: 30_000 })) === AUTO_HOLD, 'a countdown +10 s does not land on the hold')
  // WORKING DOWN: finish (skip the hold), not predicted.
  ok(apply(AUTO_HOLD, entry(C_FINISH, 0, { pt: 30_000 })) === AUTO_HOLD, 'auto hold DOWN (finish): waits for the phone')
  ok(apply(AUTO_HOLD, entry(C_AE, 0, { pt: 70_000 })) === AUTO_HOLD, 'the hold\'s end edge: not predicted')
  // REST (countdown): START pauses / resumes, UP +10 s, DOWN starts the next hold.
  const cp = apply(AUTO_COUNT, entry(C_PAUSE, 1, { pt: 72_000 }))
  const cr = apply(cp, entry(C_RESUME, 1, { pt: 80_000 }))
  expect([cr.ps, cr.re, cr.pz], [78_000, 83_000, 0], 'countdown resume: its start and end move by the 8 s paused')
  const cu = apply(AUTO_COUNT, entry(C_HOLD, 1, { v: 15, x: X_COUNT, pt: 71_000 }))
  expect(cu.re, 85_000, 'countdown UP: 15 s from its start')
  ok(apply(AUTO_COUNT, entry(C_HOLD, 1, { v: 15, x: X_HOLD, pt: 71_000 })) === AUTO_COUNT, 'a hold +10 s does not land on the countdown')
  const next = apply(AUTO_COUNT, entry(C_START, 1, { pt: 71_000 }))
  expect(pick(next, ['ph', 'sk', 'ps', 'k', 'd', 're', 'nd']), { ph: PH_WORKING, sk: 1, ps: 71_000, k: 1, d: 45 }, 'countdown DOWN: the next hold, its seconds')
  // DOWN in a paused countdown: the phone's start ends the pause (start(): pausedAt = null), so
  // the hold runs; a paused prediction would also turn the next START into a resume the phone
  // ignores instead of the pause meant.
  const run = apply(cp, entry(C_START, 1, { pt: 74_000 }))
  expect([run.ph, run.ps, run.pz == 1, run.pu], [PH_WORKING, 74_000, false, undefined], 'countdown DOWN while paused: the hold runs, not paused')
  ok(Y.valid(run, C_PAUSE, 1, X_NONE) && !Y.valid(run, C_RESUME, 1, X_NONE), '... so START then pauses it')
  ok(apply(AUTO_COUNT, entry(C_AS, 1, { pt: 75_000 })) === AUTO_COUNT, 'the countdown\'s end edge: not predicted')
  // Pause is bound to the set and the phase.
  ok(apply(AUTO_READY, entry(C_PAUSE, 0, { pt: 1_000 })) === AUTO_READY, 'pause in READY: unchanged')
  ok(apply(AUTO_HOLD, entry(C_PAUSE, 5, { pt: 1_000 })) === AUTO_HOLD, 'pause of another set: unchanged')
}

// ---- apply never changes its input; copy -----------------------------------------------------
{
  // Every fixture is frozen: a write to one would have thrown above. copy is a new record.
  const c = Y.copy(REST_B1)
  ok(c !== REST_B1, 'copy is a new record')
  expect(norm(c), norm(REST_B1), 'copy has the same keys')
  const extra = freeze({ ...REST_B1, zz: 1 })
  ok(Y.copy(extra).zz === undefined, 'copy takes the record\'s keys only')
}

// ---- replay -------------------------------------------------------------------------------------
{
  const p = [entry(C_START, 1, { pt: 60_000 }), entry(C_LOG, 1, { pt: 64_000 })]
  ok(Y.replay(REST_B1, []) === REST_B1, 'nothing pending: the phone\'s state as is')
  const once = Y.replay(REST_B1, p)
  expect(pick(once, SHOWN), pick(REST_B2, SHOWN), 'start and done replayed on the state before them: REST b2')
  expect(norm(Y.replay(once, p)), norm(once), 'replaying the list again changes nothing')
  // WC11: a state with aq 0 arrives after the press: the prediction stays on screen.
  expect(pick(Y.replay(REST_B1, [p[0]]), SHOWN), pick(WORKING_B1, SHOWN), 'WC11: the start stays predicted on an older state')
  // The phone applied the start (aq 1): the done is replayed on its WORKING.
  expect(pick(Y.replay(WORKING_B1, [p[1]]), SHOWN), pick(REST_B2, SHOWN), 'the done on the phone\'s WORKING')
  // A state that already shows both (aq not yet 2): each condition fails, nothing twice.
  ok(Y.replay(REST_B2, p) === REST_B2, 'a state that already shows the presses: unchanged')
  ok(Y.replay(WORKING_B1, p).sd === 2, 'the done counted once on a state that shows the start')
  // Reps edits and the cycle in one list, in order.
  const q = [entry(C_REPS, 1, { v: 12, pt: 40_000 }), entry(C_START, 1, { pt: 60_000 }), entry(C_LOG, 1, { pt: 64_000 }), entry(C_REPS, 2, { v: 7, pt: 70_000 })]
  const r = Y.replay(REST_B1, q)
  expect([r.ph, r.sk, r.r, r.sd], [PH_REST, 2, 7, 2], 'reps, start, done, reps: the last edit on the new rest')
  expect(norm(Y.replay(r, q)), norm(r), 'replaying that list twice is the same as once')
  // A press bound to a set the phone moved past (the card logged it) is dropped.
  ok(Y.replay(REST_B2, [entry(C_START, 1, { pt: 190_000 })]) === REST_B2, 'a start of a set already logged: dropped')
}

// WC8: the card started b1 at 60 000 and logged it at 64 000; the watch still showed WORKING b1
// and pressed done at 64 500. The phone rejects the done (its cursor is b2) and shows the card's
// REST b2; the watch's prediction is the same rest 500 ms later: the same key, no override.
{
  const display = apply(WORKING_B1, entry(C_LOG, 1, { pt: 64_500 }))
  expect([display.ph, display.sk, display.re], [PH_REST, 2, 184_500], 'WC8: the predicted REST b2, re 184 500')
  expect(Y.key(display), Y.key(REST_B2), 'WC8: the same key as the phone\'s: no override')
}
// WC9: the card started b1 at 60 000, the watch at 60 200: the phone's start stands.
{
  const display = apply(REST_B1, entry(C_START, 1, { pt: 60_200 }))
  expect(display.ps, 60_200, 'WC9: the watch shows its own start')
  expect(Y.key(display), Y.key(WORKING_B1), 'WC9: the same key as the phone\'s WORKING b1: no override')
}
// WC18: the plan was edited and b1's key is gone: the phone's state differs in key.
{
  const edited = freeze({ ...REST_B2, sk: 7 })
  const display = apply(REST_B1, entry(C_START, 1, { pt: 60_000 }))
  ok(Y.key(display) !== Y.key(edited), 'WC18: the phone\'s state differs from the prediction: an override')
}

// ---- key --------------------------------------------------------------------------------------
{
  expect(Y.key(REST_B1), PH_REST * 100_000_000 + 2 * 1_000 + 1, 'key = ph · 10^8 + (sk + 1) · 1000 + sd')
  expect(Y.key({ ph: PH_DONE, sd: 6 }), PH_DONE * 100_000_000 + 6, 'DONE has no sk: it counts as -1')
  expect(Y.key({ ph: PH_REST, sk: -1, sd: 3 }), PH_REST * 100_000_000 + 3, 'a degraded rest')
  expect(Y.key({}), 0, 'an empty record')
  expect(Y.key(GO_B1), Y.key(REST_B1), 'GO and the running rest are one key')
  ok(Y.key(REST_B1) !== Y.key(WORKING_B1), 'another phase: another key')
  ok(Y.key(REST_B1) !== Y.key({ ...REST_B1, sk: 2 }), 'another set: another key')
  ok(Y.key(REST_B1) !== Y.key({ ...REST_B1, sd: 2 }), 'another count: another key')
  ok(Y.key({ ph: PH_REST, sk: 999, sd: 999 }) < Y.key({ ph: PH_DONE, sd: 0 }), 'the phase dominates')
  ok(Y.key({ ph: PH_DONE, sk: 9_999, sd: 999 }) < 2 ** 31, 'it stays a 32-bit Number')
}

// ---- moved: does the phone's state disagree with the screen? (the override, design §8 step 6) ---
// press-table.md §2: the override only when the phone's state "disagrees in phase, set or sets
// done". A degraded record does not know its set (sk -1): the phone naming the set is no
// disagreement, so the owner's sets done offline beyond one cycle do not buzz on reconnect.
{
  ok(!Y.moved(REST_B2, REST_B2), 'the same record: not moved')
  ok(!Y.moved(REST_B1, GO_B1), 'GO and the running rest: not moved')
  ok(!Y.moved(WORKING_B1, freeze({ ...WORKING_B1, ps: 61_000, r: 9 })), 'other times or reps: not moved')
  ok(Y.moved(REST_B1, WORKING_B1), 'another phase: moved')
  ok(Y.moved(REST_B1, freeze({ ...REST_B1, sk: 2 })), 'another set: moved')
  ok(Y.moved(REST_B1, freeze({ ...REST_B1, sd: 2 })), 'another count: moved')
  ok(Y.moved(REST_B1, freeze({ ph: PH_DONE, sd: 1 })), 'DONE: moved')
  ok(!Y.moved(freeze({ ph: PH_DONE, sd: 6 }), freeze({ ph: PH_DONE, sd: 6 })), 'DONE and DONE: not moved')
  // Offline beyond one cycle (F7): b1 done from the preview, b2 started and done (degraded),
  // b3 started on "the cursor". The phone, back, applies them all and shows WORKING b3.
  const p = [entry(C_LOG, 1, { pt: 64_000 }), entry(C_START, 2, { pt: 190_000 }), entry(C_LOG, 2, { pt: 230_000 }), entry(C_START, -1, { pt: 360_000 })]
  const screen = Y.replay(WORKING_B1, p)
  expect([screen.ph, screen.sk, screen.sd], [PH_WORKING, -1, 3], '(offline: WORKING on "the cursor", 3 done)')
  const WORKING_B3_LATE = freeze({ ...WORKING_B3, ps: 360_000 })
  ok(Y.key(screen) !== Y.key(WORKING_B3_LATE), '(the keys differ: the screen does not know the set)')
  ok(!Y.moved(screen, WORKING_B3_LATE), 'the phone agrees in phase and count, naming the set: not moved, no override')
  ok(!Y.moved(WORKING_B3_LATE, screen), '... either way round')
  ok(Y.moved(screen, freeze({ ...WORKING_B3, sd: 2 })), 'the phone counts one set fewer: moved')
  ok(Y.moved(screen, freeze({ ...REST_B2, sd: 3 })), 'the phone rests instead: moved')
  ok(Y.moved(Y.apply(screen, entry(C_LOG, -1, { pt: 400_000 })), freeze({ ...WORKING_B3, sd: 3 })), 'a degraded rest against the phone\'s WORKING: moved')
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`cycle: ${checked} checks`)
