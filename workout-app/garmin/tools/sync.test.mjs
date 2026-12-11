#!/usr/bin/env node
// The watch's pending presses (sync v4, docs/V3-CONTRACTS.md §15, D38): runs source/Sync.mc as
// JavaScript. Every accepted press gets the next q and stays pending until a state of this run
// acknowledges it; reps / nreps / hold replace their own pending value with a new q; at most 16
// wait (the 17th press is refused); an acknowledgement of another run changes nothing; a new
// plan clears the list but never restarts q; the resend waits are 1, 2, 4 s, then 5 s; the
// undo goes 0 -> 1 -> 2 -> 0 and blocks presses for 10 s at most; a state older than the last
// one is ignored. tools/check.mjs runs this file too.
//
// Usage: node workout-app/garmin/tools/sync.test.mjs   (exit code 1 on a failure)

import { loadModule } from './mc-module.mjs'

const Clock = loadModule('source/Clock.mc', 'Clock')
const S = loadModule('source/Sync.mc', 'Sync', { Clock })
const failures = []
let checked = 0
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b)
const expect = (got, want, what) => {
  checked++
  if (typeof want === 'object' && want !== null ? !same(got, want) : got !== want) {
    failures.push(`${what}: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`)
  }
}
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}
const { C_START, C_LOG, C_REPS, C_NREPS, C_SKIP, C_UNDO, C_PAUSE, C_HOLD, C_FINISH } = S
const { X_NONE, X_LOGGED, X_STARTED, X_HOLD, X_COUNT } = S
const { E_Q, E_C, E_SK, E_V, E_PT, E_X, E_PL } = S
const { S_WS, S_NEXT_Q, S_UNDO_Q, S_UNDO, S_UNDO_AT, S_LAST_TP, S_SENT_AT, S_BACKOFF } = S
const WS = 482_113_907

// Codes are distinct, and the entry and state layouts are the documented ones.
for (const prefix of ['C_', 'X_', 'U_']) {
  const values = Object.entries(S).filter(([k]) => k.startsWith(prefix)).map(([, v]) => v)
  ok(new Set(values).size === values.length, `${prefix}* codes are distinct`)
}
expect([E_Q, E_C, E_SK, E_V, E_PT, E_X, E_PL], [0, 1, 2, 3, 4, 5, 6], 'entry = [q, c, sk, v, pt, x, pl]')
expect([S_WS, S_NEXT_Q, S_UNDO_Q, S_UNDO, S_UNDO_AT, S_LAST_TP, S_SENT_AT, S_BACKOFF], [0, 1, 2, 3, 4, 5, 6, 7],
  'state = [ws, nextQ, undoQ, undoState, undoAt, lastTp, sentAt, backoff]')
expect(S.CAP, 16, 'at most 16 pending')
expect(S.UNDO_CAP_MS, 10_000, 'an undo blocks presses for 10 s at most')
expect(S.C_FINISH !== S.C_LOG, true, 'finish is its own code (auto skip only)')

// ---- ws ------------------------------------------------------------------------------------
expect(S.wsOf(1_796_945_008, 123_456_789), 945_008_789, 'ws = epoch mod 10^6 · 1000 + timer mod 1000')
expect(S.wsOf(1_796_945_008, -1), 945_008_999, 'a wrapped (negative) timer still gives 0-999')
expect(S.wsOf(2_000_000, 5_000), 1, 'ws is never 0')
ok(S.wsOf(1_999_999_999, 999) < 2 ** 31, 'ws stays below 2^31')

// ---- add: q, the entry, the list is a new one ------------------------------------------------
{
  const s = S.make(WS, 1)
  expect(s, [WS, 1, 0, 0, 0, -1, 0, 0], 'a new run')
  const p0 = []
  const p1 = S.add(s, p0, C_START, 1, 0, 60_000, X_NONE, 4_998_120)
  expect(p1, [[1, C_START, 1, 0, 60_000, X_NONE, 4_998_120]], 'the first press is q 1')
  expect(p0, [], 'add leaves the old list as it was')
  const p2 = S.add(s, p1, C_LOG, 1, 0, 94_000, X_NONE, 5_032_120)
  expect(p2.map((e) => e[E_Q]), [1, 2], 'q goes up by one per press')
  expect(s[S_NEXT_Q], 3, 'nextQ follows')
  const p3 = S.add(s, p2, C_REPS, 2, 9, 95_000, X_NONE, 5_033_120)
  expect(p3.map((e) => e[E_Q]), [1, 2, 3], 'oldest first')
  // Restored from storage: q goes on from there.
  const r = S.make(WS, 12)
  expect(S.add(r, [], C_START, 1, 0, 1, X_NONE, 1)[0][E_Q], 12, 'a restored run goes on from its nextQ')
}

// ---- coalescing: reps, nreps and hold of the same set take a new q ---------------------------
{
  const s = S.make(WS, 1)
  let p = []
  p = S.add(s, p, C_LOG, 1, 0, 40_000, X_NONE, 1_000) // q1
  p = S.add(s, p, C_REPS, 2, 9, 41_000, X_NONE, 2_000) // q2
  p = S.add(s, p, C_REPS, 2, 10, 41_400, X_NONE, 2_400) // q3 replaces q2
  expect(p.map((e) => [e[E_Q], e[E_C], e[E_V]]), [[1, C_LOG, 0], [3, C_REPS, 10]], 'a second reps edit replaces the first, with a new q')
  p = S.add(s, p, C_REPS, 3, 7, 42_000, X_NONE, 3_000) // another set: kept
  expect(p.length, 3, 'reps of another set are not merged')
  p = S.add(s, p, C_NREPS, 3, 8, 42_500, X_NONE, 3_500) // nreps is not reps
  p = S.add(s, p, C_NREPS, 3, 9, 42_900, X_NONE, 3_900)
  expect(p.filter((e) => e[E_C] === C_NREPS).map((e) => [e[E_Q], e[E_V]]), [[6, 9]], 'nreps merges with its own kind only')
  expect(p.filter((e) => e[E_C] === C_REPS).length, 2, 'the reps entries stay')
  // A hold +10 s in the countdown and one in the hold are different targets.
  p = S.add(s, p, C_HOLD, 4, 40, 50_000, X_COUNT, 4_000)
  p = S.add(s, p, C_HOLD, 4, 70, 51_000, X_HOLD, 5_000)
  p = S.add(s, p, C_HOLD, 4, 80, 52_000, X_HOLD, 6_000)
  expect(p.filter((e) => e[E_C] === C_HOLD).map((e) => [e[E_V], e[E_X]]), [[40, X_COUNT], [80, X_HOLD]],
    'a hold merges only with the same set and phase')
  // start / log / undo / skip are never merged.
  const t = S.make(WS, 1)
  let q = []
  q = S.add(t, q, C_START, 1, 0, 1, X_NONE, 1)
  q = S.add(t, q, C_START, 1, 0, 2, X_NONE, 2)
  expect(q.length, 2, 'two starts stay two entries (the phone applies the second as a no-op)')
}

// ---- the cap: 16 ----------------------------------------------------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  // Eight sets done offline: start and log each.
  for (let set = 1; set <= 8; set++) {
    p = S.add(s, p, C_START, set, 0, set * 100_000, X_NONE, set * 100_000)
    p = S.add(s, p, C_LOG, set, 0, set * 100_000 + 40_000, X_NONE, set * 100_000 + 40_000)
  }
  expect(p.length, 16, 'sixteen pending entries')
  const before = JSON.stringify([s, p])
  expect(S.add(s, p, C_START, 9, 0, 900_000, X_NONE, 900_000), null, 'the 17th press is refused')
  expect(JSON.stringify([s, p]), before, 'a refused press changes nothing (no q used)')
  // A reps edit that replaces a pending one still fits.
  let r = []
  const t = S.make(WS, 1)
  for (let i = 0; i < 15; i++) r = S.add(t, r, C_START, i, 0, i, X_NONE, i)
  r = S.add(t, r, C_REPS, 20, 8, 100, X_NONE, 100)
  expect(r.length, 16, 'full with a reps edit')
  const r2 = S.add(t, r, C_REPS, 20, 9, 200, X_NONE, 200)
  ok(r2 != null && r2.length === 16 && r2[15][E_V] === 9, 'a reps edit that replaces its own pending value is accepted when full')
  expect(S.add(t, r, C_REPS, 21, 9, 200, X_NONE, 200), null, 'a reps edit of another set is refused when full')
  // After an acknowledgement there is room again.
  const acked = S.ack(s, p, WS, 2, 990_000)
  expect(acked.length, 14, 'two acknowledged')
  ok(S.add(s, acked, C_START, 9, 0, 900_000, X_NONE, 900_000) != null, 'room again after an acknowledgement')
}

// ---- ack --------------------------------------------------------------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  for (let i = 0; i < 4; i++) p = S.add(s, p, C_START, i, 0, i, X_NONE, i)
  S.sent(s, 1_000, true)
  const snapshot = JSON.stringify(s)
  expect(S.ack(s, p, WS + 1, 4, 2_000), p, 'an acknowledgement of another run (aw != ws) does nothing')
  ok(S.ack(s, p, WS + 1, 4, 2_000) === p, '... and returns the same list')
  expect(JSON.stringify(s), snapshot, '... and leaves the state alone')
  const a = S.ack(s, p, WS, 2, 2_000)
  expect(a.map((e) => e[E_Q]), [3, 4], 'keeps the entries with q > aq')
  expect(p.length, 4, 'the old list is left as it was')
  expect(S.ack(s, a, WS, 2, 2_500), a, 'the same aq again: nothing more')
  expect(S.ack(s, a, WS, 1, 2_500), a, 'an older aq: nothing')
  expect(S.ack(s, a, WS, 9, 3_000), [], 'everything acknowledged')
  expect(S.ack(s, [], WS, 9, 3_000), [], 'an empty list stays empty')
}

// ---- ackedCycle: was a predicted press (start, log, skip) handled? -------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  p = S.add(s, p, C_REPS, 1, 9, 1, X_NONE, 1) // q1
  p = S.add(s, p, C_START, 1, 0, 2, X_NONE, 2) // q2
  p = S.add(s, p, C_UNDO, 1, 0, 3, X_LOGGED, 3) // q3
  p = S.add(s, p, C_SKIP, 2, 0, 4, X_NONE, 4) // q4
  expect(S.ackedCycle(s, p, WS, 1), false, 'a reps edit is not a cycle press')
  expect(S.ackedCycle(s, p, WS, 2), true, 'a start is')
  expect(S.ackedCycle(s, p, WS + 1, 2), false, 'not for another run')
  expect(S.ackedCycle(s, S.ack(s, p, WS, 2, 10), WS, 3), false, 'an undo is not predicted')
  expect(S.ackedCycle(s, S.ack(s, p, WS, 3, 10), WS, 4), true, 'an End rest is')
  let f = []
  f = S.add(s, f, C_FINISH, 1, 0, 5, X_NONE, 5)
  f = S.add(s, f, C_PAUSE, 1, 0, 6, X_NONE, 6)
  expect(S.ackedCycle(s, f, WS, 99), false, 'finish and pause are not predicted cycle presses')
  let l = []
  l = S.add(s, l, C_LOG, 1, 0, 7, X_NONE, 7)
  expect(S.ackedCycle(s, l, WS, 99), true, 'a log is')
}

// ---- clear: another plan -------------------------------------------------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  p = S.add(s, p, C_START, 1, 0, 1, X_NONE, 100)
  p = S.add(s, p, C_UNDO, 1, 0, 2, X_STARTED, 200)
  S.fresh(s, 90_000)
  S.sent(s, 300, true)
  ok(S.undoBusy(s, 300), 'an undo is busy before the clear')
  p = S.clear(s)
  expect(p, [], 'clear empties the list')
  expect(S.undoBusy(s, 300), false, 'clear ends the undo')
  expect(s[S_UNDO], S.U_NONE, 'undo state none')
  expect(s[S_WS], WS, 'clear keeps ws')
  expect(s[S_NEXT_Q], 3, 'clear keeps nextQ: the phone skips any q it saw from this ws')
  expect(S.add(s, p, C_START, 100, 0, 1, X_NONE, 400)[0][E_Q], 3, 'the next press goes on from there')
  expect(S.fresh(s, 1_000), true, 'the new plan\'s session ms start low again: accepted')
  expect(S.due(s, [], 10_000), false, 'nothing pending, nothing due')
}

// ---- the resend schedule: 1 s, 2 s, 4 s, then every 5 s --------------------------------------
{
  const s = S.make(WS, 1)
  const p = S.add(s, [], C_START, 1, 0, 1, X_NONE, 0)
  expect(S.due(s, p, 0), true, 'a list that never went out is due at once (restored from storage)')
  S.sent(s, 0, true) // the press went out at once
  const sends = []
  for (let now = 0; now <= 30_000; now += 250) {
    if (S.due(s, p, now)) {
      sends.push(now)
      S.sent(s, now, false)
    }
  }
  expect(sends, [1_000, 3_000, 7_000, 12_000, 17_000, 22_000, 27_000], 'resends after 1, 2, 4, then every 5 s')
  // A new press goes out at once and starts the waits again.
  S.sent(s, 30_000, true)
  expect(S.due(s, p, 30_999), false, '999 ms after a press: not yet')
  expect(S.due(s, p, 31_000), true, '1 s after a press: resend')
  // An acknowledgement of something starts the waits again from it.
  const t = S.make(WS, 1)
  let q = S.add(t, [], C_START, 1, 0, 1, X_NONE, 0)
  q = S.add(t, q, C_LOG, 1, 0, 2, X_NONE, 0)
  S.sent(t, 0, true)
  S.sent(t, 1_000, false)
  S.sent(t, 3_000, false) // now waiting 4 s
  q = S.ack(t, q, WS, 1, 3_500)
  expect(S.due(t, q, 4_499), false, 'after an acknowledgement: 1 s from it')
  expect(S.due(t, q, 4_500), true, '... then due')
  // A state that acknowledges nothing does not.
  const u = S.make(WS, 1)
  const r = S.add(u, [], C_START, 1, 0, 1, X_NONE, 0)
  S.sent(u, 0, true)
  expect(S.ack(u, r, WS, 0, 500), r, 'aq 0: nothing acknowledged')
  expect(S.due(u, r, 1_000), true, 'the resend stays at 1 s from the send')
  expect(S.due(u, [], 1_000), false, 'nothing pending: never due')
}

// ---- undo: 0 -> 1 -> 2 -> 0, and the 10 s cap -------------------------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  p = S.add(s, p, C_START, 1, 0, 1, X_NONE, 0) // q1
  expect(S.undoBusy(s, 0), false, 'no undo: not busy')
  p = S.add(s, p, C_UNDO, 1, 0, 2, X_LOGGED, 1_000) // q2
  expect([s[S_UNDO_Q], s[S_UNDO], s[S_UNDO_AT]], [2, S.U_SENT, 1_000], 'an undo: q, sent, when')
  expect(S.undoBusy(s, 1_000), true, 'busy at once')
  expect(S.undoAck(s, WS, 1, -1), false, 'aq below the undo: still waiting')
  expect(s[S_UNDO], S.U_SENT, '... sent')
  expect(S.undoAck(s, WS + 1, 2, -1), false, 'another run\'s acknowledgement: nothing')
  expect(s[S_UNDO], S.U_SENT, '... still sent')
  expect(S.undoAck(s, WS, 2, 2), false, 'acknowledged with ad = its q: deferred, not resolved')
  expect(s[S_UNDO], S.U_DEFERRED, '... deferred')
  expect(S.undoBusy(s, 5_000), true, 'deferred is still busy')
  expect(S.undoAck(s, WS, 2, 2), false, 'still deferred')
  expect(S.undoAck(s, WS, 2, -1), true, 'ad gone: resolved')
  expect(s[S_UNDO], S.U_NONE, '... none')
  expect(S.undoBusy(s, 5_000), false, 'not busy after it')
  expect(S.undoAck(s, WS, 2, -1), false, 'resolved once only')
  // Straight from sent to resolved.
  const t = S.make(WS, 1)
  S.add(t, [], C_UNDO, 1, 0, 2, X_STARTED, 0)
  expect(S.undoAck(t, WS, 1, -1), true, 'acknowledged without ad: resolved at once')
  // The cap.
  const u = S.make(WS, 1)
  const q = S.add(u, [], C_UNDO, 1, 0, 2, X_LOGGED, 50_000)
  expect(S.undoBusy(u, 60_000), true, 'busy 10 s after it')
  expect(S.undoExpired(u, 60_000), false, 'not expired at 10 s')
  expect(S.undoBusy(u, 60_001), false, 'not busy past 10 s')
  expect(S.undoExpired(u, 60_001), true, 'expired past 10 s: the toast')
  expect(S.undoExpired(u, 60_500), false, 'once only')
  expect(u[S_UNDO], S.U_NONE, 'undo state none after the cap')
  expect(q.length, 1, 'the undo entry stays pending')
  expect(S.undoAck(u, WS, 1, -1), false, 'its late acknowledgement is not a second resolution')
}

// ---- fresh: a state older than the last one is ignored -----------------------------------------
{
  const s = S.make(WS, 1)
  expect(S.fresh(s, 9_000), true, 'the first state')
  expect(S.fresh(s, 8_000), false, 'tp 9000 then tp 8000: the second is ignored')
  expect(s[S_LAST_TP], 9_000, 'the last tp stays')
  expect(S.fresh(s, 9_000), true, 'the same tp (the same rv restamped) is accepted')
  expect(S.fresh(s, 9_500), true, 'a newer one')
  expect(S.fresh(s, 49_500), true, 'newer again')
  expect(S.fresh(s, 49_500 - 30_000), false, '30 s older: still a crossing')
  expect(S.fresh(s, 49_500 - 30_001), true, 'over 30 s older: the phone\'s clock jumped back, accepted')
  expect(S.fresh(s, 19_600), true, 'and the new frame goes on')
  expect(S.fresh(s, 19_550), false, 'with its own order')
}

// ---- stamp: presses made before the clock was known ----------------------------------------
{
  const s = S.make(WS, 1)
  let p = []
  p = S.add(s, p, C_START, 1, 0, -1, X_NONE, 5_000_000)
  p = S.add(s, p, C_LOG, 1, 0, 64_000, X_NONE, 5_004_000)
  const c = Clock.make()
  S.stamp(p, c, 99)
  expect(p[0][E_PT], -1, 'the clock still unknown: unchanged')
  Clock.onState(c, 60_000, 5_000_000, false, 0, 0)
  Clock.slew(c, 5_000_000)
  const off = c[Clock.OFF]
  S.stamp(p, c, 99)
  expect(p[0][E_PT], 5_000_000 + off, 'an unknown pt becomes pl + the screen\'s offset')
  expect(p[0][E_PT], Clock.pressTime(c, 5_000_000), '... as a press now would read')
  expect(p[1][E_PT], 64_000, 'a known pt is kept')
  const q = S.add(s, [], C_START, 1, 0, -1, X_NONE, 100)
  S.stamp(q, c, 99)
  expect(q[0][E_PT], Clock.pressTime(c, 100), 'a negative time is a time (only -1 means none)')
}

// ---- stamp: this run's presses again, and every press from a tight clock ---------------------
// Found by the radio simulation (src/features/focus/watchCycle.sim.test.ts): a press dated from a
// clock of mailbox states (a loose lower bound) kept that time, and a later run sent it as exact.
{
  const s = S.make(WS, 5)
  let p = [[3, C_START, 1, 0, 41_000, X_NONE, 4_990_000]] // restored from the last run (q < 5)
  p = S.add(s, p, C_LOG, 1, 0, -1, X_NONE, 5_000_000)
  S.stamp(p, Clock.make(), 5)
  expect([p[0][E_PT], p[1][E_PT]], [41_000, -1], 'an unknown clock dates nothing')
  const c = Clock.make()
  Clock.onState(c, 60_000 - 10_000, 5_000_000, false, 0, 0) // a mailbox state: L 10 s low
  Clock.slew(c, 5_000_000)
  ok(!Clock.tight(c), 'a lower bound alone is not tight')
  S.stamp(p, c, 5)
  expect(p[1][E_PT], Clock.pressTime(c, 5_000_000), 'a press of this run is dated from the clock as it is')
  expect(p[0][E_PT], 41_000, '... a restored one keeps the time its run gave it')
  // A later mailbox state raises the lower bound by 4.8 s, still with no upper one: the clock is
  // still loose, but this run's press (which has a time now) is dated again from it.
  const first = p[1][E_PT]
  Clock.onState(c, 60_000 - 5_000, 5_000_200, false, 0, 0)
  Clock.slew(c, 5_000_200)
  ok(!Clock.tight(c), 'still no upper bound: not tight')
  S.stamp(p, c, 5)
  ok(p[1][E_PT] !== first, 'a press of this run that has a time is dated again from the loose clock')
  expect(p[1][E_PT], Clock.pressTime(c, 5_000_000), '... as a press now would read')
  expect(p[0][E_PT], 41_000, '... a restored one still keeps its time')
  const loose = p[1][E_PT]
  Clock.onState(c, 60_500, 5_000_400, true, 5_000_100, 60_300) // a fresh state with the echo of our t0
  Clock.slew(c, 5_000_400)
  ok(Clock.tight(c), 'both bounds within 2 s: tight')
  S.stamp(p, c, 5)
  ok(p[1][E_PT] !== loose, 'this run\'s press is dated again from the better clock')
  expect(p[1][E_PT], Clock.pressTime(c, 5_000_000), '... as a press now would read')
  expect(p[0][E_PT], Clock.pressTime(c, 4_990_000), 'a tight clock dates the restored press again too')
}

// ---- restored: an undo among the presses of the last run still waits -----------------------
{
  const s = S.make(WS, 9)
  S.restored(s, [[7, C_LOG, 2, 0, 50_000, X_NONE, 4_000], [8, C_UNDO, 2, 0, 52_000, X_LOGGED, 6_000]], 10_000)
  expect([s[S_UNDO_Q], s[S_UNDO], s[S_UNDO_AT]], [8, 1, 6_000], 'the undo is sent and waits from its press')
  const t = S.make(WS, 9)
  S.restored(t, [[8, C_UNDO, 2, 0, 52_000, X_LOGGED, 6_000]], 2_000)
  expect(t[S_UNDO_AT], 2_000, 'a press time from another timer (the watch restarted): from now')
  const u = S.make(WS, 9)
  S.restored(u, [[7, C_LOG, 2, 0, 50_000, X_NONE, 4_000]], 10_000)
  expect(u[S_UNDO], 0, 'no undo among them: nothing waits')
}

// ---- age: the oldest pending entry ----------------------------------------------------------
{
  const s = S.make(WS, 1)
  expect(S.age([], 10_000), -1, 'nothing pending: -1')
  let p = S.add(s, [], C_START, 1, 0, 1, X_NONE, 4_000)
  p = S.add(s, p, C_LOG, 1, 0, 2, X_NONE, 8_000)
  expect(S.age(p, 10_000), 6_000, 'the oldest entry has waited 6 s')
  expect(S.age(S.ack(s, p, WS, 1, 10_000), 10_000), 2_000, 'once it is acknowledged, the next one')
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`sync: ${checked} checks`)
