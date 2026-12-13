#!/usr/bin/env node
// The tennis keys: runs source/TennisMap.mc itself as JavaScript (tools/mc-module.mjs strips
// its types and the module wrapper). Every (screen, key, short or held) cell in both wrist
// maps, then the key rules TennisDelegate and TennisRun call: the pairing of a press's events
// in every firmware order, the onKey fallback, the menu hold, the wrist-bend guard and the
// deferred exit.
//
// Usage: node workout-app/garmin/tools/tennis-map.test.mjs   (exit code 1 on a failure)

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, relative } from 'node:path'
import { GARMIN, loadModule } from './mc-module.mjs'

/** TennisMap.mc as a JavaScript object. */
export function loadTennisMap() {
  return loadModule('source/TennisMap.mc', 'TennisMap')
}

/**
 * TennisMap.mc with UNDO_HOLD_MS set to `ms` (design §8: the fallback if wrist bends still
 * undo points is "undo only after a 0.4 s hold of BACK, a one-constant change"), loaded from a
 * temporary copy so the key rules are tested in that configuration too.
 */
function loadTennisMapWithUndoHold(ms) {
  const src = readFileSync(join(GARMIN, 'source/TennisMap.mc'), 'utf8')
  const line = /const UNDO_HOLD_MS = \d+;/
  if (!line.test(src)) throw new Error('TennisMap.mc: no UNDO_HOLD_MS constant')
  const dir = mkdtempSync(join(tmpdir(), 'tennis-map-'))
  try {
    writeFileSync(join(dir, 'TennisMap.mc'), src.replace(line, `const UNDO_HOLD_MS = ${ms};`))
    return loadModule(relative(GARMIN, join(dir, 'TennisMap.mc')), 'TennisMap')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
}

const M = loadTennisMap()
const MH = loadTennisMapWithUndoHold(400)
const failures = []
let checked = 0
const pick = (prefix) => Object.entries(M).filter(([k]) => k.startsWith(prefix))
const name = (prefix) => Object.fromEntries(pick(prefix).map(([k, v]) => [v, k]))
const actionName = name('A_')
const screenName = name('SC_')
const keyName = name('K_')
const eq = (got, want, what) => {
  checked++
  if (JSON.stringify(got) !== JSON.stringify(want)) {
    const show = (v) => (Array.isArray(v) ? `[${v.map((a) => actionName[a] ?? a)}]` : actionName[v] ?? JSON.stringify(v))
    failures.push(`${what}: got ${show(got)}, want ${show(want)}`)
  }
}
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}

for (const prefix of ['A_', 'SC_', 'K_', 'W_']) {
  const values = pick(prefix).map(([, v]) => v)
  ok(new Set(values).size === values.length, `${prefix}* constants are distinct`)
}
const { SC_SETUP, SC_FORMAT, SC_PLAY, SC_MENU, SC_CONFIRM, SC_PAUSED, SC_RESULT, SC_SAVED, SC_RESTORE, SC_FAIL } = M
const { K_UP, K_DOWN, K_START, K_BACK, W_LEFT, W_RIGHT, FL_UNDO, FL_OPEN } = M
const { A_NONE, A_NOPE, A_WAIT, A_BEND, A_POINT_ME, A_POINT_OPP, A_UNDO, A_KEYMAP, A_MENU, A_SERVE_ME, A_SERVE_OPP,
  A_FORMAT, A_LEAVE, A_PREV, A_NEXT, A_CHANGE, A_STORE, A_CHOOSE, A_CLOSE, A_CONFIRM, A_CANCEL, A_RESUME, A_SAVE,
  A_REOPEN, A_NO_REC, A_TO_SETUP } = M
const SCREENS = [SC_SETUP, SC_FORMAT, SC_PLAY, SC_MENU, SC_CONFIRM, SC_PAUSED, SC_RESULT, SC_SAVED, SC_RESTORE, SC_FAIL]
const KEYS = [K_UP, K_DOWN, K_START, K_BACK]
const WRISTS = [W_LEFT, W_RIGHT]
const FLAGS = [0, FL_UNDO, FL_OPEN, FL_UNDO | FL_OPEN]
eq(SCREENS.length, M.SCREENS, 'every screen is listed')
eq([M.HOLD_MS, M.BEND_MS, M.ENTRY_MS, M.LEAVE_MS, M.LEAVE_MAX_MS, M.UNDO_HOLD_MS], [600, 150, 400, 300, 1500, 0], 'the times')
eq(M.LEAVE_HELD_MS, 10000, 'the longest wait for a held key before the pop')

// The physical key that does a logical (left-wrist column) key's job, per wrist: on the right
// wrist START scores for me, BACK for the opponent, DOWN undoes and UP holds the menu.
const PHYS = {
  [W_LEFT]: { UP: K_UP, DOWN: K_DOWN, START: K_START, BACK: K_BACK },
  [W_RIGHT]: { UP: K_START, DOWN: K_BACK, START: K_UP, BACK: K_DOWN },
}
// The hand-side keys, which a wrist bend presses.
const HAND = { [W_LEFT]: [K_START, K_BACK], [W_RIGHT]: [K_UP, K_DOWN] }
for (const w of WRISTS) {
  for (const lk of ['UP', 'DOWN', 'START', 'BACK']) eq(M.logical(PHYS[w][lk], w), M[`K_${lk}`], `logical(${lk} on wrist ${w})`)
}

// ---- The table (design §2.2), every row in both maps -----------------------------------------
// [screen, UP, DOWN, START short, START held, BACK] with flags; a function of the flags where a
// cell depends on them.
const TABLE = [
  [SC_SETUP, A_SERVE_ME, A_SERVE_OPP, A_FORMAT, A_FORMAT, A_LEAVE],
  [SC_FORMAT, A_PREV, A_NEXT, A_CHANGE, A_CHANGE, A_STORE],
  [SC_PLAY, A_POINT_ME, A_POINT_OPP, A_KEYMAP, A_MENU, (f) => (f & FL_UNDO ? A_UNDO : A_NOPE)],
  [SC_MENU, A_PREV, A_NEXT, A_CHOOSE, A_CHOOSE, A_CLOSE],
  [SC_CONFIRM, A_NOPE, A_NOPE, A_CONFIRM, A_CONFIRM, A_CANCEL],
  [SC_PAUSED, A_NOPE, A_NOPE, A_RESUME, A_RESUME, A_NOPE],
  [SC_RESULT, (f) => (f & FL_OPEN ? A_PREV : A_NOPE), (f) => (f & FL_OPEN ? A_NEXT : A_NOPE), A_SAVE, A_SAVE, A_REOPEN],
  [SC_SAVED, A_LEAVE, A_LEAVE, A_LEAVE, A_LEAVE, A_LEAVE],
  [SC_RESTORE, A_PREV, A_NEXT, A_CHOOSE, A_CHOOSE, A_LEAVE],
  [SC_FAIL, A_NOPE, A_NOPE, A_NO_REC, A_NO_REC, A_TO_SETUP],
]
eq(TABLE.map((r) => r[0]), SCREENS, 'the table has a row per screen')
const cell = (c, f) => (typeof c === 'function' ? c(f) : c)
for (const w of WRISTS) {
  for (const [sc, up, down, startShort, startHeld, back] of TABLE) {
    for (const f of FLAGS) {
      const at = (lk, held) => M.act(sc, PHYS[w][lk], held, w, f)
      const where = `${screenName[sc]} wrist ${w} flags ${f}`
      for (const held of [false, true]) {
        eq(at('UP', held), cell(up, f), `${where}: UP${held ? ' held' : ''}`)
        eq(at('DOWN', held), cell(down, f), `${where}: DOWN${held ? ' held' : ''}`)
        eq(at('BACK', held), cell(back, f), `${where}: BACK${held ? ' held' : ''}`)
      }
      eq(at('START', false), startShort, `${where}: START short`)
      eq(at('START', true), startHeld, `${where}: START held`)
    }
  }
}

// ---- 21. Every (screen, key, short or held) acts or says nope ------------------------------
for (const w of WRISTS) {
  for (const sc of SCREENS) {
    for (const key of KEYS) {
      for (const f of FLAGS) {
        for (const held of [false, true]) {
          const a = M.act(sc, key, held, w, f)
          const at = `21: act(${screenName[sc]}, ${keyName[key]}, ${held ? 'held' : 'short'}, wrist ${w}, flags ${f})`
          ok(a in actionName && a !== A_NONE && a !== A_WAIT && a !== A_BEND, `${at} = ${actionName[a] ?? a}: no cell is empty`)
        }
      }
    }
  }
}

// ---- 22. PLAY, both wrists -------------------------------------------------------------------
eq([M.act(SC_PLAY, K_UP, false, W_LEFT, FL_UNDO), M.act(SC_PLAY, K_DOWN, false, W_LEFT, FL_UNDO), M.act(SC_PLAY, K_BACK, false, W_LEFT, FL_UNDO),
  M.act(SC_PLAY, K_START, false, W_LEFT, FL_UNDO), M.act(SC_PLAY, K_START, true, W_LEFT, FL_UNDO)],
[A_POINT_ME, A_POINT_OPP, A_UNDO, A_KEYMAP, A_MENU], '22: PLAY, left wrist: UP me, DOWN opponent, BACK undo, START key map / held menu')
eq([M.act(SC_PLAY, K_START, false, W_RIGHT, FL_UNDO), M.act(SC_PLAY, K_BACK, false, W_RIGHT, FL_UNDO), M.act(SC_PLAY, K_DOWN, false, W_RIGHT, FL_UNDO),
  M.act(SC_PLAY, K_UP, false, W_RIGHT, FL_UNDO), M.act(SC_PLAY, K_UP, true, W_RIGHT, FL_UNDO)],
[A_POINT_ME, A_POINT_OPP, A_UNDO, A_KEYMAP, A_MENU], '22: PLAY, right wrist: START me, BACK opponent, DOWN undo, UP key map / held menu')
eq(M.act(SC_PLAY, K_BACK, false, W_LEFT, 0), A_NOPE, '22: undo with nothing to undo: nope')

// ---- 23. The hand-side keys never score; only the menu key holds -----------------------------
const SCORING = new Set([A_POINT_ME, A_POINT_OPP, A_SERVE_ME, A_SERVE_OPP])
for (const w of WRISTS) {
  for (const sc of SCREENS) {
    for (const f of FLAGS) {
      for (const held of [false, true]) {
        for (const key of HAND[w]) {
          ok(!SCORING.has(M.act(sc, key, held, w, f)), `23: ${keyName[key]} (hand side, wrist ${w}) never scores (${screenName[sc]})`)
        }
      }
      for (const key of KEYS) {
        const differs = M.act(sc, key, false, w, f) !== M.act(sc, key, true, w, f)
        const menuKey = sc === SC_PLAY && key === PHYS[w].START
        eq(differs, menuKey, `23: ${screenName[sc]} ${keyName[key]} wrist ${w}: ${menuKey ? 'the menu key has' : 'no'} held action of its own`)
        eq(M.holdMs(sc, key, w), menuKey ? M.HOLD_MS : 0, `23: ${screenName[sc]} ${keyName[key]} wrist ${w}: hold time`)
      }
    }
    for (const lk of ['UP', 'DOWN']) {
      if (sc === SC_CONFIRM || sc === SC_PAUSED) eq(M.act(sc, PHYS[w][lk], false, w, FL_UNDO), A_NOPE, `23: ${screenName[sc]} ${lk} (wrist ${w}): nope`)
    }
  }
  for (const key of KEYS) {
    const lk = M.logical(key, w)
    if (SCORING.has(M.act(SC_PLAY, key, false, w, 0))) ok(lk === K_UP || lk === K_DOWN, `23: only the elbow-side keys score (wrist ${w})`)
  }
}

// ---- 23b. The key rules ------------------------------------------------------------------------
// A delegate on a fake clock: events [time, kind, key], with kind P onKeyPressed, R onKeyReleased,
// B the behaviour of the release (onSelect, onBack, the page behaviours), K onKey, and Session's
// tick every 250 ms (from `tick0`). `screenAt(t)` gives the screen when it changes.
function run(events, { screen = SC_PLAY, wrist = W_LEFT, flags = FL_UNDO, enterAt = 0, until, tick0 = 250, ks, mod = M } = {}) {
  const M = mod
  ks = ks || M.fresh()
  M.enter(ks, enterAt)
  const screenAt = typeof screen === 'function' ? screen : () => screen
  const acts = []
  const at = []
  let leftAt = null
  const end = until ?? Math.max(...events.map((e) => e[0]), enterAt) + 2000
  const queue = [...events].sort((a, b) => a[0] - b[0])
  for (let t = enterAt; t <= end; t += 10) {
    while (queue.length && queue[0][0] <= t) {
      const [at, kind, key] = queue.shift()
      const sc = screenAt(at)
      const a = kind === 'P' ? M.keyDown(ks, key, at, sc, wrist, flags)
        : kind === 'K' ? M.keyFallback(ks, key, at, sc, wrist, flags)
          : M.keyRelease(ks, key, at, sc, wrist, flags)
      if (a !== A_NONE && a !== A_WAIT) acts.push(a)
      if (leftAt != null) acts.push(`${kind} after the pop`)
    }
    if ((t - tick0) % 250 === 0 && t >= tick0) {
      const a = M.holdDue(ks, t, screenAt(t), wrist, flags)
      if (a !== A_NONE) {
        acts.push(a)
        at.push(t)
      }
      if (leftAt == null && M.leaveDue(ks, t)) leftAt = t
    }
  }
  return { acts, at, leftAt, ks }
}
// One press at `t` held `len` ms, its release events in `order`.
const press = (key, t, len, order) => [[t, 'P', key], ...[...order].map((kind) => [t + len, kind, key])]
const ORDERS = ['RBK', 'BKR', 'BRK', 'RK', 'KR', 'KBR']

// The pairing: one action per press, whatever order the release events come in.
for (const w of WRISTS) {
  for (const sc of SCREENS) {
    for (const key of KEYS) {
      for (const order of ORDERS) {
        const f = FL_UNDO | FL_OPEN
        const { acts } = run(press(key, 1000, 80, order), { screen: sc, wrist: w, flags: f })
        eq(acts, [M.act(sc, key, false, w, f)], `23b: ${screenName[sc]} ${keyName[key]} wrist ${w}, events P${order}: one action`)
      }
    }
  }
}
// The fallback: a firmware without onKeyPressed.
for (const w of WRISTS) {
  for (const key of KEYS) {
    for (const order of ['BK', 'K', 'RBK']) {
      const { acts } = run([...order].map((kind) => [1000, kind, key]), { screen: SC_PLAY, wrist: w })
      eq(acts, [M.act(SC_PLAY, key, false, w, FL_UNDO)], `23b: no onKeyPressed (${order}, ${keyName[key]}, wrist ${w}): onKey acts once`)
    }
    const early = run([[150, 'B', key], [150, 'K', key]], { screen: SC_SETUP, wrist: w })
    eq(early.acts, [], `23b: a leftover release of the press that opened tennis (${keyName[key]}, wrist ${w}): nothing`)
    const ks = M.fresh()
    run(press(key, 1000, 80, 'RBK'), { screen: SC_MENU, wrist: w, ks })
    const after = run([[1000, 'B', key], [1000, 'K', key]], { screen: SC_MENU, wrist: w, ks })
    eq(after.acts, [], `23b: once an onKeyPressed was seen for ${keyName[key]}, a lone onKey does nothing (wrist ${w})`)
  }
}
// The menu hold (Session's tick: the menu opens 0.6-0.85 s after the key went down).
for (const w of WRISTS) {
  const S = PHYS[w].START
  for (const order of ORDERS) {
    eq(run(press(S, 1000, 200, order), { wrist: w }).acts, [A_KEYMAP], `23b: a short menu key (wrist ${w}, P${order}): the key map`)
    eq(run(press(S, 1000, 1200, order), { wrist: w }).acts, [A_MENU], `23b: the menu key held (wrist ${w}, P${order}): the menu, once`)
  }
  for (const [tick0, when] of [[250, 1750], [1100, 1600], [1240, 1740]]) {
    const r = run(press(S, 1000, 1200, 'RBK'), { wrist: w, tick0 })
    eq([r.acts, r.at], [[A_MENU], [when]], `23b: ticks from ${tick0} (wrist ${w}): the menu on the first tick 600 ms or more after the key went down`)
  }
  const late = run(press(S, 1000, 650, 'RBK'), { wrist: w, tick0: 1500 })
  eq(late.acts, [A_MENU], `23b: released at 650 ms before the tick saw the hold (wrist ${w}): the menu`)
  const edge = run(press(S, 1000, 599, 'RBK'), { wrist: w, tick0: 1500 })
  eq(edge.acts, [A_KEYMAP], `23b: released at 599 ms (wrist ${w}): the key map`)
  const changed = run(press(S, 1000, 1200, 'RBK'), { wrist: w, screen: (t) => (t < 1300 ? SC_PLAY : SC_RESULT) })
  eq(changed.acts, [], `23b: the screen changed under the hold (wrist ${w}): nothing`)
  eq(run(press(S, 1000, 1200, 'RBK'), { wrist: w, screen: SC_MENU }).acts, [A_CHOOSE], `23b: the same key on MENU acts on key-down (wrist ${w})`)
  // The hold opened the menu; the release events must not choose in it.
  const menu = run(press(S, 1000, 1200, 'RBK'), { wrist: w, screen: (t) => (t <= 1750 ? SC_PLAY : SC_MENU) })
  eq(menu.acts, [A_MENU], `23b: the release of the hold that opened the menu is swallowed (wrist ${w})`)
}
// The wrist-bend guard.
for (const w of WRISTS) {
  const S = PHYS[w].START
  const B = PHYS[w].BACK
  const U = PHYS[w].UP
  const bend = run([...press(B, 1000, 60, 'RBK'), ...press(S, 1100, 60, 'RBK')], { wrist: w })
  eq(bend.acts, [A_UNDO, A_BEND], `23b: BACK undo, then START 100 ms later (wrist ${w}): the undo is reverted, no key map`)
  const together = run([...press(B, 1000, 900, 'RBK'), ...press(S, 1500, 60, 'RBK')], { wrist: w })
  eq(together.acts, [A_UNDO, A_BEND], `23b: START while BACK is still down (wrist ${w}): reverted`)
  const late = run([...press(B, 1000, 60, 'RBK'), ...press(S, 1150, 60, 'RBK')], { wrist: w })
  eq(late.acts, [A_UNDO, A_KEYMAP], `23b: START 150 ms after BACK, BACK up (wrist ${w}): no bend`)
  const nothing = run([...press(B, 1000, 60, 'RBK'), ...press(S, 1050, 60, 'RBK')], { wrist: w, flags: 0 })
  eq(nothing.acts, [A_NOPE, A_NOPE], `23b: BACK with nothing to undo, then START (wrist ${w}): a bend all the same, nope and no key map`)
  const nothingLong = run([...press(B, 1000, 1200, 'RBK'), ...press(S, 1050, 1200, 'RBK')], { wrist: w, flags: 0 })
  eq(nothingLong.acts, [A_NOPE, A_NOPE], `23b: a bend held 1.2 s with nothing to undo (wrist ${w}): no menu`)
  const bendLong = run([...press(B, 1000, 1200, 'RBK'), ...press(S, 1050, 1200, 'RBK')], { wrist: w })
  eq(bendLong.acts, [A_UNDO, A_BEND], `23b: a bend held 1.2 s (wrist ${w}): the undo is reverted, no menu`)
  const startFirstLong = run([...press(S, 1000, 1200, 'RBK'), ...press(B, 1080, 1200, 'RBK')], { wrist: w })
  eq(startFirstLong.acts, [A_NOPE], `23b: START, then BACK, both held 1.2 s (wrist ${w}): no undo, no menu`)
  const backOnMenu = run([...press(B, 1000, 60, 'RBK'), ...press(S, 1050, 60, 'RBK')], { wrist: w, screen: (t) => (t < 1020 ? SC_MENU : SC_PLAY) })
  eq(backOnMenu.acts, [A_CLOSE, A_KEYMAP], `23b: BACK closes the menu, then START on PLAY (wrist ${w}): not a bend`)
  const scored = run([...press(B, 1000, 30, 'RBK'), ...press(U, 1050, 30, 'RBK'), ...press(S, 1100, 30, 'RBK')], { wrist: w })
  eq(scored.acts, [A_UNDO, A_POINT_ME, A_KEYMAP], `23b: a point after the undo ends the guard (wrist ${w})`)
  const startFirst = run([...press(S, 1000, 200, 'RBK'), ...press(B, 1080, 60, 'RBK')], { wrist: w })
  eq(startFirst.acts, [A_NOPE], `23b: START, then BACK 80 ms later (wrist ${w}): a bend, no undo and no key map`)
  const deliberate = run([...press(S, 1000, 400, 'RBK'), ...press(B, 1200, 60, 'RBK')], { wrist: w })
  eq(deliberate.acts, [A_UNDO, A_KEYMAP], `23b: BACK 200 ms into a START press (wrist ${w}): an undo`)
  const menuScreen = run([...press(B, 1000, 60, 'RBK'), ...press(S, 1100, 60, 'RBK')], { wrist: w, screen: SC_MENU })
  eq(menuScreen.acts, [A_CLOSE, A_CHOOSE], `23b: the guard is PLAY's only (wrist ${w})`)
}
// The deferred exit: the pop waits until the release events of the press are done.
for (const w of WRISTS) {
  for (const [sc, key] of [[SC_SETUP, PHYS[w].BACK], [SC_SAVED, PHYS[w].START], [SC_SAVED, PHYS[w].BACK], [SC_RESTORE, PHYS[w].BACK]]) {
    for (const order of ORDERS) {
      const quick = run(press(key, 1000, 80, order), { screen: sc, wrist: w })
      eq(quick.acts, [A_LEAVE], `23b: ${screenName[sc]} ${keyName[key]} (wrist ${w}, P${order}): leave once`)
      eq(quick.leftAt, 1500, `23b: ${screenName[sc]} ${keyName[key]} (wrist ${w}, P${order}): the pop on the first tick at 300 ms or later`)
      const slow = run(press(key, 1000, 900, order), { screen: sc, wrist: w })
      eq([slow.acts, slow.leftAt], [[A_LEAVE], 2000], `23b: ${screenName[sc]} ${keyName[key]} held 900 ms (wrist ${w}, P${order}): the pop after the release`)
    }
    const stuck = run([[1000, 'P', key], [1100, 'R', key]], { screen: sc, wrist: w, until: 4000 })
    eq(stuck.leftAt, 2500, `23b: ${screenName[sc]} (wrist ${w}): no onKey ever: the pop 1.5 s after the press`)
    // Held past LEAVE_MAX_MS: released over idle, BACK would close the app and START would
    // open tennis again, so the pop waits for the release.
    for (const order of ORDERS) {
      const held = run(press(key, 1000, 3000, order), { screen: sc, wrist: w })
      eq([held.acts, held.leftAt], [[A_LEAVE], 4000], `${screenName[sc]} ${keyName[key]} held 3 s (wrist ${w}, P${order}): the pop after the release, no release over idle`)
    }
    const heldNoKey = run([[1000, 'P', key], [4000, 'R', key]], { screen: sc, wrist: w, until: 6000 })
    eq(heldNoKey.leftAt, 4000, `${screenName[sc]} (wrist ${w}): held 3 s, then a release with no onKey: the pop at the release`)
    const never = run([[1000, 'P', key]], { screen: sc, wrist: w, until: 13000 })
    eq(never.leftAt, 11000, `${screenName[sc]} (wrist ${w}): no release event ever: the pop LEAVE_HELD_MS after the press`)
  }
  const late = run([...press(PHYS[w].BACK, 1000, 50, 'RBK'), ...press(PHYS[w].UP, 1200, 3000, 'RBK')], { screen: SC_SETUP, wrist: w })
  eq([late.acts, late.leftAt], [[A_LEAVE], 4250], `SETUP (wrist ${w}): a key pressed while tennis closes and held: the pop waits for it too`)
  const second = run([...press(PHYS[w].BACK, 1000, 50, 'RBK'), ...press(PHYS[w].UP, 1100, 50, 'RBK')], { screen: SC_SETUP, wrist: w })
  eq(second.acts, [A_LEAVE], `23b: a press while tennis closes does nothing (wrist ${w})`)
  const ks = M.fresh()
  M.enter(ks, 0)
  M.leave(ks, 5000)
  eq([M.leaveDue(ks, 5299), M.leaveDue(ks, 5300), M.leaveDue(ks, 5550)], [false, true, false], `23b: leave() from a timeout: due once, 300 ms later (wrist ${w})`)
}
// enter() clears what is in flight and keeps what was seen.
{
  const ks = M.fresh()
  eq(ks.length, M.KS_LEN, 'fresh(): KS_LEN numbers')
  ok(ks.every((v) => v === 0), 'fresh(): all 0, no hold')
  const slots = [M.KS_PAIR, M.KS_DOWN, M.KS_SEEN, M.KS_HOLD, M.KS_HOLD_AT].flatMap((b) => KEYS.map((k) => b + k))
    .concat([M.KS_ENTER, M.KS_UNDO, M.KS_UNDO_AT, M.KS_BACK, M.KS_BACK_AT, M.KS_LEAVE, M.KS_LEAVE_AT])
  eq([slots.length, new Set(slots).size, Math.min(...slots), Math.max(...slots)], [27, 27, 0, M.KS_LEN - 1], 'the key state slots fill KS_LEN without overlap')
  M.enter(ks, 0)
  M.keyDown(ks, K_START, 1000, SC_PLAY, W_LEFT, FL_UNDO)
  M.keyDown(ks, K_DOWN, 1010, SC_PLAY, W_LEFT, FL_UNDO)
  M.leave(ks, 1020)
  M.enter(ks, 2000)
  ok(!M.anyDown(ks) && KEYS.every((k) => ks[M.KS_HOLD + k] === 0) && ks[M.KS_LEAVE] === 0 && ks[M.KS_ENTER] === 2000, 'enter(): nothing in flight')
  eq([ks[M.KS_SEEN + K_START], ks[M.KS_SEEN + K_DOWN], ks[M.KS_SEEN + K_UP]], [1, 1, 0], 'enter(): presses seen stay seen')
}
// A key the table does not know (TennisDelegate maps only UP, DOWN, ENTER and ESC) changes nothing.
{
  const ks = M.fresh()
  M.enter(ks, 0)
  const before = [...ks]
  for (const key of [-1, 4, 7, 11]) {
    eq([M.keyDown(ks, key, 1000, SC_PLAY, W_LEFT, FL_UNDO), M.keyRelease(ks, key, 1100, SC_PLAY, W_LEFT, FL_UNDO),
      M.keyFallback(ks, key, 1100, SC_PLAY, W_LEFT, FL_UNDO)], [A_NONE, A_NONE, A_NONE], `an unknown key ${key}: nothing`)
  }
  eq(ks, before, 'an unknown key leaves the key state alone')
}

// ---- The §8 fallback: undo only after a hold of BACK (UNDO_HOLD_MS 400) ------------------------
eq(MH.UNDO_HOLD_MS, 400, 'the fallback module has UNDO_HOLD_MS 400')
for (const w of WRISTS) {
  const S = PHYS[w].START
  const B = PHYS[w].BACK
  const U = PHYS[w].UP
  const at = `(undo hold, wrist ${w})`
  eq([MH.act(SC_PLAY, B, false, w, FL_UNDO), MH.act(SC_PLAY, B, true, w, FL_UNDO), MH.act(SC_PLAY, B, true, w, 0)],
    [A_NOPE, A_UNDO, A_NOPE], `fallback: PLAY BACK short nope, held undo, nothing to undo nope ${at}`)
  for (const sc of SCREENS) {
    for (const key of KEYS) {
      const want = sc === SC_PLAY && key === S ? MH.HOLD_MS : sc === SC_PLAY && key === B ? 400 : 0
      eq(MH.holdMs(sc, key, w), want, `fallback: ${screenName[sc]} ${keyName[key]} hold time ${at}`)
    }
  }
  for (const order of ORDERS) {
    eq(run(press(B, 1000, 80, order), { wrist: w, mod: MH }).acts, [A_NOPE], `fallback: a short BACK is nope (P${order}) ${at}`)
    eq(run(press(B, 1000, 1200, order), { wrist: w, mod: MH }).acts, [A_UNDO], `fallback: BACK held undoes once (P${order}) ${at}`)
  }
  const tick = run(press(B, 1000, 1200, 'RBK'), { wrist: w, mod: MH })
  eq(tick.at, [1500], `fallback: the undo on the first tick 400 ms or more after BACK went down ${at}`)
  eq(run(press(B, 1000, 450, 'RBK'), { wrist: w, mod: MH, tick0: 1500 }).acts, [A_UNDO], `fallback: released at 450 ms before a tick saw it: undo ${at}`)
  eq(run(press(B, 1000, 399, 'RBK'), { wrist: w, mod: MH, tick0: 1500 }).acts, [A_NOPE], `fallback: released at 399 ms: nope ${at}`)
  // Bends: never an undo that stays, never the menu, never the key map.
  eq(run([...press(B, 1000, 1200, 'RBK'), ...press(S, 1050, 1200, 'RBK')], { wrist: w, mod: MH }).acts, [A_NOPE],
    `fallback: BACK, then START 50 ms later, both held 1.2 s: nope, no undo, no menu ${at}`)
  eq(run([...press(S, 1000, 1200, 'RBK'), ...press(B, 1050, 1200, 'RBK')], { wrist: w, mod: MH }).acts, [A_NOPE],
    `fallback: START, then BACK 50 ms later, both held 1.2 s: nope, no undo, no menu ${at}`)
  eq(run([...press(B, 1000, 2000, 'RBK'), ...press(S, 1600, 100, 'RBK')], { wrist: w, mod: MH }).acts, [A_UNDO, A_BEND],
    `fallback: START while the BACK that undid is still down: the undo is reverted ${at}`)
  eq(run([...press(B, 1000, 1200, 'RBK'), ...press(S, 1300, 100, 'RBK')], { wrist: w, mod: MH }).acts, [A_NOPE],
    `fallback: START while BACK's hold is pending: a bend, BACK's hold ends ${at}`)
  // Two holds at once keep their own times.
  eq(run([...press(S, 1000, 400, 'RBK'), ...press(B, 1300, 700, 'RBK')], { wrist: w, mod: MH }).acts, [A_KEYMAP, A_UNDO],
    `fallback: BACK 300 ms into a short START: the key map, then the undo ${at}`)
  eq(run([...press(B, 1000, 60, 'RBK'), ...press(U, 1100, 60, 'RBK')], { wrist: w, mod: MH }).acts, [A_NOPE, A_POINT_ME],
    `fallback: a point right after a short BACK scores ${at}`)
  // The pairing and the deferred exit do not depend on the undo hold.
  for (const sc of SCREENS) {
    for (const key of KEYS) {
      if (sc === SC_PLAY && (key === S || key === B)) continue
      eq(run(press(key, 1000, 80, 'BKR'), { screen: sc, wrist: w, mod: MH, flags: FL_UNDO | FL_OPEN }).acts,
        [MH.act(sc, key, false, w, FL_UNDO | FL_OPEN)], `fallback: ${screenName[sc]} ${keyName[key]}: one action ${at}`)
    }
  }
}

// Negative timer values (System.getTimer() is a signed 32-bit count, negative after it wraps):
// differences still work. The wrap itself is Monkey C's 32-bit subtraction, which JavaScript does
// not model, so it is not tested here; every time is only ever compared as a difference.
{
  const r = run(press(K_START, -1_000, 1200, 'RBK'), { enterAt: -3_000, tick0: -2_750 })
  eq(r.acts, [A_MENU], 'negative timer values: the hold still works')
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`tennis map: ${checked} cells and key rules checked`)
