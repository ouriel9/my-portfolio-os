#!/usr/bin/env node
// The tennis scoring engine: runs source/Tennis.mc itself as JavaScript (tools/mc-module.mjs
// strips its types and the module wrapper) through every rule, the undo by checkpoint replay
// that TennisRun does, a seeded fuzz of 2,000 matches, and the shared golden fixture
// (tools/fixtures/tennis-golden.json, also used by the phone's score formatter tests).
//
// Usage: node workout-app/garmin/tools/tennis.test.mjs   (exit code 1 on a failure)
//        TENNIS_FUZZ_MATCHES=<n> sets the size of the fuzz (default 2000).

import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { GARMIN, loadModule } from './mc-module.mjs'

/** Tennis.mc as a JavaScript object. */
export function loadTennis() {
  return loadModule('source/Tennis.mc', 'Tennis')
}

const T = loadTennis()
const failures = []
const notes = []
let checked = 0
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b)
const eq = (got, want, what) => {
  checked++
  if (!same(got, want)) failures.push(`${what}: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`)
}
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}

const EVENTS = Object.entries(T).filter(([k]) => k.startsWith('E_'))
const evName = (ev) => EVENTS.filter(([, v]) => ev & v).map(([k]) => k.slice(2)).join('|') || '0'
const evEq = (got, want, what) => {
  checked++
  if (got !== want) failures.push(`${what}: events ${evName(got)}, want ${evName(want)}`)
}
const { ME, OPP, L_ME, L_OPP, L_SWAP } = T
const { E_POINT, E_GAME, E_SET, E_MATCH, E_TB, E_ENDS, E_SWAP, E_REFUSED, E_MTB, E_REST, E_SETBREAK } = T
const { S_SM, S_SO, S_GM, S_GO, S_PM, S_PO, S_TB, S_TBF, S_SRV, S_SET, S_DONE, S_WIN, S_TPM, S_TPO, S_CK, S_N, H0, HW } = T

// Formats: [sets, ad, tb, mtb, first, dbl].
const BO3 = [3, 1, 1, 1, 0, 0]       // the default: best of 3, ad, tiebreaks, match tiebreak
const BO3_FULL = [3, 1, 1, 0, 0, 0]  // the deciding set is a full set
const NO_TB = [3, 1, 0, 0, 0, 0]
const BO1 = [1, 1, 1, 0, 0, 0]

/**
 * A match as TennisRun keeps it: the live state, the log (a new entry after an undo overwrites
 * log[n], so the redo branch is lost), and a checkpoint [log index, state] at every set start.
 */
class Match {
  constructor(fmt) {
    this.fmt = fmt
    this.st = T.init(fmt)
    this.log = []
    this.n = 0
    this.cks = [[0, T.copy(this.st)]]
    this.ev = 0
  }

  /** A point or a server switch, as TennisRun.press: a refused entry is not logged. */
  press(code) {
    const ev = T.apply(this.fmt, this.st, code)
    if (ev & E_REFUSED) return ev
    this.log[this.n] = code
    this.n++
    if (ev & E_SET && !(ev & E_MATCH)) this.cks.push([this.st[S_CK], T.copy(this.st)])
    this.ev = ev
    return ev
  }

  /** Points and switches from a string: m / o a point, s a switch, M / O a love game. */
  play(s) {
    let ev = 0
    for (const c of s.replace(/\s+/g, '')) {
      const codes = { m: [L_ME], o: [L_OPP], s: [L_SWAP], M: [L_ME, L_ME, L_ME, L_ME], O: [L_OPP, L_OPP, L_OPP, L_OPP] }[c]
      for (const code of codes) ev = this.press(code)
    }
    return ev
  }

  /**
   * The state at log length n again: checkpoints past n are dropped, and the replay starts at
   * the last checkpoint below n (one set earlier when n is exactly a set start), so `ev` is
   * the events of entry n - 1 (the set-end toast and the changeover come back after an undo).
   */
  rebuild() {
    this.cks = this.cks.filter(([i]) => i <= this.n)
    let k = this.cks.length - 1
    while (k > 0 && this.cks[k][0] >= this.n) k--
    const [at, snap] = this.cks[k]
    this.st = T.copy(snap)
    this.ev = T.replay(this.fmt, this.st, this.log, at, this.n)
  }

  undo() {
    if (this.n === 0) return false
    this.n--
    this.rebuild()
    return true
  }

  /** The wrist-bend guard's redo of the entry just undone (still at log[n]). */
  redo() {
    this.n++
    this.rebuild()
  }

  /** A full replay from init, for comparison. */
  full() {
    const st = T.init(this.fmt)
    const ev = T.replay(this.fmt, st, this.log, 0, this.n)
    return { st, ev }
  }

  get games() { return [this.st[S_GM], this.st[S_GO]] }
  get points() { return [this.st[S_PM], this.st[S_PO]] }
  get setsWon() { return [this.st[S_SM], this.st[S_SO]] }
  row(i) { return this.st.slice(H0 + i * HW, H0 + i * HW + HW) }
  text() { return [T.pointText(this.fmt, this.st, ME), T.pointText(this.fmt, this.st, OPP)] }
}

const alt = (a, b, n) => Array.from({ length: n }, (_, i) => (i % 2 ? b : a)).join('')

// ---- The layout the summary, the FIT fields and TennisRun depend on -----------------------
eq([T.F_SETS, T.F_AD, T.F_TB, T.F_MTB, T.F_FIRST, T.F_DBL], [0, 1, 2, 3, 4, 5], 'fmt indexes')
eq([S_SM, S_SO, S_GM, S_GO, S_PM, S_PO, S_TB, S_TBF, S_SRV, S_SET, S_DONE, S_WIN, S_TPM, S_TPO, S_CK, S_N, H0, HW, T.LEN],
  [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 5, 31], 'state indexes')
eq([L_ME, L_OPP, L_SWAP, ME, OPP], [0, 1, 2, 0, 1], 'log codes and players')
eq([E_POINT, E_GAME, E_SET, E_MATCH, E_TB, E_ENDS, E_SWAP, E_REFUSED, E_MTB, E_REST, E_SETBREAK],
  [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024], 'event flags')
eq([T.K_SET, T.K_TB, T.K_MTB, T.K_OPEN], [0, 1, 2, 3], 'set kinds')
eq([T.RES_OPEN, T.RES_WON, T.RES_LOST], [0, 1, 2], 'results')
eq(T.PACK, 15, 'codes per packed number')
{
  const st = T.init([3, 1, 1, 1, 1, 0])
  eq(st.length, 31, 'init: 31 numbers')
  eq([st[S_WIN], st[S_SRV]], [-1, 1], 'init: no winner, the first server from fmt')
  ok(st.every((v, i) => i === S_WIN || i === S_SRV || v === 0), 'init: the rest is 0')
  const c = T.copy(st)
  c[0] = 9
  ok(st[0] === 0 && c.length === 31, 'copy is a copy')
}

// ---- 1. A love game --------------------------------------------------------------------------
{
  const m = new Match(BO3)
  const evs = [m.press(L_ME), m.press(L_ME), m.press(L_ME)]
  ok(evs.every((e) => e === E_POINT), '1: points before the game are E_POINT alone')
  const ev = m.press(L_ME)
  evEq(ev, E_POINT | E_GAME | E_ENDS, '1: love game')
  eq([m.games, m.points], [[1, 0], [0, 0]], '1: games 1-0, points 0-0')
  eq(m.st[S_SRV], OPP, '1: the server changed')
  eq(T.rest(ev), T.R_ENDS, '1: no rest after the first game of a set')
}

// ---- 2. Labels, deuce, advantage -------------------------------------------------------------
{
  const m = new Match(BO3)
  eq(m.text(), ['0', '0'], '2: 0-0')
  m.play('m')
  eq(m.text(), ['15', '0'], '2: 15-0')
  m.play('m')
  eq(m.text(), ['30', '0'], '2: 30-0')
  m.play('o')
  eq(m.text(), ['30', '15'], '2: 30-15')
  m.play('m')
  eq(m.text(), ['40', '15'], '2: 40-15')
  m.play('oo')
  eq([m.text(), T.status(m.fmt, m.st), T.side(m.fmt, m.st)], [['40', '40'], T.ST_DEUCE, T.SIDE_RIGHT], '2: 3-3 is deuce, served from the right')
  m.play('m')
  eq([m.text(), T.status(m.fmt, m.st)], [['AD', '40'], T.ST_ADV_ME], '2: advantage me')
  m.play('o')
  eq([m.text(), T.status(m.fmt, m.st)], [['40', '40'], T.ST_DEUCE], '2: back to deuce')
  m.play('o')
  eq([m.text(), T.status(m.fmt, m.st)], [['40', 'AD'], T.ST_ADV_OPP], '2: advantage opponent')
  m.play('m')
  evEq(m.play('m'), E_POINT, '2: advantage after deuce is not a game')
  evEq(m.play('m'), E_POINT | E_GAME | E_ENDS, '2: two points ahead after deuce: game')
  eq([m.games, m.points], [[1, 0], [0, 0]], '2: game to me')
}

// ---- 3. No-ad -------------------------------------------------------------------------------
{
  const m = new Match([3, 0, 1, 1, 0, 0])
  m.play('mmmooo')
  eq([m.text(), T.status(m.fmt, m.st), T.side(m.fmt, m.st)], [['40', '40'], T.ST_DECIDING, T.SIDE_CHOICE],
    '3: no-ad 3-3: deciding point, the receiver chooses the side')
  evEq(m.play('o'), E_POINT | E_GAME | E_ENDS, '3: the deciding point is the game')
  eq(m.games, [0, 1], '3: game to the opponent')
}

// ---- 4-6. Sets and ends ---------------------------------------------------------------------
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 9))
  const ev = m.play('M')
  evEq(ev, E_POINT | E_GAME | E_SET | E_SETBREAK, '4: 6-4 (10 games, even: no change of ends)')
  eq([m.row(0), m.setsWon, m.games, m.st[S_SET]], [[6, 4, 0, 0, 0], [1, 0], [0, 0], 1], '4: history [6,4,0,0,0]')
  eq(T.rest(ev), T.R_BREAK, '4: the set break')
  eq(T.sets(m.st), [[6, 4, 0, 0, 0]], '4: sets() without an empty current set')
  eq(m.st[S_CK], m.n, '4: the checkpoint index is the log length after the set point')
}
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 6) + 'MM')
  const ev = m.play('M')
  evEq(ev, E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK, '5: 6-3 changes ends at the set break, no 90 s rest')
  ok(!(ev & E_REST), '5: a set-ending game never gets E_REST')
  eq(T.rest(ev), T.R_BREAK, '5: rest() gives the set break first')
  evEq(m.play('O'), E_POINT | E_GAME | E_ENDS, '5: game 1 of set 2 changes ends again, without a rest')
}
{
  const m = new Match(BO3)
  evEq(m.play(alt('M', 'O', 11)), E_POINT | E_GAME | E_ENDS | E_REST, '5: 6-5 is not a set')
  eq(m.games, [6, 5], '5: 6-5')
  evEq(m.play('M'), E_POINT | E_GAME | E_SET | E_SETBREAK, '5: 7-5 is (12 games, even)')
  eq(m.row(0), [7, 5, 0, 0, 0], '5: history 7-5')
}
{
  const m = new Match(NO_TB)
  for (let g = 1; g <= 15; g++) {
    const ev = m.play(g % 2 ? 'M' : 'O')
    const odd = g % 2 === 1
    eq([!!(ev & E_ENDS), !!(ev & E_REST)], [odd, odd && g > 1], `6: after game ${g}: ends ${odd}, rest ${odd && g > 1}`)
  }
  eq(m.games, [8, 7], '6: no tiebreak, 8-7 goes on')
}

// ---- 7-9. Tiebreaks -------------------------------------------------------------------------
for (const first of [ME, OPP]) {
  const fmt = [3, 1, 1, 1, first, 0]
  const m = new Match(fmt)
  m.play(alt('M', 'O', 11))
  const ev = m.play('O')
  evEq(ev, E_POINT | E_GAME | E_TB, `7 (first ${first}): 6-6 starts the tiebreak (12 games: no change of ends)`)
  eq([m.st[S_TB], m.st[S_TBF], m.st[S_SRV]], [T.TB_7, first, first], `7 (first ${first}): the scheduled server serves first`)
  eq(T.status(fmt, m.st), T.ST_TB7, `7 (first ${first}): status tiebreak to 7`)
  const A = first
  const B = 1 - first
  const want = [A, B, B, A, A, B, B, A, A]
  const servers = []
  const sides = []
  const ends = []
  for (let k = 0; k <= 12; k++) {
    if (k <= 8) {
      servers.push(T.server(m.st))
      sides.push(T.side(fmt, m.st))
    }
    if (k < 12) ends.push(!!(m.play(k % 2 ? 'o' : 'm') & E_ENDS))
  }
  eq(servers, want, `7 (first ${first}): servers A B B A A B B A A`)
  eq(sides, [0, 1, 0, 1, 0, 1, 0, 1, 0], `7 (first ${first}): sides R L R L ...`)
  eq(ends.map((e, i) => (e ? i + 1 : 0)).filter(Boolean), [6, 12], `7 (first ${first}): ends change after 6 and 12 points`)
  eq([m.points, m.text()], [[6, 6], ['6', '6']], `7 (first ${first}): 6-6 in the tiebreak goes on, plain numbers`)
}
{
  // 7-5 in the tiebreak: the set is 7-6, and the next set's first server is 1 - TBF.
  const m = new Match(BO3)
  m.play(alt('M', 'O', 12))
  const tbf = m.st[S_TBF]
  m.play(alt('m', 'o', 10) + 'm')
  const ev = m.play('m')
  evEq(ev, E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK, '7: 7-5 in the tiebreak: set 7-6 (13 games: change ends at the set break)')
  ok(!(ev & E_REST), '7: no E_REST at the set end')
  eq([m.row(0), m.setsWon, m.games, m.st[S_TB]], [[7, 6, 7, 5, 1], [1, 0], [0, 0], T.TB_NONE], '7: history [7,6,7,5,1]')
  eq([m.st[S_SRV], T.server(m.st)], [1 - tbf, 1 - tbf], '7: the first server of the tiebreak receives first in the next set')
  // Set 2 to the opponent in a tiebreak: the match tiebreak's first server is 1 - TBF of set 2's tiebreak.
  m.play(alt('O', 'M', 12))
  const tbf2 = m.st[S_TBF]
  eq(m.st[S_TB], T.TB_7, '7: set 2 tiebreak')
  m.play(alt('o', 'm', 12))
  const ev2 = m.play('oo')
  evEq(ev2, E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK | E_MTB, '7: set 2 won 7-6 by the opponent, 1-1: match tiebreak')
  eq([m.row(1), m.setsWon], [[6, 7, 6, 8, 1], [1, 1]], '7: set 2 history [6,7,6,8,1]')
  eq([m.st[S_TB], m.st[S_TBF], T.server(m.st)], [T.TB_10, 1 - tbf2, 1 - tbf2], "7: the match tiebreak's first server is 1 - TBF of set 2's tiebreak")
}
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 12) + alt('m', 'o', 12))
  evEq(m.play('m'), E_POINT, '8: 7-6 in the tiebreak is no win')
  evEq(m.play('m'), E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK, '8: 8-6 wins it')
  eq(m.row(0), [7, 6, 8, 6, 1], '8: history [7,6,8,6,1]')
  const n = new Match(BO3)
  n.play(alt('M', 'O', 12) + alt('m', 'o', 20))
  evEq(n.play('m'), E_POINT, '8: 11-10 is no win')
  evEq(n.play('m'), E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK, '8: 12-10 wins it')
  eq(n.row(0), [7, 6, 12, 10, 1], '8: history [7,6,12,10,1]')
}
{
  const m = new Match(NO_TB)
  evEq(m.play(alt('M', 'O', 12)), E_POINT | E_GAME, '9: tiebreaks off: 6-6 goes on')
  eq(m.st[S_TB], T.TB_NONE, '9: no tiebreak')
  evEq(m.play('M'), E_POINT | E_GAME | E_ENDS | E_REST, '9: 7-6 is not a set')
  evEq(m.play('M'), E_POINT | E_GAME | E_SET | E_SETBREAK, '9: 8-6 is')
  eq(m.row(0), [8, 6, 0, 0, 0], '9: history [8,6,0,0,0]')
}

// ---- 10. Match tiebreak ---------------------------------------------------------------------
for (const [label, tail, last, row, winner] of [
  ['10-8', alt('m', 'o', 16) + 'm', 'm', [1, 0, 10, 8, 2], ME],
  ['12-10', alt('m', 'o', 18) + 'mo' + 'm', 'm', [1, 0, 12, 10, 2], ME],
  ['8-10 to the opponent', alt('o', 'm', 16) + 'o', 'o', [0, 1, 8, 10, 2], OPP],
]) {
  const m = new Match(BO3)
  m.play(alt('M', 'O', 9) + 'M')
  m.play(alt('M', 'O', 6) + 'OO')
  const before = m.st[S_SRV]
  const ev = m.play('O')
  evEq(ev, E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK | E_MTB, `10 (${label}): 1-1 in sets starts the match tiebreak`)
  eq([m.st[S_TB], m.st[S_TBF], T.server(m.st), T.status(m.fmt, m.st)], [T.TB_10, before === ME ? OPP : ME, before === ME ? OPP : ME, T.ST_TB10],
    `10 (${label}): S_TB 2, the next server serves first`)
  eq(m.games, [0, 0], `10 (${label}): no games in a match tiebreak`)
  const ends = []
  for (const c of tail) {
    const e = m.play(c)
    ok(!(e & E_SET), `10 (${label}): no win before the end (at ${m.points.join('-')})`)
    if (e & E_ENDS) ends.push(m.points[0] + m.points[1])
  }
  ok(ends.every((p) => p % 6 === 0) && ends.length === Math.floor((m.points[0] + m.points[1]) / 6), `10 (${label}): ends every 6 points (${ends})`)
  const evEnd = m.play(last)
  evEq(evEnd, E_POINT | E_GAME | E_SET | E_MATCH, `10 (${label}): the match is over`)
  eq([m.st[S_DONE], m.st[S_WIN], T.result(m.st), m.row(2)], [1, winner, winner === ME ? 1 : 2, row], `10 (${label}): winner and history`)
  eq(T.sets(m.st), [[6, 4, 0, 0, 0], [3, 6, 0, 0, 0], row], `10 (${label}): sets()`)
}
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 9) + 'M' + alt('M', 'O', 6) + 'OOO' + alt('m', 'o', 16) + 'm')
  eq([m.text(), m.st[S_DONE]], [['9', '8'], 0], '10: 9-8 is not a win')
  m.play('o')
  evEq(m.play('m'), E_POINT, '10: 10-9 goes on')
  evEq(m.play('m'), E_POINT | E_GAME | E_SET | E_MATCH, '10: 11-9 wins')
}

// ---- 11-13. Match length and the end -------------------------------------------------------
{
  const m = new Match(BO1)
  evEq(m.play('MMMMMM'), E_POINT | E_GAME | E_SET | E_MATCH, '11: best of 1: one set ends the match')
  eq([m.st[S_DONE], m.st[S_WIN], T.result(m.st), m.setsWon], [1, ME, T.RES_WON, [1, 0]], '11: won')
}
{
  const m = new Match(BO3_FULL)
  m.play('MMMMMM')
  evEq(m.play('MMMMMM'), E_POINT | E_GAME | E_SET | E_MATCH, '12: best of 3: 2-0 ends')
  const n = new Match(BO3_FULL)
  n.play('MMMMMM')
  const ev = n.play('OOOOOO')
  evEq(ev, E_POINT | E_GAME | E_SET | E_SETBREAK, '12: 1-1 without a match tiebreak: a normal set 3')
  eq([n.st[S_TB], n.st[S_SET]], [T.TB_NONE, 2], '12: set 3 has games')
  evEq(n.play(alt('O', 'M', 12)), E_POINT | E_GAME | E_TB, '12: set 3 has a tiebreak at 6-6')
  evEq(n.play('ooooooo'), E_POINT | E_GAME | E_SET | E_MATCH, '12: the tiebreak decides the match')
  eq([n.row(2), T.result(n.st)], [[6, 7, 0, 7, 1], T.RES_LOST], '12: lost 6-7(0) in set 3')
}
{
  const m = new Match(BO1)
  m.play('MMMMMM')
  const st = T.copy(m.st)
  for (const code of [L_ME, L_OPP, L_SWAP, 3, -1]) {
    evEq(T.apply(m.fmt, m.st, code), E_REFUSED, `13: code ${code} after the match is refused`)
  }
  eq(m.st, st, '13: the state is unchanged')
  eq(T.pressure(m.fmt, m.st, ME), T.P_NONE, '13: no pressure after the match')
  eq(T.status(m.fmt, m.st), T.ST_NONE, '13: no status after the match')
  const n = new Match(BO3)
  const st2 = T.copy(n.st)
  evEq(T.apply(n.fmt, n.st, 3), E_REFUSED, '13: an unknown code is refused')
  eq(n.st, st2, '13: and changes nothing')
}

// ---- 14. Server switch -----------------------------------------------------------------------
{
  const m = new Match(BO3)
  m.play('mo')
  evEq(m.play('s'), E_SWAP, '14: switch server')
  eq([m.st[S_SRV], T.server(m.st), m.points], [OPP, OPP, [1, 1]], '14: the server flips, the points stay')
  m.undo()
  eq([m.st[S_SRV], m.n], [ME, 2], '14: undo of the switch restores the server')
  m.play('s')
  m.play('mmm')
  eq(m.games, [1, 0], '14: game after the switch')
  eq(m.st[S_SRV], ME, '14: the server changes after the game from the switched one')

  const t = new Match(BO3)
  t.play(alt('M', 'O', 12))
  const A = t.st[S_TBF]
  t.play('m') // k = 1: B serves
  eq(T.server(t.st), 1 - A, '14: tiebreak point 2 is B')
  t.play('s')
  const A2 = 1 - A
  eq([t.st[S_TBF], t.st[S_SRV]], [A2, A2], '14: a switch in a tiebreak flips its first server')
  const got = []
  for (let k = 1; k <= 8; k++) {
    got.push(T.server(t.st))
    t.play(k % 2 ? 'o' : 'm')
  }
  eq(got, [1 - A2, 1 - A2, A2, A2, 1 - A2, 1 - A2, A2, A2], '14: A B B A goes on from the new first server')
}

// ---- 15. Undo across a game, a set and the match end ----------------------------------------
{
  const m = new Match(BO3)
  m.play('M' + 'm')
  m.undo()
  evEq(m.ev, E_POINT | E_GAME | E_ENDS, '15: undo of the first point after a changeover gives back E_ENDS')
  eq([m.games, m.points, m.st[S_SRV]], [[1, 0], [0, 0], OPP], '15: back at 1-0')
  m.undo()
  eq([m.games, m.points, m.st[S_SRV], m.text()], [[0, 0], [3, 0], ME, ['40', '0']], '15: undo of the game point: 40-0, the server back')
}
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 6) + 'MMM' + 'm')
  eq(m.cks.length, 2, '15: a checkpoint at the start of set 2')
  m.undo()
  evEq(m.ev, E_POINT | E_GAME | E_SET | E_ENDS | E_SETBREAK, '15: undo of the first point of set 2 gives back the set end')
  eq([m.setsWon, m.games, m.cks.length], [[1, 0], [0, 0], 2], '15: at the start of set 2, its checkpoint kept')
  m.undo()
  eq([m.setsWon, m.games, m.points, m.cks.length], [[0, 0], [5, 3], [3, 0], 1], '15: undo of the set point: 5-3 40-0, the checkpoint dropped')
  eq(T.sets(m.st), [[5, 3, 0, 0, 3]], '15: the set is open again')
}
{
  const fix = JSON.parse(readFileSync(join(GARMIN, 'tools/fixtures/tennis-golden.json'), 'utf8')).cases[0]
  const m = new Match(fix.f)
  for (const c of fix.log) m.press(c)
  eq(m.st[S_DONE], 1, '15: the golden match is over')
  m.undo()
  eq([m.st[S_DONE], m.st[S_WIN], m.points, m.st[S_TB]], [0, -1, [9, 8], T.TB_10], '15: undo of the match point reopens the match at 9-8')
  m.press(L_ME)
  let bad = 0
  while (m.n > 0) {
    m.undo()
    const f = m.full()
    if (!same(m.st, f.st) || m.ev !== f.ev) bad++
  }
  eq(bad, 0, '15: undo from the end to the first point equals a fresh replay at every step')
  eq(m.st, T.init(fix.f), '15: all undone: the fresh state')
  eq(m.undo(), false, '15: nothing more to undo')
}
{
  // The wrist-bend redo: undo, then the same entry back.
  const m = new Match(BO3)
  m.play('MMM' + 'mmm')
  const before = T.copy(m.st)
  m.undo()
  m.redo()
  eq(m.st, before, '15: redo of the undone entry gives the state back')
  evEq(m.ev, E_POINT, '15: and its events')
}

// ---- 15b. No-ad doubles, long deuce --------------------------------------------------------
for (const w of [ME, OPP]) {
  const m = new Match([3, 0, 1, 1, 0, 1])
  m.play('momomo')
  eq(T.side(m.fmt, m.st), T.SIDE_CHOICE, `15b: no-ad doubles 3-3: the receiver chooses (deciding point to ${w})`)
  evEq(m.press(w), E_POINT | E_GAME | E_ENDS, `15b: the deciding point ends the game for ${w}`)
  eq(m.games, w === ME ? [1, 0] : [0, 1], `15b: game to ${w}`)
}
{
  const m = new Match(BO3)
  m.play('momomomomo')
  eq([m.points, m.text(), T.status(m.fmt, m.st), T.side(m.fmt, m.st)], [[5, 5], ['40', '40'], T.ST_DEUCE, T.SIDE_RIGHT], '15b: ad at 5-5 points: deuce, right side')
  m.play('o')
  eq([m.text(), T.side(m.fmt, m.st)], [['40', 'AD'], T.SIDE_LEFT], '15b: 5-6: advantage opponent, left side')
}

// ---- 17. Pressure ---------------------------------------------------------------------------
{
  const P = (m) => [T.pressure(m.fmt, m.st, ME), T.pressure(m.fmt, m.st, OPP)]
  const a = new Match(BO3)
  a.play('mmm')
  eq([P(a), T.server(a.st)], [[T.P_GAME, T.P_NONE], ME], '17: 40-0 on my serve: game point')
  const a2 = new Match(BO3)
  a2.play('ooo')
  eq(P(a2), [T.P_NONE, T.P_GAME], "17: 0-40: the opponent's game point")
  const b = new Match(BO3)
  b.play(alt('M', 'O', 9) + 'mmmoo')
  eq([b.games, b.text(), P(b)], [[5, 4], ['40', '30'], [T.P_SET, T.P_NONE]], '17: 5-4 40-30: set point')
  const b2 = new Match(BO3)
  b2.play(alt('O', 'M', 9) + 'ooomm')
  eq(P(b2), [T.P_NONE, T.P_SET], "17: 4-5 30-40: the opponent's set point")
  const c = new Match(BO3_FULL)
  c.play('MMMMMM' + 'OOOOOO' + alt('M', 'O', 9) + 'mmmoo')
  eq(P(c), [T.P_MATCH, T.P_NONE], '17: deciding set 5-4 40-30: match point')
  const c2 = new Match(BO3_FULL)
  c2.play('MMMMMM' + 'OOOOOO' + alt('O', 'M', 9) + 'ooomm')
  eq(P(c2), [T.P_NONE, T.P_MATCH], "17: the opponent's match point")
  const d = new Match(BO3)
  d.play(alt('M', 'O', 12) + alt('m', 'o', 10) + 'm')
  eq(P(d), [T.P_SET, T.P_NONE], '17: tiebreak 6-5: set point')
  const d2 = new Match(BO3)
  d2.play(alt('M', 'O', 12) + alt('m', 'o', 10) + 'o')
  eq(P(d2), [T.P_NONE, T.P_SET], "17: tiebreak 5-6: the opponent's set point")
  const e = new Match(BO3)
  e.play('MMMMMM' + 'OOOOOO' + alt('m', 'o', 16) + 'm')
  eq(P(e), [T.P_MATCH, T.P_NONE], '17: match tiebreak 9-8: match point')
  const e2 = new Match(BO3)
  e2.play('MMMMMM' + 'OOOOOO' + alt('m', 'o', 16) + 'o')
  eq(P(e2), [T.P_NONE, T.P_MATCH], "17: match tiebreak 8-9: the opponent's match point")
  const f = new Match([3, 0, 1, 1, 0, 0])
  f.play('mmmooo')
  eq(P(f), [T.P_GAME, T.P_GAME], '17: no-ad deciding point: game point for both')
  const st = T.copy(e.st)
  T.pressure(e.fmt, e.st, ME)
  eq(e.st, st, '17: pressure() leaves the state alone')
}

// ---- rest() and result() ------------------------------------------------------------------
eq([T.rest(0), T.rest(E_POINT), T.rest(E_POINT | E_GAME | E_ENDS), T.rest(E_POINT | E_GAME | E_ENDS | E_REST),
  T.rest(E_SET | E_SETBREAK), T.rest(E_SET | E_ENDS | E_SETBREAK), T.rest(E_SET | E_MATCH), T.rest(E_POINT | E_ENDS)],
[0, 0, 1, 2, 3, 3, 0, 1], 'rest(): none, ends, 90 s, set break (first), none at the match end')

// ---- 18. Packing ------------------------------------------------------------------------------
{
  let seed = 7
  const rand = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648)
  for (const n of [0, 1, 14, 15, 16, 30, 31, 400]) {
    const log = Array.from({ length: n }, () => Math.floor(rand() * 3))
    const packed = T.pack(log, n)
    eq(packed.length, Math.ceil(n / 15), `18: pack(${n}): ${Math.ceil(n / 15)} numbers`)
    ok(packed.every((v) => Number.isInteger(v) && v >= 0 && v < 2 ** 31), `18: pack(${n}): 32-bit Numbers`)
    eq(T.unpack(packed, n), log, `18: unpack(pack(log, ${n}))`)
  }
  eq(T.pack([1], 1), [1], '18: the first code in the lowest digits')
  eq(T.pack([0, 1, 2], 3), [4 + 32], '18: base 4')
  const full = Array(15).fill(2)
  eq(T.pack(full, 15), [2 * (4 ** 15 - 1) / 3], '18: 15 switch codes in one Number')
  eq(T.pack([1, 0, 2, 3], 2), [1], '18: pack() takes only the first n')
}

// ---- 19. Labels in a tiebreak, the open set ------------------------------------------------
{
  const m = new Match(BO3)
  m.play(alt('M', 'O', 12) + 'mmmmo')
  eq([m.text(), T.status(m.fmt, m.st)], [['4', '1'], T.ST_TB7], '19: tiebreak points are plain numbers')
  eq(T.sets(m.st), [[6, 6, 4, 1, 3]], '19: an open tiebreak set shows its points')
  const n = new Match(BO3)
  n.play(alt('M', 'O', 9) + 'M' + alt('M', 'O', 5) + 'mo')
  eq(T.sets(n.st), [[6, 4, 0, 0, 0], [3, 2, 0, 0, 3]], '19: sets() adds the current set as kind 3')
  const o = new Match(BO3)
  o.play('m')
  eq(T.sets(o.st), [], '19: no games yet: no open set')
  const p = new Match(BO3)
  p.play('MMMMMM' + 'OOOOOO')
  eq(T.sets(p.st), [[6, 0, 0, 0, 0], [0, 6, 0, 0, 0]], '19: a match tiebreak at 0-0 is not shown')
  p.play('mmo')
  eq(T.sets(p.st).at(-1), [0, 0, 2, 1, 3], '19: a match tiebreak in progress is [0, 0, its points, 3]')
}

// ---- 20. The golden fixture (shared with the phone's formatter tests) -----------------------
/** The documented score text (design §5.5); the phone's formatScore must agree with it. */
function formatSets(rows) {
  return rows.map(([a, b, ta, tb, kind]) => {
    if (kind === T.K_MTB || (kind === T.K_OPEN && a + b === 0 && ta + tb > 0)) return `${ta}-${tb}`
    if (kind === T.K_TB) return `${a}-${b}(${Math.min(ta, tb)})`
    return `${a}-${b}`
  }).join(' ')
}
const fixture = JSON.parse(readFileSync(join(GARMIN, 'tools/fixtures/tennis-golden.json'), 'utf8'))
let phoneFormat = null
{
  const file = join(GARMIN, '../src/core/tennisScore.ts')
  if (existsSync(file)) {
    try {
      const mod = await import(pathToFileURL(file).href)
      phoneFormat = typeof mod.formatScore === 'function' ? mod.formatScore : null
    } catch (e) {
      notes.push(`src/core/tennisScore.ts did not load in Node (${e.code || e.message}); the vitest suite checks it`)
    }
  }
}
eq(fixture.cases[0].score, '6-4 3-6 10-8', '20: the golden score')
for (const c of fixture.cases) {
  const m = new Match(c.f)
  let refused = 0
  for (const code of c.log) if (m.press(code) & E_REFUSED) refused++
  eq(refused, 0, `20 ${c.name}: every entry applies`)
  eq([m.n, c.pn], [c.log.length, c.log.length], `20 ${c.name}: pn`)
  eq(T.sets(m.st), c.g, `20 ${c.name}: sets()`)
  eq(T.result(m.st), c.r, `20 ${c.name}: result`)
  eq([m.st[S_TPM], m.st[S_TPO]], c.pw, `20 ${c.name}: points won`)
  eq(T.pack(m.log, m.n), c.pl, `20 ${c.name}: packed log`)
  eq(T.unpack(c.pl, c.pn), c.log, `20 ${c.name}: unpacked log`)
  eq(formatSets(c.g), c.score, `20 ${c.name}: score text`)
  if (phoneFormat) eq(phoneFormat(c.g), c.score, `20 ${c.name}: the phone's formatScore`)
}

// ---- 16. Fuzz ---------------------------------------------------------------------------------
{
  const MATCHES = Number(process.env.TENNIS_FUZZ_MATCHES || 2000)
  let seed = 20261210
  const rand = () => {
    // mulberry32
    seed = (seed + 0x6d2b79f5) | 0
    let t = seed
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
  const t0 = performance.now()
  let steps = 0
  let undos = 0
  let redos = 0
  let refusals = 0
  let won = 0
  const seen = new Set()
  const bad = []
  const fail = (what, m) => {
    if (bad.length < 10) bad.push(`16: ${what} (fmt ${m.fmt}, log ${m.log.slice(0, m.n).join('')})`)
  }
  for (let g = 0; g < MATCHES && bad.length === 0; g++) {
    const fmt = [rand() < 0.5 ? 1 : 3, rand() < 0.7 ? 1 : 0, rand() < 0.8 ? 1 : 0, rand() < 0.6 ? 1 : 0, rand() < 0.5 ? 0 : 1, rand() < 0.2 ? 1 : 0]
    const need = fmt[0] === 1 ? 1 : 2
    const pMe = 0.3 + 0.4 * rand()
    const m = new Match(fmt)
    let lastUndo = false
    let after = 0
    for (let step = 0; step < 5000 && after < 4; step++) {
      steps++
      const r = rand()
      if (lastUndo && r < 0.03) {
        m.redo()
        redos++
        lastUndo = false
      } else if (r < 0.1) {
        lastUndo = m.undo()
        undos++
      } else {
        lastUndo = false
        const code = r < 0.11 ? L_SWAP : rand() < pMe ? L_ME : L_OPP
        const before = T.copy(m.st)
        const ev = m.press(code)
        if (ev & E_REFUSED) {
          refusals++
          if (!m.st[S_DONE] || !same(m.st, before)) fail('a refused entry changed the state', m)
        }
      }
      const st = m.st
      const f = m.full()
      if (!same(st, f.st)) fail('checkpoint replay != full replay', m)
      if (m.n > 0 && m.ev !== f.ev) fail('replay events differ', m)
      let pm = 0
      let po = 0
      for (let i = 0; i < m.n; i++) {
        if (m.log[i] === L_ME) pm++
        else if (m.log[i] === L_OPP) po++
      }
      if (st[S_TPM] !== pm || st[S_TPO] !== po) fail('points won != point codes', m)
      if (st[S_N] !== m.n || st[S_CK] > m.n) fail('log counters', m)
      const rows = Array.from({ length: st[S_SET] }, (_, i) => m.row(i))
      if (fmt[2] && (st[S_GM] > 7 || st[S_GO] > 7 || rows.some((r) => r[0] > 7 || r[1] > 7))) fail('games > 7 with tiebreaks', m)
      if (st[S_SM] > need || st[S_SO] > need || st[S_SET] > 3) fail('too many sets', m)
      if (st[S_DONE]) {
        if (st[S_WIN] < 0 || st[S_SM + st[S_WIN]] !== need) fail('S_DONE without a winner', m)
        after++
      } else {
        if (st[S_WIN] !== -1 || st[S_SM] >= need || st[S_SO] >= need) fail('a winner while the match goes on', m)
        after = 0
      }
      if (st[S_TB] === T.TB_7 && !(st[S_GM] === 6 && st[S_GO] === 6 && fmt[2])) fail('a tiebreak to 7 off 6-6', m)
      if (st[S_TB] === T.TB_10 && !(st[S_SM] === 1 && st[S_SO] === 1 && fmt[0] === 3 && fmt[3])) fail('a match tiebreak off 1-1', m)
      if (st[S_TB] !== T.TB_NONE && st[S_SRV] !== st[S_TBF]) fail('S_SRV != S_TBF in a tiebreak', m)
      if (st[S_TB] === T.TB_NONE && fmt[1] === 0 && (st[S_PM] > 3 || st[S_PO] > 3)) fail('no-ad points past 3', m)
      if (m.cks.length > 3) fail('more than 3 checkpoints', m)
      const sum = rows.reduce((s, r) => s + (r[0] > r[1] ? 1 : 0), 0)
      if (sum !== st[S_SM] || rows.length - sum !== st[S_SO]) fail('history rows disagree with the sets won', m)
      for (const r of rows) {
        const [a, b, ta, tb, kind] = r
        const okRow = kind === T.K_SET ? Math.max(a, b) >= 6 && Math.abs(a - b) >= 2
          : kind === T.K_TB ? Math.max(a, b) === 7 && Math.min(a, b) === 6 && Math.max(ta, tb) >= 7 && Math.abs(ta - tb) >= 2 && (ta > tb) === (a > b)
            : kind === T.K_MTB ? a + b === 1 && Math.max(ta, tb) >= 10 && Math.abs(ta - tb) >= 2 && (ta > tb) === (a > b)
              : false
        if (!okRow) fail(`history row ${r}`, m)
      }
    }
    if (m.st[S_DONE]) won++
    seen.add(`${fmt.slice(0, 4)}:${m.st[S_DONE] ? m.row(m.st[S_SET] - 1)[4] : 'open'}`)
    eq(T.unpack(T.pack(m.log, m.n), m.n), m.log.slice(0, m.n), `16: match ${g}: pack round trip`)
  }
  const ms = performance.now() - t0
  for (const b of bad) failures.push(b)
  checked += steps
  ok(won > MATCHES * 0.95, `16: most fuzz matches end (${won} of ${MATCHES})`)
  ok(MATCHES < 2000 || (seen.has('3,1,1,1:2') && seen.has('3,1,1,0:1') && seen.has('1,0,0,0:0')), '16: the fuzz reaches match tiebreaks, tiebreak sets and long sets')
  ok(ms < 10_000, `16: the fuzz takes under 10 s (${Math.round(ms)} ms)`)
  notes.push(`fuzz: ${MATCHES} matches, ${steps} steps (${undos} undos, ${redos} redos, ${refusals} refused), ${Math.round(ms)} ms`)
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
for (const n of notes) console.log(`  · ${n}`)
console.log(`tennis engine: ${checked} checks`)
