#!/usr/bin/env node
// The phone's session clock on the watch (sync v4, docs/V3-CONTRACTS.md §15, D38): runs
// source/Clock.mc as JavaScript. The offset is bounded from both sides (a state's `tp` gives the
// lower bound, the phone's echo of a watch message the upper), the bounds loosen by 100 ppm,
// L > U restarts them, the screen's offset slews 100 ms a second at most and jumps past 1.5 s,
// and the display helpers round as the screen does. A simulated link with random transit and a
// drifting phone clock checks that the bounds always hold the true offset and that the screen
// agrees with the phone within half a second once messages went both ways (target T5).
// tools/check.mjs runs this file too.
//
// Usage: node workout-app/garmin/tools/clock.test.mjs   (exit code 1 on a failure)

import { loadModule } from './mc-module.mjs'

const C = loadModule('source/Clock.mc', 'Clock')
const failures = []
let checked = 0
const expect = (got, want, what) => {
  checked++
  if (got !== want) failures.push(`${what}: got ${got}, want ${want}`)
}
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}
const { L, U, HAS_L, HAS_U, OFF } = C

// ---- div, drift ---------------------------------------------------------------------------
// Monkey C divides Numbers toward zero; div does the same in JavaScript.
expect(C.div(7, 2), 3, 'div 7 / 2')
expect(C.div(6, 3), 2, 'div 6 / 3')
expect(C.div(0, 1000), 0, 'div 0')
expect(C.div(-7, 2), -3, 'div -7 / 2 truncates toward zero')
expect(C.div(-6, 3), -2, 'div -6 / 3 exact')
expect(C.div(-1500, 1000), -1, 'div -1500 / 1000')
expect(C.div(-999, 1000), 0, 'div -999 / 1000')
expect(C.div(-1000, 1000), -1, 'div -1000 / 1000')
expect(C.div(7, -2), -3, 'div by a negative')
expect(C.drift(100_000), 10, '100 s loosens a bound by 10 ms (100 ppm)')
expect(C.drift(9_999), 0, 'under 10 s: nothing yet')
expect(C.drift(10_000), 1, '10 s: 1 ms')
expect(C.drift(-5_000), 0, 'a negative interval never tightens')

// ---- display helpers ------------------------------------------------------------------------
expect(C.ceilS(0), 0, 'ceilS 0')
expect(C.ceilS(-1), 0, 'ceilS -1 ms (overtime)')
expect(C.ceilS(-60_000), 0, 'ceilS a minute over')
expect(C.ceilS(1), 1, 'ceilS 1 ms')
expect(C.ceilS(999), 1, 'ceilS 999 ms')
expect(C.ceilS(1_000), 1, 'ceilS exactly 1 s')
expect(C.ceilS(1_001), 2, 'ceilS 1 s + 1 ms')
expect(C.ceilS(120_000), 120, 'ceilS 2 min')
expect(C.elapsedS(60_000, 60_000), 0, 'elapsedS at the start')
expect(C.elapsedS(60_000, 59_999), 0, 'elapsedS 1 ms before the start')
expect(C.elapsedS(60_000, 58_500), 0, 'elapsedS 1.5 s before the start')
expect(C.elapsedS(60_000, 60_999), 0, 'elapsedS 999 ms in')
expect(C.elapsedS(60_000, 61_000), 1, 'elapsedS exactly 1 s')
expect(C.elapsedS(60_000, 61_001), 1, 'elapsedS 1 s + 1 ms')
expect(C.elapsedS(60_000, 93_999), 33, 'elapsedS 33.999 s')
expect(C.leftMs(150_000, 149_000), 1_000, 'leftMs before the end')
expect(C.leftMs(150_000, 151_000), -1_000, 'leftMs in overtime')

// ---- the state ----------------------------------------------------------------------------
{
  const c = C.make()
  expect(c.length, 9, 'nine numbers')
  ok(c.every((v) => v === 0), 'a new clock is all zeros')
  expect(C.known(c), false, 'a new clock is not known')
  expect(C.pressTime(c, 5_000), -1, 'no phone time before a state')
  C.slew(c, 1_000)
  expect(C.known(c), false, 'nothing to slew toward before a state')
}

// ---- first L only: the estimate is L + 500 ------------------------------------------------
// Watch timer 5 000 000 at receipt, phone session ms 60 000 at sending.
{
  const c = C.make()
  C.onState(c, 60_000, 5_000_000, false, 0, 0)
  expect(c[HAS_L], 1, 'a state gives L')
  expect(c[L], 60_000 - 5_000_000, 'L = tp - t3')
  expect(c[HAS_U], 0, 'no echo, no U')
  expect(C.estimate(c), 60_000 - 5_000_000 + 500, 'only L: 500 ms of transit assumed')
  expect(C.known(c), false, 'not on screen before the slew')
  C.slew(c, 5_000_000)
  expect(C.known(c), true, 'the first slew jumps to the estimate')
  expect(c[OFF], 60_000 - 5_000_000 + 500, 'offD = estimate')
  expect(C.phoneNow(c, 5_000_000), 60_500, 'phone now = tp + 500 at receipt')
  expect(C.pressTime(c, 5_001_000), 61_500, 'pt = pl + offD')
  // A second state with a slower transit does not lower L.
  C.onState(c, 62_000, 5_003_000, false, 0, 0) // 1 s slower than the first
  expect(c[L], 60_000 - 5_000_000, 'L keeps the tightest sample')
  // A faster one raises it.
  C.onState(c, 64_000, 5_003_900, false, 0, 0) // 100 ms faster
  expect(c[L], 64_000 - 5_003_900, 'a tighter sample raises L')
}

// ---- L and U give the midpoint --------------------------------------------------------------
// True offset OFF0: the watch sends at 5 000 000 (400 ms up), the phone replies 100 ms after
// receipt (600 ms down) and echoes the watch's t0 with its receipt time.
const OFF0 = -4_939_000
const exchange = (c, t0, up, gap, down, echo = true) => {
  const tr = t0 + OFF0 + up
  const tp = tr + gap
  const t3 = tp - OFF0 + down
  C.onState(c, tp, t3, echo, t0, tr)
  return t3
}
{
  const c = C.make()
  const t3 = exchange(c, 5_000_000, 400, 100, 600)
  expect(c[HAS_U], 1, 'an echo gives U')
  expect(c[L], OFF0 - 600, 'L is the truth minus the down transit')
  expect(c[U], OFF0 + 400, 'U is the truth plus the up transit')
  expect(C.estimate(c), OFF0 + (400 - 600) / 2, 'the estimate is the middle')
  ok(c[L] <= OFF0 && OFF0 <= c[U], 'the bounds hold the truth')
  C.slew(c, t3)
  expect(c[OFF], OFF0 - 100, 'the screen starts at the middle')
  // Symmetric transit: exact.
  const d = C.make()
  exchange(d, 5_000_000, 700, 50, 700)
  expect(C.estimate(d), OFF0, 'equal transit both ways: the exact offset')
  // An echo of another run (aw != ws) is passed as echo = false: no U.
  const e = C.make()
  exchange(e, 5_000_000, 400, 100, 600, false)
  expect(e[HAS_U], 0, 'no echo of this run: no U')
  // An echo from the future of this watch's timer (another run's t0) is not used.
  const f = C.make()
  C.onState(f, 60_000, 5_000_000, true, 5_100_000, 60_000)
  expect(f[HAS_U], 0, 'an echo stamped after the receipt is ignored')
}

// ---- drift loosens the bounds ---------------------------------------------------------------
{
  const c = C.make()
  exchange(c, 5_000_000, 400, 100, 600)
  const l0 = c[L]
  const u0 = c[U]
  // 100 s later a slow exchange (3 s each way): its samples are looser than the kept bounds,
  // which have loosened by 10 ms each.
  exchange(c, 5_100_000, 3_000, 100, 3_000)
  expect(c[L], l0 - 10, 'L loosens by 10 ms over 100 s')
  expect(c[U], u0 + 10, 'U loosens by 10 ms over 100 s')
  // 1000 s later: 100 ms each.
  exchange(c, 6_100_000, 3_000, 100, 3_000)
  expect(c[L], l0 - 110, 'L loosens 100 ms more over 1000 s')
  expect(c[U], u0 + 110, 'U loosens 100 ms more over 1000 s')
  // The echo's own age counts: an echo 60 s old at the state is loosened by 6 ms.
  const d = C.make()
  const tr = 5_000_000 + OFF0 + 400
  C.onState(d, tr + 60_000, tr + 60_000 - OFF0 + 600, true, 5_000_000, tr)
  expect(d[U], OFF0 + 400 + 6, 'an echo taken 60 s before the state is 6 ms looser')
}

// ---- L > U: the phone's clock jumped ------------------------------------------------------
{
  // Forward 5 s, a state without an echo: L passes U, both restart from this state (L only).
  const c = C.make()
  exchange(c, 5_000_000, 400, 100, 600)
  const tp = 5_010_000 + OFF0 + 5_000
  C.onState(c, tp, 5_010_000 + 600, false, 0, 0)
  expect(c[HAS_U], 0, 'a jump forward without an echo drops U')
  expect(c[L], tp - 5_010_600, 'L restarts from this state')
  expect(C.estimate(c), tp - 5_010_600 + 500, 'the estimate is L + 500 again')
  C.slew(c, 5_010_600)

  // Back 5 s with a fresh echo in the new frame: L (old, high) passes U, both restart from
  // this message's samples.
  const d = C.make()
  exchange(d, 5_000_000, 400, 100, 600)
  const off = OFF0 - 5_000
  const t0 = 5_020_000
  const tr = t0 + off + 300
  const tp2 = tr + 100
  const t3 = tp2 - off + 300
  C.onState(d, tp2, t3, true, t0, tr)
  expect(d[L], tp2 - t3, 'a jump back restarts L from this state')
  expect(d[U], tr - t0, 'and U from its echo')
  expect(C.estimate(d), off, 'the new offset')

  // Back 5 s, first without an echo: nothing shows it yet (L keeps its older, higher sample,
  // loosened by drift only, and U still fits) ...
  const e = C.make()
  exchange(e, 5_000_000, 400, 100, 600)
  const lBefore = e[L]
  const offB = OFF0 - 5_000
  C.onState(e, 5_030_000 + offB, 5_030_500, false, 0, 0)
  ok(e[L] <= lBefore && e[L] >= lBefore - 5, 'a jump back alone lowers L by drift only')
  expect(e[HAS_U], 1, 'and U still holds')
  // ... then the first echo in the new frame restarts both.
  const t0B = 5_031_000
  const trB = t0B + offB + 300
  const tpB = trB + 100
  C.onState(e, tpB, tpB - offB + 300, true, t0B, trB)
  expect(C.estimate(e), offB, 'the first echo after a jump back restarts the bounds')
  // Now the phone echoes its old receipt but L moved above it: a stale echo is dropped.
  const f = C.make()
  exchange(f, 5_000_000, 400, 100, 600)
  const tpF = 5_060_000 + OFF0 + 8_000 // forward 8 s
  C.onState(f, tpF, 5_060_400, true, 5_000_000, 5_000_000 + OFF0 + 400)
  expect(f[HAS_U], 0, 'a stale echo below the new L is dropped')
  expect(f[L], tpF - 5_060_400, 'L restarts')
}

// ---- slew: 100 ms per second at most, a jump past 1.5 s -------------------------------------
function slewWalk(gapMs, { tick = 250, until = 30_000 } = {}) {
  const c = C.make()
  C.onState(c, 60_000, 5_000_000, false, 0, 0)
  C.slew(c, 5_000_000)
  const start = c[OFF]
  // A tighter lower bound moves the estimate by gapMs (an echo would do the same).
  c[L] += gapMs
  const target = C.estimate(c)
  const seen = [start]
  let reachedAt = null
  for (let now = 5_000_000 + tick; now <= 5_000_000 + until; now += tick) {
    C.slew(c, now)
    seen.push(c[OFF])
    if (reachedAt == null && c[OFF] === target) reachedAt = now - 5_000_000
  }
  return { seen, target, start, reachedAt }
}
{
  const { seen, target, reachedAt } = slewWalk(800)
  let maxStep = 0
  for (let i = 1; i < seen.length; i++) maxStep = Math.max(maxStep, Math.abs(seen[i] - seen[i - 1]))
  expect(maxStep, 25, 'a 250 ms tick moves the offset 25 ms at most')
  expect(seen[4] - seen[0], 100, 'one second moves it 100 ms')
  expect(reachedAt, 8_000, '800 ms takes 8 s')
  expect(seen[seen.length - 1], target, 'it ends on the estimate')
}
{
  const { seen, reachedAt } = slewWalk(-300)
  expect(seen[4] - seen[0], -100, 'it slews down as well, 100 ms a second')
  expect(reachedAt, 3_000, '-300 ms takes 3 s')
}
{
  const { seen, target } = slewWalk(1_500)
  expect(seen[1] - seen[0], 25, 'a gap of exactly 1.5 s still slews')
  ok(seen[seen.length - 1] === target, '1.5 s is reached by slewing')
}
{
  const { seen, target } = slewWalk(1_501)
  expect(seen[1], target, 'a gap over 1.5 s jumps at once')
}
{
  const { seen, target } = slewWalk(-1_501)
  expect(seen[1], target, 'a gap under -1.5 s jumps at once')
}
{
  // One long pause between two slews (no ticks): the step covers the whole pause.
  const c = C.make()
  C.onState(c, 60_000, 5_000_000, false, 0, 0)
  C.slew(c, 5_000_000)
  const before = c[OFF]
  c[L] += 700
  C.slew(c, 5_005_000)
  expect(c[OFF] - before, 500, '5 s without a tick: 500 ms of the 700 ms gap at once')
  C.slew(c, 5_007_000)
  expect(c[OFF], C.estimate(c), 'the rest of the gap 2 s later')
}

// ---- the press time uses the screen's offset ------------------------------------------------
{
  const c = C.make()
  C.onState(c, 60_000, 5_000_000, false, 0, 0)
  C.slew(c, 5_000_000)
  const pt1 = C.pressTime(c, 5_000_000)
  c[L] += 1_000 // the estimate moves 1 s: the screen slews meanwhile
  for (let now = 5_000_250; now <= 5_003_000; now += 250) C.slew(c, now)
  const pn = C.phoneNow(c, 5_003_000)
  const pt2 = C.pressTime(c, 5_003_000)
  expect(pn, pt2, 'the screen and the press read the same phone time')
  expect(pt2 - pt1, 3_000 + 300, 'the gap between two presses includes the slew, as on screen')
  // A watch clock behind the phone's reads a press just after the session start as before it:
  // negative, as the gap needs it (the phone clamps it); never -1, which means "no clock".
  const d = C.make()
  C.onState(d, 100, 5_000_000, false, 0, 0)
  C.slew(d, 5_000_000)
  expect(C.pressTime(d, 4_000_000), 4_000_000 + C.estimate(d), 'a press before the session start reads negative')
  expect(C.pressTime(d, 4_000_000) - C.pressTime(d, 4_003_000), -3_000, '... and the gap to the next press stays true')
  expect(C.pressTime(d, -1 - C.estimate(d)), -2, '-1 is never a press time')
}

// ---- another sid: Session starts a new clock ----------------------------------------------
{
  let c = C.make()
  exchange(c, 5_000_000, 400, 100, 600)
  C.slew(c, 5_001_000)
  expect(C.known(c), true, '(known on the old plan)')
  c = C.make()
  ok(c.length === 9 && c.every((v) => v === 0), 'make: nine zeros')
  expect(C.known(c), false, 'a new clock: not known')
  expect(C.pressTime(c, 5_002_000), -1, 'a new clock: no press time')
}

// ---- tight: press times go to the phone only from close bounds ------------------------------
// Found by the radio simulation (src/features/focus/watchCycle.sim.test.ts): a state that waited
// in the mailbox gives a lower bound seconds low, and the estimate between it and U was sent.
{
  const c = C.make()
  expect(C.tight(c), false, 'nothing known: not tight')
  C.onState(c, 60_000, 5_000_000, false, 0, 0)
  expect(C.tight(c), false, 'L alone: not tight')
  C.onState(c, 60_100, 5_000_100, true, 4_997_900, 59_900) // U - L = 2 000
  expect(c[U] - c[L], C.SPREAD_MS, 'bounds 2 s apart')
  expect(C.tight(c), false, 'the screen\'s offset not set yet: not tight')
  C.slew(c, 5_000_100)
  expect(C.tight(c), true, '2 s apart: tight')
  const e = C.make()
  C.onState(e, 60_000, 5_000_000, true, 4_997_900, 59_901) // U - L = 2 001
  C.slew(e, 5_000_000)
  expect(C.tight(e), false, '2 001 ms apart: not tight')
  const d = C.make()
  C.onState(d, 50_000, 5_000_000, true, 4_999_000, 59_100) // a mailbox state: L 10 s low, U fine
  C.slew(d, 5_000_000)
  ok(d[U] - d[L] > C.SPREAD_MS, 'a mailbox L and its echo: far apart')
  expect(C.tight(d), false, '... not tight')
  C.onState(d, 60_400, 5_000_300, false, 0, 0) // a fresh state raises L
  expect(C.tight(d), true, 'a fresh state: tight')
}

// ---- a simulated link: random transit, a drifting phone clock -----------------------------
// mulberry32: a small seeded generator, so every run checks the same exchanges.
function rng(seed) {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}
function simulate(seed, ppm) {
  const r = rng(seed)
  const T0 = 3_000_000 // watch timer at the start
  const off0 = -T0 + 12_345 // session ms 12 345 at the start
  // The phone's session ms at watch time t: whole ms, drifting by ppm.
  const phone = (t) => t + off0 + Math.floor(((t - T0) * ppm) / 1e6)
  const truth = (t) => phone(t) - t
  const transit = () => 300 + Math.floor(r() * 2_700)
  const END = T0 + 600_000
  // The watch sends every 5 s (heart-rate batches); the phone sends a state every 5 s.
  const ups = []
  for (let t = T0 + 2_500; t < END; t += 5_000) ups.push({ tw: t, at: t + transit() })
  const states = []
  for (let t = T0 + 1_000; t < END; t += 5_000) {
    const heard = ups.filter((u) => u.at <= t).pop()
    states.push({ tp: phone(t), t3: t + transit(), echo: heard ? { tw: heard.tw, tr: phone(heard.at) } : null })
  }
  states.sort((a, b) => a.t3 - b.t3) // crossing states arrive out of order
  const c = C.make()
  // maxRate: the largest move of the screen's offset in one tick that was not a jump (a jump
  // happens only when the estimate is more than 1.5 s away).
  const out = { contained: true, worstAfter60: 0, worstScreen: 0, maxRate: 0, firstErr: null }
  let si = 0
  let prev = null
  for (let now = T0; now < END; now += 250) {
    while (si < states.length && states[si].t3 <= now) {
      const s = states[si++]
      const e = s.echo
      C.onState(c, s.tp, s.t3, e != null, e ? e.tw : 0, e ? e.tr : 0)
      const t = truth(s.t3)
      // 1 ms of slack: the phone's clock is in whole ms.
      if (!(c[L] <= t + 1 && (c[HAS_U] === 0 || t - 1 <= c[U]))) out.contained = false
      if (out.firstErr == null) out.firstErr = C.estimate(c) - t
      if (s.t3 - T0 >= 60_000) out.worstAfter60 = Math.max(out.worstAfter60, Math.abs(C.estimate(c) - t))
    }
    if (c[HAS_L] === 1) {
      const gap = C.estimate(c) - c[OFF]
      C.slew(c, now)
      if (prev != null && Math.abs(gap) <= 1_500) out.maxRate = Math.max(out.maxRate, Math.abs(c[OFF] - prev))
      prev = c[OFF]
      if (now - T0 >= 120_000) out.worstScreen = Math.max(out.worstScreen, Math.abs(C.phoneNow(c, now) - phone(now)))
    }
  }
  return out
}
for (const ppm of [50, -50, 0]) {
  for (const seed of [1, 7, 42, 1234, 99991]) {
    const s = simulate(seed, ppm)
    const what = `link seed ${seed}, phone ${ppm >= 0 ? '+' : ''}${ppm} ppm`
    ok(s.contained, `${what}: the bounds always hold the true offset`)
    ok(s.worstAfter60 <= 500, `${what}: the estimate is within 500 ms after a minute (got ${s.worstAfter60})`)
    ok(s.worstScreen <= 500, `${what}: the screen agrees with the phone within 500 ms (got ${s.worstScreen})`)
    ok(s.maxRate <= 25, `${what}: the screen slews 25 ms a tick at most unless it is 1.5 s off (got ${s.maxRate})`)
    ok(s.firstErr <= 200 && s.firstErr >= -2_500, `${what}: the first estimate is off by 500 ms minus the transit (got ${s.firstErr})`)
  }
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`clock: ${checked} checks`)
