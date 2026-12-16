#!/usr/bin/env node
// The rep counter (source/RepCount.mc, requests §7, D71): runs the class itself as JavaScript
// (tools/mc-class.mjs) on synthetic sets (tools/rep-fixtures.mjs: every movement class, with
// the unrack and the re-rack, pauses, a partial rep, fatigue, noise, a shake) and on every
// recorded set in tools/fixtures/reps/*.json ({hz, mv, truth, x, y, z}; none yet: the owner's
// sets join here, GARMIN.md device checks R1–R7). The accuracy floors below are what the model
// gives today, so a change that makes the counter worse fails; they say nothing of a real wrist.
//
// Usage: node workout-app/garmin/tools/rep-count.test.mjs   (exit code 1 on a failure)
//        REP_SETS=<n> sets the synthetic sets per movement (default 30).

import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { GARMIN } from './mc-module.mjs'
import { installLib, translateClass } from './mc-class.mjs'
import { MOVES, batches, makeSet } from './rep-fixtures.mjs'

/** RepCount.mc as a JavaScript class. */
export function loadRepCount() {
  installLib()
  const src = translateClass('source/RepCount.mc', 'RepCount', { div: true })
  // eslint-disable-next-line no-new-func
  return new Function(`"use strict";
const __div = (a, b) => {
  if (!Number.isInteger(a) || !Number.isInteger(b)) return a / b;
  if (b === 0) throw new Error('Division by zero');
  return Math.trunc(a / b);
};
${src}
return RepCount;`)()
}

const RepCount = loadRepCount()
const failures = []
const notes = []
let checked = 0
const ok = (cond, what) => {
  checked++
  if (!cond) failures.push(what)
}
const pct = (a, n) => `${Math.round((100 * a) / n)}%`

/** The count of one set fed in batches of `per` samples; also the live counts seen. */
function count(set, per = set.hz) {
  const c = new RepCount()
  c.begin(set.mv, set.hz)
  const live = []
  for (const [x, y, z] of batches(set, per)) {
    c.feed(x, y, z)
    live.push(c.live)
  }
  return { got: c.result(), live }
}

const SETS = Number(process.env.REP_SETS ?? 30)
const REPS = [3, 5, 6, 8, 10, 12, 15]
/** The synthetic suite: SETS sets per movement, seeds apart from the ones the tuning used. */
function suite(extra = {}, sets = SETS) {
  const per = {}
  let n = 0
  let exact = 0
  let near = 0
  for (const move of Object.keys(MOVES)) {
    const row = { n: 0, exact: 0, near: 0 }
    for (let s = 1; s <= sets; s++) {
      const set = makeSet(move, {
        seed: 5000 + s * 131 + move.length,
        reps: REPS[s % REPS.length],
        tempo: 1.8 + (s % 5) * 0.5,
        pauseMid: s % 4 === 0,
        partial: s % 6 === 0 ? 0.35 : s % 6 === 3 ? 0.8 : 0,
        ...extra,
      })
      const e = count(set).got - set.truth
      row.n++
      if (e === 0) row.exact++
      if (Math.abs(e) <= 1) row.near++
    }
    per[move] = row
    n += row.n
    exact += row.exact
    near += row.near
  }
  return { per, n, exact, near }
}

// 1. Sets as they happen: the unrack or the dumbbells picked up, the re-rack, a shake.
{
  const r = suite()
  ok(r.exact / r.n >= 0.72, `1: exact on sets with their edges ${pct(r.exact, r.n)} (floor 72%)`)
  ok(r.near / r.n >= 0.95, `1: within one rep on sets with their edges ${pct(r.near, r.n)} (floor 95%)`)
  for (const [move, row] of Object.entries(r.per)) {
    ok(row.near / row.n >= 0.8, `1: ${move} within one rep ${pct(row.near, row.n)} (floor 80%)`)
    ok(row.exact / row.n >= 0.35, `1: ${move} exact ${pct(row.exact, row.n)} (floor 35%)`)
  }
  notes.push(`with edges: exact ${pct(r.exact, r.n)}, within one ${pct(r.near, r.n)} (${r.n} sets; ${Object.entries(r.per).map(([m, x]) => `${m} ${pct(x.exact, x.n)}`).join(', ')})`)
}

// 2. Clean sets (no unrack, no re-rack): the counting itself.
{
  const r = suite({ edges: false }, Math.ceil(SETS / 2))
  ok(r.exact / r.n >= 0.9, `2: exact on clean sets ${pct(r.exact, r.n)} (floor 90%)`)
  ok(r.near / r.n >= 0.98, `2: within one rep on clean sets ${pct(r.near, r.n)} (floor 98%)`)
  notes.push(`clean: exact ${pct(r.exact, r.n)}, within one ${pct(r.near, r.n)}`)
}

// 3. A faster sensor (50 Hz) counts as well.
{
  const r = suite({ hz: 50 }, Math.ceil(SETS / 3))
  ok(r.near / r.n >= 0.93, `3: within one rep at 50 Hz ${pct(r.near, r.n)} (floor 93%)`)
}

// 4. Stillness, a class that is not counted, the edges alone.
{
  for (const move of ['bench', 'curl', 'row']) {
    const still = makeSet(move, { seed: 7, reps: 0, edges: false })
    ok(count(still).got === 0, `4: ${move}: the watch held still counts 0 (got ${count(still).got})`)
    const none = { ...makeSet(move, { seed: 8, reps: 8 }), mv: 0 }
    ok(count(none).got === 0, `4: ${move} as class 0 (not counted) counts 0`)
    const edgesOnly = makeSet(move, { seed: 9, reps: 0 })
    // The unrack, the re-rack and a shake with no rep between can look like a rep or two; the
    // watch logs a count only when it is at least a third of the target (Session.repSuggest).
    ok(count(edgesOnly).got <= 2, `4: ${move}: only the unrack and the re-rack count at most 2 (got ${count(edgesOnly).got})`)
  }
  const c = new RepCount()
  c.begin(1, 25)
  ok(c.result() === 0 && c.live === 0, '4: nothing fed counts 0')
  c.feed([], [], [])
  ok(c.result() === 0, '4: an empty batch counts 0')
  c.begin(99, 25)
  c.feed(...batches(makeSet('bench', { seed: 3, reps: 8 }))[0])
  ok(c.result() === 0, '4: an unknown class counts 0')
}

// 5. A partial rep: below half the range it is not a rep, from half it is.
{
  let right = 0
  let n = 0
  for (const move of ['bench', 'squat', 'curl', 'lateral']) {
    for (const partial of [0.3, 0.8]) {
      for (let s = 1; s <= 5; s++) {
        const set = makeSet(move, { seed: 900 + s, reps: 6, partial, edges: false })
        n++
        if (count(set).got === set.truth) right++
      }
    }
  }
  ok(right / n >= 0.85, `5: a partial last rep counted right in ${pct(right, n)} (floor 85%)`)
}

// 6. The batch size does not change the count; the live count follows the set and ends at it.
{
  for (const move of ['ohp', 'rdl', 'pushdown', 'facepull']) {
    const set = makeSet(move, { seed: 21, reps: 10, edges: false })
    const a = count(set, 1)
    const b = count(set, 25)
    const c = count(set, 7)
    ok(a.got === b.got && b.got === c.got, `6: ${move}: batches of 1, 7 and 25 samples count alike (${a.got}, ${c.got}, ${b.got})`)
    ok(b.live[b.live.length - 1] === b.got, `6: ${move}: the live count ends at the result (${b.live[b.live.length - 1]} vs ${b.got})`)
    ok(Math.max(...b.live) <= set.truth + 1, `6: ${move}: the live count never runs ahead by more than one`)
    const mid = b.live[Math.floor(b.live.length / 2)]
    ok(mid >= 2 && mid < set.truth, `6: ${move}: half way the live count is part way (${mid} of ${set.truth})`)
  }
}

// 7. The recorded sets (the owner's wrist), when there are any.
{
  const dir = join(GARMIN, 'tools/fixtures/reps')
  const files = existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith('.json')) : []
  for (const f of files) {
    const set = JSON.parse(readFileSync(join(dir, f), 'utf8'))
    const got = count(set).got
    ok(Math.abs(got - set.truth) <= 1, `7: ${f}: counted ${got}, truth ${set.truth}`)
  }
  notes.push(files.length ? `recorded sets: ${files.length}` : 'recorded sets: none yet (GARMIN.md R1–R7)')
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
for (const n of notes) console.log(`  · ${n}`)
console.log(`rep counter: ${checked} checks`)
