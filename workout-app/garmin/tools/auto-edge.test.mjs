#!/usr/bin/env node
// The auto-pace edge resend (V3-CONTRACTS §14.3, §14.5): runs source/AutoEdge.mc as JavaScript
// and walks Session.checkAuto's use of it on a fake clock. A lost `ae` / `as` goes out again
// while the phone's states still show the same hold or countdown, 5 s apart, 3 sends at most;
// never without a state after the last send, and never once a state moved on.
// tools/check.mjs runs this file too.
//
// Usage: node workout-app/garmin/tools/auto-edge.test.mjs   (exit code 1 on a failure)

import { loadModule, phases, read } from './mc-module.mjs'

const P = phases()
const A = loadModule('source/AutoEdge.mc', 'AutoEdge', { Proto: P })
const failures = []
let checked = 0
const expect = (got, want, what) => {
  checked++
  if (got !== want) failures.push(`${what}: got ${got}, want ${want}`)
}

/**
 * Session.checkAuto after the edge wait: `states` are the times (ms) a state showing `key` (the same
 * hold or countdown) arrives; `movedAt` a state that moved on. Returns the send times.
 */
function walk({ key = 3 * 8 + P.PH_WORKING, states = [], movedAt = null, until = 40_000, start = 1_500 } = {}) {
  let sent = -1
  let sends = 0
  let sentAt = 0
  let stateAt = -1
  let cur = key
  const out = []
  for (let now = start; now <= until; now += 250) {
    if (states.includes(now)) stateAt = now
    if (movedAt != null && now >= movedAt) {
      stateAt = now
      cur = key + 8 // the phone moved on: another key, whose own 0 is far away
      continue
    }
    if (A.due(cur, sent, sends, sentAt, stateAt, now)) {
      sends = sent === cur ? sends + 1 : 1
      sent = cur
      sentAt = now
      out.push(now)
    }
  }
  return out
}

expect(A.RESEND_MS, 5000, 'the resend wait')
expect(A.MAX_SENDS, 3, 'sends per hold or countdown')

// The phone answers every hello (3 s after each send) with the same hold at 0: three sends, 5 s apart.
{
  const states = []
  for (let t = 4_750; t <= 40_000; t += 3_000) states.push(t)
  const s = walk({ states })
  expect(s.length, 3, 'a lost edge goes out three times in all')
  expect(s[0], 1_500, 'the first send at once')
  expect(s[1] - s[0], 5_000, 'the second 5 s after the first')
  expect(s[2] - s[1], 5_000, 'the third 5 s after the second')
}

// No state after the send (the link is down): one send only, Link retries it.
expect(walk({}).length, 1, 'without a state after the send, no resend')

// A state that arrived before the send does not count.
expect(walk({ states: [1_000] }).length, 1, 'a state from before the send is not an answer')

// The phone took the first one: its state moved on, nothing more goes out.
expect(walk({ states: [4_750], movedAt: 5_000 }).length, 1, 'a state that moved on ends the sends')

// The state shows the same key late (after 5 s): the resend waits for it, then goes at once.
{
  const s = walk({ states: [9_000] })
  expect(s.length, 2, 'a late state still gets one resend')
  expect(s[1], 9_000, 'the resend goes with that state')
}

// A new hold or countdown sends at once, whatever the last one did.
expect(A.due(5, 4, 3, 1_000, 900, 1_100), true, 'another key: the first send at once')
expect(A.due(4, 4, 3, 1_000, 7_000, 9_000), false, 'three sends: no fourth')
expect(A.due(4, 4, 1, 1_000, 2_000, 5_999), false, 'less than 5 s since the send: wait')
expect(A.due(4, 4, 1, 1_000, 2_000, 6_000), true, '5 s and a state after the send: again')
expect(A.due(4, 4, 1, 1_000, 1_000, 6_000), false, 'a state from the send\'s own tick is not an answer')

// Session.checkAuto asks AutoEdge, with the time of the last state applied.
{
  const session = read('source/Session.mc')
  checked++
  if (!/AutoEdge\.due\(key, _edgeSent, _edgeSends, _edgeSentAt, _stateAt, now\)/.test(session)) failures.push('Session.checkAuto must send ae / as through AutoEdge.due')
  checked++
  if (!/_stateAt = now;/.test(session)) failures.push('Session.applyState must note when a state arrived (_stateAt)')
}

if (failures.length) {
  for (const f of failures) console.error(`  ✗ ${f}`)
  process.exit(1)
}
console.log(`auto edge: ${checked} resend checks`)
