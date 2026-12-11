#!/usr/bin/env node
// The watch's message pump, source/Link.mc (design: a press goes out at once and is never
// dropped; V3-WORKOUT-UX §2.8, decision D38). There is no Monkey C test runner, so this runs
// Link.mc itself as JavaScript (tools/mc-class.mjs) against a stand-in transmit and clock
// (tools/watch-sim.mjs).
//
// Usage: node workout-app/garmin/tools/link.test.mjs   (exit code 1 on a failure)

import { makeLink, runner } from './watch-sim.mjs'

const t = runner('link')
const cmd = (c, extra = {}) => ({ t: 'cmd', p: 1, c, rv: 1, ...extra })
const hello = () => ({ t: 'hello', p: 1, av: 3 })
const at = (names) => names.map((n) => Number(n.split(':')[0]))

t.test('a press behind a hello in flight goes the moment the hello is out', () => {
  const L = makeLink()
  L.link.send(hello())
  L.at(100).link.send(cmd('start'))
  t.eq('only the hello is in flight', L.names(), ['0:hello'])
  L.at(900).ok()
  t.eq('start right after', L.names(), ['0:hello', '900:start'])
})

t.test('a log waits LOG_GAP_MS after the start the phone got, then goes by itself', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  L.at(500).ok()
  L.at(1500).link.send(cmd('log', { sk: 5 }))
  t.eq('held for the gap', L.names(), ['0:start'])
  for (let ms = 1750; ms <= 3000; ms += 250) L.tick(ms)
  const sent = at(L.names())
  t.ok('log sent once, 2.2 s after the start was out', L.names().length === 2 && sent[1] - 500 >= 2200 && sent[1] - 500 <= 2450, JSON.stringify(L.names()))
})

t.test('a start the phone cannot take is retried with backoff for 30 s, then dropped', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  let failedAt = null
  for (let ms = 0; ms <= 40000; ms += 250) {
    L.at(ms)
    while (L.env.pending.length) L.err()
    L.tick(ms)
    if (L.link.failed && failedAt == null) failedAt = ms
  }
  const sent = at(L.names())
  const gaps = sent.slice(1).map((s, i) => s - sent[i])
  t.ok('backoff 0.7, 1.4, 2.8 s, then every 5 s', gaps.slice(0, 4).every((g, i) => Math.abs(g - [750, 1500, 3000, 5000][i]) <= 250), JSON.stringify(gaps))
  // The last retry is planned within 30 s of the first try, so it goes at most 5 s later.
  t.ok('no retry planned after 30 s', sent.every((s) => s <= 30000 + 5000 + 250), JSON.stringify(sent))
  t.ok('then dropped', L.link._queue.length === 0)
  t.ok('the link reads as failed after two failures', failedAt != null && failedAt <= 1000, String(failedAt))
})

t.test('the queue full of presses: no room, and nothing is evicted for a new one', () => {
  const L = makeLink()
  for (const c of ['start', 'log', 'start', 'log', 'start', 'log']) L.link.send(cmd(c, { sk: 1 }))
  t.eq('hasRoom', L.link.hasRoom(), false)
  L.link.send(cmd('skip'))
  t.eq('presses kept', L.queue(), ['start', 'log', 'start', 'log', 'start', 'log'])
  const M = makeLink()
  for (const c of ['start', 'reps', 'log', 'start', 'log', 'start']) M.link.send(cmd(c, { sk: 1, v: 3 }))
  t.eq('room when a reps value can go', M.link.hasRoom(), true)
  M.link.send(cmd('log', { sk: 1 }))
  t.eq('the reps value made room', M.queue(), ['start', 'log', 'start', 'log', 'start', 'log'])
})

t.test('a hello waits for no command and replaces a hello still waiting', () => {
  const L = makeLink()
  L.link.send(cmd('reps', { v: 3 }))
  L.link.send(hello())
  t.eq('no hello behind a command (the phone answers it with a state)', L.queue(), ['reps'])
  const M = makeLink()
  M.link.sendAux({ t: 'hr' }, { onHrSent() {} })
  M.link.send(hello())
  M.link.send(hello())
  t.eq('one hello waiting', M.queue(), ['hello'])
})

t.test('callbacks inside transmit drain the queue in one call', () => {
  const L = makeLink({ tx: 'ok' })
  L.link.send(cmd('reps', { v: 3 }))
  L.link.send(cmd('start'))
  t.eq('both out', L.names(), ['0:reps', '0:start'])
  t.eq('nothing left', [L.link._queue.length, L.link._busy], [0, false])
})

t.test('an undo that timed out is not sent twice', () => {
  const L = makeLink()
  L.link.send(cmd('undo'))
  for (let ms = 0; ms <= 20000; ms += 250) L.tick(ms)
  t.eq('one undo', L.names(), ['0:undo'])
  t.eq('dropped', L.link._queue.length, 0)
})

t.test('a heart-rate batch in flight, then a press: the press goes when the batch is out', () => {
  const L = makeLink()
  t.eq('batch sent', L.link.sendAux({ t: 'hr' }, { onHrSent() {} }), true)
  L.at(100).link.send(cmd('start'))
  L.at(700).ok()
  t.eq('press right after', L.names(), ['0:hr', '700:start'])
})

t.test('a message from the phone sends a waiting retry at once', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  L.at(200).err()
  L.at(300).link.heard()
  t.eq('resent on heard()', L.names(), ['0:start', '300:start'])
})

t.test('a newer reps value replaces one waiting, never the one in flight', () => {
  const L = makeLink()
  L.link.send(cmd('reps', { v: 3 }))
  L.link.send(cmd('reps', { v: 4 }))
  L.link.send(cmd('reps', { v: 5 }))
  t.eq('values', L.link._queue.map((m) => m.v), [3, 5])
})

t.test('errors inside transmit: a reps value is tried twice, a start until it is out', () => {
  const L = makeLink({ tx: 'error' })
  L.link.send(cmd('reps', { v: 3 }))
  L.link.send(cmd('start'))
  for (let ms = 0; ms <= 3000; ms += 250) L.tick(ms)
  const reps = L.names().filter((n) => n.endsWith(':reps')).length
  t.eq('reps tries', reps, 2)
  t.eq('the start still waits', L.queue(), ['start'])
})

t.test('no heart-rate batch while a log waits for its gap', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  L.at(100).ok()
  L.at(1000).link.send(cmd('log', { sk: 1 }))
  t.eq('batch refused', L.link.sendAux({ t: 'hr' }, { onHrSent() {} }), false)
})

t.test('a late callback of a transmit that timed out is ignored', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  const first = L.env.pending.shift()
  for (let ms = 0; ms <= 9000; ms += 250) L.tick(ms)
  first.onComplete()
  t.eq('the second copy is still in flight', [L.names().length, L.link._busy, L.link._queue.length], [2, true, 1])
})

t.test('a log sent while the start waits for its retry goes after it', () => {
  const L = makeLink()
  L.link.send(cmd('start'))
  L.at(100).err()
  L.at(200).link.send(cmd('log', { sk: 1 }))
  for (let ms = 250; ms <= 6000; ms += 250) {
    L.tick(ms)
    if (L.env.pending.length) L.ok()
  }
  const names = L.names().map((n) => n.split(':')[1])
  t.eq('order', names, ['start', 'start', 'log'])
})

// ---- Sync v4 (V3-CONTRACTS §15): the cmd slot, t0 at each transmit ----------------------------

const v4 = (cs, extra = {}) => ({ t: 'cmd', p: 1, ws: 7, t0: 0, rv: 1, sid: 's1', cs, ...extra })
const sentAt = (L, i) => L.env.sent[i].msg

t.test('v4: t0 is the watch time of each transmit, retries included', () => {
  const L = makeLink()
  L.at(1000).link.send(v4([[1, 'start', 1, 0, 60000, '', 900]]))
  t.eq('first try', sentAt(L, 0).t0, 100000 + 1000)
  L.at(1200).err()
  for (let ms = 1250; ms <= 2500; ms += 250) L.tick(ms)
  t.eq('the retry carries its own t0', [L.env.sent.length, sentAt(L, 1).t0 - sentAt(L, 0).t0 >= 700], [2, true])
  t.eq('a message without t0 gets none', (() => { const M = makeLink(); M.link.send(cmd('end')); return 't0' in M.env.sent[0].msg })(), false)
})

t.test('v4: a heart-rate batch gets its t0 at transmit too', () => {
  const L = makeLink()
  L.at(3000)
  L.link.sendAux({ t: 'hr', p: 1, ws: 7, t0: 0 }, { onHrSent() {} })
  t.eq('t0', sentAt(L, 0).t0, 100000 + 3000)
})

t.test('v4: a newer list replaces the one waiting; the one in flight is not touched', () => {
  const L = makeLink()
  L.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  L.at(100).link.send(v4([[1, 'start', 1, 0, 1, '', 1], [2, 'log', 1, 0, 2, '', 2]]))
  L.at(200).link.send(v4([[1, 'start', 1, 0, 1, '', 1], [2, 'log', 1, 0, 2, '', 2], [3, 'reps', 2, 9, 3, '', 3]]))
  t.eq('one in flight, one waiting', L.link._queue.length, 2)
  L.at(300).ok()
  t.eq('then the newest list, alone', L.env.sent.map((x) => x.msg.cs.length), [1, 3])
})

t.test('v4: a list waiting for its retry is replaced, and goes at the retry', () => {
  const L = makeLink()
  L.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  L.at(100).err()
  L.at(200).link.send(v4([[1, 'start', 1, 0, 1, '', 1], [2, 'log', 1, 0, 2, '', 2]]))
  t.eq('still one waiting', L.link._queue.length, 1)
  for (let ms = 250; ms <= 1500; ms += 250) L.tick(ms)
  t.eq('the retry sends the newer list', L.env.sent.map((x) => x.msg.cs.length), [1, 2])
})

// Found by the radio simulation (src/features/focus/watchCycle.sim.test.ts): the old list was
// retried while a newer one, with every press it carried, waited behind it.
t.test('v4: a list that failed is not retried while a newer one waits: the newer one goes', () => {
  const L = makeLink()
  L.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  L.at(100).link.send(v4([[1, 'start', 1, 0, 1, '', 1], [2, 'log', 1, 0, 2, '', 2]]))
  L.at(200).err()
  for (let ms = 250; ms <= 3000; ms += 250) {
    L.tick(ms)
    while (L.env.pending.length) L.at(ms).ok()
  }
  t.eq('the newer list next, the old one never again', L.env.sent.map((x) => x.msg.cs.length), [1, 2])
  t.eq('and it went at once', L.env.sent[1].at - L.env.sent[0].at <= 500, true)
})

t.test('v4: one retry, then dropped (Session sends the pending presses again itself)', () => {
  const L = makeLink()
  L.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  for (let ms = 0; ms <= 10000; ms += 250) {
    L.at(ms)
    while (L.env.pending.length) L.err()
    L.tick(ms)
  }
  t.eq('two tries', L.env.sent.length, 2)
  t.eq('then gone', [L.link._queue.length, L.link.failed], [0, true])
})

t.test('v4: no hello behind a list; a list is never dropped to make room', () => {
  const L = makeLink()
  L.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  L.link.send({ t: 'hello', p: 1, av: 4, ws: 7, t0: 0 })
  t.eq('no hello queued', L.link._queue.map((m) => m.t), ['cmd'])
  const M = makeLink()
  M.link.send(cmd('end'))
  M.link.send(v4([[1, 'start', 1, 0, 1, '', 1]]))
  for (const c of ['pause', 'resume', 'pause', 'resume', 'pause']) M.link.send(cmd(c))
  t.eq('full: the oldest pause made room, the list stays', M.link._queue.map((m) => (m.cs ? 'list' : m.c)),
    ['end', 'list', 'resume', 'pause', 'resume', 'pause'])
})

t.done()
