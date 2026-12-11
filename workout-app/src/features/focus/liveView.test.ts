// @vitest-environment node
/**
 * liveView (V3-WORKOUT-UX §2.2–2.3) over the cases of __fixtures__/liveViewCases.ts, and the
 * shared fixture __fixtures__/liveView.json that WorkoutLiveViewTest (native) runs too.
 *
 * Regenerate the JSON after changing a case or the selector:
 *   UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts
 */
import { describe, expect, it } from 'vitest'
import {
  BASE_PLANS,
  DISPLAY_KEYS,
  LIVE_VIEW_CASES,
  PLAN_OPTIONS,
  PREDICTED_KEYS,
  PRESS_CASES,
  PRESS_CASES_V4,
  T0,
  WATCH_CASES,
  WS,
  buildLiveViewFixture,
  caseInput,
  displayOf,
  pressState,
  runWatchCase,
  type BasePlanKey,
  type PressCase,
} from './__fixtures__/liveViewCases'
import { LIVE_VIEW_KEYS, liveView, snapshotGoValues, type LiveView } from './liveView'
import { focusReducer, initFocusState } from './machine'
import { toSessionPlan, toSnapshot, toWatchState } from './sessionPlan'
import {
  WATCH_V4_KEYS,
  isWatchEntry,
  isWatchRunBefore,
  resolveWatchBatch,
  stripWatchV4,
  watchAckOnMessage,
  watchAckOnSnapshot,
  watchEntryToNative,
  withWatchSync,
  type NativeCommand,
  type WatchAck,
  type WatchBatchHost,
  type WatchBatchView,
  type WatchEntry,
  type WatchStateV4,
} from '@/native/workoutSession'

const FILES = import.meta.glob<string>('./__fixtures__/liveView.json', { eager: true, query: '?raw', import: 'default' })
const FILE_URL = new URL('./__fixtures__/liveView.json', import.meta.url)
const fixtureText = () => JSON.stringify(buildLiveViewFixture(), null, 1) + '\n'

describe('liveView cases', () => {
  it('has at least 40 cases with unique names', () => {
    expect(LIVE_VIEW_CASES.length).toBeGreaterThanOrEqual(40)
    expect(new Set(LIVE_VIEW_CASES.map((c) => c.name)).size).toBe(LIVE_VIEW_CASES.length)
  })

  for (const c of LIVE_VIEW_CASES) {
    it(c.name, () => {
      const { plan, snapshot } = caseInput(c)
      const view = liveView(plan, snapshot, c.now)
      expect(view).toMatchObject(c.expect)
      expect(Object.keys(view).sort()).toEqual([...LIVE_VIEW_KEYS].sort())
    })
  }

  it('covers every display state and every flag, both ways', () => {
    const views = LIVE_VIEW_CASES.map((c) => {
      const { plan, snapshot } = caseInput(c)
      return liveView(plan, snapshot, c.now)
    })
    for (const s of ['go', 'rest', 'working', 'done'] as const) expect(views.some((x) => x.state === s), s).toBe(true)
    const flags = ['last10', 'late', 'intro', 'nextExercise', 'started', 'lastSet', 'superset', 'drop', 'paused', 'pr', 'justLogged'] as const satisfies readonly (keyof LiveView)[]
    for (const f of flags) {
      expect(views.some((x) => x[f] === true), `${f} true`).toBe(true)
      expect(views.some((x) => x[f] === false && x.state !== 'done'), `${f} false`).toBe(true)
    }
  })
})

describe('the start-then-done press cases (3.0.1, §2.6; replayed by WorkoutLiveViewTest too)', () => {
  it('has unique names and covers both guards both ways', () => {
    expect(new Set(PRESS_CASES.map((c) => c.name)).size).toBe(PRESS_CASES.length)
    expect(PRESS_CASES.length).toBeGreaterThanOrEqual(12)
  })

  for (const c of PRESS_CASES) it(c.name, () => expect(pressView(c)).toMatchObject(c.expect))
})

function pressView(c: PressCase) {
  const { after } = pressState(c)
  const base = BASE_PLANS[c.plan]
  return liveView(toSessionPlan(base, after, PLAN_OPTIONS), toSnapshot(base, after), c.now)
}

describe('D38 press cases (pressesV4: wg, Cancel set, End rest by set)', () => {
  for (const c of PRESS_CASES_V4) it(c.name, () => expect(pressView(c)).toMatchObject(c.expect))
})

/* ── D38 sync v4: the fixture's `watch` section (design §10.2) ── */

const RUNS = WATCH_CASES.map((spec) => ({ spec, ...runWatchCase(spec) }))
/** stepKey of a set of a base plan (exercise index × 100 + set index). */
function skOf(plan: BasePlanKey, setId: string): number {
  const exercises = BASE_PLANS[plan].exercises
  for (let i = 0; i < exercises.length; i++) {
    const j = exercises[i].sets.findIndex((x) => x.setId === setId)
    if (j >= 0) return i * 100 + j
  }
  throw new Error(setId)
}
const inboxLabel = (x: { ignored: boolean; override: boolean; undo: string | null }) => (x.ignored ? 'ignored' : (x.undo ?? (x.override ? 'override' : 'ok')))
/** The cases whose prediction the phone's reply does not confirm key for key, and why. */
const NOT_CONFIRMED: Record<string, string> = {
  WC3: 'blocked: nothing sent',
  WC10: 'no press',
  WC16: 'undo: never predicted',
  WC17: 'Cancel set: never predicted',
  WC17b: 'Cancel set: never predicted',
  WC18: 'the app moved on: override',
  WC20: 'degraded REST: no nn',
  WC20b: 'phone only',
  WC23: 'another session',
  WC25: 'legacy',
  WC25b: 'legacy',
  WC25c: 'legacy',
}

describe('D38 watch sync v4 cases (fixture `watch`; WorkoutWatchSyncTest and the watch replay them)', () => {
  it('has unique ids and covers the design cases WC1–WC25', () => {
    expect(new Set(WATCH_CASES.map((c) => c.id)).size).toBe(WATCH_CASES.length)
    for (let i = 1; i <= 25; i++) expect(WATCH_CASES.some((c) => c.id.startsWith(`WC${i}`) && /^WC\d+[ab]?$/.test(c.id)), `WC${i}`).toBe(true)
  })

  for (const { spec, out } of RUNS) {
    it(`${spec.id}: ${spec.name}`, () => {
      const e = spec.expect
      const sent = out.sent.map((x) => (Array.isArray(x) ? x[1] : x.c))
      if (e.sent) expect(sent).toEqual(e.sent)
      expect(out.blocked).toEqual(e.blocked ?? [])
      if (e.display) {
        const { set, ...keys } = e.display
        expect(out.display).toMatchObject(keys)
        if (set !== undefined) expect(out.display.sk).toBe(set == null ? -1 : skOf(spec.plan, set))
      }
      if (e.applied) expect(out.batches.flatMap((b) => b.entries.map((x) => x.applied))).toEqual(e.applied)
      if (e.phone) {
        const { set, ...keys } = e.phone
        expect(out.phone_after).toMatchObject(keys)
        if (set !== undefined) expect(out.phone_after?.sk).toBe(skOf(spec.plan, set))
      }
      expect(out.override).toBe(e.override ?? false)
      if (e.gap != null) expect(out.gap).toBe(e.gap)
      if (e.inbox) expect(out.inbox.map(inboxLabel)).toEqual(e.inbox)
      for (const k of DISPLAY_KEYS) expect(out.display, k).toHaveProperty(k)
    })
  }

  it('every prediction the phone confirms already shows what the phone sends (PREDICTED_KEYS; ps / re within `gap`)', () => {
    const confirmed = RUNS.filter(({ spec }) => !(spec.id in NOT_CONFIRMED))
    expect(confirmed.length).toBeGreaterThanOrEqual(15)
    for (const { spec, out } of confirmed) {
      expect(out.phone_after, spec.id).not.toBeNull()
      const phone = displayOf(out.phone_after!)
      for (const k of PREDICTED_KEYS) expect(out.display[k], `${spec.id} ${k}`).toEqual(phone[k])
      for (const k of ['ps', 're'] as const) if (phone[k] != null) expect(Math.abs((out.display[k] as number) - (phone[k] as number)), `${spec.id} ${k}`).toBeLessThanOrEqual(out.gap)
      // After the reply, the watch shows the phone's state.
      expect(out.inbox[out.inbox.length - 1].display, spec.id).toEqual(phone)
    }
  })

  it('after the last state the watch shows the phone’s phase, set and sets done', () => {
    for (const { spec, out } of RUNS) {
      const last = [...out.inbox].reverse().find((x) => !x.ignored)
      if (!last) continue
      const phone = displayOf(last.state)
      expect([last.display.ph, last.display.sk, last.display.sd], spec.id).toEqual([phone.ph, phone.sk, phone.sd])
    }
  })

  it('JS replaying the queued commands (NATIVE) reaches the mirror’s state, except an undo deferred to JS', () => {
    for (const { spec, out, dev } of RUNS) {
      dev.natSnaps.forEach((nat, i) => {
        if (out.batches[i].ack.dq > 0) return
        // rev and updatedAt are JS's own counters (NATIVE stamps the drain time).
        expect({ ...dev.jsSnaps[i], rev: 0, updatedAt: 0 }, `${spec.id} batch ${i}`).toEqual({ ...nat, rev: 0, updatedAt: 0 })
      })
    }
  })

  it('a deferred undo (ad) ends with the JS snapshot that covers it: the push shows the undone state', () => {
    const undone: Record<string, Partial<WatchStateV4> & { set: string }> = {
      WC16: { ph: 'working', set: 'w1', ps: 0 }, // the log of w1 undone
      WC17b: { ph: 'rest', set: 'b1', ps: 30_000, re: 150_000 }, // the start of b1 undone: its rest again, with the old end
    }
    for (const [id, want] of Object.entries(undone)) {
      const { out } = RUNS.find((r) => r.spec.id === id)!
      expect(out.phone_after, id).toMatchObject({ aq: 1, ad: 1 })
      const { set, ...keys } = want
      const push = out.js?.push
      expect(push, id).toMatchObject({ aq: 1, ...keys })
      expect(push, id).not.toHaveProperty('ad')
      expect(push?.sk, id).toBe(skOf('strength', set))
      expect(out.inbox.map(inboxLabel), id).toEqual(['ok', 'undone'])
    }
  })

  it('never dates a watch command after its receipt, and applies each entry once', () => {
    for (const { spec, out } of RUNS) {
      const qs = out.batches.flatMap((b) => b.entries.map((x) => x.q))
      expect(new Set(qs).size, spec.id).toBe(qs.length)
      for (const b of out.batches) for (const c of b.commands) expect(c.at, spec.id).toBeLessThanOrEqual(b.receivedAt)
      for (const b of out.batches) for (const c of b.commands) expect(c.wg, spec.id).toBe(1)
    }
  })
})

describe('D38 sync v4 helpers (workoutSession.ts)', () => {
  const strength = { ...BASE_PLANS.strength, startedAt: T0 }
  const W1 = [
    { type: 'TAP', at: T0 },
    { type: 'TAP', at: T0 + 30_000 },
  ] as const
  const rest = W1.reduce((s, ev) => focusReducer(strength, s, ev).state, initFocusState(strength, T0))
  const plan = toSessionPlan(strength, rest, PLAN_OPTIONS)
  const ack = (more: Partial<WatchAck> = {}): WatchAck => ({ ws: WS, lastQ: 0, dq: 0, dseq: 0, lastAt: 0, echoT0: null, echoAt: null, ...more })

  it('toWatchState: cy always; ps / re in a rest; nn with the machine; none of them in DONE', () => {
    const s = toWatchState(plan, toSnapshot(strength, rest), T0 + 40_000, { plan: strength, state: rest, opts: PLAN_OPTIONS })
    expect(s).toMatchObject({ cy: 1, ph: 'rest', ps: 30_000, re: 150_000, nn: { rl: 120, sn: expect.any(Number) } })
    expect(toWatchState(plan, toSnapshot(strength, rest), T0 + 40_000)).not.toHaveProperty('nn')
  })

  it('stripWatchV4 removes every v4 key (and a manual nd) for an older watch', () => {
    const s = withWatchSync({ ...toWatchState(plan, toSnapshot(strength, rest), T0 + 40_000, { plan: strength, state: rest, opts: PLAN_OPTIONS }), nd: 45 }, plan, ack({ dq: 2, echoT0: 9, echoAt: T0 + 1 }), T0 + 40_000)
    const old = stripWatchV4(s) as unknown as Record<string, unknown>
    for (const k of [...WATCH_V4_KEYS, 'nd']) expect(old, k).not.toHaveProperty(k)
    expect(stripWatchV4({ ...s, au: 1, nd: 30 })).toHaveProperty('nd', 30)
  })

  it('withWatchSync: tp now, aw / aq always, ad only while deferred, tw / tr only for an echo in this plan', () => {
    const s = toWatchState(plan, toSnapshot(strength, rest), T0 + 40_000)
    expect(withWatchSync(s, plan, null, T0 + 40_000)).toMatchObject({ tp: 40_000 })
    expect(withWatchSync(s, plan, null, T0 + 40_000)).not.toHaveProperty('aq')
    const a = withWatchSync(s, plan, ack({ lastQ: 4, dq: 4, echoT0: 777, echoAt: T0 + 39_000 }), T0 + 40_000)
    expect(a).toMatchObject({ aw: WS, aq: 4, ad: 4, tw: 777, tr: 39_000 })
    const b = withWatchSync(s, plan, ack({ lastQ: 4, echoT0: 777, echoAt: T0 - 1 }), T0 + 40_000)
    expect(b).not.toHaveProperty('ad')
    expect(b).not.toHaveProperty('tw')
  })

  it('watchAckOnMessage: a new run resets q and the deferred undo but keeps lastAt; watchAckOnSnapshot clears ad', () => {
    const old = ack({ lastQ: 9, dq: 9, dseq: 4, lastAt: 123, echoT0: 1, echoAt: 2 })
    // the undo still waits for JS (dseq) across the new run; its q (ad) meant the old run's
    expect(watchAckOnMessage(old, WS + 1, 50, 60)).toEqual({ ws: WS + 1, lastQ: 0, dq: 0, dseq: 4, lastAt: 123, echoT0: 50, echoAt: 60, pws: WS })
    expect(watchAckOnMessage(old, WS, null, 60)).toEqual(old)
    expect(watchAckOnSnapshot(old, 3)).toEqual({ ack: old, push: false })
    expect(watchAckOnSnapshot(old, 4)).toEqual({ ack: { ...old, dq: 0, dseq: 0 }, push: true })
    const next = watchAckOnMessage(old, WS + 1, null, 60)
    expect(watchAckOnSnapshot(next, 3).push).toBe(false)
    expect(watchAckOnSnapshot(next, 4).ack).toMatchObject({ ws: WS + 1, dq: 0, dseq: 0 })
  })

  /** A host that records commands; the cursor is REST b1 (w1 logged at 30 000). */
  function host(phaseStartedAt = T0 + 30_000) {
    const applied: NativeCommand[] = []
    const h: WatchBatchHost = {
      view: () => ({ phase: 'rest', setId: 'b1', loggedSetId: 'w1', phaseStartedAt, lastLogAt: phaseStartedAt }),
      apply: (cmd) => {
        const full = { ...cmd, seq: applied.length + 1, source: 'watch' } as NativeCommand
        applied.push(full)
        return { cmd: full, changed: true }
      },
    }
    return { h, applied }
  }
  const skB1 = 1
  const msg = (cs: unknown[], t0 = 70_000, sid = 'strength') => ({ t: 'cmd' as const, p: 1 as const, ws: WS, t0, rv: 1, sid, cs: cs as never })

  it('isWatchEntry: a malformed entry is rejected but still counted in lastQ', () => {
    expect(isWatchEntry([1, 'start', skB1, 0, 60_000, '', 60_000])).toBe(true)
    expect(isWatchEntry([1, 'jump', skB1, 0, 60_000, '', 60_000])).toBe(false)
    expect(isWatchEntry([1, 'start', -2, 0, 60_000, '', 60_000])).toBe(false)
    const { h, applied } = host()
    const r = resolveWatchBatch(plan, msg([[1, 'jump', skB1, 0, 60_000, '', 60_000], [2, 'start', skB1, 0, 60_000, '', 60_000]]), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(r.entries.map((x) => x.applied)).toEqual([false, true])
    expect(r.ack.lastQ).toBe(2)
    expect(applied).toHaveLength(1)
  })

  it('back-dating: one shift for a batch ahead of the receipt; the floor wins over a press older than the phase', () => {
    // pt 4 s after the receipt: shifted back by 4 s (one `over` for the batch, keeping the order).
    let { h, applied } = host()
    resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, 65_000, '', 70_000]], 70_000), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(applied[0].at).toBe(T0 + 61_000)
    // A press before the phase started (the watch's clock behind): clamped to the phase start.
    ;({ h, applied } = host(T0 + 50_000))
    resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, 45_000, '', 70_000]], 70_000), { ack: ack(), receivedAt: T0 + 52_000 }, h)
    expect(applied[0].at).toBe(T0 + 50_000)
    // No clock (pt -1): the receipt less the time it waited on the watch.
    ;({ h, applied } = host())
    resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, -1, '', 66_000]], 70_000), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(applied[0].at).toBe(T0 + 57_000)
  })

  it('back-dating without t0: one shift for the batch keeps the gap between two presses', () => {
    // The watch's clock 2 s ahead and no t0 (how long each press waited is unknown): shifted
    // together, the start and the done stay 4 s apart. Clamped one by one to the receipt they would
    // be squeezed to 2 s (the case that only the batch shift `over` covers).
    const { h, applied } = host()
    const noT0 = { ...msg([[1, 'start', skB1, 0, 60_000, '', 5_000], [2, 'log', skB1, 0, 64_000, '', 9_000]]), t0: undefined as unknown as number }
    resolveWatchBatch(plan, noT0, { ack: ack(), receivedAt: T0 + 62_000 }, h)
    expect(applied.map((c) => c.at)).toEqual([T0 + 58_000, T0 + 62_000])
  })

  it('a batch for another session is rejected entry by entry, and acknowledged', () => {
    const { h, applied } = host()
    const r = resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, 60_000, '', 60_000]], 70_000, 'other'), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(r.entries).toEqual([{ q: 1, applied: false }])
    expect(r.ack.lastQ).toBe(1)
    expect(applied).toHaveLength(0)
  })

  it('watchEntryToNative: every command bound to the set the watch showed, in its phase only (§5.4)', () => {
    const at = (phase: WatchBatchView['phase'], setId: string | null, loggedSetId: string | null = null): WatchBatchView => ({ phase, setId, loggedSetId, phaseStartedAt: T0, lastLogAt: null })
    const rest = at('rest', 'b1', 'w1')
    const working = at('working', 'b1')
    const ready = at('ready', 'b1')
    const done = at('done', null)
    const E = (c: WatchEntry[1], sk: number, v = 0, x = ''): WatchEntry => [1, c, sk, v, 60_000, x, 60_000]
    const n = (e: WatchEntry, view: WatchBatchView) => watchEntryToNative(e, plan, view)
    // start: READY / REST of that set; sk -1 = the cursor; never in WORKING or for another set.
    expect(n(E('start', skB1), rest)).toEqual({ c: 'start', id: 'b1', wg: 1 })
    expect(n(E('start', -1), ready)).toEqual({ c: 'start', id: 'b1', wg: 1 })
    expect(n(E('start', skB1), working)).toBeNull()
    expect(n(E('start', 2), rest)).toBeNull()
    expect(n(E('start', 999), rest)).toBeNull()
    // log: bound in READY / REST / WORKING (v > 0: the reps); sk -1 only in WORKING.
    expect(n(E('log', skB1, 7), working)).toEqual({ c: 'log', id: 'b1', r: 7, wg: 1 })
    expect(n(E('log', skB1), rest)).toEqual({ c: 'log', id: 'b1', wg: 1 })
    expect(n(E('log', -1), working)).toEqual({ c: 'log', id: 'b1', wg: 1 })
    expect(n(E('log', -1), rest)).toBeNull()
    expect(n(E('log', skB1), done)).toBeNull()
    // reps: the LOGGED set of the cursor, in REST; nreps: the cursor set's GO target.
    expect(n(E('reps', skB1, 9), rest)).toEqual({ c: 'reps', id: 'w1', v: 9, wg: 1 })
    expect(n(E('reps', skB1, 9), ready)).toBeNull()
    expect(n(E('reps', -1, 9), rest)).toBeNull()
    expect(n(E('nreps', skB1, 6), ready)).toEqual({ c: 'next', id: 'b1', r: 6, wg: 1 })
    expect(n(E('nreps', 2, 6), rest)).toBeNull()
    // skip (End rest): REST of that set, by id.
    expect(n(E('skip', skB1), rest)).toEqual({ c: 'endRest', id: 'b1', wg: 1 })
    expect(n(E('skip', skB1), working)).toBeNull()
    // undo: x l = the logged set (REST; DONE with sk -1 = the plain undo), x s = Cancel set (WORKING).
    expect(n(E('undo', skB1, 0, 'l'), rest)).toEqual({ c: 'undo', id: 'w1', wg: 1 })
    expect(n(E('undo', -1, 0, 'l'), done)).toEqual({ c: 'undo', wg: 1 })
    expect(n(E('undo', -1, 0, 'l'), rest)).toBeNull()
    expect(n(E('undo', skB1, 0, 's'), working)).toEqual({ c: 'undo', id: 'b1', uk: 'start', wg: 1 })
    expect(n(E('undo', skB1, 0, 's'), rest)).toBeNull()
    expect(n(E('undo', skB1), rest)).toBeNull()
    // Auto pace, bound to the cursor: finish in a hold, hold (+10 s), pause / resume, the edges.
    expect(n(E('finish', skB1), working)).toEqual({ c: 'finish', id: 'b1', wg: 1 })
    expect(n(E('finish', skB1), rest)).toBeNull()
    expect(n(E('hold', skB1, 40, 'r'), rest)).toEqual({ c: 'setHold', id: 'b1', v: 40, ph: 'r', wg: 1 })
    expect(n(E('hold', skB1, 0, 'w'), working)).toBeNull()
    expect(n(E('pause', skB1), working)).toEqual({ c: 'pause', wg: 1 })
    expect(n(E('resume', 2), working)).toBeNull()
    expect(n(E('ae', skB1), working)).toEqual({ c: 'autoEnd', id: 'b1', wg: 1 })
    expect(n(E('as', 2), rest)).toBeNull()
  })

  it('an entry already acknowledged is not applied again', () => {
    const { h, applied } = host()
    const r = resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, 60_000, '', 60_000]]), { ack: ack({ lastQ: 1 }), receivedAt: T0 + 61_000 }, h)
    expect(r.entries).toEqual([])
    expect(applied).toHaveLength(0)
  })

  it('a q that appears twice in one message is handled once', () => {
    const { h, applied } = host()
    const r = resolveWatchBatch(plan, msg([[1, 'reps', skB1, 9, 60_000, '', 60_000], [1, 'reps', skB1, 10, 60_000, '', 60_000]], 60_000), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(r.entries).toEqual([{ q: 1, applied: true, at: T0 + 60_000 }])
    expect(applied.map((c) => c.v)).toEqual([9])
    expect(r.ack.lastQ).toBe(1)
  })

  it('the wait on the watch (t0 − pl) wraps like its 32-bit timer, and is 0 without t0 (never the epoch)', () => {
    // No t0 (a malformed message): the press time is kept, within the transit bound of the receipt.
    let { h, applied } = host()
    const noT0 = { ...msg([[1, 'reps', skB1, 9, 59_000, '', 5_000_000]]), t0: undefined as unknown as number }
    resolveWatchBatch(plan, noT0, { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(applied[0].at).toBe(T0 + 59_000)
    // The watch timer wrapped between the press and the transmit: the press waited 300 ms there.
    ;({ h, applied } = host())
    resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, -1, '', 2_147_483_547]], -2_147_483_449), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(applied[0].at).toBe(T0 + 60_700)
  })

  // Found by the radio simulation (watchCycle.sim.test.ts): the last batch of a run, repeated by the
  // radio after the next run's hello, reset the ack and applied its presses a second time.
  it('a late message of the run before (pws) changes nothing', () => {
    const next = watchAckOnMessage(ack({ lastQ: 5, lastAt: 123 }), WS + 1, 50, 60)
    expect(next.pws).toBe(WS)
    expect(isWatchRunBefore(next, WS)).toBe(true)
    expect(isWatchRunBefore(next, WS + 2)).toBe(false)
    expect(isWatchRunBefore(ack(), WS + 1)).toBe(false)
    expect(watchAckOnMessage(next, WS, 70, 80)).toEqual(next)
    expect(watchAckOnMessage(next, WS + 2, null, 80)).toEqual({ ws: WS + 2, lastQ: 0, dq: 0, dseq: 0, lastAt: 123, echoT0: null, echoAt: null, pws: WS + 1 })
    const { h, applied } = host()
    const before = ack({ ws: WS + 1, lastQ: 3, lastAt: T0 + 30_000, pws: WS })
    const r = resolveWatchBatch(plan, msg([[1, 'start', skB1, 0, -1, '', 60_000]]), { ack: before, receivedAt: T0 + 61_000 }, h)
    expect(r).toEqual({ ack: before, commands: [], entries: [] })
    expect(applied).toHaveLength(0)
  })

  // Found by the radio simulation: UNDO pressed twice on the DONE screen undid two sets in JS.
  it('DONE’s undo (no set) is rejected while an undo waits for JS (ad), and applies again once JS answered', () => {
    const applied: NativeCommand[] = []
    const h: WatchBatchHost = {
      view: () => ({ phase: 'done', setId: null, loggedSetId: null, phaseStartedAt: T0 + 30_000, lastLogAt: T0 + 30_000 }),
      apply: (cmd) => {
        const full = { ...cmd, seq: applied.length + 1, source: 'watch' } as NativeCommand
        applied.push(full)
        return { cmd: full, changed: false } // the native stack is empty: JS decides
      },
    }
    const u1 = [1, 'undo', -1, 0, -1, 'l', 60_000]
    const u2 = [2, 'undo', -1, 0, -1, 'l', 61_000]
    const r = resolveWatchBatch(plan, msg([u1]), { ack: ack(), receivedAt: T0 + 61_000 }, h)
    expect(r.ack).toMatchObject({ dq: 1, dseq: 1 })
    const r2 = resolveWatchBatch(plan, msg([u1, u2]), { ack: r.ack, receivedAt: T0 + 62_000 }, h)
    expect(r2.entries).toEqual([{ q: 2, applied: false }])
    expect(r2.ack).toMatchObject({ lastQ: 2, dq: 1, dseq: 1 })
    expect(applied).toHaveLength(1)
    const both = resolveWatchBatch(plan, msg([u1, u2]), { ack: ack(), receivedAt: T0 + 62_000 }, h)
    expect(both.entries.map((e) => e.applied)).toEqual([true, false])
    // the watch app restarted (a new run) before JS answered: the DONE screen it shows is the same
    const restarted = resolveWatchBatch(plan, { ...msg([[1, 'undo', -1, 0, -1, 'l', 63_000]]), ws: WS + 1 }, { ack: r2.ack, receivedAt: T0 + 63_500 }, h)
    expect(restarted.entries).toEqual([{ q: 1, applied: false }])
    expect(restarted.ack).toMatchObject({ ws: WS + 1, lastQ: 1, dq: 0, dseq: 1 })
    expect(applied).toHaveLength(2)
    const answered = watchAckOnSnapshot(restarted.ack, 1).ack
    const r3 = resolveWatchBatch(plan, { ...msg([[2, 'undo', -1, 0, -1, 'l', 64_000]]), ws: WS + 1 }, { ack: answered, receivedAt: T0 + 64_500 }, h)
    expect(r3.entries.map((e) => e.applied)).toEqual([true])
  })
})

describe('snapshotGoValues', () => {
  const step = { reps: 8, weightKg: 80 }
  it('uses the pending values outside a rest, the plan and `next` in a rest', () => {
    expect(snapshotGoValues(step, { phase: 'ready', pendingReps: 6, pendingWeightKg: 70 })).toEqual({ reps: 6, weightKg: 70 })
    expect(snapshotGoValues(step, { phase: 'working', pendingReps: null, pendingWeightKg: null })).toEqual({ reps: null, weightKg: null })
    // In a rest the pending values are the LOGGED set's: never used for the GO target.
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3 })).toEqual({ reps: 8, weightKg: 80 })
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3, next: { weightKg: null } })).toEqual({ reps: 8, weightKg: null })
    expect(snapshotGoValues(step, { phase: 'rest', pendingReps: 3, pendingWeightKg: 3, next: { reps: 5 } })).toEqual({ reps: 5, weightKg: 80 })
  })
})

describe('__fixtures__/liveView.json', () => {
  it('matches the cases (the file native reads)', async () => {
    const want = fixtureText()
    const env = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env ?? {}
    if (env.UPDATE_FIXTURES) {
      const fs = (await import(/* @vite-ignore */ 'node:fs' as string)) as { writeFileSync(path: string, data: string): void }
      fs.writeFileSync(decodeURIComponent(FILE_URL.pathname), want)
      return
    }
    const have = Object.values(FILES)[0]
    expect(have, 'run UPDATE_FIXTURES=1 npx vitest run src/features/focus/liveView.test.ts').toBe(want)
  })

  it('stores every output key in every case', () => {
    const f = buildLiveViewFixture()
    for (const c of [...f.cases, ...f.presses, ...f.pressesV4]) {
      expect(Object.keys(c.expect), c.name).toEqual([...LIVE_VIEW_KEYS])
      expect(f.plans[c.plan], c.name).toBeDefined()
    }
    for (const c of f.watch.cases) {
      expect(f.plans[c.plan], c.id).toBeDefined()
      expect(Object.keys(c.display), c.id).toEqual([...DISPLAY_KEYS])
    }
  })
})
