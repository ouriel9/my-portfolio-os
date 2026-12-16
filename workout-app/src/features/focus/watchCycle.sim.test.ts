// @vitest-environment node
/**
 * Sim test S (D38, watch sync v4; design §10.4): the real watch code against the phone's sync
 * definition, over a radio that loses, repeats, delays and reorders messages.
 *
 * The watch is garmin/source/Session.mc with Link, Clock, Sync and Cycle, run as JavaScript by
 * garmin/tools/watch-sim.mjs (`makeRadioWatch`): every press goes through the real button map and
 * menu, the guards, the pending list, the prediction, the link queue, the resend schedule, syncP
 * on exit and the clock. The phone is the focus machine as the native mirror (an undo of what the
 * last JS snapshot already holds waits for JS: `ad`), JS replaying the native queue some time
 * later, `resolveWatchBatch` for each `cs` batch, `toWatchState` + `withWatchSync` (`stripWatchV4`
 * below level 4) for each state at the moment it is sent, and GarminLink's send path as a model:
 * one send in flight, the content key, forced replies, two retries, the 30 s heartbeat, levels in
 * memory only, the stored ack giving level 4 after a restart (GarminLink.sendLevel).
 *
 * Per seed: a random plan (supersets, drop sets, timed sets, warm-ups), an owner pressing what the
 * watch shows (start, done, "already done", Cancel set, undo, End rest, reps), and a radio with
 * latency 50-3000 ms each way, drops, duplicates, lost and false callbacks, reordering, a 60 s
 * disconnect, app restarts on either side (with or without the mailbox), JS asleep for up to
 * 25 s, the watch's wall clock up to ±5 s off the phone's and its crystal ±40 ppm. Then the radio
 * heals and the sim runs on until both sides settle.
 *
 * Invariants (a failure names its seed; SIM_SEED=<n> replays that seed and prints its trace):
 *  I1 exactly once: every press the watch accepted is handled by the phone exactly once (a reps or
 *     nreps value replaced while it waited: at most once); none is lost across restarts.
 *  I2 the phone's final log (JS, once it replayed the native queue) equals the script's intended
 *     log: every accepted press applied at the moment it was pressed, in order (set ids, reps and
 *     loads exactly; times within the clock error; a set's start is not compared when it was
 *     logged from a rest within that error of the rest's end, where setStartAt steps).
 *  I3 convergence: after the radio heals, the first reply to the watch's presses leaves nothing
 *     pending and the watch shows it; at the end the watch shows the phone's state (DISPLAY_KEYS).
 *  I4 once synced, the watch's rest countdown and set timer are within 1 s of the phone's.
 *  I5 no snap-back: the watch never shows again a (phase, set, sets done) it moved past unless the
 *     phone applied an undo meanwhile or the override buzz fired; no override buzz unless an undo
 *     waited past the watch's 10 s.
 *  I6 the clock's bounds always hold the true offset; no back-dated time is later than its
 *     receipt; the watch never leaves sync v4 and never sends a legacy cmd.
 */
import { describe, expect, it } from 'vitest'
import type { WorkoutSet } from '@/core/types'
import {
  resolveWatchBatch,
  stripWatchV4,
  watchAckOnMessage,
  watchAckOnSnapshot,
  watchCommandToNative,
  watchEntryToNative,
  withWatchSync,
  type SessionPlan,
  type WatchAck,
  type WatchBatchHost,
  type WatchBatchView,
  type WatchCommandMessage,
  type WatchCommandV4Message,
  type WatchEntry,
  type WatchStateV4,
} from '@/native/workoutSession'
import { makeRadioWatch, type McListener } from '../../../garmin/tools/watch-sim.mjs'
import { DISPLAY_KEYS, PLAN_OPTIONS, displayOf } from './__fixtures__/liveViewCases'
import { buildPlan, focusReducer, initFocusState, nativeToEvent, type FocusEffect, type FocusPlan, type FocusState, type FocusValues, type NativeCommand } from './machine'
import { toSessionPlan, toSnapshot, toWatchState } from './sessionPlan'

/* ───────────────────────── Knobs ───────────────────────── */

const ENV = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env ?? {}
/**
 * Seeds per run (each a whole workout); SIM_SEEDS overrides, SIM_FIRST moves the range, SIM_SEED
 * runs one with its trace, SIM_NO_MAILBOX=1 turns the watch's mailbox off for every seed.
 */
const SEEDS = Number(ENV.SIM_SEEDS ?? 4000)
const FIRST_SEED = Number(ENV.SIM_FIRST ?? 1)
const ONE = ENV.SIM_SEED != null ? Number(ENV.SIM_SEED) : null
/**
 * The phone's SDK may lose a send status (GarminLink.Lane copes: STATUS_LOST_MS, the stray status):
 * every fourth seed, or every seed with SIM_LOST_STATUS=1.
 */
const LOST_STATUS = ENV.SIM_LOST_STATUS === '1'

const T0 = 1_760_000_000_000 // the plan starts here (phone epoch ms); session ms = epoch − T0
const LAT_MIN = 50
const LAT_MAX = 3_000
const HEALED_LAT_MAX = 400
/** GarminLink (Java) constants the phone model follows. */
const SEND_TIMEOUT_MS = 6_000
const STATUS_LOST_MS = 20_000
const SEND_RETRIES = 2
const RETRY_SEND_MS = 500
const HEARTBEAT_MS = 30_000
const SYNC_LEVEL = 4
/** The watch's own constants the checks lean on. */
const ALIVE_MS = 30_000
/** I3: settled after the heal within the watch's ALIVE hello (or the phone's heartbeat) and a round trip. */
const CONVERGE_MS = ALIVE_MS + 2 * LAT_MAX + 1_000
/** I4: how long after convergence the timers are compared (the screen's offset slews ≤ 1.5 s at 100 ms/s). */
const SLEW_MS = 16_000
const SAMPLE_MS = 10_000
const TIMER_AFTER_MS = ALIVE_MS + 2 * HEALED_LAT_MAX + SLEW_MS
/** I2: a back-dated time is the watch's estimate of the press: off by its clock error at most. */
const TIME_TOL_MS = LAT_MAX + 500
/** …and a timed set's seconds, the difference of two such times. */
const DURATION_TOL_S = Math.ceil(TIME_TOL_MS / 1000)

/* ───────────────────────── Seeded randomness ───────────────────────── */

function rng(seed: number) {
  let a = seed >>> 0
  const next = () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
  const r = {
    next,
    /** Uniform in [lo, hi]. */
    u: (lo: number, hi: number) => lo + next() * (hi - lo),
    int: (lo: number, hi: number) => lo + Math.floor(next() * (hi - lo + 1)),
    chance: (p: number) => next() < p,
    pick: <T>(xs: readonly T[]): T => xs[Math.floor(next() * xs.length)],
    /** One of `w` by weight: [[value, weight], ...]. */
    weighted: <T>(w: ReadonlyArray<readonly [T, number]>): T => {
      let x = next() * w.reduce((s, [, p]) => s + p, 0)
      for (const [v, p] of w) if ((x -= p) < 0) return v
      return w[w.length - 1][0]
    },
  }
  return r
}
type Rng = ReturnType<typeof rng>

/* ───────────────────────── Events ───────────────────────── */

interface Ev {
  t: number
  n: number
  fn: () => void
}
/** A binary heap of events by time, then by the order they were scheduled. */
class Queue {
  private a: Ev[] = []
  private n = 0
  get size() {
    return this.a.length
  }
  push(t: number, fn: () => void) {
    const e = { t, n: this.n++, fn }
    const a = this.a
    a.push(e)
    for (let i = a.length - 1; i > 0; ) {
      const p = (i - 1) >> 1
      if (!before(a[i], a[p])) break
      ;[a[i], a[p]] = [a[p], a[i]]
      i = p
    }
  }
  pop(): Ev {
    const a = this.a
    const top = a[0]
    const last = a.pop()!
    if (a.length > 0) {
      a[0] = last
      for (let i = 0; ; ) {
        const l = 2 * i + 1
        const r = l + 1
        let m = i
        if (l < a.length && before(a[l], a[m])) m = l
        if (r < a.length && before(a[r], a[m])) m = r
        if (m === i) break
        ;[a[i], a[m]] = [a[m], a[i]]
        i = m
      }
    }
    return top
  }
}
const before = (x: Ev, y: Ev) => x.t < y.t || (x.t === y.t && x.n < y.n)

/* ───────────────────────── Plans ───────────────────────── */

const NAMES: Record<string, { he: string; en: string; fr: string }> = {
  bench: { he: 'לחיצת חזה', en: 'Bench press', fr: 'Bench press' },
  curl: { he: 'כפיפת מרפקים', en: 'Curl', fr: 'Curl' },
  press: { he: 'לחיצת כתפיים', en: 'Shoulder press', fr: 'Shoulder press' },
  row: { he: 'חתירה', en: 'Row', fr: 'Row' },
  fly: { he: 'פרפר', en: 'Fly', fr: 'Fly' },
  dip: { he: 'מקבילים', en: 'Dip', fr: 'Dip' },
  plank: { he: 'פלאנק', en: 'Plank', fr: 'Plank' },
}
const LOG_TYPES: Record<string, 'weight_reps' | 'bodyweight_reps' | 'duration'> = { dip: 'bodyweight_reps', plank: 'duration' }

/** A random strength plan: 2-4 exercises of 1-4 sets, short rests, maybe a superset, a drop set, a timed exercise, warm-ups. */
function randomPlan(r: Rng, id: string): FocusPlan {
  const pool = ['bench', 'curl', 'press', 'row', 'fly', 'dip', 'plank']
  const n = r.int(2, 4)
  const chosen: string[] = []
  while (chosen.length < n) {
    const x = r.pick(pool)
    if (!chosen.includes(x)) chosen.push(x)
  }
  const superset = n >= 2 && r.chance(0.3) ? r.int(0, n - 2) : -1
  const exercises = chosen.map((x, i) => ({
    id: x,
    exerciseId: x,
    repMin: 8,
    repMax: 12,
    restSec: r.chance(0.1) ? 0 : r.int(8, 40),
    supersetGroup: i === superset || i === superset + 1 ? 'g' : null,
  }))
  const sets: WorkoutSet[] = []
  const ghosts: Record<string, FocusValues> = {}
  for (const se of exercises) {
    const timed = LOG_TYPES[se.exerciseId] === 'duration'
    const count = r.int(1, 4)
    const warm = !timed && r.chance(0.3)
    const drop = !timed && count >= 2 && r.chance(0.2)
    for (let k = 0; k < count + (warm ? 1 : 0); k++) {
      const kind: WorkoutSet['kind'] = warm && k === 0 ? 'warmup' : drop && k === count + (warm ? 1 : 0) - 1 ? 'drop' : 'normal'
      const sid = `${se.id}${k}`
      sets.push({ id: sid, sessionId: id, sessionExerciseId: se.id, exerciseId: se.exerciseId, index: k, kind, weightKg: null, reps: null, done: false, completedAt: 0, createdAt: 0 })
      ghosts[sid] = timed
        ? { weightKg: null, reps: null, durationSec: r.int(5, 25) }
        : { weightKg: se.exerciseId === 'dip' ? 0 : r.pick([10, 12.5, 20, 40, 60, 80]), reps: r.int(5, 12), durationSec: null }
    }
  }
  return buildPlan({
    session: { id, startedAt: T0, title: 'A', exercises },
    sets,
    exercise: (x) => ({ name: NAMES[x], logType: LOG_TYPES[x] ?? 'weight_reps', perHand: x === 'curl' }),
    ghosts,
  })
}

/* ───────────────────────── The phone's log ───────────────────────── */

interface LogRow {
  values: FocusValues
  completedAt: number
  startedAt?: number
}
type Log = Map<string, LogRow>

/** What the controller writes for the effects (logSet, updateSet, restoreSet), folded into one table. */
function fold(log: Log, effects: readonly FocusEffect[]) {
  for (const e of effects) {
    if (e.type === 'logSet') log.set(e.setId, { values: { ...e.values }, completedAt: e.completedAt, ...(e.startedAt != null ? { startedAt: e.startedAt } : {}) })
    else if (e.type === 'updateSet') {
      const row = log.get(e.setId)
      if (row) row.values = { ...row.values, ...e.values }
    } else if (e.type === 'restoreSet') log.delete(e.setId)
  }
}

const viewOf = (s: FocusState): WatchBatchView => {
  const c = s.cursor
  return { phase: c.phase, setId: c.phase === 'done' ? null : c.setId, loggedSetId: c.phase === 'rest' ? (c.logged?.setId ?? null) : null, phaseStartedAt: c.phaseStartedAt, lastLogAt: s.lastLogAt ?? null }
}

/* ───────────────────────── GarminLink's send lane (Java GarminLink.Lane) ───────────────────────── */

const IDLE = 0
const SEND = 1
const RETRY = 2
class Lane {
  flight = 0
  flightKey: string | null = null
  flightForced = false
  flightAt = 0
  started = 0
  pending = false
  pendingForce = false
  retries = 0
  retryOf = 0
  deliveredKey: string | null = null
  deliveredAt = 0
  beatAt = 0
  owed: Array<[number, number]> = []
  stray = false
  issued(token: number, now: number) {
    this.giveUp(now)
    this.owed.push([token, now])
  }
  private giveUp(now: number) {
    while (this.owed.length > 0 && now - this.owed[0][1] > STATUS_LOST_MS) this.owed.shift()
  }
  statusOf(now: number) {
    this.giveUp(now)
    const e = this.owed.shift()
    const token = e ? e[0] : 0
    if (token !== 0 && this.flight !== 0 && token !== this.flight) this.stray = true
    return token
  }
  want(key: string, force: boolean) {
    if (this.flight !== 0) {
      this.pending = true
      if (force) this.pendingForce = true
      return false
    }
    const go = force || key !== this.deliveredKey
    if (go && this.retryOf !== 0) this.retries = 0
    return go
  }
  begin(token: number, key: string, force: boolean, now: number) {
    this.started++
    this.flight = token
    this.flightKey = key
    this.flightForced = force
    this.flightAt = now
    this.pending = false
    this.pendingForce = false
    this.retryOf = 0
    this.stray = false
  }
  end(token: number, ok: boolean, now: number) {
    if (token === 0 || token !== this.flight) return IDLE
    if (this.stray && this.owed.some((e) => e[0] === token)) this.owed = this.owed.filter((e) => e[0] !== token)
    this.stray = false
    this.flight = 0
    if (ok) {
      this.retries = 0
      this.deliveredKey = this.flightKey
      this.deliveredAt = now
      return this.pending || this.pendingForce ? SEND : IDLE
    }
    if (this.flightForced) this.pendingForce = true
    if (this.pending) {
      this.retries = 0
      return SEND
    }
    if (this.retries < SEND_RETRIES) {
      this.retries++
      this.pending = true
      this.retryOf = token
      return RETRY
    }
    this.retries = 0
    this.pendingForce = false
    return IDLE
  }
  retryDue(token: number) {
    return this.flight === 0 && this.retryOf === token && token !== 0
  }
  takeForce() {
    const f = this.pendingForce
    this.pending = false
    this.pendingForce = false
    this.retryOf = 0
    return f
  }
  drop() {
    this.flight = 0
    this.retryOf = 0
    this.retries = 0
    this.owed = []
    this.stray = false
  }
}

/** GarminLink.CLOCK_KEYS: what changes with time or rides along, not content. */
const CLOCK_KEYS = new Set(['ts', 'el', 'rl', 'wt', 'rv', 'tp', 'tw', 'tr', 'hg', 'hn'])

/* ───────────────────────── One run ───────────────────────── */

type Watch = ReturnType<typeof makeRadioWatch>
// The Monkey C Session as JavaScript: its fields are read as they are.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Session = any

interface Accepted {
  ws: number
  q: number
  e: number[]
  at: number
  superseded: boolean
}

interface RunResult {
  seed: number
  failures: string[]
  trace: string[]
  stats: { presses: number; accepted: number; batches: number; restarts: number; disconnect: boolean; converge: number; timerGap: number; timeErr: number; simMs: number }
}

function run(watch: Watch, seed: number, verbose: boolean): RunResult {
  const r = rng(seed)
  const failures: string[] = []
  const trace: string[] = []
  const fail = (what: string) => {
    if (failures.length < 8) failures.push(`t=${(T / 1000).toFixed(2)}s ${what}`)
    if (verbose) trace.push(`  !! ${what}`)
  }
  const note = (what: string) => {
    if (verbose) trace.push(`${(T / 1000).toFixed(3)} ${what}`)
  }

  /* ── The world's clocks ── */
  let T = 0
  const q = new Queue()
  const at = (t: number, fn: () => void) => q.push(Math.max(Math.round(t), T), fn) // whole ms, as the clocks count
  const drift = r.u(-40e-6, 40e-6)
  const wBase = r.int(200_000, 1_500_000_000)
  const skew = r.int(-5_000, 5_000)
  const watchNow = (t = T) => wBase + Math.floor(t * (1 + drift))
  /** The true offset the watch's clock estimates: phone session ms − System.getTimer(). */
  const trueOff = () => T - watchNow()

  /* ── The radio ── */
  const pDrop = r.u(0, 0.25)
  const pDup = r.u(0, 0.12)
  const pAckLoss = r.u(0, 0.08)
  const uniformLat = r.chance(0.3)
  const lostStatus = LOST_STATUS || seed % 4 === 0
  // Healed, the radio is a good one again: no drops, repeats or disconnects, and short delays.
  const lat = () => (healed ? r.u(LAT_MIN, HEALED_LAT_MAX) : uniformLat ? r.u(LAT_MIN, LAT_MAX) : Math.exp(r.u(Math.log(LAT_MIN), Math.log(LAT_MAX))))
  const mailboxOn = r.chance(0.5) && ENV.SIM_NO_MAILBOX !== '1'
  const jsSlow = r.chance(0.2)
  const jsDelay = () => (jsSlow ? r.u(3_000, 25_000) : r.u(100, 1_500))
  let connected = true
  let healed = false
  let H = Infinity
  const faulty = () => !healed

  /* ── The phone ── */
  const base = randomPlan(r, `s${seed}`)
  const opts = PLAN_OPTIONS
  const phone = {
    alive: true,
    gen: 0,
    js: initFocusState(base, T0),
    mirror: null as unknown as FocusState,
    baseline: 0,
    jsPlan: null as unknown as SessionPlan,
    queue: [] as NativeCommand[],
    log: new Map() as Log,
    ack: null as WatchAck | null,
    stored: null as WatchAck | null,
    level: null as number | null,
    lane: new Lane(),
    sends: 0,
    jsDue: null as number | null,
    undoEpoch: 0,
    handled: new Map<string, number>(),
    batches: 0,
    deviceUp: true,
  }
  phone.mirror = phone.js
  phone.baseline = phone.js.history.length
  phone.jsPlan = toSessionPlan(base, phone.js, opts)
  const lt = () => T + 1_000_000 // SystemClock.elapsedRealtime (never 0)

  const host: WatchBatchHost = {
    view: () => viewOf(phone.mirror),
    apply: (cmd) => {
      const s = phone.mirror
      const full = { ...cmd, seq: s.nativeSeq + 1, source: 'watch' } as NativeCommand
      const ev = nativeToEvent(full, s.cursor.phase)
      // An undo of what the last JS snapshot holds waits for JS (WorkoutMirror: its stack is cleared there).
      const blocked = full.c === 'undo' && s.history.length <= phone.baseline
      const next = ev && !blocked ? focusReducer(base, s, ev).state : s
      const changed = next !== s
      if (changed && full.c === 'undo') phone.undoEpoch++
      phone.mirror = { ...next, nativeSeq: full.seq }
      phone.queue.push(full)
      return { cmd: full, changed }
    },
  }
  const persist = () => {
    const a = phone.ack
    const s = phone.stored
    if (a && (!s || s.ws !== a.ws || s.lastQ !== a.lastQ || s.dq !== a.dq || s.dseq !== a.dseq || s.lastAt !== a.lastAt)) phone.stored = { ...a }
  }
  /** What a send to the watch transmits now (GarminLink.outgoingTo): stamped now, at the device's level. */
  const outgoing = (): WatchStateV4 => {
    const st = phone.mirror
    const plan = toSessionPlan(base, st, opts)
    const m = toWatchState(plan, toSnapshot(base, st), T0 + T, { plan: base, state: st, opts })
    const level = phone.level ?? (phone.ack ? SYNC_LEVEL : null)
    return level == null || level < SYNC_LEVEL ? (stripWatchV4(m) as WatchStateV4) : withWatchSync(m, plan, phone.ack, T0 + T)
  }
  const contentKey = (m: WatchStateV4) => {
    const o = m as unknown as Record<string, unknown>
    const c = phone.mirror.cursor
    let k = ''
    for (const key of Object.keys(o).sort()) if (!CLOCK_KEYS.has(key)) k += `${key}=${JSON.stringify(o[key])};`
    return `${k}@${c.phase}|${c.phaseStartedAt}|${c.restEndsAt ?? ''}|${c.pausedAt ?? ''}`
  }
  const sendTo = (force: boolean) => {
    if (!phone.alive || !phone.deviceUp) return
    const msg = outgoing()
    const key = contentKey(msg)
    const lane = phone.lane
    if (!lane.want(key, force)) return
    const token = ++phone.sends
    const g = phone.gen
    lane.begin(token, key, force, lt())
    at(T + SEND_TIMEOUT_MS, () => g === phone.gen && onSent(token, false))
    lane.issued(token, lt())
    note(`phone → ${msg.ph} sk=${msg.sk ?? '-'} sd=${msg.sd} aq=${msg.aq ?? '-'} ad=${msg.ad ?? '-'} cy=${msg.cy ?? 0}${force ? ' (forced)' : ''}`)
    toWatch(msg, phone.undoEpoch, (ok) => {
      if (g !== phone.gen) return
      onSent(phone.lane.statusOf(lt()), ok)
    })
  }
  const onSent = (token: number, ok: boolean) => {
    const lane = phone.lane
    const next = lane.end(token, ok, lt())
    if (next === SEND) sendTo(lane.takeForce())
    else if (next === RETRY) {
      const g = phone.gen
      at(T + RETRY_SEND_MS, () => {
        if (g === phone.gen && phone.lane === lane && lane.retryDue(token)) sendTo(lane.takeForce())
      })
    }
  }
  const scheduleJs = () => {
    if (phone.jsDue != null) return
    const t = T + jsDelay()
    phone.jsDue = t
    const g = phone.gen
    at(t, () => {
      if (g !== phone.gen) return
      phone.jsDue = null
      jsSync()
    })
  }
  /** JS replays the native queue and sends its snapshot (and plan): the mirror takes it, its undo stack empty. */
  const jsSync = () => {
    const cmds = phone.queue
    phone.queue = []
    const before = phone.mirror
    if (cmds.length > 0) {
      const res = focusReducer(base, phone.js, { type: 'NATIVE', commands: cmds, at: T0 + T })
      fold(phone.log, res.effects)
      phone.js = res.state
    }
    const c0 = before.cursor
    const c1 = phone.js.cursor
    if (cmds.some((c) => c.c === 'undo') && (c0.phase !== c1.phase || c0.setId !== c1.setId || before.history.length !== phone.js.history.length)) phone.undoEpoch++
    phone.mirror = phone.js
    phone.baseline = phone.js.history.length
    phone.jsPlan = toSessionPlan(base, phone.js, opts)
    let force = false
    if (phone.ack) {
      const s = watchAckOnSnapshot(phone.ack, phone.js.nativeSeq)
      phone.ack = s.ack
      force = s.push
      persist()
    }
    note(`js sync (${cmds.length} cmds) → ${phone.js.cursor.phase} ${phone.js.cursor.setId}${force ? ', the deferred undo ends' : ''}`)
    sendTo(force)
  }
  /** A message from the watch (GarminLink.onWatchMessage: handle, then answer). */
  const phoneGets = (raw: Record<string, unknown>) => {
    if (!phone.alive) return
    const t = raw.t
    if (t === 'bye') return
    const R = T0 + T
    const ws = typeof raw.ws === 'number' && Number.isInteger(raw.ws) ? raw.ws : null
    const t0 = typeof raw.t0 === 'number' && Number.isInteger(raw.t0) ? raw.t0 : null
    if (t === 'hello') phone.level = typeof raw.av === 'number' ? raw.av : null
    if (ws != null) phone.level = Math.max(phone.level ?? 0, SYNC_LEVEL)
    const mark = phone.lane.started
    if (ws != null && t === 'cmd' && Array.isArray(raw.cs)) {
      const msg = raw as unknown as WatchCommandV4Message
      const res = resolveWatchBatch(phone.jsPlan, msg, { ack: phone.ack, receivedAt: R }, host)
      phone.ack = res.ack
      persist()
      phone.batches++
      for (const e of res.entries) {
        const k = `${ws}:${e.q}`
        phone.handled.set(k, (phone.handled.get(k) ?? 0) + 1)
        if (e.at != null && e.at > R) fail(`I6 q ${e.q} back-dated to ${e.at - R} ms after its receipt`)
        const a = acceptedBy.get(k)
        if (a && e.applied && e.at != null) {
          timeErr = Math.max(timeErr, Math.abs(e.at - (T0 + a.at)))
          const raw = msg.cs.find((x) => x[0] === e.q)
          note(`  q ${e.q} pressed at ${a.at}, back-dated to ${e.at - T0} (pt ${raw?.[4]}, age ${raw ? (msg.t0 - raw[6]) | 0 : '-'}, true offset now ${trueOff()}, clock ${JSON.stringify(s?._clock)})`)
        }
      }
      note(`phone ← cs [${msg.cs.map((e) => `${e[0]}:${e[1]}`).join(' ')}] ws=${ws} → ${res.entries.map((e) => `${e.q}${e.applied ? '✓' : '✗'}`).join(' ')} lastQ=${res.ack.lastQ}${res.ack.dq ? ` dq=${res.ack.dq}` : ''}`)
      if (res.commands.length > 0) scheduleJs()
      sendTo(false) // the refresh after the batch
    } else if (ws != null) {
      phone.ack = watchAckOnMessage(phone.ack, ws, t0, R)
      persist()
      note(`phone ← ${t} ws=${ws}`)
    } else if (t === 'cmd') {
      // A legacy cmd (WorkoutWatch.parse, then WorkoutSession.press at receipt, the phone's guards on).
      const cmd = watchCommandToNative(raw as unknown as WatchCommandMessage, phone.jsPlan)
      if (cmd) host.apply({ ...cmd, at: R })
      if (cmd) scheduleJs()
      sendTo(false)
      note(`phone ← legacy ${String(raw.c)}`)
    } else note(`phone ← ${t} (no ws)`)
    if ((t === 'cmd' || t === 'hello') && phone.lane.started === mark) sendTo(true) // the answer
  }
  const phoneDown = () => {
    note('phone app restarts (down)')
    phone.alive = false
    phone.gen++
    phone.jsDue = null
  }
  const phoneUp = () => {
    phone.alive = true
    phone.gen++
    phone.lane = new Lane()
    phone.level = null // GarminLink.Levels lives in memory
    phone.ack = phone.stored ? { ...phone.stored } : null // WatchAck from prefs
    note(`phone app up (stored ack ${phone.ack ? `${phone.ack.ws}:${phone.ack.lastQ}` : 'none'})`)
    jsSync() // JS starts, replays the saved queue, the mirror takes its snapshot
    const g = phone.gen
    at(T + r.u(300, 1_500), () => g === phone.gen && sendTo(true)) // app info: "it may have missed states"
  }
  const heartbeat = () => {
    if (phone.alive && phone.deviceUp) {
      const lane = phone.lane
      const last = Math.max(lane.deliveredAt, lane.beatAt)
      if (last <= 0 || last + HEARTBEAT_MS - lt() <= 0) {
        lane.beatAt = lt()
        sendTo(true)
      }
    }
    at(T + 1_000, heartbeat)
  }
  at(HEARTBEAT_MS, heartbeat)

  /* ── The watch ── */
  let wgen = 0
  let s: Session = null
  let watchUp = false
  let launchedAt = 0
  const mailbox: Array<{ msg: Record<string, unknown>; epoch: number }> = []
  const env = watch.env
  const P = watch.P
  const PH = ['idle', 'ready', 'working', 'rest', 'done']
  const Sync = watch.Sync
  const Clock = watch.Clock
  /** A state on its way, with the count of undos the phone had applied when it built it (I5). */
  const toWatch = (msg: WatchStateV4, epoch: number, status: (ok: boolean) => void) => {
    const fate = () => {
      if (faulty() && r.chance(pDrop)) return 'drop'
      return 'ok'
    }
    if (fate() === 'drop') {
      // The SDK reports a failed transfer (or, with lostStatus, sometimes never does).
      if (!lostStatus || r.chance(0.7)) at(T + lat(), () => status(false))
      return
    }
    const d = lat()
    const copy = JSON.parse(JSON.stringify(msg)) as Record<string, unknown>
    at(T + d, () => {
      if (!connected) {
        status(false)
        return
      }
      watchGets(copy, epoch)
      at(T + r.u(5, 150), () => status(!(faulty() && r.chance(pAckLoss))))
    })
    if (faulty() && r.chance(pDup)) at(T + d + r.u(0, 3_000), () => connected && watchGets(JSON.parse(JSON.stringify(copy)), epoch))
  }
  const radio = (msg: Record<string, unknown>, listener: McListener) => {
    const g = wgen
    const cb = (ok: boolean, t: number) =>
      at(t, () => {
        if (g !== wgen || !watchUp) return // the app that sent it is gone
        env.now = watchNow()
        if (ok) listener.onComplete()
        else listener.onError()
        observe('callback')
      })
    if (msg.t === 'cmd' && !Array.isArray(msg.cs) && msg.c !== 'end') fail(`I6 legacy cmd transmitted: ${JSON.stringify(msg)}`)
    if (healPending && msg.t === 'cmd' && Array.isArray(msg.cs)) healMsgs.add(msg) // I3: a press list sent after the heal
    if (!connected) {
      cb(false, T + r.u(100, 800))
      return
    }
    if (faulty() && r.chance(pDrop)) {
      if (r.chance(0.7)) cb(false, T + lat())
      return // else no callback at all: Link's 8 s timeout
    }
    const d = lat()
    at(T + d, () => {
      if (!connected) {
        cb(false, T + r.u(5, 100))
        return
      }
      if (healMsgs.has(msg) && phone.alive) healReplyAfter = Math.min(healReplyAfter, T) // tp ≥ T: sent after it was handled
      phoneGets(msg)
      cb(!(faulty() && r.chance(pAckLoss)), T + r.u(5, 150))
    })
    if (faulty() && r.chance(pDup)) at(T + d + r.u(0, 3_000), () => connected && phoneGets(JSON.parse(JSON.stringify(msg))))
  }
  watch.reset({ now: watchNow(), epochS: () => Math.floor((T0 + T + skew) / 1000), radio })

  const pendingNow = (): number[][] => (s ? (s._pend as number[][]) : [])
  const watchGets = (msg: Record<string, unknown>, epoch: number) => {
    if (!watchUp) {
      if (mailboxOn && mailbox.length < 8) mailbox.push({ msg, epoch })
      return
    }
    env.now = watchNow()
    const vib = env.vib.length
    s.onPhone({ data: msg })
    if (typeof msg.tp === 'number' && s._sync[Sync.S_LAST_TP] === msg.tp) wEpoch = epoch // the watch took it
    note(`watch ← ${msg.ph} sk=${msg.sk ?? '-'} sd=${msg.sd} aq=${msg.aq ?? '-'} → shows ${describe(s)} pending=${pendingNow().length}`)
    // I3: the first state the phone sent after it handled a press list sent since the heal.
    if (!checkedReply && typeof msg.tp === 'number' && msg.tp >= healReplyAfter) {
      checkedReply = true
      if (pendingNow().length > 0) fail(`I3 the first reply after the heal left ${pendingNow().length} presses pending (ws ${s._ws}, aw ${msg.aw}, aq ${msg.aq})`)
    }
    observe('state', vib, msg)
  }
  const launch = () => {
    env.now = watchNow()
    env.exited = false
    env.views.length = 0
    wgen++
    s = watch.launch()
    watchUp = true
    launchedAt = T
    seenV4 = false
    note(`watch app starts (ws ${s._ws}, ${pendingNow().length} presses restored)`)
    const box = mailbox.splice(0)
    let t = T
    for (const m of box) {
      t += r.u(10, 120)
      at(t, () => watchGets(m.msg, m.epoch))
    }
  }
  const watchDown = () => {
    wgen++
    watchUp = false
    s = null
    menuOpen = null
    note('watch app closed')
  }
  const tick = () => {
    if (watchUp) {
      env.now = watchNow()
      const vib = env.vib.length
      const u0 = s._sync[Sync.S_UNDO]
      s.onTick()
      if (u0 !== 0 && s._sync[Sync.S_UNDO] === 0) {
        undoExpired = true // the watch's 10 s passed: "the undo waits for the phone app", presses go on
        note('an undo waited past the watch cap')
      }
      if (env.exited) {
        watchDown()
        restartsDone++
      } else observe('tick', vib)
    }
    at(T + 250, tick)
  }
  at(250, tick)

  /* ── Invariant bookkeeping ── */
  const accepted: Accepted[] = []
  const acceptedBy = new Map<string, Accepted>()
  let timeErr = 0
  let seenV4 = false
  /** The phone's undo count as of the last state the watch took: a screen left before an undo it knows of may come back. */
  let wEpoch = 0
  let everV4 = false
  let undoExpired = false
  let lastKey: { ph: number; sk: number; sd: number } | null = null
  const past: Array<{ ph: number; sk: number; sd: number; epoch: number }> = []
  const sameKey = (a: { ph: number; sk: number; sd: number }, b: { ph: number; sk: number; sd: number }) => a.ph === b.ph && a.sd === b.sd && (a.sk === b.sk || a.sk === -1 || b.sk === -1)
  const keyOf = (d: Record<string, unknown>) => ({ ph: Number(d.ph ?? 0), sk: typeof d.sk === 'number' ? d.sk : -1, sd: Number(d.sd ?? 0) })
  const clockOk = () => {
    const c = s._clock as number[]
    const off = trueOff()
    const now = watchNow()
    if (c[Clock.HAS_L] === 1 && c[Clock.L] - Math.max(0, now - c[Clock.L_AT]) / 10_000 > off + 1) fail(`I6 the clock's lower bound ${c[Clock.L]} is above the true offset ${off}`)
    if (c[Clock.HAS_U] === 1 && c[Clock.U] + Math.max(0, now - c[Clock.U_AT]) / 10_000 < off - 1) fail(`I6 the clock's upper bound ${c[Clock.U]} is below the true offset ${off}`)
  }
  /** After every watch event: the snap-back rule, the override rule, the v4 rule, the clock. */
  function observe(what: string, vib = env.vib.length, msg?: Record<string, unknown>) {
    if (!s) return
    const buzz = env.vib.slice(vib)
    const over = buzz.includes('override')
    if (over) {
      note(`override buzz (${s.toast})`)
      // Only a guess may be overridden: a degraded prediction (it does not know its set or the plan's end), or an
      // undo that waited past the watch's cap and then went through.
      if (!(lastKey && lastKey.sk === -1) && !undoExpired) fail(`I5 override buzz on ${what} (${s.toast}): the phone overrode a press it acknowledged`)
    }
    if (s._v4) seenV4 = everV4 = true
    else if (seenV4 && s.hasState) {
      seenV4 = false
      fail(`I6 the watch left sync v4 (${what}${msg ? ` ${JSON.stringify(msg)}` : ''})`)
    }
    clockOk()
    if (!s._v4 || !s.isActive()) return
    const k = keyOf(s._disp)
    if (lastKey && !sameKey(k, lastKey)) {
      // Back to a screen it left, by a state (not by the owner's press), while the phone undid nothing since.
      const back = past.find((p) => p.epoch === wEpoch && sameKey(p, k))
      if (back && what === 'state' && !over && T - launchedAt > 1_500) fail(`I5 snap-back to ${PH[k.ph]} sk=${k.sk} sd=${k.sd}${msg ? ` (tp ${msg.tp}, aq ${msg.aq})` : ''}`)
      past.push({ ...lastKey, epoch: wEpoch })
    }
    lastKey = k
  }
  const describe = (x: Session) => {
    if (!x || !x.hasState) return 'nothing'
    const d = x._disp as Record<string, unknown>
    return x._v4 ? `${PH[Number(d.ph)]} sk=${d.sk ?? '-'} sd=${d.sd}${d.rk === 0 ? ' (degraded)' : ''}` : `legacy ${PH[x.phase]}`
  }

  /* ── The owner ── */
  const presses = r.int(6, 30)
  let pressed = 0
  let restartsDone = 0
  let menuOpen: number[] | null = null
  const disconnectAt = r.chance(0.7) ? r.int(1, presses - 1) : -1
  const watchRestarts = r.weighted([[0, 0.55], [1, 0.35], [2, 0.1]] as const)
  const watchRestartAt = new Set(Array.from({ length: watchRestarts }, () => r.int(1, presses - 1)))
  const phoneRestartAt = r.chance(0.3) ? r.int(1, presses - 1) : -1
  /** Disconnects and restarts scheduled or under way; the heal waits for none (and 2 s after the last). */
  let disruptions = 0
  let restarting = false
  let calmSince = 0
  const disrupt = () => disruptions++
  const calm = () => {
    disruptions--
    calmSince = T
  }
  const gap = () => r.weighted([[() => r.u(150, 2_500), 0.3], [() => r.u(2_500, 10_000), 0.55], [() => r.u(10_000, 45_000), 0.15]] as const)()

  /** Records the press the watch just accepted (Sync.add put a new entry last) and applies it to the intended log. */
  const intended = { state: phone.js, log: new Map() as Log, seq: 0 }
  // Sets logged from a rest within the timing tolerance of its end: setStartAt (machine.ts) has a
  // step there (rest cut short: the rest's start; rest over: its end), which a press time right
  // within the tolerance can land on either side of.
  const startEdge = new Set<string>()
  const fullPlan = { steps: base.exercises.flatMap((e) => e.sets.map((x) => ({ setId: x.setId, exerciseIndex: x.exerciseIndex, setIndex: x.setIndex }))) } as unknown as Pick<SessionPlan, 'steps'>
  const act = (label: string, fn: () => void) => {
    env.now = watchNow()
    const q0 = s._sync[Sync.S_NEXT_Q] as number
    const before = new Set(pendingNow().map((e) => e[0]))
    const vib = env.vib.length
    fn()
    while (env.views.length > 0) env.views.pop() // a confirmation (DONE's START) is declined
    const p = pendingNow()
    const now = new Set(p.map((e) => e[0]))
    for (const qq of before) {
      if (!now.has(qq)) {
        const a = acceptedBy.get(`${s._ws}:${qq}`)
        if (a) a.superseded = true // a newer reps / nreps value took its place
      }
    }
    let took = ''
    if ((s._sync[Sync.S_NEXT_Q] as number) > q0) {
      const e = [...p[p.length - 1]] as number[]
      const a: Accepted = { ws: s._ws, q: e[0], e, at: T, superseded: false }
      accepted.push(a)
      acceptedBy.set(`${a.ws}:${a.q}`, a)
      took = ` → q ${e[0]} ${watch.Proto.C_NAMES[e[1]]} sk=${e[2]} v=${e[3]}`
      applyIntended(e)
    }
    note(`press ${label}${took}${env.vib.slice(vib).includes('nope') ? ' (nope)' : ''} → ${describe(s)}`)
    observe(`press ${label}`, vib)
  }
  const applyIntended = (e: number[]) => {
    const st = intended.state
    const entry = [e[0], watch.Proto.C_NAMES[e[1]], e[2], e[3], e[4], watch.Proto.X_NAMES[e[5]], e[6]] as unknown as WatchEntry
    const cmd = watchEntryToNative(entry, fullPlan, viewOf(st))
    if (!cmd) return
    const full = { ...cmd, at: T0 + T, seq: ++intended.seq, source: 'watch' } as NativeCommand
    const ev = nativeToEvent(full, st.cursor.phase)
    if (!ev) return
    const res = focusReducer(base, st, ev)
    const c = st.cursor
    if (c.phase === 'rest' && c.restEndsAt != null && Math.abs(T0 + T - c.restEndsAt) <= 2 * TIME_TOL_MS) {
      for (const x of res.effects) if (x.type === 'logSet') startEdge.add(x.setId)
    }
    fold(intended.log, res.effects)
    intended.state = res.state
  }
  const press = () => {
    if (pressed >= presses) return
    // The owner starts once the watch showed a v4 state: a press before goes the legacy way (design §5.1).
    if (!watchUp || !s.isActive() || menuOpen || !everV4) {
      at(T + 1_000, press)
      return
    }
    const i = pressed++
    // Disruptions tied to this press.
    if (i === disconnectAt) {
      const len = r.u(55_000, 65_000)
      disrupt()
      at(T + r.u(0, 3_000), () => {
        note(`radio: disconnected for ${(len / 1000).toFixed(1)} s`)
        connected = false
        env.connected = false
        phone.deviceUp = false
        phone.lane.drop()
        at(T + len, () => {
          note('radio: connected again')
          connected = true
          env.connected = true
          phone.deviceUp = true
          sendTo(true) // GarminLink's device listener: it may have missed states
          calm()
        })
      })
    }
    if (i === phoneRestartAt) {
      const down = r.u(2_000, 10_000)
      disrupt()
      at(T + r.u(0, 2_000), () => {
        phoneDown()
        at(T + down, () => {
          phoneUp()
          calm()
        })
      })
    }
    if (watchRestartAt.has(i)) {
      watchRestartAt.delete(i)
      const off = r.u(1_000, 15_000)
      const viaExit = r.chance(0.4)
      disrupt()
      at(T + r.u(200, 2_000), () => {
        if (!watchUp || restarting) {
          calm() // one restart at a time
          return
        }
        restarting = true
        env.now = watchNow()
        if (viaExit) {
          note('watch: Exit app')
          s.leave() // bye, then exits on a tick
        } else {
          note('watch: the app stops')
          s.stop()
          watchDown()
          restartsDone++
        }
        const relaunch = () => {
          if (watchUp) at(T + 250, relaunch)
          else {
            launch()
            restarting = false
            calm()
          }
        }
        at(T + off, relaunch)
      })
    }
    // What the owner presses: what the watch shows decides.
    const ph = s.phase as number
    const now = watchNow()
    const kind =
      ph === P.PH_READY
        ? r.weighted([['start', 0.72], ['menu:done', 0.1], ['up', 0.09], ['down', 0.09]] as const)
        : ph === P.PH_REST
          ? r.weighted([['start', 0.55], ['lap', 0.05], ['menu:done', 0.07], ['menu:undo', 0.09], ['menu:endRest', 0.09], ['up', 0.08], ['down', 0.07]] as const)
          : ph === P.PH_WORKING
            ? r.weighted([['start', 0.7], ['lap', 0.1], ['menu:cancel', 0.14], ['up', 0.03], ['menu:undo', 0.03]] as const)
            : r.weighted([['menu:undo', 0.55], ['start', 0.3], ['lap', 0.15]] as const)
    const B = watch.ButtonMap
    const M = watch.MenuModel
    if (kind.startsWith('menu:')) {
      env.now = now
      s._menuShownAt = null
      s.openMenu()
      const view = env.views.pop()
      const ids = (view?.items ?? []).map((x) => x.id)
      const want = kind === 'menu:done' ? M.I_ALREADY_DONE : kind === 'menu:cancel' ? M.I_CANCEL_SET : kind === 'menu:undo' ? M.I_UNDO : M.I_END_REST
      note(`menu opens on ${describe(s)}: ${ids.join(',')}`)
      if (ids.includes(want)) {
        menuOpen = ids
        const g = wgen
        at(T + r.u(400, 2_500), () => {
          menuOpen = null
          if (!watchUp || g !== wgen) {
            at(T + 1_000, press) // the app closed under the menu
            return
          }
          act(kind, () => (want === M.I_UNDO ? s.undo() : want === M.I_END_REST ? s.endRest() : s.menuAction(want)))
          at(T + gap(), press)
        })
        return
      }
    } else {
      const b = kind === 'start' ? B.B_START : kind === 'lap' ? B.B_LAP : kind === 'up' ? B.B_UP : B.B_DOWN
      act(kind, () => s.press(b))
    }
    at(T + gap(), press)
  }

  /* ── The heal and the end ── */
  let healPending = false
  const healMsgs = new Set<Record<string, unknown>>()
  let healReplyAfter = Infinity
  let converged = -1
  let timerGap = 0
  let checkedReply = false
  const heal = () => {
    if (pressed < presses || menuOpen || disruptions > 0 || T < calmSince + 2_000 || !watchUp || !phone.alive || !connected) {
      at(T + 500, heal)
      return
    }
    healed = true
    healPending = true
    H = T
    changedAt = T
    note('radio heals')
    at(T + 250, settle)
  }
  /** After the heal: the first reply to a message the watch sent since (I3), then the timers (I4). */
  const settle = () => {
    env.now = watchNow()
    // The phone's screen as the watch should show it: a change after the heal (JS replaying the
    // queue late, a deferred undo) starts the wait again.
    const phoneKey = JSON.stringify(canon(displayOf(outgoing()) as unknown as Record<string, unknown>))
    if (phoneKey !== lastPhoneKey) {
      lastPhoneKey = phoneKey
      changedAt = T
      converged = -1
    }
    const diff = displayDiff()
    const same = diff.length === 0 && pendingNow().length === 0
    if (converged < 0 && same) {
      converged = T
      convergeMax = Math.max(convergeMax, T - changedAt)
    } else if (converged >= 0 && !same) converged = -1
    if (converged < 0 && T - changedAt > CONVERGE_MS) {
      fail(`I3 not converged ${((T - changedAt) / 1000).toFixed(1)} s after the heal or the phone's last change: ${diff.join('; ') || `${pendingNow().length} pending`}`)
      finished = true
      return
    }
    // I4 once the clock had a round trip over the healed radio (the watch's ALIVE hello or the
    // phone's heartbeat, 30 s at most) and the screen's offset slewed to it.
    if (converged >= 0 && T - converged >= SLEW_MS && T - H >= TIMER_AFTER_MS) {
      timed = true
      const g = timerGapNow()
      timerGap = Math.max(timerGap, g)
      if (g > 1_000) {
        const c = s._clock as number[]
        fail(`I4 the watch's timer is ${g} ms off the phone's (${describe(s)}; clock L ${c[Clock.L] - trueOff()} U ${c[Clock.U] - trueOff()} shown ${c[Clock.OFF] - trueOff()} vs the true offset)`)
      }
    }
    if (converged >= 0 && timed && T - Math.max(converged + SLEW_MS, H + TIMER_AFTER_MS) >= SAMPLE_MS && phone.jsDue == null && phone.queue.length === 0) {
      finished = true
      return
    }
    at(T + 500, settle)
  }
  let timed = false
  let lastPhoneKey = ''
  let changedAt = 0
  let convergeMax = 0
  const displayDiff = () => {
    const want = canon(displayOf(outgoing()) as unknown as Record<string, unknown>)
    const got = canon(s._disp)
    return (DISPLAY_KEYS as readonly string[]).filter((k) => JSON.stringify(want[k]) !== JSON.stringify(got[k])).map((k) => `${k}: watch ${JSON.stringify(got[k])} phone ${JSON.stringify(want[k])}`)
  }
  const canon = (d: Record<string, unknown>) => {
    const out: Record<string, unknown> = {}
    const done = d.ph === 'done' || d.ph === P.PH_DONE
    for (const k of DISPLAY_KEYS) {
      let v = d[k] ?? null
      if (k === 'ph' && typeof v === 'number') v = PH[v]
      if (k === 'k') v = v === 1 || v === 'time' ? 'time' : null
      if ((k === 'ex' || k === 'w' || k === 'sn' || k === 'sc' || k === 'r') && (v === '' || v === 0)) v = null
      if (k === 'en' && done) v = null
      if (k === 'nn' && v != null) {
        const n = v as Record<string, unknown>
        v = Object.fromEntries(Object.keys(n).sort().map((x) => [x, x === 'ph' && typeof n[x] === 'number' ? PH[n[x] as number] : n[x]]))
      }
      out[k] = v
    }
    return out
  }
  /** |watch − phone| of the timer on screen: the rest left, or the time into the phase. */
  const timerGapNow = () => {
    const c = phone.mirror.cursor
    const now = watchNow()
    const pn = T0 + T
    if (c.phase === 'rest' && c.restEndsAt != null) {
      const w = s.rlMs(now) as number | null
      return w == null ? Infinity : Math.abs(w - (c.restEndsAt - pn))
    }
    if (c.phase === 'working' || c.phase === 'ready') return Math.abs((s.elapsedMs(now) as number) - (pn - c.phaseStartedAt))
    return 0
  }

  /* ── Run ── */
  let finished = false
  at(r.u(500, 3_000), launch)
  at(T + r.u(4_000, 8_000), press)
  at(0, () => sendTo(false)) // the session starts on the phone: its first state (no watch level yet)
  const capMs = 60 * 60_000
  let healArmed = false
  while (q.size > 0 && !finished) {
    const e = q.pop()
    T = e.t
    if (T > capMs) {
      fail(`the run did not finish within ${capMs / 60_000} min (pressed ${pressed} of ${presses})`)
      break
    }
    e.fn()
    if (!healArmed && pressed >= presses) {
      healArmed = true
      at(T + 1_000, heal)
    }
  }
  if (!healed) fail('the radio never healed')

  /* ── The final checks ── */
  // I1: exactly once, none lost.
  for (const a of accepted) {
    const n = phone.handled.get(`${a.ws}:${a.q}`) ?? 0
    const name = watch.Proto.C_NAMES[a.e[1]]
    if (a.superseded ? n > 1 : n !== 1) fail(`I1 press q ${a.q} (${name} sk ${a.e[2]}, ws ${a.ws}) handled ${n} times${a.superseded ? ' (replaced while pending)' : ''}`)
  }
  // I2: JS's log once it replayed everything equals the intended log. After an undo that waited past
  // the watch's cap, the owner pressed on a screen the phone was about to undo: the phone's result
  // wins and the watch buzzes it (design §9 F12), so there is no intended log to compare.
  if (phone.alive) jsSync()
  const want = undoExpired ? phone.log : intended.log
  const got = phone.log
  const ids = [...new Set([...want.keys(), ...got.keys()])].sort()
  for (const id of ids) {
    const a = want.get(id)
    const b = got.get(id)
    if (!a || !b) {
      fail(`I2 set ${id}: intended ${a ? JSON.stringify(a.values) : 'not logged'}, phone ${b ? JSON.stringify(b.values) : 'not logged'}`)
      continue
    }
    if (a.values.reps !== b.values.reps || a.values.weightKg !== b.values.weightKg) fail(`I2 set ${id}: intended ${JSON.stringify(a.values)}, phone ${JSON.stringify(b.values)}`)
    if (Math.abs((a.values.durationSec ?? 0) - (b.values.durationSec ?? 0)) > DURATION_TOL_S) fail(`I2 set ${id} held ${b.values.durationSec} s, intended ${a.values.durationSec} s`)
    if (Math.abs(a.completedAt - b.completedAt) > TIME_TOL_MS) fail(`I2 set ${id} logged at ${b.completedAt - T0}, intended ${a.completedAt - T0}`)
    if (a.startedAt != null && b.startedAt != null && !startEdge.has(id) && Math.abs(a.startedAt - b.startedAt) > TIME_TOL_MS) fail(`I2 set ${id} started at ${b.startedAt - T0}, intended ${a.startedAt - T0}`)
  }
  const ci = intended.state.cursor
  const cp = phone.js.cursor
  if (!undoExpired && (ci.phase !== cp.phase || ci.setId !== cp.setId)) fail(`I2 the phone ends in ${cp.phase} ${cp.setId}, intended ${ci.phase} ${ci.setId}`)
  // I3: the end state.
  if (s && healed) {
    const d = displayDiff()
    if (d.length > 0) fail(`I3 at the end the watch differs from the phone: ${d.join('; ')}`)
    if (pendingNow().length > 0) fail(`I3 at the end ${pendingNow().length} presses are still pending`)
  }

  return {
    seed,
    failures,
    trace,
    stats: { presses: pressed, accepted: accepted.length, batches: phone.batches, restarts: restartsDone + (phoneRestartAt >= 0 ? 1 : 0), disconnect: disconnectAt >= 0, converge: convergeMax, timerGap, timeErr, simMs: T },
  }
}

/* ───────────────────────── The test ───────────────────────── */

describe('watch sync v4 sim (design §10.4)', () => {
  const watch = makeRadioWatch()

  if (ONE != null) {
    it(`seed ${ONE}`, () => {
      const res = run(watch, ONE, true)
      console.log(res.trace.join('\n'))
      console.log(JSON.stringify(res.stats))
      expect(res.failures).toEqual([])
    })
    return
  }

  it(`${SEEDS} random workouts over a bad radio keep every invariant`, () => {
    const started = performance.now()
    const bad: RunResult[] = []
    const agg = { presses: 0, accepted: 0, batches: 0, restarts: 0, disconnects: 0, convergeMax: 0, convergeSum: 0, timerGapMax: 0, timeErrMax: 0, simMs: 0 }
    for (let seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++) {
      const res = run(watch, seed, false)
      if (res.failures.length > 0) bad.push(res)
      const st = res.stats
      agg.presses += st.presses
      agg.accepted += st.accepted
      agg.batches += st.batches
      agg.restarts += st.restarts
      agg.disconnects += st.disconnect ? 1 : 0
      agg.convergeMax = Math.max(agg.convergeMax, st.converge)
      agg.convergeSum += Math.max(0, st.converge)
      agg.timerGapMax = Math.max(agg.timerGapMax, st.timerGap)
      agg.timeErrMax = Math.max(agg.timeErrMax, st.timeErr)
      agg.simMs += st.simMs
    }
    const ms = performance.now() - started
    console.log(
      `sim: ${SEEDS} seeds in ${(ms / 1000).toFixed(1)} s (${(agg.simMs / 3_600_000).toFixed(1)} h simulated): ${agg.presses} presses, ${agg.accepted} accepted, ${agg.batches} batches, ` +
        `${agg.restarts} restarts, ${agg.disconnects} disconnects; convergence after the heal ≤ ${(agg.convergeMax / 1000).toFixed(1)} s (mean ${(agg.convergeSum / SEEDS / 1000).toFixed(1)} s); ` +
        `timers ≤ ${agg.timerGapMax} ms apart; back-dated times ≤ ${agg.timeErrMax} ms off the press`,
    )
    const report = bad.map((b) => `seed ${b.seed} (SIM_SEED=${b.seed}):\n    ${b.failures.join('\n    ')}`)
    expect(report).toEqual([])
  }, 600_000)
})
