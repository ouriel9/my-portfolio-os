// A phone, a clock and buttons around source/Session.mc and source/Link.mc, run as JavaScript
// (tools/mc-class.mjs), for tools/session.test.mjs and tools/link.test.mjs. Protocol.mc,
// ButtonMap.mc, MenuModel.mc, AutoEdge.mc, Txt.mc and Ui.fill are the real ones; the watch's
// own services (vibration, timer, storage, menus, the recorder) are stand-ins that log what
// they were asked to do.

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { GARMIN, loadModule, phases } from './mc-module.mjs'
import { installLib, translateClass, translateModule } from './mc-class.mjs'

const T0 = 100000 // System.getTimer() at the start: any value, the code only takes differences
const EPOCH = 1_700_000_000

const strings = {}
for (const m of readFileSync(join(GARMIN, 'resources/strings/strings.xml'), 'utf8').matchAll(/<string id="(\w+)">([^<]*)<\/string>/g)) {
  strings[m[1]] = m[2].replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'")
}

let compiled = null

/** Link, Session and the modules they use, as JavaScript (once per process). */
function compile() {
  if (compiled) return compiled
  installLib()
  const P = phases()
  const ButtonMap = loadModule('source/ButtonMap.mc', 'ButtonMap', { Proto: P })
  const MenuModel = loadModule('source/MenuModel.mc', 'MenuModel', { Proto: P, ButtonMap })
  const AutoEdge = loadModule('source/AutoEdge.mc', 'AutoEdge', {})
  const Clock = loadModule('source/Clock.mc', 'Clock', {})
  const Sync = loadModule('source/Sync.mc', 'Sync', { Clock })
  const Cycle = loadModule('source/Cycle.mc', 'Cycle', { Proto: P, Sync, Clock })
  const sources = {
    Proto: translateModule('source/Protocol.mc', 'Proto'),
    Ui: translateModule('source/Ui.mc', 'Ui', { only: ['fill', 'absN'] }),
    // The drawn menu and confirm (Menus.mc), driven the way MainDelegate drives them.
    Modal: translateModule('source/Menus.mc', 'Modal'),
    classes: [
      translateClass('source/Txt.mc', 'Txt'),
      translateClass('source/Link.mc', 'Link'),
      translateClass('source/Link.mc', 'LinkListener'),
      translateClass('source/Link.mc', 'ByeListener'),
      translateClass('source/Session.mc', 'Session'),
    ].join('\n'),
  }
  compiled = { P, ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, sources }
  return compiled
}

const newEnv = (tx) => ({ now: T0, sent: [], pending: [], vib: [], views: [], storage: {}, tx, updates: 0 })

/** The classes, run against the stand-ins of `env`. */
function build(env) {
  const { P, ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, sources } = compile()
  const WatchUi = {
    loadResource: (id) => {
      if (!(id in strings)) throw new Error(`watch-sim: no string ${id}`)
      return strings[id]
    },
    requestUpdate: () => { env.updates++ },
    pushView: (v) => { env.views.push(v) },
    popView: () => { env.views.pop() },
    Menu2: class { constructor(o) { this.title = o?.title; this.items = [] } addItem(i) { this.items.push(i) } },
    MenuItem: class { constructor(label, sub, id) { this.label = label; this.sub = sub; this.id = id } },
    Confirmation: class { constructor(t) { this.text = t } },
    SLIDE_UP: 0, SLIDE_DOWN: 1, SLIDE_IMMEDIATE: 2,
  }
  const Rez = { Strings: new Proxy({}, { get: (_, k) => k }) }
  const System = {
    getTimer: () => env.now,
    getDeviceSettings: () => ({ phoneConnected: env.connected !== false, vibrateOn: true, tonesOn: false }),
    exit: () => { env.exited = true },
  }
  const Time = { now: () => ({ value: () => (env.epochS ? env.epochS() : EPOCH + Math.floor((env.now - T0) / 1000)) }) }
  const Timer = { Timer: class { start() {} stop() {} } }
  const Application = {
    Storage: {
      getValue: (k) => env.storage[k] ?? null,
      setValue: (k, v) => { env.storage[k] = v },
      deleteValue: (k) => { delete env.storage[k] },
    },
  }
  const Communications = {
    ConnectionListener: { initialize() {} }, // the listeners call its initialize() as a super call
    registerForPhoneAppMessages() {},
    transmit(msg, _opts, listener) {
      if (env.tx === 'throw') throw new Error('transmit refused')
      if (env.tx === 'radio') {
        env.radio(JSON.parse(JSON.stringify(msg)), listener) // the message as it left
        return
      }
      env.sent.push({ at: env.now, msg: JSON.parse(JSON.stringify(msg)) })
      if (env.tx === 'ok') listener.onComplete()
      else if (env.tx === 'error') listener.onError()
      else env.pending.push(listener)
    },
  }
  const feel = (name) => () => { env.vib.push(name) }
  const Feedback = {
    SHORT_MS: 250, LONG_MS: 800,
    tap: feel('tap'), start: feel('start'), done: feel('done'), nope: feel('nope'),
    override: feel('override'), restEnd: feel('restEnd'),
    buzz: (n, ms) => { env.vib.push(`buzz${n}x${ms}`) },
  }
  class Recorder {
    constructor() { this.laps = []; this.logged = [] }
    pressed() {}
    boundary(sk) { this.laps.push(sk) }
    /** The set the lap and the session totals record: [ex, setNo, reps, kg, secs]. */
    onLogged(...a) { this.logged.push(a) }
    onState() {} onIdle() {} onAck() {} tick() {} appStopping() {}
    isRecording() { return false }
    liveBpm() { return 0 }
    galleryBpm() {}
  }
  const stand = (n) => class { constructor(s) { this.s = s; this.kind = n } }
  const scope = {
    ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, WatchUi, Rez, System, Time, Timer, Application, Communications,
    Feedback, Recorder, Lang: {}, MenuDelegate: stand('menu'), EndConfirmDelegate: stand('end'), ExitConfirmDelegate: stand('exit'),
  }
  // eslint-disable-next-line no-new-func
  const make = new Function(...Object.keys(scope), `"use strict";
const Proto = ${sources.Proto};
const Ui = ${sources.Ui};
${sources.classes}
const Modal = ${sources.Modal};
return { Proto, Session, Link, Modal };`)
  return { P, ButtonMap, MenuModel, Clock, Sync, Cycle, ...make(...Object.values(scope)) }
}

/**
 * A watch app with a phone that answers nothing until told to. `tx` is how the stand-in
 * Communications.transmit behaves: "async" keeps the listener until deliver() or fail(),
 * "ok" completes inside transmit(), "error" fails inside it, "throw" throws from it.
 */
export function makeSim({ tx = 'async' } = {}) {
  const env = newEnv(tx)
  const { P, ButtonMap, MenuModel, Clock, Sync, Cycle, Proto, Session, Modal } = build(env)
  const s = new Session()
  s.viewVisible = true
  s.start()
  const ts = () => EPOCH + Math.floor((env.now - T0) / 1000)
  const sim = {
    env, s, P, Proto, ButtonMap, MenuModel, Clock, Sync, Cycle, Modal,
    get link() { return s._link },
    get rec() { return s._rec },
    /** Moves the clock by `ms`, ticking every 250 ms as the watch does. */
    wait(ms) {
      const end = env.now + ms
      while (env.now + 250 <= end) {
        env.now += 250
        s.onTick()
      }
      env.now = end
      return sim
    },
    /** The phone receives every message in flight. */
    deliver() {
      while (env.pending.length) env.pending.shift().onComplete()
      return sim
    },
    /** Every message in flight fails (the phone out of reach). */
    fail() {
      while (env.pending.length) env.pending.shift().onError()
      return sim
    },
    /** A `state` from the phone; `d` gives its keys (see rest(), working(), ready()). */
    state(d) {
      s.onPhone({ data: { t: 'state', p: 1, ts: ts(), ...d } })
      return sim
    },
    press(button) {
      if (!(button in ButtonMap)) throw new Error(`watch-sim: no button ${button}`)
      return s.press(ButtonMap[button])
    },
    /** The commands sent so far: "start:1", "log:1", "undo", ... */
    sentCmds() { return env.sent.filter((x) => x.msg.t === 'cmd').map((x) => x.msg.c + (x.msg.sk != null ? `:${x.msg.sk}` : '')) },
    sentTypes() { return env.sent.map((x) => x.msg.t) },
    /** The vibrations so far, by Feedback function. */
    vibs() { return [...env.vib] },
    toast() { return s.toast },
    clear() {
      env.sent.length = 0
      env.vib.length = 0
      return sim
    },
    /** The menu's items as shown ("label" or "label (sub)"), closed again. */
    menu() {
      s.openMenu()
      const m = env.views.pop()
      return m.items.map((i) => i.label + (i.sub ? ` (${i.sub})` : ''))
    },
    menuIds() {
      s.openMenu()
      const m = env.views.pop()
      return m.items.map((i) => i.id)
    },
  }
  return sim
}

/**
 * The watch app on a radio the caller runs (src/features/focus/watchCycle.sim.test.ts). Every
 * transmit goes to `env.radio(msg, listener)` as a copy of the message as it left; System's
 * phoneConnected reads `env.connected`, Time.now reads `env.epochS()`, and the caller moves
 * `env.now` (System.getTimer) and calls onTick. `launch()` starts the app as the watch does: a new
 * Session on the same storage, so what stop() or leave() saved comes back. The classes are built
 * once; `reset()` makes it a new watch (empty storage, no vibrations) for the next run.
 */
export function makeRadioWatch() {
  const env = newEnv('radio')
  const x = build(env)
  return {
    env, P: x.P, Proto: x.Proto, ButtonMap: x.ButtonMap, MenuModel: x.MenuModel, Clock: x.Clock, Sync: x.Sync, Cycle: x.Cycle,
    reset({ now, epochS, radio }) {
      Object.assign(env, newEnv('radio'), { now, epochS, radio, connected: true })
    },
    launch() {
      const s = new x.Session()
      s.viewVisible = true
      s.start()
      return s
    },
  }
}

/** Link.mc alone, with the same transmit stand-in and clock as makeSim. */
export function makeLink({ tx = 'async' } = {}) {
  const env = newEnv(tx)
  const { Proto, Link } = build(env)
  const link = new Link()
  const api = {
    env, link, Proto,
    /** Moves the clock to `t` ms after the start and ticks the link. */
    tick(t) {
      if (t != null) env.now = T0 + t
      link.tick(env.now)
      return api
    },
    at(t) {
      env.now = T0 + t
      return api
    },
    /** The oldest transmit in flight completes (ok) or fails. */
    ok() { env.pending.shift()?.onComplete(); return api },
    err() { env.pending.shift()?.onError(); return api },
    /** Every transmit so far, as "ms:name" (a command by its c). */
    names() { return env.sent.map((x) => `${x.at - T0}:${x.msg.t === 'cmd' ? x.msg.c : x.msg.t}`) },
    queue() { return link._queue.map((m) => (m.t === 'cmd' ? m.c : m.t)) },
  }
  return api
}

// States as a v3 phone sends them, one-tap (`ot`): a set of Bench, set 2 of 4.
/** REST before set `sk` (sn), the set `gn` just logged. */
export const rest = (o = {}) => ({ ph: 'rest', ex: 'Bench', sn: 2, sc: 4, en: 1, ec: 3, w: '80 kg', r: 8, rl: 120, el: 5, nx: 'Bench · 80 kg × 8', sd: 1, st: 12, rv: 10, ot: 1, sk: 1, gn: 1, nr: 8, sid: 's1', ...o })
/** WORKING in set `sk` (sn). */
export const working = (o = {}) => ({ ph: 'working', ex: 'Bench', sn: 2, sc: 4, en: 1, ec: 3, w: '80 kg', r: 8, el: 0, sd: 1, st: 12, rv: 11, ot: 1, sk: 1, sid: 's1', ...o })
/** READY before the first set. */
export const ready = (o = {}) => ({ ph: 'ready', ex: 'Bench', sn: 1, sc: 4, en: 1, ec: 3, w: '80 kg', r: 8, el: 0, sd: 0, st: 12, rv: 1, ot: 1, sk: 0, sid: 's1', ...o })

/** A tiny runner in the style of the other tools/*.test.mjs: ✗ lines, a count, exit code 1. */
export function runner(title) {
  const failures = []
  let checked = 0
  const same = (a, b) => JSON.stringify(a) === JSON.stringify(b)
  return {
    test(name, fn) {
      try {
        fn()
      } catch (e) {
        failures.push(`${name}: threw ${e.stack ?? e}`)
      }
    },
    eq(name, got, want) {
      checked++
      if (!same(got, want)) failures.push(`${name}: got ${JSON.stringify(got)}, want ${JSON.stringify(want)}`)
    },
    ok(name, cond, detail = '') {
      checked++
      if (!cond) failures.push(`${name}${detail ? `: ${detail}` : ''}`)
    },
    done() {
      if (failures.length) {
        for (const f of failures) console.error(`  ✗ ${f}`)
        console.error(`${title}: ${failures.length} of ${checked} checks failed`)
        process.exit(1)
      }
      console.log(`${title}: ${checked} checks passed`)
    },
  }
}
