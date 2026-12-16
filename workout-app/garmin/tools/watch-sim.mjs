// A phone, a clock and buttons around source/Session.mc and source/Link.mc, run as JavaScript
// (tools/mc-class.mjs), for tools/session.test.mjs, tools/link.test.mjs and
// tools/tennis-run.test.mjs. Protocol.mc, ButtonMap.mc, MenuModel.mc, AutoEdge.mc, Txt.mc (Txt and
// Words, over the string tables of resources/txt), Ui.fill and tennis (TennisRun, TennisRec, TennisTxt, TennisDelegate, Tennis, TennisMap) are
// the real ones; the watch's own services (vibration, timer, storage, menus, the recorder) are
// stand-ins that log what they were asked to do. With `recorder: 'real'` Recorder.mc is the
// real one too, over stand-ins of ActivityRecording, FitContributor, Sensor and Activity that
// keep what a FIT file would hold (env.fit).

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { GARMIN, loadModule, phases } from './mc-module.mjs'
import { installLib, translateClass, translateModule } from './mc-class.mjs'

const T0 = 100000 // System.getTimer() at the start: any value, the code only takes differences
const EPOCH = 1_700_000_000

// The watch's words, as the app loads them: a table per language (Rez.JsonData.TxtEn ...,
// resources/txt, made by tools/gen-txt.mjs).
const TABLES = Object.fromEntries([['TxtEn', 'en'], ['TxtHe', 'he'], ['TxtFr', 'fr']]
  .map(([id, code]) => [id, JSON.parse(readFileSync(join(GARMIN, `resources/txt/txt-${code}.json`), 'utf8'))]))
/** System.LANGUAGE_* (the SDK's values), for makeSim({ systemLanguage }). */
export const LANGUAGE = { ENG: 8389355, HEB: 8389919, FRE: 8389357, CHS: 8389372, CHT: 8389371, JPN: 8389373, KOR: 8389696, THA: 8389548, VIE: 8390206 }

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
  const Tennis = loadModule('source/Tennis.mc', 'Tennis')
  const TennisMap = loadModule('source/TennisMap.mc', 'TennisMap')
  const div = { div: true }
  // A TypeError or ReferenceError inside the app's own try / catch is the harness's (a stand-in
  // missing): it is thrown on (as in tools/watch-render.mjs).
  const loud = (js) => js.replace(/\bcatch\s*\(\s*(\w+)\s*\)\s*\{/g, 'catch ($1) { if ($1 instanceof TypeError || $1 instanceof ReferenceError) throw $1;')
  const sources = {
    Proto: translateModule('source/Protocol.mc', 'Proto'),
    Ui: translateModule('source/Ui.mc', 'Ui', { only: ['fill', 'absN', 'fields', 'forceH12', 'fieldOn', 'setFields', 'loadFields', 'inList', 'minuteNow', 'timeOfDay'] }),
    // The drawn menu and confirm (Menus.mc), driven the way MainDelegate drives them.
    Modal: translateModule('source/Menus.mc', 'Modal'),
    // The language of the watch's words (Txt.mc).
    Words: translateModule('source/Txt.mc', 'Words'),
    classes: [
      translateClass('source/Txt.mc', 'Txt'),
      translateClass('source/Link.mc', 'Link'),
      translateClass('source/Link.mc', 'LinkListener'),
      translateClass('source/Link.mc', 'ByeListener'),
      translateClass('source/RepCount.mc', 'RepCount', div),
      translateClass('source/RepSensor.mc', 'RepSensor'),
      translateClass('source/Session.mc', 'Session'),
      // The workout screen's keys and touch (D53, D54), driven by mainKey() and touch().
      translateClass('source/MainDelegate.mc', 'MainDelegate', { extendsJs: 'BehaviorDelegate' }),
    ].join('\n'),
    tennis: loud([
      translateClass('source/TennisTxt.mc', 'TennisTxt', div),
      translateClass('source/TennisRun.mc', 'TennisRec', div),
      translateClass('source/TennisDelegate.mc', 'TennisDelegate', { ...div, extendsJs: 'BehaviorDelegate' }),
      `const TennisFeedback = ${translateModule('source/TennisRun.mc', 'TennisFeedback', div)};`,
      `const TennisRun = ${translateModule('source/TennisRun.mc', 'TennisRun', div)};`,
    ].join('\n')),
    Recorder: loud(translateClass('source/Recorder.mc', 'Recorder', div)),
  }
  compiled = { P, ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, Tennis, TennisMap, sources }
  return compiled
}

// seq: the vibrations, redraw requests and transmits in the order they happened ("vib:start",
// "draw", "tx:cmd"), so a test can tell that a press buzzed and drew before it sent.
// langCode: the LangCode of the strings the watch's own language picked; systemLanguage: its
// System.LANGUAGE_*.
const newEnv = (tx) => ({ now: T0, sent: [], pending: [], vib: [], views: [], dels: [], storage: {}, tx, updates: 0, fit: [], sensors: [], seq: [],
  langCode: 'en', systemLanguage: LANGUAGE.ENG })

/** The classes, run against the stand-ins of `env`; `realRec`: Recorder.mc itself. */
function build(env, { realRec = false } = {}) {
  const { P, ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, Tennis, TennisMap, sources } = compile()
  const WatchUi = {
    // Only LangCode is a string resource now; the words come from the tables (Application).
    loadResource: (id) => {
      if (id !== 'LangCode') throw new Error(`watch-sim: no string ${id}`)
      return env.langCode
    },
    requestUpdate: () => {
      env.updates++
      env.seq.push('draw')
    },
    // The view that stops being on top hears onHide, the one that becomes it onShow.
    pushView: (v, d) => {
      env.views.at(-1)?.onHide?.()
      env.views.push(v)
      env.dels.push(d)
      v.onShow?.()
    },
    popView: () => {
      const v = env.views.pop()
      env.dels.pop()
      v?.onHide?.()
      env.views.at(-1)?.onShow?.()
    },
    KEY_UP: 13, KEY_DOWN: 8, KEY_ENTER: 4, KEY_ESC: 5,
    Menu2: class { constructor(o) { this.title = o?.title; this.items = [] } addItem(i) { this.items.push(i) } },
    MenuItem: class { constructor(label, sub, id) { this.label = label; this.sub = sub; this.id = id } },
    Confirmation: class { constructor(t) { this.text = t } },
    SLIDE_UP: 0, SLIDE_DOWN: 1, SLIDE_IMMEDIATE: 2,
  }
  const Rez = { Strings: new Proxy({}, { get: (_, k) => k }), JsonData: new Proxy({}, { get: (_, k) => k }) }
  const System = {
    getTimer: () => env.now,
    getDeviceSettings: () => ({ phoneConnected: env.connected !== false, vibrateOn: true, tonesOn: false, is24Hour: env.h24 !== false, systemLanguage: env.systemLanguage }),
    ...Object.fromEntries(Object.entries(LANGUAGE).map(([k, v]) => [`LANGUAGE_${k}`, v])),
    // The time of day (D55): from the test's clock (env.clockMin, minutes into the day) or 9:41.
    getClockTime: () => { const m = env.clockMin ?? 581; return { hour: Math.floor(m / 60) % 24, min: m % 60, sec: 0 } },
    exit: () => { env.exited = true },
  }
  const Time = { now: () => ({ value: () => (env.epochS ? env.epochS() : EPOCH + Math.floor((env.now - T0) / 1000)) }) }
  const Timer = { Timer: class { start() {} stop() {} } }
  const Application = {
    loadResource: (id) => {
      if (!(id in TABLES)) throw new Error(`watch-sim: no resource ${id}`)
      return TABLES[id]
    },
    Storage: {
      getValue: (k) => env.storage[k] ?? null,
      setValue: (k, v) => {
        if (env.full?.includes(k)) throw new Error('watch-sim: storage full') // a test fills it
        env.storage[k] = v
      },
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
      env.seq.push(`tx:${msg.t}`)
      if (env.tx === 'ok') listener.onComplete()
      else if (env.tx === 'error') listener.onError()
      else env.pending.push(listener)
    },
  }
  const feel = (name) => () => {
    env.vib.push(name)
    env.seq.push(`vib:${name}`)
  }
  // Feedback.mc's own rule: silent while tennis is on the screen (TennisRun is made below).
  let tennisOnTop = () => false
  const muted = (fn) => (...a) => { if (!tennisOnTop()) fn(...a) }
  const Feedback = {
    SHORT_MS: 150, LONG_MS: 800,
    tap: muted(feel('tap')), start: muted(feel('start')), done: muted(feel('done')), nope: muted(feel('nope')),
    override: muted(feel('override')), restEnd: muted(feel('restEnd')),
    buzz: muted((n, ms) => { env.vib.push(`buzz${n}x${ms}`) }),
  }
  const Attention = {
    VibeProfile: class { constructor(duty, ms) { this.duty = duty; this.ms = ms } },
    vibrate: (seq) => { env.vib.push(`tennis:${seq.map((v) => `${v.duty}/${v.ms}`).join(',')}`) },
  }
  // What a FIT file would hold: one entry per createSession, its laps and session values as
  // the fields read when addLap() and save() ran.
  const ActivityRecording = {
    createSession(o) {
      if (env.recRefuse) return null
      const fields = []
      const read = (mesg) => Object.fromEntries(fields.filter((x) => x.mesg === mesg).map((x) => [x.name, x.value]))
      const ses = {
        opts: o, fields, laps: [], started: false, saved: null, final: null,
        createField(name, id, type, fo) { const x = { name, id, type, mesg: fo.mesgType, value: null, setData(v) { x.value = v } }; fields.push(x); return x },
        start() { if (env.recNoStart) return false; ses.started = true; return true },
        stop() { ses.started = false; return true },
        isRecording() { return ses.started },
        addLap() { ses.laps.push(read('lap')); return true },
        save() { if (env.recNoSave) return false; ses.laps.push(read('lap')); ses.final = read('session'); ses.saved = true; return true },
        discard() { ses.saved = false; return true },
      }
      env.fit.push(ses)
      return ses
    },
  }
  const FitContributor = {
    DATA_TYPE_UINT8: 'u8', DATA_TYPE_UINT16: 'u16', DATA_TYPE_UINT32: 'u32', DATA_TYPE_FLOAT: 'f',
    MESG_TYPE_LAP: 'lap', MESG_TYPE_SESSION: 'session',
  }
  const Activity = {
    SPORT_GENERIC: 0, SPORT_TRAINING: 10, SPORT_TENNIS: 8,
    SUB_SPORT_GENERIC: 0, SUB_SPORT_STRENGTH_TRAINING: 20, SUB_SPORT_FLEXIBILITY_TRAINING: 19, SUB_SPORT_YOGA: 43,
    getActivityInfo: () => ({ timerTime: env.timerMs ?? 0, calories: env.kcal ?? 812, averageHeartRate: 141, maxHeartRate: 178, currentHeartRate: env.bpm ?? 120 }),
  }
  const Sensor = {
    SENSOR_HEARTRATE: 1,
    getInfo: () => ({ heartRate: env.bpm ?? 120 }),
    setEnabledSensors: (a) => { env.sensors.push(a.length) },
    // The accelerometer (RepSensor, D71) when a test gives one (env.accel = {}): the listener
    // registered, its options, how many times; env.accel.feed(x, y, z) delivers a batch.
    ...(env.accel
      ? {
          registerSensorDataListener: (fn, o) => {
            if (env.accel.refuse) throw new Error('watch-sim: too many listeners')
            Object.assign(env.accel, { fn, opts: o, on: true, regs: (env.accel.regs ?? 0) + 1 })
            env.accel.feed = (x, y, z) => env.accel.on && env.accel.fn({ accelerometerData: { x, y, z } })
          },
          unregisterSensorDataListener: () => { env.accel.on = false },
          getMaxSampleRate: () => env.accel.max ?? 100,
        }
      : {}),
  }
  const UserProfile = { HR_ZONE_SPORT_GENERIC: 0, getHeartRateZones: () => [100, 120, 140, 160, 180, 200] }
  class BehaviorDelegate { initialize() {} }
  class RecorderStand {
    constructor() { this.laps = []; this.logged = [] }
    pressed() {}
    boundary(sk) { this.laps.push(sk) }
    /** The set the lap and the session totals record: [ex, setNo, reps, kg, secs]. */
    onLogged(...a) { this.logged.push(a) }
    onState() {} onIdle() {} onAck() {} tick() {} appStopping() {}
    isRecording() { return false }
    liveBpm() { return 0 }
    galleryBpm() {}
    tennisStart() { return false }
    tennisLap() {}
    tennisEnd() { return [0, 0, 0, 0] }
    inTennis() { return false }
  }
  const stand = (n) => class { constructor(s) { this.s = s; this.kind = n } }
  const scope = {
    ButtonMap, MenuModel, AutoEdge, Clock, Sync, Cycle, Tennis, TennisMap, WatchUi, Rez, System, Time, Timer, Application,
    Communications, Feedback, Attention, ActivityRecording, FitContributor, Activity, Sensor, UserProfile, BehaviorDelegate,
    RecorderStand, Lang: {}, MenuDelegate: stand('menu'), EndConfirmDelegate: stand('end'), ExitConfirmDelegate: stand('exit'),
    setOnTop: (fn) => { tennisOnTop = fn },
  }
  // eslint-disable-next-line no-new-func
  const make = new Function(...Object.keys(scope), `"use strict";
const __div = (a, b) => {
  if (!Number.isInteger(a) || !Number.isInteger(b)) return a / b;
  if (b === 0) throw new Error('Division by zero');
  return Math.trunc(a / b);
};
const Proto = ${sources.Proto};
const Ui = ${sources.Ui};
const Recorder = ${realRec ? `(${sources.Recorder})` : 'RecorderStand'};
const Words = ${sources.Words};
${sources.classes}
const Modal = ${sources.Modal};
${sources.tennis}
// TennisView draws only on the watch: here it tells TennisRun when it is on top.
class TennisView {
  constructor() { this.kind = 'tennis' }
  onShow() { TennisRun.shownChanged(true) }
  onHide() { TennisRun.shownChanged(false) }
}
setOnTop(() => TennisRun.onTop());
return { Proto, Session, Link, Modal, TennisRun, TennisRec, TennisDelegate, TennisView, Recorder, MainDelegate, Words };`)
  return { P, ButtonMap, MenuModel, Clock, Sync, Cycle, Tennis, TennisMap, ...make(...Object.values(scope)) }
}

/**
 * A watch app with a phone that answers nothing until told to. `tx` is how the stand-in
 * Communications.transmit behaves: "async" keeps the listener until deliver() or fail(),
 * "ok" completes inside transmit(), "error" fails inside it, "throw" throws from it.
 */
export function makeSim({ tx = 'async', recorder = 'stand', storage = null, now = null, epochS = null, langCode = null, systemLanguage = null, accel = null } = {}) {
  const env = newEnv(tx)
  if (accel) env.accel = accel // an accelerometer (RepSensor): {}, or { max, refuse }
  if (storage) env.storage = storage // a watch that ran before: the next launch
  if (langCode) env.langCode = langCode // the watch's own language picked resources-heb ("he") ...
  if (systemLanguage) env.systemLanguage = systemLanguage
  if (now != null) env.now = now
  if (epochS) env.epochS = epochS // Time.now(), when the test sets the date itself
  const x = build(env, { realRec: recorder === 'real' })
  const { P, ButtonMap, MenuModel, Clock, Sync, Cycle, Proto, Session, Modal, TennisRun, Tennis, TennisMap, MainDelegate, Words } = x
  const s = new Session()
  s.viewVisible = true
  s.start()
  const main = new MainDelegate(s)
  const BEHAVIOUR = { UP: 'onPreviousPage', DOWN: 'onNextPage', START: 'onSelect', BACK: 'onBack' }
  const ts = () => EPOCH + Math.floor((env.now - T0) / 1000)
  const KEYS = { UP: 13, DOWN: 8, START: 4, BACK: 5 }
  const sim = {
    env, s, P, Proto, ButtonMap, MenuModel, Clock, Sync, Cycle, Modal, TennisRun, Tennis, TennisMap, Words,
    get link() { return s._link },
    get rec() { return s._rec },
    /** The delegate of the top view (TennisDelegate while tennis shows). */
    get del() { return env.dels.at(-1) },
    /**
     * A key on the watch while tennis shows: onKeyPressed, `ms` of ticks, onKeyReleased and,
     * when that is not used, the behaviour; then onKey (the firmware's order).
     */
    key(name, ms = 80) {
      const k = KEYS[name]
      if (k == null) throw new Error(`watch-sim: no key ${name}`)
      const evt = { getKey: () => k }
      const d = env.dels.at(-1)
      if (!d || !d.onKeyPressed) throw new Error('watch-sim: tennis is not on top')
      d.onKeyPressed(evt)
      sim.wait(ms)
      if (!d.onKeyReleased(evt)) {
        const b = { UP: 'onPreviousPage', DOWN: 'onNextPage', START: 'onSelect', BACK: 'onBack' }[name]
        d[b]()
      }
      d.onKey(evt)
      return sim
    },
    /** The workout screen's delegate (MainDelegate.mc). */
    main,
    /**
     * A key on the workout screen as the firmware sends it: onKeyPressed (unless `down` is
     * false: a firmware without key-down), `ms` of ticks, onKeyReleased; then, when the release
     * is not used, the behaviour, and onKey when the behaviour is not used. `order: 'keyFirst'`
     * sends the behaviour and onKey before the release. Returns what each handler returned.
     */
    mainKey(name, ms = 80, { down = true, order = 'release' } = {}) {
      const k = KEYS[name]
      if (k == null) throw new Error(`watch-sim: no key ${name}`)
      const evt = { getKey: () => k }
      const got = {}
      if (down) got.pressed = main.onKeyPressed(evt)
      sim.wait(ms)
      const tail = () => {
        got.behaviour = main[BEHAVIOUR[name]]()
        if (!got.behaviour) got.key = main.onKey(evt)
      }
      if (order === 'keyFirst') {
        tail()
        if (down) got.released = main.onKeyReleased(evt)
      } else {
        got.released = down ? main.onKeyReleased(evt) : false
        if (!got.released) tail()
      }
      return got
    },
    /**
     * Touch on the workout screen as the firmware sends it: a tap is the select behaviour, then
     * onTap when that is not used; 'hold' is onHold, 'release' onRelease, 'swipe' onSwipe.
     * Returns whether the last handler used it.
     */
    touch(kind = 'tap') {
      const click = { getType: () => 0, getCoordinates: () => [227, 227] }
      if (kind === 'tap') return main.onSelect() || main.onTap(click)
      if (kind === 'hold') return main.onHold(click)
      if (kind === 'release') return main.onRelease(click)
      if (kind === 'swipe') return main.onSwipe({ getDirection: () => 1 })
      throw new Error(`watch-sim: no touch ${kind}`)
    },
    /** A tennis message the watch sent, newest last. */
    tennisSent() { return env.sent.filter((m) => m.msg.t === 'tennis').map((m) => m.msg) },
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
      env.seq.length = 0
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
    TennisRun: x.TennisRun,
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
