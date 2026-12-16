// The page side of tools/watch-render.mjs: a Graphics.Dc on an HTML canvas, stand-ins for the
// rest of Toybox, and the screenshot gallery (source/Gallery.mc) run on a virtual clock. The
// Monkey C classes come translated in window.__build (tools/mc-class.mjs); this file only
// gives them a watch. Every timer the app starts runs at its virtual time; a frame is drawn
// whenever the app asked for one (requestUpdate, a view pushed or popped), and the screen is
// copied when the gallery prints "SHOT <name>", as tools/watch-shots.sh grabs the simulator.
/* global window, document, FontFace */
(() => {
  const T0 = 100000 // System.getTimer() at the start, as tools/watch-sim.mjs
  const LANGUAGE_ENG = 8389355 // the simulator's system language (System.LANGUAGE_ENG)
  const EPOCH = 1_700_000_000
  const EXIT = { exit: true }
  const FAMILY = 'RC, NotoHeb'

  /** Roboto Condensed and Noto Sans Hebrew (variable fonts, base64), once per page. */
  window.loadFonts = async ({ rc, heb }) => {
    for (const [name, b64] of [['RC', rc], ['NotoHeb', heb]]) {
      const face = new FontFace(name, `url(data:font/ttf;base64,${b64})`, { weight: '100 900' })
      document.fonts.add(await face.load())
    }
  }

  /** The device's fonts as canvas fonts: line height from the SDK table, ascent, CSS font. */
  function metrics(list) {
    const c = document.createElement('canvas').getContext('2d')
    return list.map((f) => {
      c.font = `${f.weight} 100px RC`
      let em
      let ascent
      if (f.number) {
        // Bionic stand-in: digits f.digits high (the number in the face's name), centred in the line.
        em = (f.digits * 100) / c.measureText('0123456789').actualBoundingBoxAscent
        ascent = (f.height + f.digits) / 2
      } else {
        const m = c.measureText('Hg')
        em = (f.height * 100) / (m.fontBoundingBoxAscent + m.fontBoundingBoxDescent)
        ascent = (m.fontBoundingBoxAscent * em) / 100
      }
      return { ...f, em, ascent, css: `${f.weight} ${em.toFixed(2)}px ${FAMILY}` }
    })
  }

  const hex = (c) => `#${(c & 0xffffff).toString(16).padStart(6, '0')}`
  // The first strong character sets the direction of a string (Unicode bidi P2, P3).
  const rtlText = (s) => {
    for (const ch of s) {
      if (/[\u0590-\u08ff\ufb1d-\ufdff\ufe70-\ufefc]/.test(ch)) return true
      if (/\p{L}/u.test(ch)) return false
    }
    return false
  }

  /** Graphics.Dc on a 2D context. A call it does not have fails as a TypeError. */
  class Dc {
    constructor(ctx, w, h, fonts) {
      Object.assign(this, { ctx, w, h, fonts, fg: 0xffffff, bg: 0, pen: 1, clipped: false, boxes: [] })
    }
    font(f) {
      const m = this.fonts[f]
      if (!m) throw new Error(`watch-render: no font ${f}`)
      return m
    }
    getWidth() { return this.w }
    getHeight() { return this.h }
    setColor(fg, bg) { this.fg = fg; if (bg !== undefined) this.bg = bg }
    setPenWidth(w) { this.pen = w }
    setAntiAlias() {}
    fill(c) { this.ctx.fillStyle = hex(c) }
    stroke() {
      this.ctx.strokeStyle = hex(this.fg)
      this.ctx.lineWidth = this.pen
      this.ctx.lineCap = 'butt'
      this.ctx.stroke()
    }
    clear() {
      this.fill(this.bg === -1 ? 0 : this.bg)
      this.ctx.fillRect(0, 0, this.w, this.h)
    }
    fillRectangle(x, y, w, h) {
      if (this.fg === -1) return
      this.fill(this.fg)
      this.ctx.fillRect(x, y, w, h)
    }
    drawRectangle(x, y, w, h) {
      this.ctx.beginPath()
      this.ctx.rect(x + this.pen / 2, y + this.pen / 2, w - this.pen, h - this.pen)
      this.stroke()
    }
    fillRoundedRectangle(x, y, w, h, r) {
      if (this.fg === -1) return
      this.boxes.push({ k: 'rect', x0: x, y0: y, x1: x + w, y1: y + h })
      this.fill(this.fg)
      this.ctx.beginPath()
      this.ctx.roundRect(x, y, w, h, Math.max(0, Math.min(r, w / 2, h / 2)))
      this.ctx.fill()
    }
    drawRoundedRectangle(x, y, w, h, r) {
      this.ctx.beginPath()
      this.ctx.roundRect(x + this.pen / 2, y + this.pen / 2, w - this.pen, h - this.pen, Math.max(0, r))
      this.stroke()
    }
    fillCircle(x, y, r) {
      if (this.fg === -1) return
      this.fill(this.fg)
      this.ctx.beginPath()
      this.ctx.arc(x, y, r, 0, 2 * Math.PI)
      this.ctx.fill()
    }
    drawCircle(x, y, r) {
      this.ctx.beginPath()
      this.ctx.arc(x, y, r, 0, 2 * Math.PI)
      this.stroke()
    }
    // Degrees counter-clockwise from 3 o'clock; ARC_COUNTER_CLOCKWISE (0) or ARC_CLOCKWISE (1).
    drawArc(x, y, r, attr, from, to) {
      if (attr !== 0 && attr !== 1) throw new Error(`watch-render: drawArc direction ${attr}`)
      this.ctx.beginPath()
      this.ctx.arc(x, y, r, (-from * Math.PI) / 180, (-to * Math.PI) / 180, attr === 0)
      this.stroke()
    }
    drawLine(x1, y1, x2, y2) {
      const o = this.pen % 2 === 1 ? 0.5 : 0 // an odd pen on pixel centres
      this.ctx.beginPath()
      this.ctx.moveTo(x1 + o, y1 + o)
      this.ctx.lineTo(x2 + o, y2 + o)
      this.stroke()
    }
    drawPoint(x, y) {
      this.fill(this.fg)
      this.ctx.fillRect(x, y, 1, 1)
    }
    fillPolygon(pts) {
      if (this.fg === -1) return
      this.fill(this.fg)
      this.ctx.beginPath()
      pts.forEach(([x, y], i) => (i ? this.ctx.lineTo(x, y) : this.ctx.moveTo(x, y)))
      this.ctx.closePath()
      this.ctx.fill()
    }
    setClip(x, y, w, h) {
      this.clearClip()
      this.ctx.save()
      this.ctx.beginPath()
      this.ctx.rect(x, y, w, h)
      this.ctx.clip()
      this.clipped = true
    }
    clearClip() {
      if (this.clipped) this.ctx.restore()
      this.clipped = false
    }
    getFontHeight(f) { return this.font(f).height }
    getTextWidthInPixels(text, f) {
      this.ctx.font = this.font(f).css
      this.ctx.direction = rtlText(String(text)) ? 'rtl' : 'ltr'
      return Math.round(this.ctx.measureText(String(text)).width)
    }
    getTextDimensions(text, f) { return [this.getTextWidthInPixels(text, f), this.font(f).height] }
    // TEXT_JUSTIFY_RIGHT 0, CENTER 1, LEFT 2 (x); VCENTER 4: y is the middle of the line box,
    // else its top. A background colour fills the text's box.
    drawText(x, y, f, text, just) {
      const m = this.font(f)
      const s = String(text)
      const w = this.getTextWidthInPixels(s, f)
      const h = just & 3
      const left = h === 1 ? x - w / 2 : h === 0 ? x - w : x
      const top = just & 4 ? y - m.height / 2 : y
      if (this.bg !== -1 && this.bg != null) {
        this.fill(this.bg)
        this.ctx.fillRect(left, top, w, m.height)
      }
      if (this.fg === -1) return
      this.fill(this.fg)
      this.ctx.textAlign = 'left'
      this.ctx.textBaseline = 'alphabetic'
      this.ctx.fillText(s, left, top + m.ascent)
      // The ink box, for the box check of watch-render.mjs (--check).
      const ink = this.ctx.measureText(s)
      const base = top + m.ascent
      if (s.trim()) {
        this.boxes.push({ k: 'text', t: s, f: m.sym, x0: Math.round(left - ink.actualBoundingBoxLeft), x1: Math.round(left + ink.actualBoundingBoxRight),
          y0: Math.round(base - ink.actualBoundingBoxAscent), y1: Math.round(base + ink.actualBoundingBoxDescent) })
      }
    }
  }

  const COLORS = {
    COLOR_WHITE: 0xffffff, COLOR_LT_GRAY: 0xaaaaaa, COLOR_DK_GRAY: 0x555555, COLOR_BLACK: 0, COLOR_RED: 0xff0000,
    COLOR_DK_RED: 0xaa0000, COLOR_ORANGE: 0xff5500, COLOR_YELLOW: 0xffaa00, COLOR_GREEN: 0x00ff00,
    COLOR_DK_GREEN: 0x00aa00, COLOR_BLUE: 0x00aaff, COLOR_DK_BLUE: 0x0000ff, COLOR_PURPLE: 0xaa00ff,
    COLOR_PINK: 0xff00ff, COLOR_TRANSPARENT: -1,
  }

  /**
   * Runs the gallery once. cfg: { w, h, round, fonts: [{ sym, id, height, weight, number }],
   * lang (the gallery build's LangCode), tables (Rez.JsonData id -> words), phDone,
   * capture: [names] or null }. Returns { shots: [{ name, url }], contact, log }.
   */
  window.watchRender = (cfg) => {
    const fonts = metrics(cfg.fonts)
    const byId = Object.fromEntries(fonts.map((f) => [f.id, f]))
    const canvas = document.createElement('canvas')
    canvas.width = cfg.w
    canvas.height = cfg.h
    const dc = new Dc(canvas.getContext('2d'), cfg.w, cfg.h, byId)
    const env = { now: T0, timers: new Map(), seq: 0, dirty: true, views: [], storage: {}, shot: null, exited: false, log: [] }

    const Graphics = {
      ...COLORS,
      TEXT_JUSTIFY_RIGHT: 0, TEXT_JUSTIFY_CENTER: 1, TEXT_JUSTIFY_LEFT: 2, TEXT_JUSTIFY_VCENTER: 4,
      ARC_COUNTER_CLOCKWISE: 0, ARC_CLOCKWISE: 1,
      getFontHeight: (f) => dc.font(f).height,
      getFontAscent: (f) => Math.round(dc.font(f).ascent),
      getFontDescent: (f) => dc.font(f).height - Math.round(dc.font(f).ascent),
    }
    for (const f of fonts) Graphics[f.sym] = f.id
    const top = () => env.views[env.views.length - 1]
    const WatchUi = {
      // Only LangCode is a string resource; the words come from the tables (Application).
      loadResource: (id) => {
        if (id !== 'LangCode') throw new Error(`watch-render: no string ${id}`)
        return cfg.lang
      },
      requestUpdate: () => { env.dirty = true },
      pushView: (v) => {
        top()?.onHide?.()
        env.views.push(v)
        v.onShow?.()
        env.dirty = true
      },
      popView: () => {
        top()?.onHide?.()
        env.views.pop()
        top()?.onShow?.()
        env.dirty = true
      },
      SLIDE_IMMEDIATE: 0, SLIDE_LEFT: 1, SLIDE_RIGHT: 2, SLIDE_DOWN: 3, SLIDE_UP: 4,
      CONFIRM_NO: 0, CONFIRM_YES: 1,
    }
    const System = {
      getTimer: () => env.now,
      println: (s) => {
        env.log.push(String(s))
        const m = /^SHOT (\S+)/.exec(String(s))
        if (m) env.shot = m[1]
      },
      getDeviceSettings: () => ({ phoneConnected: true, vibrateOn: true, tonesOn: false, is24Hour: true, screenWidth: cfg.w, screenHeight: cfg.h, systemLanguage: LANGUAGE_ENG }),
      // System.LANGUAGE_* (the SDK's values): the fonts' rule in Words.fit.
      LANGUAGE_ENG, LANGUAGE_HEB: 8389919, LANGUAGE_FRE: 8389357, LANGUAGE_CHS: 8389372, LANGUAGE_CHT: 8389371,
      LANGUAGE_JPN: 8389373, LANGUAGE_KOR: 8389696, LANGUAGE_THA: 8389548, LANGUAGE_VIE: 8390206,
      // The time of day of every shot (the status row, D55): a fixed one, so shots compare.
      getClockTime: () => ({ hour: 18, min: 42, sec: 0 }),
      getSystemStats: () => ({ usedMemory: 0, totalMemory: 0, freeMemory: 0 }),
      exit: () => {
        env.exited = true
        throw EXIT
      },
    }
    const Time = { now: () => ({ value: () => EPOCH + Math.floor((env.now - T0) / 1000) }) }
    // One schedule per Timer; restarting replaces it.
    const Timer = {
      Timer: class {
        start(cb, ms, repeat) { env.timers.set(this, { due: env.now + ms, cb, period: repeat ? ms : 0, seq: env.seq++ }) }
        stop() { env.timers.delete(this) }
      },
    }
    const store = {
      getValue: (k) => env.storage[k] ?? null,
      setValue: (k, v) => { env.storage[k] = v },
      deleteValue: (k) => { delete env.storage[k] },
    }
    const Application = {
      Storage: store,
      Properties: store,
      loadResource: (id) => {
        if (!(id in cfg.tables)) throw new Error(`watch-render: no resource ${id}`)
        return cfg.tables[id]
      },
    }
    const Communications = {
      ConnectionListener: { initialize() {} },
      registerForPhoneAppMessages() {},
      transmit() {},
    }
    const quiet = () => {}
    const Feedback = { SHORT_MS: 250, LONG_MS: 800, tap: quiet, start: quiet, done: quiet, nope: quiet, override: quiet, restEnd: quiet, buzz: quiet }
    // Source/Recorder.mc as far as the screens see it: the red dot (a recording of the phone's
    // session, from a state with rec until the workout ends) and the heart rate the gallery sets.
    class Recorder {
      constructor() { Object.assign(this, { _sid: '', _doneSid: '', _on: false, _bpm: 0, _bpmAt: 0 }) }
      onState(sid, rec, hs, kind, ph) {
        if (sid.length === 0) return
        if (sid !== this._sid) {
          this._on = false
          this._sid = sid
        }
        if (rec && !this._on && sid !== this._doneSid && ph !== cfg.phDone) this._on = true
        else if (!rec && this._on) this._on = false
      }
      onIdle(sid) {
        if (sid.length > 0) return
        if (this._on) this._doneSid = this._sid
        this._on = false
      }
      isRecording() { return this._on }
      liveBpm(now) { return this._bpm > 0 && now - this._bpmAt <= 5000 ? this._bpm : 0 }
      galleryBpm(bpm, now) { this._bpm = bpm; this._bpmAt = now }
      onAck() {} onLogged() {} boundary() {} pressed() {} tick() {} appStopping() {}
      // Tennis: the gallery records through GalleryTennisRec (TennisShots), never here.
      tennisStart() { return false }
      tennisLap() {}
      tennisEnd() { return [0, 0, 0, 0] }
      inTennis() { return false }
    }
    const stand = (kind) => class { constructor(s) { this.s = s; this.kind = kind } }
    const T = {
      Graphics, WatchUi, System, Time, Timer, Application, Communications, Feedback, Recorder,
      Activity: { getActivityInfo: () => ({ averageHeartRate: null, calories: null, currentHeartRate: null }) },
      Math, Lang: {}, Rez: { Strings: new Proxy({}, { get: (_, k) => k }), JsonData: new Proxy({}, { get: (_, k) => k }) }, View: { initialize() {} },
      MenuDelegate: stand('menu'), EndConfirmDelegate: stand('end'), ExitConfirmDelegate: stand('exit'),
      Attention: { VibeProfile: class { constructor(d, ms) { this.d = d; this.ms = ms } }, vibrate() {} },
      BehaviorDelegate: class { initialize() {} },
      // The heart-rate zones (the zone field, D56): Garmin's defaults for a 40-year-old.
      UserProfile: { HR_ZONE_SPORT_GENERIC: 0, getHeartRateZones: () => [90, 108, 126, 144, 162, 180] },
      // No accelerometer: the rep count on the set screen comes from the gallery (galleryReps).
      Sensor: {},
    }
    const K = window.__build(T)

    // GalleryApp: the session on the gallery's link, started; the steps; the main view.
    let g = null
    const run = (what, fn) => {
      try {
        fn()
      } catch (e) {
        if (e === EXIT) return
        e.message = `${what}${g?._name ? ` (step ${g._name})` : ''}: ${e.message}`
        throw e
      }
    }
    const link = new K.GalleryLink()
    const s = new K.Session()
    s.galleryUse(link)
    run('start', () => s.start())
    g = new K.GallerySteps(s, link)
    g.begin()
    WatchUi.pushView(new K.MainView(s))

    const shots = []
    const want = (name) => !cfg.capture || cfg.capture.some((c) => name === c || name.startsWith(`${c}-`))
    const draw = () => {
      env.dirty = false
      dc.boxes = []
      run('onUpdate', () => top().onUpdate(dc))
      dc.clearClip()
    }
    // A copy of the display: black outside a round one.
    const grab = () => {
      const c = document.createElement('canvas')
      c.width = cfg.w
      c.height = cfg.h
      const x = c.getContext('2d')
      x.fillStyle = '#000'
      x.fillRect(0, 0, cfg.w, cfg.h)
      if (cfg.round) {
        x.beginPath()
        x.arc(cfg.w / 2, cfg.h / 2, cfg.w / 2, 0, 2 * Math.PI)
        x.clip()
      }
      x.drawImage(canvas, 0, 0)
      return c
    }
    draw()
    while (!env.exited) {
      let next = null
      for (const [t, e] of env.timers) if (!next || e.due < next[1].due || (e.due === next[1].due && e.seq < next[1].seq)) next = [t, e]
      if (!next) throw new Error('watch-render: no timer left before GALLERY END')
      const [t, e] = next
      env.now = e.due
      if (e.period) Object.assign(e, { due: e.due + e.period, seq: env.seq++ })
      else env.timers.delete(t)
      run('timer', e.cb)
      if (env.dirty && !env.exited) draw()
      if (env.shot) {
        if (want(env.shot)) shots.push({ name: env.shot, canvas: grab(), boxes: dc.boxes })
        env.shot = null
      }
      if (env.now - T0 > 3_600_000) throw new Error('watch-render: the gallery ran an hour without ending')
    }
    return { shots: shots.map(({ name, canvas: c, boxes }) => ({ name, url: c.toDataURL('image/png'), boxes })), contact: contact(shots, cfg), log: env.log }
  }

  /** Every shot but the calibration one, half size, named, 8 to a row. */
  function contact(shots, cfg) {
    const list = shots.filter((x) => x.name !== '00-cal')
    if (!list.length) return null
    const tw = Math.round(cfg.w / 2)
    const th = Math.round(cfg.h / 2)
    const cols = Math.min(8, list.length)
    const cw = tw + 16
    const ch = th + 34
    const c = document.createElement('canvas')
    c.width = cols * cw
    c.height = Math.ceil(list.length / cols) * ch
    const x = c.getContext('2d')
    x.fillStyle = '#1b1b1b'
    x.fillRect(0, 0, c.width, c.height)
    x.font = '600 15px RC'
    x.fillStyle = '#ddd'
    x.textAlign = 'center'
    list.forEach((sh, i) => {
      const px = (i % cols) * cw + 8
      const py = Math.floor(i / cols) * ch + 6
      x.drawImage(sh.canvas, px, py, tw, th)
      x.fillText(sh.name, px + tw / 2, py + th + 20)
    })
    return c.toDataURL('image/png')
  }
})()
