#!/usr/bin/env node
// Self-check for the Connect IQ watch app. The Monkey C compiler needs a Garmin
// login, so this runs the checks that do not need it:
//
//   1. manifest.xml: the app id equals the contract (CONNECT_IQ_APP_ID in
//      src/native/workoutSession.ts and docs/V2-CONTRACTS.md), entry class exists,
//      products / permission / languages as expected.
//   2. monkey.jungle: every path it names exists.
//   3. Resources: well-formed XML; every Rez.* id used in source and every @Strings /
//      @Drawables id in the manifest exists; the Hebrew and French strings cover every
//      English one (Hebrew: no second-person pronouns, the bidi lint; French: the watch
//      fonts' letters, no curly apostrophe, guillemet or narrow no-break space, a no-break
//      space only before ":" or "?" where the English has that sign); each language names
//      itself (LangCode) and keeps the English "#" count; the string tables
//      (resources/txt, tools/gen-txt.mjs) match the strings XML, and every d["Id"] Txt.mc /
//      TennisTxt.mc reads is in them; bitmaps exist; the launcher icon is 60 x 60.
//   4. Source: every .mc file balances at bracket / string / comment level, and no local
//      variable carries an explicit type (monkeyc rejects it; class members may).
//   5. Symbols: calls into this app's own modules and classes name members that
//      exist, `new X()` names a class that exists, every Toybox API symbol used
//      is on the list below, members used on Toybox objects (a Dc, a KeyEvent, the
//      DeviceSettings ...) are on their type's list, and any other method call,
//      including the last step of a chain (`a.b.c()`), is one of this app's or a
//      known Lang / Toybox member. The lists were checked against the SDK 9.2.0
//      documentation (a new symbol must be checked and added).
//   6. Calls: `method(:name)` names a function of the enclosing class (taking the
//      arguments its Toybox caller passes), and every call to one of this app's own
//      functions (Module.f(), a known receiver, `new X()`, an unqualified call in
//      the same class or module) passes as many arguments as it declares (Monkey C
//      has no default or variable arguments).
//   7. Garmin recording (V3-SPEC §5.6, §7.1, §7.2): the recording's stop() is called
//      in one function only, which saves or discards right after it; the recorder's
//      string literals and the FIT labels are ASCII (no Hebrew into FIT); the FIT field
//      ids are the frozen ones, in the recorder and in fit_contributions alike, with
//      unique ids and sort orders and labels that exist; the labels are not translated;
//      no heart-rate batch while a sync v4 press waits for the phone (Link.cmdWaits).
//   8. The button map (V3-WORKOUT-UX §2.8) and the menu (owner directive 2):
//      tools/button-map.test.mjs runs every cell of source/ButtonMap.mc and
//      tools/menu-model.test.mjs every menu row and START label of source/MenuModel.mc;
//      UP is tracked by press and release, and every menu comes from MenuModel;
//      tools/auto-edge.test.mjs runs the auto-pace edge resend of source/AutoEdge.mc;
//      tools/tennis.test.mjs runs the tennis scoring engine source/Tennis.mc (with the
//      golden fixture tools/fixtures/tennis-golden.json), tools/tennis-map.test.mjs
//      the tennis key map and key rules of source/TennisMap.mc, and tools/tennis-run.test.mjs
//      the tennis acceptance (design §7.4) through the real TennisRun, Recorder and
//      Session; in TennisDelegate.mc, TennisRun.press is called from onKeyPressed (and
//      onKey) only;
//      tools/clock.test.mjs, sync.test.mjs and cycle.test.mjs run the sync v4 modules
//      (source/Clock.mc, Sync.mc, Cycle.mc: the phone's clock, the pending presses and
//      the predicted screen); tools/link.test.mjs and session.test.mjs run source/Link.mc
//      and Session.mc as JavaScript (tools/mc-class.mjs, tools/watch-sim.mjs) against a
//      stand-in phone, clock and transmit (decision D38: presses, guards, the link pump);
//      tools/watch-cases.test.mjs replays the shared fixture's watch cases
//      (src/features/focus/__fixtures__/liveView.json) through the real Session and Link;
//      tools/lang.test.mjs runs the language of the watch's words (Txt.mc, Words: the
//      phone's `lg`, kept for the next start, the fonts' fallback to English);
//      tools/rep-count.test.mjs runs the rep counter source/RepCount.mc on synthetic and
//      recorded sets (D71).
//
// Usage: node workout-app/garmin/tools/check.mjs   (exit code 1 on any error)
// Its own regression test: node workout-app/garmin/tools/check-mutations.mjs

import { readFileSync, existsSync, readdirSync, statSync } from 'node:fs'
import { join, dirname, resolve, relative, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'

const GARMIN = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const APP = resolve(GARMIN, '..')
const errors = []
const notes = []
const err = (where, msg) => errors.push(`${where}: ${msg}`)
const rel = (p) => relative(APP, p)
const read = (p) => readFileSync(p, 'utf8')

const LAUNCHER_ICON_PX = 60 // epix2pro51mm / 47mm / 42mm (Connect IQ device reference)
const EXPECTED_PRODUCTS = ['epix2pro51mm']
// Communications for the phone; Fit, FitContributor, Sensor and UserProfile for the
// recording, its fields, the heart rate and the zones (V3-SPEC §5.6).
const EXPECTED_PERMISSIONS = ['Communications', 'Fit', 'FitContributor', 'Sensor', 'UserProfile']
const EXPECTED_LANGUAGES = ['eng', 'heb', 'fre']
// The code each strings folder names itself with (LangCode; source/Txt.mc, Words), by jungle language.
const LANG_CODES = { base: 'en', heb: 'he', fre: 'fr' }

// Toybox symbols used by the app, each checked against the Connect IQ API docs
// (SDK 9.2.0, the version CI builds with). Adding a new API call? Check it in the
// docs, then add it here.
const VERIFIED_API = new Set([
  'Activity.Info', 'Activity.Sport', 'Activity.SubSport', 'Activity.SPORT_GENERIC',
  'Activity.SPORT_TENNIS', 'Activity.SPORT_TRAINING', 'Activity.SUB_SPORT_FLEXIBILITY_TRAINING', 'Activity.SUB_SPORT_GENERIC',
  'Activity.SUB_SPORT_STRENGTH_TRAINING', 'Activity.SUB_SPORT_YOGA', 'Activity.getActivityInfo',
  'ActivityRecording.Session', 'ActivityRecording.createSession',
  'Application.AppBase', 'Application.Storage',
  // The string tables (Rez.JsonData, a Dictionary; API 3.1.0, minApiLevel is 3.2.0).
  'Application.loadResource',
  'Attention.TONE_INTERVAL_ALERT', 'Attention.VibeProfile', 'Attention.backlight',
  'Attention.playTone', 'Attention.vibrate',
  'Communications.ConnectionListener', 'Communications.PhoneAppMessage',
  'Communications.TransmitType', 'Communications.registerForPhoneAppMessages',
  'Communications.transmit',
  'FitContributor.DataType', 'FitContributor.DATA_TYPE_FLOAT', 'FitContributor.DATA_TYPE_UINT16',
  'FitContributor.DATA_TYPE_UINT32', 'FitContributor.DATA_TYPE_UINT8', 'FitContributor.Field',
  'FitContributor.MESG_TYPE_LAP', 'FitContributor.MESG_TYPE_SESSION',
  'Graphics.ARC_CLOCKWISE', 'Graphics.ARC_COUNTER_CLOCKWISE', 'Graphics.COLOR_TRANSPARENT',
  'Graphics.Dc', 'Graphics.FontDefinition',
  'Graphics.FONT_XTINY', 'Graphics.FONT_TINY', 'Graphics.FONT_SMALL', 'Graphics.FONT_MEDIUM',
  'Graphics.FONT_LARGE', 'Graphics.FONT_NUMBER_MILD', 'Graphics.FONT_NUMBER_MEDIUM',
  'Graphics.FONT_NUMBER_HOT', 'Graphics.FONT_NUMBER_THAI_HOT',
  'Graphics.TEXT_JUSTIFY_CENTER', 'Graphics.TEXT_JUSTIFY_LEFT', 'Graphics.TEXT_JUSTIFY_RIGHT', 'Graphics.TEXT_JUSTIFY_VCENTER',
  'Graphics.getFontAscent',
  'Lang.Array', 'Lang.Dictionary', 'Lang.Double', 'Lang.Float', 'Lang.Long', 'Lang.Number', 'Lang.String',
  'Math.PI', 'Math.sqrt',
  'Sensor.Info', 'Sensor.SENSOR_HEARTRATE', 'Sensor.SensorType', 'Sensor.getInfo',
  'Sensor.setEnabledSensors',
  // The rep counter (RepSensor.mc, D71): API 2.3.0, guarded with `has`.
  'Sensor.SensorData', 'Sensor.getMaxSampleRate', 'Sensor.registerSensorDataListener',
  'Sensor.unregisterSensorDataListener',
  'System.exit', 'System.getClockTime', 'System.getDeviceSettings', 'System.getTimer',
  // The system languages whose fonts lack Hebrew or French (Words.fit; API 3.1.0).
  'System.LANGUAGE_CHS', 'System.LANGUAGE_CHT', 'System.LANGUAGE_JPN', 'System.LANGUAGE_KOR',
  'System.LANGUAGE_THA', 'System.LANGUAGE_VIE',
  // The screenshot gallery only (source/Gallery.mc, :gallery; not in the app's build).
  'System.println', 'WatchUi.getCurrentView', 'System.getSystemStats',
  'Time.now',
  'Timer.Timer',
  'UserProfile.HR_ZONE_SPORT_GENERIC', 'UserProfile.getHeartRateZones',
  'WatchUi.BehaviorDelegate', 'WatchUi.CONFIRM_YES', 'WatchUi.ClickEvent', 'WatchUi.Confirm',
  'WatchUi.Confirmation', 'WatchUi.ConfirmationDelegate', 'WatchUi.InputDelegates',
  'WatchUi.KEY_DOWN', 'WatchUi.KEY_ENTER', 'WatchUi.KEY_ESC', 'WatchUi.KEY_UP', 'WatchUi.KeyEvent', 'WatchUi.Menu2',
  'WatchUi.Menu2InputDelegate',
  'WatchUi.MenuItem', 'WatchUi.SLIDE_DOWN', 'WatchUi.SLIDE_IMMEDIATE', 'WatchUi.SLIDE_UP',
  'WatchUi.SwipeEvent', 'WatchUi.View', 'WatchUi.Views', 'WatchUi.loadResource',
  'WatchUi.popView', 'WatchUi.pushView', 'WatchUi.requestUpdate',
])
const TOYBOX = ['Activity', 'ActivityRecording', 'Application', 'Attention', 'Communications',
  'FitContributor', 'Graphics', 'Lang', 'Math', 'Sensor', 'System', 'Time', 'Timer', 'UserProfile',
  'WatchUi']

// Members of Toybox objects (methods and fields), per type, as the API docs list
// them. Only what the app uses or may plausibly use; anything else fails.
const TOYBOX_MEMBERS = {
  'Graphics.Dc': ['clear', 'drawArc', 'drawCircle', 'drawLine', 'drawText', 'fillCircle',
    'fillRoundedRectangle', 'getFontHeight', 'getHeight', 'getTextWidthInPixels', 'getWidth',
    'setAntiAlias', 'setColor', 'setPenWidth'],
  'WatchUi.KeyEvent': ['getKey', 'getType'],
  'WatchUi.ClickEvent': ['getCoordinates', 'getType'],
  'WatchUi.SwipeEvent': ['getDirection'],
  'WatchUi.MenuItem': ['getId', 'getLabel', 'getSubLabel'],
  'WatchUi.Menu2': ['addItem', 'setFocus'],
  'Timer.Timer': ['start', 'stop'],
  'System.DeviceSettings': ['is24Hour', 'phoneConnected', 'systemLanguage', 'tonesOn', 'vibrateOn'],
  'System.ClockTime': ['hour', 'min'],
  'System.Stats': ['freeMemory', 'totalMemory', 'usedMemory'],
  'Communications.PhoneAppMessage': ['data'],
  'Time.Moment': ['value'],
  'ActivityRecording.Session': ['addLap', 'createField', 'discard', 'isRecording', 'save', 'start', 'stop'],
  'FitContributor.Field': ['setData'],
  'Activity.Info': ['averageHeartRate', 'calories', 'currentHeartRate', 'maxHeartRate', 'timerTime'],
  'Sensor.Info': ['heartRate'],
  'Application.Storage': ['deleteValue', 'getValue', 'setValue'],
}
// Expressions whose Toybox type is known without a variable.
const TOYBOX_CHAINS = [
  [/\bSystem\.getDeviceSettings\(\s*\)\.(\w+)/g, 'System.DeviceSettings'],
  [/\bTime\.now\(\s*\)\.(\w+)/g, 'Time.Moment'],
  [/\bApplication\.Storage\.(\w+)/g, 'Application.Storage'],
]
// Locals whose Toybox type comes from the call that makes them.
const TOYBOX_RESULTS = [
  [/\bvar\s+(\w+)\s*=\s*System\.getDeviceSettings\(\s*\)\s*;/g, 'System.DeviceSettings'],
  [/\bvar\s+(\w+)\s*=\s*System\.getSystemStats\(\s*\)\s*;/g, 'System.Stats'],
  [/\bvar\s+(\w+)\s*=\s*System\.getClockTime\(\s*\)\s*;/g, 'System.ClockTime'],
  [/\bvar\s+(\w+)\s*=\s*Activity\.getActivityInfo\(\s*\)\s*;/g, 'Activity.Info'],
  [/\bvar\s+(\w+)\s*=\s*Sensor\.getInfo\(\s*\)\s*;/g, 'Sensor.Info'],
  // A local cannot be typed (`var made = null;` then `made = ActivityRecording.createSession(...)`).
  [/\b(\w+)\s*=\s*ActivityRecording\.createSession\(/g, 'ActivityRecording.Session'],
]
// Methods of Lang values (String, Number, Float, Array, Dictionary) the app calls,
// plus the superclass `initialize`.
const LANG_METHODS = new Set(['add', 'equals', 'find', 'format', 'hasKey', 'initialize', 'keys',
  'length', 'put', 'size', 'slice', 'substring', 'toCharArray', 'toFloat', 'toNumber', 'toString'])

// Callbacks handed to Toybox: the arguments the caller passes them.
const CALLBACKS = [
  [/registerForPhoneAppMessages\(\s*method\(\s*:(\w+)\s*\)/g, 1, 'Communications.registerForPhoneAppMessages'],
  [/\.start\(\s*method\(\s*:(\w+)\s*\)/g, 0, 'Timer.Timer.start'],
]

// Superclass members our classes call unqualified, and Monkey C built-ins.
const INHERITED_OR_BUILTIN = new Set(['method', 'initialize'])
const KEYWORDS = new Set(['if', 'for', 'while', 'switch', 'catch', 'return', 'function', 'new',
  'and', 'or', 'instanceof', 'has', 'throw', 'do', 'else', 'try'])

// ---- 1. manifest -------------------------------------------------------------

const contractId = (() => {
  const ts = read(join(APP, 'src/native/workoutSession.ts'))
  const m = ts.match(/CONNECT_IQ_APP_ID\s*=\s*'([^']+)'/)
  if (!m) err('src/native/workoutSession.ts', 'CONNECT_IQ_APP_ID not found')
  const doc = read(join(APP, 'docs/V2-CONTRACTS.md'))
  const d = doc.match(/Connect IQ app id \(UUID\): `([^`]+)`/)
  if (!d) err('docs/V2-CONTRACTS.md', 'Connect IQ app id not found')
  if (m && d && m[1] !== d[1]) err('contract', `workoutSession.ts (${m[1]}) and V2-CONTRACTS.md (${d[1]}) disagree`)
  return m ? m[1] : d ? d[1] : null
})()

const manifestPath = join(GARMIN, 'manifest.xml')
const manifest = read(manifestPath)
checkXml(manifestPath, manifest)
const app = manifest.match(/<iq:application\b([^>]*)>/)
const attr = (s, name) => (s.match(new RegExp(`\\b${name}="([^"]*)"`)) || [])[1]
let entryClass = null
if (!app) {
  err('manifest.xml', 'no <iq:application>')
} else {
  const id = attr(app[1], 'id')
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id || '')) {
    err('manifest.xml', `app id "${id}" is not a lower-case UUID`)
  }
  if (contractId && id !== contractId) err('manifest.xml', `app id ${id} != contract ${contractId}`)
  if (attr(app[1], 'type') !== 'watch-app') err('manifest.xml', 'type must be watch-app')
  entryClass = attr(app[1], 'entry')
  const minApi = attr(app[1], 'minApiLevel') || attr(app[1], 'minSdkVersion')
  if (!/^\d+\.\d+\.\d+$/.test(minApi || '')) err('manifest.xml', `minApiLevel "${minApi}" missing or malformed`)
  notes.push(`app id ${id} (contract ${contractId}), minApiLevel ${minApi}`)
}
const listOf = (tag, re) => [...manifest.matchAll(re)].map((m) => m[1].trim())
const products = listOf('product', /<iq:product\s+id="([^"]+)"/g)
const permissions = listOf('permission', /<iq:uses-permission\s+id="([^"]+)"/g)
const languages = listOf('language', /<iq:language>([^<]+)<\/iq:language>/g)
for (const p of EXPECTED_PRODUCTS) if (!products.includes(p)) err('manifest.xml', `product ${p} missing`)
for (const p of EXPECTED_PERMISSIONS) if (!permissions.includes(p)) err('manifest.xml', `permission ${p} missing`)
for (const l of EXPECTED_LANGUAGES) if (!languages.includes(l)) err('manifest.xml', `language ${l} missing`)
notes.push(`products ${products.join(', ')}; languages ${languages.join(', ')}`)

// ---- 2. jungle ---------------------------------------------------------------

const junglePath = join(GARMIN, 'monkey.jungle')
const jungle = {}
for (const [n, raw] of read(junglePath).split('\n').entries()) {
  const line = raw.replace(/#.*/, '').trim()
  if (!line) continue
  const m = line.match(/^([\w.]+)\s*=\s*(.*)$/)
  if (!m) { err(`monkey.jungle:${n + 1}`, `cannot parse "${raw}"`); continue }
  jungle[m[1]] = m[2]
  if (/(^|\.)(manifest|sourcePath|resourcePath|barrelPath)$|\.lang\.\w+$/.test(m[1])) {
    for (const part of m[2].split(';').map((s) => s.trim()).filter(Boolean)) {
      if (part.startsWith('$(')) continue // a reference to another key
      if (!existsSync(join(GARMIN, part))) err(`monkey.jungle:${n + 1}`, `${m[1]}: path "${part}" does not exist`)
    }
  }
}
if (jungle['project.manifest'] !== 'manifest.xml') err('monkey.jungle', 'project.manifest must be manifest.xml')
const splitPaths = (v) => (v || '').split(';').map((s) => s.trim()).filter((s) => s && !s.startsWith('$('))
const sourceDirs = splitPaths(jungle['base.sourcePath'] || 'source').map((p) => join(GARMIN, p))
const baseResDirs = splitPaths(jungle['base.resourcePath'] || 'resources').map((p) => join(GARMIN, p))
const langResDirs = Object.entries(jungle)
  .filter(([k]) => /^base\.lang\.\w+$/.test(k))
  .map(([k, v]) => ({ lang: k.split('.').pop(), dirs: splitPaths(v).map((p) => join(GARMIN, p)) }))

// ---- 3. resources ------------------------------------------------------------

// Paths with "/" on every OS: the rules below match file names by "/<name>".
const walk = (dir) => (existsSync(dir) ? readdirSync(dir).flatMap((f) => {
  const p = join(dir, f).split(sep).join('/')
  return statSync(p).isDirectory() ? walk(p) : [p]
}) : [])

function collectResources(dirs) {
  const ids = { Strings: new Map(), Drawables: new Set(), Fonts: new Set(), Layouts: new Set(), Menus: new Set(), JsonData: new Set() }
  for (const file of dirs.flatMap(walk).filter((f) => f.endsWith('.xml'))) {
    const xml = read(file)
    checkXml(file, xml)
    for (const m of xml.matchAll(/<string\s+id="(\w+)"[^>]*>([\s\S]*?)<\/string>/g)) {
      if (ids.Strings.has(m[1])) err(rel(file), `string id ${m[1]} defined twice`)
      ids.Strings.set(m[1], m[2])
    }
    for (const m of xml.matchAll(/<(bitmap|drawable-list)\s+([^>]*)>/g)) {
      const id = attr(m[2], 'id')
      ids.Drawables.add(id)
      const filename = attr(m[2], 'filename')
      if (filename) {
        const path = join(dirname(file), filename)
        if (!existsSync(path)) err(rel(file), `bitmap ${id}: file ${filename} not found`)
        else if (id === 'LauncherIcon' && path.endsWith('.png')) {
          const png = readFileSync(path)
          const w = png.readUInt32BE(16)
          const h = png.readUInt32BE(20)
          if (w !== LAUNCHER_ICON_PX || h !== LAUNCHER_ICON_PX) {
            err(rel(path), `launcher icon is ${w}x${h}, the device wants ${LAUNCHER_ICON_PX}x${LAUNCHER_ICON_PX}`)
          }
        }
      }
    }
    for (const m of xml.matchAll(/<font\s+([^>]*)>/g)) ids.Fonts.add(attr(m[1], 'id'))
    for (const m of xml.matchAll(/<layout\s+([^>]*)>/g)) ids.Layouts.add(attr(m[1], 'id'))
    for (const m of xml.matchAll(/<menu\s+([^>]*)>/g)) ids.Menus.add(attr(m[1], 'id'))
    for (const m of xml.matchAll(/<jsonData\s+([^>]*)>/g)) ids.JsonData.add(attr(m[1], 'id'))
  }
  return ids
}

const res = collectResources(baseResDirs)
const has = (kind, id) => (kind === 'Strings' ? res.Strings.has(id) : res[kind]?.has(id))
for (const m of manifest.matchAll(/"@(Strings|Drawables)\.(\w+)"/g)) {
  if (!has(m[1], m[2])) err('manifest.xml', `@${m[1]}.${m[2]} is not defined in the resources`)
}

const SECOND_PERSON = ['אתה', 'שלך', 'לך', 'ממך', 'אליך', 'אותך', 'עצמך', 'עליך', 'מאחוריך']
for (const { lang, dirs } of langResDirs) {
  const over = collectResources(dirs)
  for (const id of over.Strings.keys()) if (!res.Strings.has(id)) err(`${lang} strings`, `${id} is not in the base strings`)
  // FIT labels (Fit*) stay English ASCII in every language: Connect shows them, and no
  // Hebrew goes into FIT (V3-SPEC §5.6). Each language still lists them, copied word for word,
  // or the compiler warns "String id 'Fit…' undefined for language".
  for (const id of res.Strings.keys()) if (!over.Strings.has(id)) err(`${lang} strings`, /^Fit/.test(id) ? `${id} (a FIT label) is missing: copy the base value as is` : `${id} has no translation`)
  for (const [id, text] of over.Strings) if (/^Fit/.test(id) && text !== res.Strings.get(id)) err(`${lang} strings`, `${id} is a FIT label: the base value "${res.Strings.get(id)}" as is, never translated (V3-SPEC §5.6)`)
  if (lang === 'heb') {
    for (const [id, text] of over.Strings) {
      const words = text.split(/[\s,.?!:;"'()·-]+/)
      for (const w of SECOND_PERSON) if (words.includes(w)) err('heb strings', `${id} uses "${w}" (D14: no second person)`)
    }
    // The strings whose "#" is a set number that may be unknown (Ui.fillSetNo, Session.fillSetNo).
    const SET_NO_FMTS = ['AlreadyDoneFmt', 'CancelSetFmt', 'SetDoneFmt', 'StartSetFmt']
    // The bidi lint (watch redesign spec §2.6, §8.5): the simulator, and maybe the watch, lays
    // each drawText out left to right, so a Hebrew line that starts with a digit or a sign or
    // ends with a sign shows it on the wrong side. Each "#" string is checked with a number,
    // and a set number's also with the "#" taken out as Ui.fillSetNo does when it is unknown.
    for (const [id, text] of over.Strings) {
      if (id === 'AppName' || id === 'LangCode' || /^Fit/.test(id)) continue
      const forms = [text.replace(/#/g, '3')]
      if (SET_NO_FMTS.includes(id)) forms.push(text.replace(/# | #|#/, ''))
      for (const f of forms) {
        const bad = []
        if (/^[0-9+\-\u2212]/.test(f)) bad.push('starts with a digit or a sign')
        if (/[?\u2026:.!) ]$/.test(f)) bad.push('ends with a sign or a space')
        if (/  /.test(f)) bad.push('has a doubled space')
        if (/\u05BE/.test(f)) bad.push('has a maqaf (the font lacks it: use a space)')
        if (/[A-Za-z]/.test(f)) bad.push('has a Latin letter (keys are drawn, the app is ספוטר)')
        if (bad.length) err('heb strings', `${id} "${f}" ${bad.join(', ')} (bidi lint, redesign spec §2.6)`)
      }
    }
  }
  if (lang === 'fre') {
    // The watch fonts draw French with the Roboto set the firmware ships for it (Latin-1 and
    // œ): any other non-ASCII sign only if the English already uses it (·, ×, …). The
    // fr-glossary's typography, as the fonts allow: an ASCII apostrophe, no « », and a
    // no-break space (U+00A0, never the narrow U+202F) before ":" and "?" alone, where the
    // English has that sign, so a line never breaks before it.
    const baseSigns = new Set([...res.Strings.values()].join('').replace(/[\x20-\x7e]/g, ''))
    for (const [id, text] of over.Strings) {
      if (/^Fit/.test(id)) continue
      const en = res.Strings.get(id) ?? ''
      const bad = []
      for (const c of new Set(text.replace(/[\x20-\x7e]/g, ''))) {
        if (c === '’' || c === '«' || c === '»' || c === ' ') continue // below
        if (!(c >= ' ' && c <= 'ÿ') && c !== 'œ' && c !== 'Œ' && !baseSigns.has(c)) {
          bad.push(`has U+${c.codePointAt(0).toString(16).toUpperCase().padStart(4, '0')} (not in the watch fonts' Latin-1 + œ, nor in the English)`)
        }
      }
      if (text.includes('’')) bad.push("has a curly apostrophe (use ')")
      if (/[«»]/.test(text)) bad.push('has a guillemet')
      if (text.includes(' ')) bad.push('has a narrow no-break space (the fonts may lack it: U+00A0)')
      if (/^\s|\s$/.test(text)) bad.push('starts or ends with a space')
      if (/ {2}/.test(text)) bad.push('has a doubled space')
      for (const m of text.matchAll(/ /g)) {
        const next = text[m.index + 1]
        if (next !== ':' && next !== '?') bad.push('has a no-break space that is not before ":" or "?"')
        else if (!en.includes(next)) bad.push(`has a no-break space before "${next}", which the English does not have`)
      }
      for (const m of text.matchAll(/[:?]/g)) {
        if (text[m.index - 1] !== ' ') bad.push(`"${m[0]}" without a no-break space before it`)
      }
      if (bad.length) err('fre strings', `${id} "${text}" ${[...new Set(bad)].join(', ')} (fr-glossary, the watch fonts)`)
    }
  }
  // Each language names itself (Words.atStart picks the default language by it), and keeps
  // the English "#" count (Ui.fill puts one value per "#").
  if (LANG_CODES[lang] && over.Strings.get('LangCode') !== LANG_CODES[lang]) {
    err(`${lang} strings`, `LangCode must be "${LANG_CODES[lang]}", not "${over.Strings.get('LangCode')}"`)
  }
  for (const [id, text] of over.Strings) {
    const n = (s) => (s.match(/#/g) || []).length
    if (res.Strings.has(id) && n(text) !== n(res.Strings.get(id))) err(`${lang} strings`, `${id} "${text}" has ${n(text)} "#", the English ${n(res.Strings.get(id))}`)
  }
  notes.push(`${lang}: ${over.Strings.size}/${res.Strings.size} strings`)
}
if (res.Strings.get('LangCode') !== LANG_CODES.base) err('strings', `LangCode must be "${LANG_CODES.base}" in the base strings`)
for (const l of EXPECTED_LANGUAGES.filter((x) => x !== 'eng')) {
  if (!langResDirs.some((d) => d.lang === l)) err('monkey.jungle', `no base.lang.${l}`)
}

// The string tables the watch reads its words from (source/Txt.mc, Words): made from the
// strings XML by tools/gen-txt.mjs, committed, and never stale.
{
  let made = null
  try {
    made = (await import('./gen-txt.mjs')).outputs(GARMIN)
  } catch (e) {
    err('resources/txt', e.message)
  }
  if (made) {
    for (const [p, text] of Object.entries(made)) {
      const file = join(GARMIN, p)
      if (!existsSync(file)) err(p, 'missing: run node workout-app/garmin/tools/gen-txt.mjs')
      else if (read(file).replace(/\r\n/g, '\n') !== text) err(p, 'stale: run node workout-app/garmin/tools/gen-txt.mjs')
    }
    const ids = new Set(Object.keys(JSON.parse(made['resources/txt/txt-en.json'])))
    for (const f of ['source/Txt.mc', 'source/TennisTxt.mc']) {
      const text = read(join(GARMIN, f))
      for (const m of text.matchAll(/\bd\["(\w+)"\]/g)) {
        if (!ids.has(m[1])) err(f, `d["${m[1]}"] is not in the string tables (resources/txt)`)
      }
    }
    notes.push(`string tables: ${Object.keys(made).length - 1} languages, ${ids.size} ids each`)
  }
}

// ---- 4 + 5. source -----------------------------------------------------------

// Splits a Monkey C file into code (strings, chars and comments blanked out, line
// breaks kept) and reports unbalanced brackets or unterminated literals.
function lex(file, text) {
  const pairs = { ')': '(', ']': '[', '}': '{' }
  const stack = []
  let code = ''
  let line = 1
  for (let i = 0; i < text.length; i++) {
    const c = text[i]
    const n = text[i + 1]
    if (c === '\n') { line++; code += c; continue }
    if (c === '/' && n === '/') {
      while (i < text.length && text[i] !== '\n') i++
      i--; continue
    }
    if (c === '/' && n === '*') {
      const start = line
      i += 2
      while (i < text.length && !(text[i] === '*' && text[i + 1] === '/')) { if (text[i] === '\n') { line++; code += '\n' } i++ }
      if (i >= text.length) { err(`${rel(file)}:${start}`, 'unterminated /* comment'); return null }
      i++; continue
    }
    if (c === '"' || c === "'") {
      const start = line
      let j = i + 1
      while (j < text.length && text[j] !== c) {
        if (text[j] === '\\') j++
        if (text[j] === '\n') { err(`${rel(file)}:${start}`, `unterminated ${c === '"' ? 'string' : 'char'} literal`); return null }
        j++
      }
      if (j >= text.length) { err(`${rel(file)}:${start}`, 'unterminated literal'); return null }
      if (c === "'" && j - i - 1 > 2) err(`${rel(file)}:${start}`, 'char literal longer than one character')
      code += c === '"' ? '""' : "' '"
      i = j; continue
    }
    if ('([{'.includes(c)) stack.push({ c, line })
    else if (')]}'.includes(c)) {
      const top = stack.pop()
      if (!top || top.c !== pairs[c]) { err(`${rel(file)}:${line}`, `unexpected "${c}"${top ? ` (open "${top.c}" from line ${top.line})` : ''}`); return null }
    }
    code += c
  }
  if (stack.length) { const t = stack.pop(); err(`${rel(file)}:${t.line}`, `"${t.c}" never closed`); return null }
  return code
}

// Classes and modules with their members (functions with their parameter count),
// and where each body starts and ends, from code with literals blanked out.
function declarations(code, file) {
  const scopes = []
  const re = /\b(class|module)\s+(\w+)(?:\s+extends\s+([\w.]+))?\s*\{|\b(function|var|const)\s+(\w+)|[{}]/g
  const stack = [] // { scope | null }
  let m
  while ((m = re.exec(code))) {
    if (m[1]) {
      const scope = { kind: m[1], name: m[2], extends: m[3] || null, members: new Set(), funcs: new Map(),
        file, depth: stack.length + 1, start: m.index, end: code.length }
      scopes.push(scope)
      stack.push(scope)
    } else if (m[4]) {
      const owner = stack.length ? stack[stack.length - 1] : null
      if (owner && owner.depth === stack.length) {
        owner.members.add(m[5])
        if (m[4] === 'function') {
          const open = code.indexOf('(', m.index + m[0].length)
          owner.funcs.set(m[5], open < 0 ? 0 : argCount(code, open, true))
        }
      }
    } else if (m[0] === '{') stack.push(null)
    else {
      const top = stack.pop()
      if (top) top.end = m.index
    }
  }
  return scopes
}

// Arguments (or parameters) between the "(" at `open` and its ")": top-level
// commas + 1, or 0 when empty. In a parameter list or after `as`, "<...>" is a
// type's parameters (Dictionary<String, Number>) and nests too.
function argCount(code, open, decl) {
  const stack = []
  let commas = 0
  let empty = true
  for (let i = open + 1; i < code.length; i++) {
    const c = code[i]
    const generic = c === '<' && /\w/.test(code[i - 1]) && /[A-Z]/.test(code[i + 1] || '') &&
      (decl || /\bas\s+[\w.]+$/.test(code.slice(Math.max(0, i - 60), i)))
    if (c === '(' || c === '[' || c === '{' || generic) stack.push(c)
    else if (c === '>' && stack[stack.length - 1] === '<') stack.pop()
    else if (c === ')' || c === ']' || c === '}') {
      if (c === ')' && !stack.length) return empty ? 0 : commas + 1
      stack.pop()
    } else if (c === ',' && !stack.length) commas++
    if (!/\s/.test(c)) empty = false
  }
  return -1
}

const sources = sourceDirs.flatMap(walk).filter((f) => f.endsWith('.mc'))
if (!sources.length) err('source', 'no .mc files')
const lexed = []
for (const file of sources) {
  const text = read(file)
  if (/\t/.test(text)) notes.push(`${rel(file)} uses tabs`)
  const code = lex(file, text)
  if (code != null) lexed.push({ file, code })
}
const scopes = lexed.flatMap(({ file, code }) => declarations(code, file))

// A local variable cannot carry a type ("var x as Number = 1" inside a function or block):
// monkeyc stops with "Invalid explicit typing of a local variable. Local variable types are
// inferred." Class and module members may (and should) be typed.
for (const { file, code } of lexed) {
  const re = /\b(class|module)\s+\w+(?:\s+extends\s+[\w.]+)?\s*\{|\bvar\s+(\w+)(\s+as\b)?|[{}]/g
  const stack = [] // true for a class or module body, false for any other brace
  let m
  while ((m = re.exec(code))) {
    if (m[1]) stack.push(true)
    else if (m[0] === '{') stack.push(false)
    else if (m[0] === '}') stack.pop()
    else if (m[3] && stack.length && stack[stack.length - 1] === false) {
      err(`${rel(file)}:${code.slice(0, m.index).split('\n').length}`, `local variable "${m[2]}" has an explicit type (monkeyc: local variable types are inferred; drop the "as ...")`)
    }
  }
}
const byName = new Map(scopes.map((s) => [s.name, s]))
const allMembers = new Set(scopes.flatMap((s) => [...s.members]))
const toyboxMemberNames = new Set(Object.values(TOYBOX_MEMBERS).flat())
const lineOf = (code, index) => code.slice(0, index).split('\n').length

// The "(" right after a match that ends in a name (or -1 when it is not a call).
const callOpen = (code, end) => {
  const m = /^\s*\(/.exec(code.slice(end, end + 40))
  return m ? end + m[0].length - 1 : -1
}

if (entryClass) {
  const entry = byName.get(entryClass)
  if (!entry || entry.kind !== 'class') err('manifest.xml', `entry class ${entryClass} not found in source`)
  else if (!/AppBase$/.test(entry.extends || '')) err('manifest.xml', `entry class ${entryClass} does not extend AppBase`)
}

// Receivers whose class is known, per file (file name -> { receiver: class }).
const RECEIVERS = {
  'FormaApp.mc': { s: 'Session' },
  'MainView.mc': { _s: 'Session', s: 'Session', t: 'Txt', 's.txt': 'Txt' },
  'MainDelegate.mc': { _s: 'Session' },
  'Menus.mc': { _s: 'Session' },
  'Session.mc': { txt: 'Txt', _link: 'Link', _rec: 'Recorder' },
  'Link.mc': { _link: 'Link', rec: 'Recorder' },
  'Recorder.mc': { _link: 'Link' },
  'Gallery.mc': { _s: 'Session', s: 'Session', 's.txt': 'Txt', _link: 'Link' },
}

for (const { file, code } of lexed) {
  const where = (i) => `${rel(file)}:${lineOf(code, i)}`
  const ownScopes = scopes.filter((s) => s.file === file)
  const enclosing = (i) => ownScopes.filter((s) => s.start <= i && i < s.end).sort((a, b) => b.start - a.start)[0]
  // A call to one of this app's functions passes the declared number of arguments.
  const arity = (index, open, label, expected) => {
    if (open < 0 || expected == null) return
    const got = argCount(code, open, false)
    if (got !== expected) err(where(index), `${label}() takes ${expected} argument(s), called with ${got}`)
  }

  // Toybox API symbols.
  for (const m of code.matchAll(new RegExp(`\\b(${TOYBOX.join('|')})\\.([A-Za-z_]\\w*)`, 'g'))) {
    const before = code[m.index - 1]
    if (before === '.') continue // e.g. Toybox.WatchUi in an import line
    const sym = `${m[1]}.${m[2]}`
    if (!VERIFIED_API.has(sym)) err(where(m.index), `${sym} is not on the verified API list`)
  }
  for (const m of code.matchAll(/^\s*import\s+Toybox\.(\w+)\s*;/gm)) {
    if (!TOYBOX.includes(m[1])) err(where(m.index), `import of Toybox.${m[1]}: add it to TOYBOX and verify its symbols`)
  }

  // Resource ids.
  for (const m of code.matchAll(/\bRez\.(\w+)\.(\w+)/g)) {
    if (!(m[1] in res)) err(where(m.index), `Rez.${m[1]}: unknown resource kind`)
    else if (!has(m[1], m[2])) err(where(m.index), `Rez.${m[1]}.${m[2]} is not defined in the resources`)
  }

  // Our modules: Proto.X, Ui.X, Feedback.X.
  for (const scope of scopes.filter((s) => s.kind === 'module')) {
    for (const m of code.matchAll(new RegExp(`(?<![.\\w])${scope.name}\\.(\\w+)`, 'g'))) {
      if (!scope.members.has(m[1])) err(where(m.index), `${scope.name}.${m[1]} is not defined`)
      else arity(m.index, callOpen(code, m.index + m[0].length), `${scope.name}.${m[1]}`, scope.funcs.get(m[1]))
    }
  }

  // new X(...): our classes (with as many arguments as initialize takes), or
  // Toybox-qualified ones (checked above).
  for (const m of code.matchAll(/\bnew\s+([\w.]+)\s*\(/g)) {
    if (m[1].includes('.')) continue
    const cls = byName.get(m[1])
    if (cls?.kind !== 'class') err(where(m.index), `new ${m[1]}: no such class`)
    else arity(m.index, m.index + m[0].length - 1, `new ${m[1]}`, cls.funcs.get('initialize') ?? 0)
  }

  // method(:name): a function of the enclosing class; for a Toybox callback it
  // takes the arguments the caller passes.
  for (const m of code.matchAll(/\bmethod\(\s*:(\w+)\s*\)/g)) {
    const scope = enclosing(m.index)
    if (!scope || !scope.funcs.has(m[1])) err(where(m.index), `method(:${m[1]}): ${scope ? scope.name : 'this file'} has no function ${m[1]}`)
  }
  for (const [re, n, caller] of CALLBACKS) {
    for (const m of code.matchAll(re)) {
      const got = enclosing(m.index)?.funcs.get(m[1])
      if (got != null && got !== n) err(where(m.index), `${m[1]} takes ${got} argument(s); ${caller} passes ${n}`)
    }
  }

  // Known receivers: member must exist on the class.
  const recv = RECEIVERS[file.split('/').pop()] || {}
  for (const [name, cls] of Object.entries(recv).sort((a, b) => b[0].length - a[0].length)) {
    const target = byName.get(cls)
    if (!target) { err(rel(file), `receiver class ${cls} not found`); continue }
    const re = new RegExp(`(?<![.\\w])${name.replace('.', '\\.')}\\.(\\w+)`, 'g')
    for (const m of code.matchAll(re)) {
      if (name === 's' && m[1] === 'txt') continue // s.txt.X is checked as its own receiver
      if (!target.members.has(m[1])) err(where(m.index), `${name}.${m[1]}: ${cls} has no member ${m[1]}`)
      else arity(m.index, callOpen(code, m.index + m[0].length), `${name}.${m[1]}`, target.funcs.get(m[1]))
    }
  }

  // Toybox objects: a variable's type comes from `name as Type`, `var name = new Type(`
  // or `var name = System.getDeviceSettings()`; its members must be on the type's list.
  const typed = new Map()
  const declare = (name, type, index) => {
    if (!TOYBOX_MEMBERS[type]) return
    if (typed.has(name) && typed.get(name) !== type) {
      err(where(index), `${name} is both ${typed.get(name)} and ${type} in this file: give them different names`)
    }
    typed.set(name, type)
  }
  for (const m of code.matchAll(/\b(\w+)\s+as\s+([\w.]+)/g)) declare(m[1], m[2], m.index)
  for (const m of code.matchAll(/\bvar\s+(\w+)\s*=\s*new\s+([\w.]+)\s*\(/g)) declare(m[1], m[2], m.index)
  for (const [re, type] of TOYBOX_RESULTS) {
    for (const m of code.matchAll(re)) declare(m[1], type, m.index)
  }
  for (const [name, type] of typed) {
    for (const m of code.matchAll(new RegExp(`(?<![.\\w])${name}\\.(\\w+)`, 'g'))) {
      if (!TOYBOX_MEMBERS[type].includes(m[1])) err(where(m.index), `${name}.${m[1]}: ${type} has no member ${m[1]} on the verified list`)
    }
  }
  const chained = new Set() // positions of the '.' before a member checked here
  for (const [re, type] of TOYBOX_CHAINS) {
    for (const m of code.matchAll(re)) {
      chained.add(m.index + m[0].lastIndexOf('.'))
      if (!TOYBOX_MEMBERS[type].includes(m[1])) err(where(m.index), `${type} has no member ${m[1]} on the verified list`)
    }
  }

  // Any other method call: a member of this app's classes / modules, or a Lang
  // method. The last step of a chain (s.reps.toString()) may also be a Toybox
  // member on the verified lists.
  for (const m of code.matchAll(/(\b[A-Za-z_]\w*|[)\]])\s*\.\s*([A-Za-z_]\w*)\s*\(/g)) {
    const [, recv, method] = m
    const step = code[m.index - 1] === '.'
    if (!step && (TOYBOX.includes(recv) || byName.has(recv) || typed.has(recv))) continue // checked above
    if (chained.has(m.index + m[0].lastIndexOf('.'))) continue
    if (allMembers.has(method) || LANG_METHODS.has(method)) continue
    if (step && toyboxMemberNames.has(method)) continue
    err(where(m.index), `.${method}() is not a method of this app or a known Lang / Toybox member`)
  }

  // Unqualified calls inside our classes / modules must be members (or built-ins).
  for (const scope of ownScopes) {
    const start = code.indexOf(`${scope.kind} ${scope.name}`)
    let depth = 0
    let end = code.indexOf('{', start)
    for (let i = end; i < code.length; i++) {
      if (code[i] === '{') depth++
      else if (code[i] === '}' && --depth === 0) { end = i; break }
    }
    const body = code.slice(start, end)
    for (const m of body.matchAll(/(?<![.\w])([a-zA-Z_]\w*)\s*\(/g)) {
      const name = m[1]
      if (KEYWORDS.has(name) || INHERITED_OR_BUILTIN.has(name)) continue
      const prev = body.slice(Math.max(0, m.index - 9), m.index)
      if (/function\s+$/.test(prev) || /new\s+$/.test(prev)) continue
      if (!scope.members.has(name)) err(where(start + m.index), `${name}() is not a member of ${scope.name}`)
      else arity(start + m.index, start + m.index + m[0].length - 1, name, scope.funcs.get(name))
    }
  }
}

// ---- 7. Garmin recording -----------------------------------------------------

// Ids frozen once shipped (V3-SPEC §7.2): Spotter's FIT import reads them by number.
// Tennis (the tennis design §4.4): laps 20-23, the session 30-36 (src/core/fit/activity.ts reads them).
const FROZEN_FIT_FIELDS = { 1: 'lap', 2: 'lap', 3: 'lap', 4: 'lap', 5: 'lap', 10: 'session', 11: 'session', 12: 'session',
  20: 'lap', 21: 'lap', 22: 'lap', 23: 'lap', 30: 'session', 31: 'session', 32: 'session', 33: 'session', 34: 'session', 35: 'session', 36: 'session' }
const ascii = (t) => /^[\x20-\x7e]*$/.test(t)
{
  const recFile = sources.find((f) => f.endsWith('/Recorder.mc'))
  if (!recFile) err('source', 'Recorder.mc missing (V3-SPEC §5.6)')
  for (const { file, code } of lexed) {
    const where = (i) => `${rel(file)}:${lineOf(code, i)}`
    const fnAt = (i) => {
      // the innermost function around i: the last `function name(` before i at a depth that encloses i
      let name = null
      for (const m of code.matchAll(/\bfunction\s+(\w+)\s*\(/g)) {
        if (m.index > i) break
        const open = code.indexOf('{', m.index)
        let depth = 0
        let end = open
        for (let k = open; k < code.length; k++) {
          if (code[k] === '{') depth++
          else if (code[k] === '}' && --depth === 0) { end = k; break }
        }
        if (open < i && i < end) name = m[1]
      }
      return name
    }
    if (file.endsWith('/TennisDelegate.mc')) {
      // Tennis design §2.2: a point is scored on the press itself (onKeyPressed, or the guarded
      // fallback in onKey), never on a release or a behaviour that arrives after it.
      const presses = [...code.matchAll(/\bTennisRun\s*\.\s*press\s*\(/g)]
      for (const m of presses) {
        const fn = fnAt(m.index)
        if (fn !== 'onKeyPressed' && fn !== 'onKey') err(where(m.index), `TennisRun.press is called in onKeyPressed and onKey only, not in ${fn ?? 'the class body'} (tennis design §2.2)`)
      }
      if (!presses.some((m) => fnAt(m.index) === 'onKeyPressed')) err(rel(file), 'onKeyPressed must call TennisRun.press (tennis design §2.2)')
    }
    if (file !== recFile) {
      // The recording lives in Recorder.mc only, so nothing else can stop it.
      for (const m of code.matchAll(/\bActivityRecording\b/g)) err(where(m.index), 'ActivityRecording is used in Recorder.mc only (V3-SPEC §7.1)')
      continue
    }
    const stops = [...code.matchAll(/\.\s*stop\s*\(/g)]
    const fns = new Set(stops.map((m) => fnAt(m.index)))
    if (stops.length !== 1 || fns.size !== 1) {
      err(rel(file), `the recording's stop() must be called once, in one function (found ${stops.length}, in ${[...fns].join(', ') || 'none'}): about a minute stopped closes the app (CIQQA-981)`)
    } else {
      const fn = [...fns][0]
      const decl = code.search(new RegExp(`\\bfunction\\s+${fn}\\s*\\(`))
      const body = code.slice(decl, code.indexOf('\n    }', decl))
      const at = body.search(/\.\s*stop\s*\(/)
      if (!/\.\s*save\s*\(/.test(body.slice(at)) || !/\.\s*discard\s*\(/.test(body.slice(at))) {
        err(where(stops[0].index), `${fn}(): stop() must be followed by save() or discard() in the same function`)
      }
    }
    // Every string literal of the recorder: ASCII (no Hebrew into FIT, V3-SPEC §5.6).
    const text = read(file).replace(/\/\/.*$/gm, '')
    for (const m of text.matchAll(/"((?:[^"\\\n]|\\.)*)"/g)) {
      if (!ascii(m[1])) err(`${rel(file)}:${text.slice(0, m.index).split('\n').length}`, `"${m[1]}": the recorder's strings must be ASCII (they can reach FIT)`)
    }
    const name = text.match(/const NAME = "([^"]*)";/)
    if (!name || name[1] !== 'Spotter') err(rel(file), 'the FIT session name (const NAME) must be "Spotter"')
    // Sync v4 (design §6.6): no heart-rate batch in the way of a press waiting for the phone.
    const sb = code.search(/\bfunction\s+sendBatch\s*\(/)
    if (sb < 0 || !/\b_link\.cmdWaits\b/.test(code.slice(sb, code.indexOf('return;', sb)))) {
      err(rel(file), 'sendBatch(): its first guard must hold the batch while Link.cmdWaits (a sync v4 press waits for the phone)')
    }
    const ids = Object.fromEntries([...code.matchAll(/\bconst\s+(F_\w+)\s*=\s*(\d+)\s*;/g)].map((m) => [m[1], Number(m[2])]))
    const used = Object.values(ids).sort((a, b) => a - b)
    const frozen = Object.keys(FROZEN_FIT_FIELDS).map(Number)
    if (JSON.stringify(used) !== JSON.stringify(frozen)) err(rel(file), `FIT field ids ${used.join(', ')} != the frozen ${frozen.join(', ')} (V3-SPEC §7.2)`)
  }

  // fit_contributions: unique ids and sort orders, labels that exist, the frozen ids.
  const fitFiles = baseResDirs.flatMap(walk).filter((f) => f.endsWith('.xml') && /<fitContributions\b/.test(read(f)))
  if (fitFiles.length !== 1) err('resources', `expected one <fitContributions> file, found ${fitFiles.length}`)
  for (const file of fitFiles) {
    const seen = new Set()
    const orders = new Set()
    for (const m of read(file).matchAll(/<fitField\b([^>]*)\/?>/g)) {
      const id = Number(attr(m[1], 'id'))
      const order = attr(m[1], 'sortOrder')
      if (!(id >= 0 && id <= 255)) err(rel(file), `fitField id ${attr(m[1], 'id')} is not 0-255`)
      if (seen.has(id)) err(rel(file), `fitField id ${id} is defined twice`)
      seen.add(id)
      if (order == null) err(rel(file), `fitField ${id}: no sortOrder`)
      else if (orders.has(order)) err(rel(file), `fitField ${id}: sortOrder ${order} is used twice`)
      orders.add(order)
      if (!(id in FROZEN_FIT_FIELDS)) err(rel(file), `fitField ${id} is not one of the frozen ids (V3-SPEC §7.2)`)
      const kind = FROZEN_FIT_FIELDS[id]
      const lap = attr(m[1], 'displayInActivityLaps') === 'true'
      const sum = attr(m[1], 'displayInActivitySummary') === 'true'
      if (kind && ((kind === 'lap') !== lap || (kind === 'session') !== sum)) err(rel(file), `fitField ${id} is a ${kind} field: show it in the ${kind === 'lap' ? 'laps' : 'summary'} only`)
      for (const key of ['dataLabel', 'unitLabel']) {
        const ref = (attr(m[1], key) || '').match(/^@Strings\.(\w+)$/)
        if (!ref) err(rel(file), `fitField ${id}: ${key} must be a @Strings reference`)
        else if (!res.Strings.has(ref[1])) err(rel(file), `fitField ${id}: @Strings.${ref[1]} is not defined`)
        else if (!/^Fit/.test(ref[1])) err(rel(file), `fitField ${id}: label ${ref[1]} must be a Fit* string (kept out of translation)`)
      }
    }
    for (const id of Object.keys(FROZEN_FIT_FIELDS).map(Number)) if (!seen.has(id)) err(rel(file), `fitField ${id} missing`)
  }
  for (const [id, text] of res.Strings) {
    if (/^Fit/.test(id) && !ascii(text)) err('strings', `${id} "${text}": FIT labels must be ASCII`)
  }
}

// ---- 8. the button map, the menu, the auto-edge resend, the sync modules, Link and Session ----

for (const [test, file] of [['tools/button-map.test.mjs', 'ButtonMap.mc'], ['tools/menu-model.test.mjs', 'MenuModel.mc'], ['tools/auto-edge.test.mjs', 'AutoEdge.mc'],
  ['tools/clock.test.mjs', 'Clock.mc'], ['tools/sync.test.mjs', 'Sync.mc'], ['tools/cycle.test.mjs', 'Cycle.mc'],
  ['tools/link.test.mjs', 'Link.mc'], ['tools/session.test.mjs', 'Session.mc'], ['tools/watch-cases.test.mjs', 'Session.mc'],
  ['tools/main-delegate.test.mjs', 'MainDelegate.mc'], ['tools/lang.test.mjs', 'Txt.mc'],
  ['tools/tennis.test.mjs', 'Tennis.mc'], ['tools/tennis-map.test.mjs', 'TennisMap.mc'], ['tools/tennis-run.test.mjs', 'TennisRun.mc'],
  ['tools/rep-count.test.mjs', 'RepCount.mc']]) {
  const r = spawnSync(process.execPath, [join(GARMIN, test)], { encoding: 'utf8' })
  if (r.status !== 0) {
    for (const line of `${r.stdout}${r.stderr}`.split('\n').filter((l) => l.includes('✗') || /Error/.test(l))) err(file, line.trim())
    if (!errors.some((e) => e.startsWith(file))) err(file, `${test} failed`)
  } else notes.push(r.stdout.trim().split('\n').pop())
}

// Owner directive 2: every way into the menu goes through Session.openMenu (MenuModel),
// and UP acts on its release, so a hold never also changes reps.
{
  const delegate = read(join(GARMIN, 'source/MainDelegate.mc'))
  if (!/function onKeyPressed[\s\S]*?KEY_UP[\s\S]*?upPressed\(\)/.test(delegate)) err('MainDelegate.mc', 'UP pressed down must be tracked (Session.upPressed)')
  if (!/function onKeyReleased[\s\S]*?KEY_UP[\s\S]*?upReleased\(\)/.test(delegate)) err('MainDelegate.mc', 'UP released must act (Session.upReleased)')
  if (/press\(ButtonMap\.B_UP\)/.test(delegate)) err('MainDelegate.mc', 'UP must not act on onKey directly: a hold would also change reps')
  // D53: touch never acts. The touch handlers only take the event; onSelect (the behaviour of a
  // tap and of START alike) never acts. D54: START acts on key-down (onKeyPressed calls
  // startPress); tools/main-delegate.test.mjs drives every state with the firmware's order.
  const body = (name) => {
    const at = delegate.search(new RegExp(`\\bfunction\\s+${name}\\s*\\(`))
    if (at < 0) return null
    const open = delegate.indexOf('{', at)
    let depth = 0
    for (let i = open; i < delegate.length; i++) {
      if (delegate[i] === '{') depth++
      else if (delegate[i] === '}' && --depth === 0) return delegate.slice(open + 1, i).replace(/\/\/.*$/gm, '').trim()
    }
    return null
  }
  for (const name of ['onTap', 'onHold', 'onRelease']) {
    if (body(name) !== 'return true;') err('MainDelegate.mc', `${name} must only take the touch (return true;): a touch never acts (D53)`)
  }
  if (body('onSelect') !== 'return false;') err('MainDelegate.mc', 'onSelect must return false and do nothing: it is the behaviour of a tap as well as of START (D53)')
  if (!/KEY_ENTER[\s\S]*?startPress\(now\)/.test(body('onKeyPressed') ?? '')) err('MainDelegate.mc', 'onKeyPressed must act on START during a workout (startPress): START acts on key-down (D54)')
  for (const file of sources) {
    const text = read(file)
    if (/new\s+WatchUi\.Menu2\b/.test(text) && !/MenuModel\.items\(/.test(text)) err(rel(file), 'a Menu2 built without MenuModel.items')
  }
}

// ---- report ------------------------------------------------------------------

const resCount = `${res.Strings.size} strings, ${res.Drawables.size} drawables`
console.log(`garmin check: ${sources.length} source files, ${scopes.length} classes/modules, ${resCount}`)
for (const n of notes) console.log(`  · ${n}`)
if (errors.length) {
  console.error(`\n${errors.length} problem(s):`)
  for (const e of errors) console.error(`  ✗ ${e}`)
  process.exit(1)
}
console.log('  ✓ all checks passed')

// ---- helpers -----------------------------------------------------------------

// Minimal well-formedness: tags balance and nest; comments, the XML declaration
// and self-closing tags are handled. Enough for resource and manifest files.
function checkXml(file, xml) {
  const stack = []
  const body = xml.replace(/<!--[\s\S]*?-->/g, (c) => c.replace(/[^\n]/g, ' ')).replace(/<\?[\s\S]*?\?>/g, '')
  for (const m of body.matchAll(/<(\/?)([\w:.-]+)([^>]*?)(\/?)>/g)) {
    const line = body.slice(0, m.index).split('\n').length
    if (m[1]) {
      const top = stack.pop()
      if (top !== m[2]) { err(`${rel(file)}:${line}`, `</${m[2]}> closes <${top}>`); return }
    } else if (!m[4]) stack.push(m[2])
  }
  if (stack.length) err(rel(file), `<${stack.pop()}> never closed`)
  if (/<[^>]*$/.test(body)) err(rel(file), 'unterminated tag')
}
