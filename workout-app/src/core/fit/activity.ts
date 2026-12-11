/**
 * v3 (b, phase 2a): the FIT messages the import reads, scaled to Spotter's units (V3-SPEC §7.6):
 * `file_id`, `session` (type, start, timer time, kcal, heart rate, distance), `lap`, `record` (the
 * heart-rate series), `event` (timer stops) and `set` (Garmin Strength, X14), plus the developer
 * fields Spotter's own watch recorder writes (§7.2), read back when the file holds them.
 *
 * Profile numbers are FIT profile 21.223.0 [verified against Garmin's published profile].
 */
import { decodeFitMessages, fitTimeMs, type FitDevValue, type FitMessage, type FitValue } from './decode'

/** Global message numbers used here. */
export const FIT_MESG = { fileId: 0, session: 18, lap: 19, record: 20, event: 21, activity: 34, fieldDescription: 206, developerDataId: 207, set: 225 } as const

/** `file_id.type` of an activity file. */
export const FIT_FILE_ACTIVITY = 4

/**
 * The Spotter watch app's UUID (DECISIONS D17: kept), as the 32 hex digits of `developer_data_id.
 * application_id`. Connect IQ writes the bytes in the UUID's own order; the mixed-endian GUID layout is
 * accepted too.
 */
export const SPOTTER_APP_ID = 'd486cfd73e2443ad9edf33c6edf910d5'
const SPOTTER_APP_ID_GUID = 'd7cf86d4243ead439edf33c6edf910d5'

/**
 * Developer field numbers Spotter's recorder writes (V3-SPEC §7.2; frozen once shipped). Tennis on
 * the watch (design §4.4) adds lap 20–23 and session 30–36; a recording holds either the strength
 * fields or the tennis ones.
 */
export const SPOTTER_FIELDS = {
  lap: { exercise: 1, set: 2, reps: 3, load: 4, seconds: 5 },
  session: { sets: 10, reps: 11, volume: 12 },
  tennisLap: { gamesMe: 20, gamesOpp: 21, tbMe: 22, tbOpp: 23 },
  tennisSession: { setsMe: 30, setsOpp: 31, result: 32, pointsMe: 33, pointsOpp: 34, matchId: 35, format: 36 },
} as const

export interface FitSpotterSession {
  sets?: number
  reps?: number
  volumeKg?: number
  /** Tennis on the watch: the match's fields (30–36), when the recording was a match. */
  tennis?: { setsMe?: number; setsOpp?: number; result?: number; pointsMe?: number; pointsOpp?: number; matchId?: number; format?: number }
}
export interface FitSpotterLap {
  exercise?: number
  set?: number
  reps?: number
  loadKg?: number
  seconds?: number
  /** Tennis on the watch: this set's games and tiebreak points (20–23). */
  tennis?: { gm: number; go: number; tbm: number; tbo: number }
}

/** The developer values named by `fields`, as an object; undefined when none is there. */
function devFields<K extends string>(dev: Map<number, number>, fields: Record<K, number>): Partial<Record<K, number>> | undefined {
  const out: Partial<Record<K, number>> = {}
  let any = false
  for (const [k, n] of Object.entries(fields) as Array<[K, number]>) {
    const v = dev.get(n)
    if (v != null) {
      out[k] = v
      any = true
    }
  }
  return any ? out : undefined
}

export interface FitSessionSummary {
  /** Epoch ms. */
  start: number
  /** Epoch ms: start + elapsed time (or the message timestamp). */
  end: number
  elapsedSec: number
  /** Moving time (pauses excluded). */
  timerSec: number
  sport: number
  subSport: number
  distanceM?: number
  /** As the device reports it (Garmin: resting included [reported]). */
  kcal?: number
  hrAvg?: number
  hrMax?: number
  ascentM?: number
  /** Jump rope. */
  jumps?: number
  /** The watch's sport profile name ("Tennis"), when written. */
  profileName?: string
  /** Spotter's session developer fields, when Spotter recorded this file. */
  spotter?: FitSpotterSession
}

export interface FitLap {
  start: number
  end: number
  timerSec?: number
  kcal?: number
  hrAvg?: number
  hrMax?: number
  spotter?: FitSpotterLap
}

/** A Garmin Strength set (message 225). Read for X14; not mapped to Spotter exercises in v3. */
export interface FitSet {
  start?: number
  durationSec?: number
  reps?: number
  weightKg?: number
  active: boolean
  category?: number[]
}

export interface FitRecord {
  t: number
  hr?: number
  distanceM?: number
}

export interface FitActivity {
  fileType: number | null
  manufacturer: number | null
  product: number | null
  serial: number | null
  timeCreated: number | null
  sessions: FitSessionSummary[]
  laps: FitLap[]
  records: FitRecord[]
  sets: FitSet[]
  /** Timer start / stop events (pauses), oldest first. */
  timer: { t: number; running: boolean }[]
  /** Spotter's own watch app wrote developer data into this file. */
  spotter: boolean
  crcOk: boolean
  truncated: boolean
}

const num = (v: FitValue | undefined): number | undefined => (typeof v === 'number' && Number.isFinite(v) ? v : undefined)
const scaled = (v: FitValue | undefined, scale: number): number | undefined => {
  const n = num(v)
  return n == null ? undefined : n / scale
}
const hex = (v: FitValue | undefined): string | null =>
  v instanceof Uint8Array ? Array.from(v, (b) => b.toString(16).padStart(2, '0')).join('') : Array.isArray(v) ? v.map((b) => (b & 0xff).toString(16).padStart(2, '0')).join('') : null

/** Developer values of the Spotter app in a message, by field number. */
function spotterDev(dev: FitDevValue[], spotterIndexes: Set<number>): Map<number, number> {
  const out = new Map<number, number>()
  for (const d of dev) if (spotterIndexes.has(d.devIndex) && typeof d.value === 'number' && Number.isFinite(d.value)) out.set(d.field, d.value)
  return out
}

/** Decodes a FIT activity file. Throws `FitError` ('not-fit' / 'damaged') as `decodeFitMessages`. */
export function readFitActivity(bytes: Uint8Array): FitActivity {
  const { messages, crcOk, truncated } = decodeFitMessages(bytes)
  const byNum = (n: number) => messages.filter((m) => m.num === n)

  const fileId: FitMessage | undefined = byNum(FIT_MESG.fileId)[0]
  const spotterIndexes = new Set<number>()
  for (const m of byNum(FIT_MESG.developerDataId)) {
    const id = hex(m.fields[1])
    const index = num(m.fields[3])
    if (index != null && (id === SPOTTER_APP_ID || id === SPOTTER_APP_ID_GUID)) spotterIndexes.add(index)
  }

  const records: FitRecord[] = []
  for (const m of byNum(FIT_MESG.record)) {
    const t = fitTimeMs(m.fields[253])
    if (t == null) continue
    const hr = num(m.fields[3])
    const distanceM = scaled(m.fields[5], 100)
    records.push({ t, ...(hr != null && hr > 0 ? { hr } : {}), ...(distanceM != null ? { distanceM } : {}) })
  }
  records.sort((a, b) => a.t - b.t)

  const sessions: FitSessionSummary[] = []
  for (const m of byNum(FIT_MESG.session)) {
    const start = fitTimeMs(m.fields[2])
    const stamp = fitTimeMs(m.fields[253])
    const elapsedSec = scaled(m.fields[7], 1000)
    const timerSec = scaled(m.fields[8], 1000)
    if (start == null) continue
    const elapsed = elapsedSec ?? timerSec ?? (stamp != null ? (stamp - start) / 1000 : undefined)
    if (elapsed == null || !(elapsed > 0)) continue
    const dev = spotterDev(m.dev, spotterIndexes)
    const spotter: FitSpotterSession = {}
    if (dev.has(SPOTTER_FIELDS.session.sets)) spotter.sets = dev.get(SPOTTER_FIELDS.session.sets)
    if (dev.has(SPOTTER_FIELDS.session.reps)) spotter.reps = dev.get(SPOTTER_FIELDS.session.reps)
    if (dev.has(SPOTTER_FIELDS.session.volume)) spotter.volumeKg = dev.get(SPOTTER_FIELDS.session.volume)
    const tennis = devFields(dev, SPOTTER_FIELDS.tennisSession)
    if (tennis) spotter.tennis = tennis
    const profileName = typeof m.fields[110] === 'string' ? (m.fields[110] as string) : undefined
    sessions.push({
      start,
      end: start + Math.round(elapsed * 1000),
      elapsedSec: elapsed,
      timerSec: timerSec ?? elapsed,
      sport: num(m.fields[5]) ?? 0,
      subSport: num(m.fields[6]) ?? 0,
      ...opt('distanceM', scaled(m.fields[9], 100)),
      ...opt('kcal', num(m.fields[11])),
      ...opt('hrAvg', num(m.fields[16])),
      ...opt('hrMax', num(m.fields[17])),
      ...opt('ascentM', num(m.fields[22])),
      ...opt('jumps', num(m.fields[183])),
      ...(profileName ? { profileName } : {}),
      ...(Object.keys(spotter).length ? { spotter } : {}),
    })
  }
  sessions.sort((a, b) => a.start - b.start)

  const laps: FitLap[] = []
  for (const m of byNum(FIT_MESG.lap)) {
    const start = fitTimeMs(m.fields[2])
    const stamp = fitTimeMs(m.fields[253])
    const elapsedSec = scaled(m.fields[7], 1000)
    if (start == null) continue
    const end = elapsedSec != null ? start + Math.round(elapsedSec * 1000) : (stamp ?? start)
    const dev = spotterDev(m.dev, spotterIndexes)
    const spotter: FitSpotterLap = {}
    const F = SPOTTER_FIELDS.lap
    if (dev.has(F.exercise)) spotter.exercise = dev.get(F.exercise)
    if (dev.has(F.set)) spotter.set = dev.get(F.set)
    if (dev.has(F.reps)) spotter.reps = dev.get(F.reps)
    if (dev.has(F.load)) spotter.loadKg = dev.get(F.load)
    if (dev.has(F.seconds)) spotter.seconds = dev.get(F.seconds)
    const tl = devFields(dev, SPOTTER_FIELDS.tennisLap)
    if (tl) spotter.tennis = { gm: tl.gamesMe ?? 0, go: tl.gamesOpp ?? 0, tbm: tl.tbMe ?? 0, tbo: tl.tbOpp ?? 0 }
    laps.push({
      start,
      end,
      ...opt('timerSec', scaled(m.fields[8], 1000)),
      ...opt('kcal', num(m.fields[11])),
      ...opt('hrAvg', num(m.fields[15])),
      ...opt('hrMax', num(m.fields[16])),
      ...(Object.keys(spotter).length ? { spotter } : {}),
    })
  }
  laps.sort((a, b) => a.start - b.start)

  const sets: FitSet[] = []
  for (const m of byNum(FIT_MESG.set)) {
    const category = m.fields[7]
    sets.push({
      ...opt('start', fitTimeMs(m.fields[6]) ?? undefined),
      ...opt('durationSec', scaled(m.fields[0], 1000)),
      ...opt('reps', num(m.fields[3])),
      ...opt('weightKg', scaled(m.fields[4], 16)),
      active: num(m.fields[5]) === 1,
      ...(typeof category === 'number' ? { category: [category] } : Array.isArray(category) ? { category: category.filter(Number.isFinite) } : {}),
    })
  }

  const timer: { t: number; running: boolean }[] = []
  for (const m of byNum(FIT_MESG.event)) {
    // event 0 = timer; event_type 0 = start, 1 = stop, 4 = stop_all.
    if (num(m.fields[0]) !== 0) continue
    const t = fitTimeMs(m.fields[253])
    const type = num(m.fields[1])
    if (t == null || type == null) continue
    if (type === 0) timer.push({ t, running: true })
    else if (type === 1 || type === 4) timer.push({ t, running: false })
  }
  timer.sort((a, b) => a.t - b.t)

  return {
    fileType: num(fileId?.fields[0]) ?? null,
    manufacturer: num(fileId?.fields[1]) ?? null,
    product: num(fileId?.fields[2]) ?? null,
    serial: num(fileId?.fields[3]) ?? null,
    timeCreated: fitTimeMs(fileId?.fields[4]),
    sessions,
    laps,
    records,
    sets,
    timer,
    spotter: spotterIndexes.size > 0,
    crcOk,
    truncated,
  }
}

function opt<K extends string>(key: K, v: number | undefined): Partial<Record<K, number>> {
  return v == null || !Number.isFinite(v) ? {} : ({ [key]: v } as Record<K, number>)
}
