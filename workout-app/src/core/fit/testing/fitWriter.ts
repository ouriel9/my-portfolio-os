/**
 * A tiny FIT writer for tests (unit and e2e): builds files with exactly the messages a test needs, so
 * the fixtures are generated in the test, never real activity data. Not used by the app.
 * No path aliases: Playwright imports it directly.
 */
import { FIT_EPOCH_S, fitCrc } from '../decode'

export type FitWriteType = 'enum' | 'sint8' | 'uint8' | 'sint16' | 'uint16' | 'sint32' | 'uint32' | 'string' | 'float32' | 'uint8z' | 'byte'

const TYPES: Record<FitWriteType, { id: number; size: number }> = {
  enum: { id: 0x00, size: 1 },
  sint8: { id: 0x01, size: 1 },
  uint8: { id: 0x02, size: 1 },
  sint16: { id: 0x83, size: 2 },
  uint16: { id: 0x84, size: 2 },
  sint32: { id: 0x85, size: 4 },
  uint32: { id: 0x86, size: 4 },
  string: { id: 0x07, size: 1 },
  float32: { id: 0x88, size: 4 },
  uint8z: { id: 0x0a, size: 1 },
  byte: { id: 0x0d, size: 1 },
}

const INVALID: Partial<Record<FitWriteType, number>> = {
  enum: 0xff,
  sint8: 0x7f,
  uint8: 0xff,
  sint16: 0x7fff,
  uint16: 0xffff,
  sint32: 0x7fffffff,
  uint32: 0xffffffff,
  uint8z: 0,
}

/** A field to write. `value` null writes the type's invalid marker; an array writes an array field. */
export interface FitField {
  num: number
  type: FitWriteType
  value: number | number[] | string | Uint8Array | null
  /** Bytes for a string or byte field (defaults to its length + 1 for strings). */
  size?: number
}

/** A developer field (its base type comes from a field_description message written earlier). */
export interface FitDevField {
  num: number
  devIndex: number
  type: FitWriteType
  value: number | null
}

/** Epoch ms → FIT date_time. */
export const fitTime = (ms: number) => Math.round(ms / 1000) - FIT_EPOCH_S

/** FIT global message numbers and profile values tests use. */
export const MESG = { fileId: 0, session: 18, lap: 19, record: 20, event: 21, activity: 34, fieldDescription: 206, developerDataId: 207, set: 225 } as const

export class FitWriter {
  private chunks: number[] = []
  private littleEndian: boolean

  constructor(opts: { bigEndian?: boolean } = {}) {
    this.littleEndian = !opts.bigEndian
  }

  private sizeOf(f: FitField): number {
    const t = TYPES[f.type]
    if (f.size != null) return f.size
    if (typeof f.value === 'string') return new TextEncoder().encode(f.value).length + 1
    if (f.value instanceof Uint8Array) return f.value.length
    if (Array.isArray(f.value)) return f.value.length * t.size
    return t.size
  }

  private put(type: FitWriteType, v: number | null) {
    const t = TYPES[type]
    const raw = v == null ? (INVALID[type] ?? 0xff) : v
    const b = new DataView(new ArrayBuffer(t.size))
    switch (type) {
      case 'sint8':
        b.setInt8(0, raw)
        break
      case 'enum':
      case 'uint8':
      case 'uint8z':
      case 'byte':
      case 'string':
        b.setUint8(0, raw)
        break
      case 'sint16':
        b.setInt16(0, raw, this.littleEndian)
        break
      case 'uint16':
        b.setUint16(0, raw, this.littleEndian)
        break
      case 'sint32':
        b.setInt32(0, raw, this.littleEndian)
        break
      case 'uint32':
        b.setUint32(0, raw, this.littleEndian)
        break
      case 'float32':
        b.setFloat32(0, raw, this.littleEndian)
        break
    }
    for (let i = 0; i < t.size; i++) this.chunks.push(b.getUint8(i))
  }

  /** A definition (local type `local`) for these fields. */
  define(local: number, global: number, fields: FitField[], dev: FitDevField[] = []): this {
    this.chunks.push(0x40 | (dev.length ? 0x20 : 0) | (local & 0x0f), 0, this.littleEndian ? 0 : 1)
    const g = new DataView(new ArrayBuffer(2))
    g.setUint16(0, global, this.littleEndian)
    this.chunks.push(g.getUint8(0), g.getUint8(1), fields.length)
    for (const f of fields) this.chunks.push(f.num, this.sizeOf(f), TYPES[f.type].id)
    if (dev.length) {
      this.chunks.push(dev.length)
      for (const d of dev) this.chunks.push(d.num, TYPES[d.type].size, d.devIndex)
    }
    return this
  }

  /** A data message for the last definition of `local` (the fields in the same order and sizes). */
  data(local: number, fields: FitField[], dev: FitDevField[] = [], compressedOffset?: number): this {
    this.chunks.push(compressedOffset != null ? 0x80 | ((local & 0x03) << 5) | (compressedOffset & 0x1f) : local & 0x0f)
    for (const f of fields) {
      const size = this.sizeOf(f)
      if (typeof f.value === 'string') {
        const enc = new TextEncoder().encode(f.value)
        for (let i = 0; i < size; i++) this.chunks.push(i < enc.length ? enc[i] : 0)
      } else if (f.value instanceof Uint8Array) {
        for (let i = 0; i < size; i++) this.chunks.push(f.value[i] ?? 0xff)
      } else if (Array.isArray(f.value)) {
        for (const v of f.value) this.put(f.type, v)
      } else this.put(f.type, f.value)
    }
    for (const d of dev) this.put(d.type, d.value)
    return this
  }

  /** Definition + data with local type 0 (the common case). */
  message(global: number, fields: FitField[], dev: FitDevField[] = [], local = 0): this {
    return this.define(local, global, fields, dev).data(local, fields, dev)
  }

  /** The finished file: 14-byte header with its CRC, the records, the file CRC. */
  bytes(opts: { badCrc?: boolean } = {}): Uint8Array {
    const data = Uint8Array.from(this.chunks)
    const out = new Uint8Array(14 + data.length + 2)
    const v = new DataView(out.buffer)
    out[0] = 14
    out[1] = 0x20
    v.setUint16(2, 21223 % 65536, true)
    v.setUint32(4, data.length, true)
    out.set([0x2e, 0x46, 0x49, 0x54], 8)
    v.setUint16(12, fitCrc(out, 0, 12), true)
    out.set(data, 14)
    const crc = fitCrc(out, 0, 14 + data.length)
    v.setUint16(14 + data.length, opts.badCrc ? crc ^ 0xffff : crc, true)
    return out
  }
}

/* ───────────────────────── Ready-made activities ───────────────────────── */

export interface TestActivity {
  start: number
  /** Elapsed seconds. */
  elapsedSec: number
  /** Moving seconds (defaults to elapsed). */
  timerSec?: number
  sport: number
  subSport?: number
  distanceM?: number
  kcal?: number
  hrAvg?: number
  hrMax?: number
  /** Heart rate every `hrEverySec` seconds from the start: bpm(i) for sample i. */
  hr?: { everySec: number; bpm: (i: number) => number }
  /** Garmin Strength sets (message 225). */
  sets?: { start: number; durationSec: number; reps: number; weightKg: number; active: boolean }[]
  /** Write Spotter's developer data id and session fields (Spotter's own recording, §7.2). */
  spotter?: { sets: number; reps: number; volumeKg: number }
  /** Write the session message (false: a file cut before its end, records only). */
  session?: boolean
  fileType?: number
  profileName?: string
}

/** Spotter's watch app id as Connect IQ writes it (DECISIONS D17). */
export const SPOTTER_APP_ID_BYTES = Uint8Array.from('d486cfd73e2443ad9edf33c6edf910d5'.match(/../g)!.map((h) => parseInt(h, 16)))

/** A complete activity file built from a short description. */
export function buildActivityFit(a: TestActivity): Uint8Array {
  const w = new FitWriter()
  const t0 = fitTime(a.start)
  const end = a.start + a.elapsedSec * 1000
  w.message(MESG.fileId, [
    { num: 0, type: 'enum', value: a.fileType ?? 4 },
    { num: 1, type: 'uint16', value: 1 },
    { num: 2, type: 'uint16', value: 4313 },
    { num: 3, type: 'uint32', value: 1234567890 },
    { num: 4, type: 'uint32', value: t0 },
  ])
  if (a.spotter) {
    w.message(MESG.developerDataId, [
      { num: 1, type: 'byte', value: SPOTTER_APP_ID_BYTES },
      { num: 3, type: 'uint8', value: 0 },
    ])
    for (const [num, name] of [
      [10, 'sets'],
      [11, 'reps'],
      [12, 'volume'],
    ] as const) {
      w.message(MESG.fieldDescription, [
        { num: 0, type: 'uint8', value: 0 },
        { num: 1, type: 'uint8', value: num },
        { num: 2, type: 'uint8', value: 0x86 },
        { num: 3, type: 'string', value: name, size: 16 },
      ])
    }
  }
  w.message(MESG.event, [
    { num: 253, type: 'uint32', value: t0 },
    { num: 0, type: 'enum', value: 0 },
    { num: 1, type: 'enum', value: 0 },
  ])
  if (a.hr) {
    const recordFields = (i: number): FitField[] => [
      { num: 253, type: 'uint32', value: t0 + i * a.hr!.everySec },
      { num: 3, type: 'uint8', value: a.hr!.bpm(i) },
    ]
    w.define(1, MESG.record, recordFields(0))
    for (let i = 0; i * a.hr.everySec <= a.elapsedSec; i++) w.data(1, recordFields(i))
  }
  for (const s of a.sets ?? []) {
    w.message(
      MESG.set,
      [
        { num: 254, type: 'uint32', value: fitTime(s.start + s.durationSec * 1000) },
        { num: 0, type: 'uint32', value: s.durationSec * 1000 },
        { num: 3, type: 'uint16', value: s.reps },
        { num: 4, type: 'uint16', value: Math.round(s.weightKg * 16) },
        { num: 5, type: 'uint8', value: s.active ? 1 : 0 },
        { num: 6, type: 'uint32', value: fitTime(s.start) },
      ],
      [],
      2,
    )
  }
  w.message(MESG.event, [
    { num: 253, type: 'uint32', value: fitTime(end) },
    { num: 0, type: 'enum', value: 0 },
    { num: 1, type: 'enum', value: 4 },
  ])
  w.message(MESG.lap, [
    { num: 253, type: 'uint32', value: fitTime(end) },
    { num: 2, type: 'uint32', value: t0 },
    { num: 7, type: 'uint32', value: a.elapsedSec * 1000 },
    { num: 8, type: 'uint32', value: (a.timerSec ?? a.elapsedSec) * 1000 },
  ])
  if (a.session !== false) {
    const fields: FitField[] = [
      { num: 253, type: 'uint32', value: fitTime(end) },
      { num: 2, type: 'uint32', value: t0 },
      { num: 7, type: 'uint32', value: a.elapsedSec * 1000 },
      { num: 8, type: 'uint32', value: (a.timerSec ?? a.elapsedSec) * 1000 },
      { num: 5, type: 'enum', value: a.sport },
      { num: 6, type: 'enum', value: a.subSport ?? 0 },
      { num: 9, type: 'uint32', value: a.distanceM != null ? Math.round(a.distanceM * 100) : null },
      { num: 11, type: 'uint16', value: a.kcal ?? null },
      { num: 16, type: 'uint8', value: a.hrAvg ?? null },
      { num: 17, type: 'uint8', value: a.hrMax ?? null },
    ]
    if (a.profileName) fields.push({ num: 110, type: 'string', value: a.profileName, size: 16 })
    const dev: FitDevField[] = a.spotter
      ? [
          { num: 10, devIndex: 0, type: 'uint32', value: a.spotter.sets },
          { num: 11, devIndex: 0, type: 'uint32', value: a.spotter.reps },
          { num: 12, devIndex: 0, type: 'uint32', value: a.spotter.volumeKg },
        ]
      : []
    w.message(MESG.session, fields, dev, 3)
    w.message(MESG.activity, [
      { num: 253, type: 'uint32', value: fitTime(end) },
      { num: 1, type: 'uint16', value: 1 },
    ])
  }
  return w.bytes()
}
