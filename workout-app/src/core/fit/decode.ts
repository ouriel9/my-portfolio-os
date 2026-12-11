/**
 * v3 (b, phase 2a): a small FIT decoder for exactly what the import reads (V3-SPEC §7.6, §15 "fallback").
 *
 * Written from the public FIT protocol description (file header, definition and data messages,
 * compressed timestamp headers, developer fields, base types and their invalid values, CRC-16), so no
 * part of Garmin's FIT SDK ships in the app: its licence limits it to internal use and forbids making
 * it available to third parties (§15, D30), and the repository and its CI artifacts are public (D18).
 *
 * Two layers:
 *  - `decodeFitMessages(bytes)`: every message of every FIT file in the buffer (chained files too),
 *    as global message number + raw field values (invalid values dropped, no scale applied);
 *  - `decodeFit(bytes)` (./activity.ts reads it): the messages the import uses, scaled and in epoch ms.
 *
 * Pure: no DOM, no Dexie. Throws `FitError` for a file that is not FIT ('not-fit'), or one whose bytes
 * end before its first message ('damaged'). A file cut short later (a watch that lost power), or with a
 * wrong CRC, still decodes what is there and says so (`truncated`, `crcOk`).
 */

export class FitError extends Error {
  constructor(public code: 'not-fit' | 'damaged') {
    super(code)
  }
}

/** Seconds between the Unix epoch and the FIT epoch (1989-12-31T00:00:00Z). */
export const FIT_EPOCH_S = 631_065_600
/** FIT date_time values below this are relative (seconds since power-up), not wall-clock times. */
const MIN_DATE_TIME = 0x10000000

/** A FIT date_time (seconds since the FIT epoch) as epoch ms; null for a relative or invalid value. */
export const fitTimeMs = (v: unknown): number | null =>
  typeof v === 'number' && Number.isFinite(v) && v >= MIN_DATE_TIME ? (v + FIT_EPOCH_S) * 1000 : null

/* ───────────────────────── CRC ───────────────────────── */

const CRC_TABLE = [0x0000, 0xcc01, 0xd801, 0x1400, 0xf001, 0x3c00, 0x2800, 0xe401, 0xa001, 0x6c00, 0x7800, 0xb401, 0x5000, 0x9c01, 0x8801, 0x4400]

/** FIT CRC-16 of `bytes[from, to)`, continuing from `crc`. */
export function fitCrc(bytes: Uint8Array, from = 0, to = bytes.length, crc = 0): number {
  for (let i = from; i < to; i++) {
    const b = bytes[i]
    let tmp = CRC_TABLE[crc & 0xf]
    crc = (crc >> 4) & 0x0fff
    crc = crc ^ tmp ^ CRC_TABLE[b & 0xf]
    tmp = CRC_TABLE[crc & 0xf]
    crc = (crc >> 4) & 0x0fff
    crc = crc ^ tmp ^ CRC_TABLE[(b >> 4) & 0xf]
  }
  return crc
}

/* ───────────────────────── Base types ───────────────────────── */

interface BaseType {
  size: number
  read: (v: DataView, at: number, little: boolean) => number | bigint
  /** True when the raw value is the type's "invalid" marker. */
  invalid: (x: number | bigint) => boolean
  /** Strings and byte arrays are kept whole. */
  kind?: 'string' | 'bytes'
}

const BASE_TYPES: Record<number, BaseType> = {
  0x00: { size: 1, read: (v, a) => v.getUint8(a), invalid: (x) => x === 0xff }, // enum
  0x01: { size: 1, read: (v, a) => v.getInt8(a), invalid: (x) => x === 0x7f }, // sint8
  0x02: { size: 1, read: (v, a) => v.getUint8(a), invalid: (x) => x === 0xff }, // uint8
  0x83: { size: 2, read: (v, a, l) => v.getInt16(a, l), invalid: (x) => x === 0x7fff }, // sint16
  0x84: { size: 2, read: (v, a, l) => v.getUint16(a, l), invalid: (x) => x === 0xffff }, // uint16
  0x85: { size: 4, read: (v, a, l) => v.getInt32(a, l), invalid: (x) => x === 0x7fffffff }, // sint32
  0x86: { size: 4, read: (v, a, l) => v.getUint32(a, l), invalid: (x) => x === 0xffffffff }, // uint32
  0x07: { size: 1, read: (v, a) => v.getUint8(a), invalid: () => false, kind: 'string' }, // string
  0x88: { size: 4, read: (v, a, l) => v.getFloat32(a, l), invalid: (x) => !Number.isFinite(x as number) }, // float32
  0x89: { size: 8, read: (v, a, l) => v.getFloat64(a, l), invalid: (x) => !Number.isFinite(x as number) }, // float64
  0x0a: { size: 1, read: (v, a) => v.getUint8(a), invalid: (x) => x === 0 }, // uint8z
  0x8b: { size: 2, read: (v, a, l) => v.getUint16(a, l), invalid: (x) => x === 0 }, // uint16z
  0x8c: { size: 4, read: (v, a, l) => v.getUint32(a, l), invalid: (x) => x === 0 }, // uint32z
  0x0d: { size: 1, read: (v, a) => v.getUint8(a), invalid: () => false, kind: 'bytes' }, // byte
  0x8e: { size: 8, read: (v, a, l) => v.getBigInt64(a, l), invalid: (x) => x === 0x7fffffffffffffffn }, // sint64
  0x8f: { size: 8, read: (v, a, l) => v.getBigUint64(a, l), invalid: (x) => x === 0xffffffffffffffffn }, // uint64
  0x90: { size: 8, read: (v, a, l) => v.getBigUint64(a, l), invalid: (x) => x === 0n }, // uint64z
}
/** An unknown base type is read as bytes. */
const BYTES = BASE_TYPES[0x0d]

/** A decoded field: a number, an array of numbers, a string, or raw bytes. */
export type FitValue = number | number[] | string | Uint8Array

function readValue(view: DataView, at: number, size: number, baseType: number, little: boolean): FitValue | null {
  const bt = BASE_TYPES[baseType] ?? BYTES
  if (bt.kind === 'string') {
    const raw = new Uint8Array(view.buffer, view.byteOffset + at, size)
    const end = raw.indexOf(0)
    const used = end < 0 ? raw : raw.subarray(0, end)
    if (!used.length) return null
    return new TextDecoder('utf-8', { fatal: false }).decode(used)
  }
  if (bt.kind === 'bytes' || size % bt.size !== 0) {
    const raw = new Uint8Array(view.buffer.slice(view.byteOffset + at, view.byteOffset + at + size))
    return raw.every((b) => b === 0xff) ? null : raw
  }
  const n = size / bt.size
  const out: number[] = []
  let anyValid = false
  for (let i = 0; i < n; i++) {
    const x = bt.read(view, at + i * bt.size, little)
    if (bt.invalid(x)) {
      out.push(NaN)
      continue
    }
    anyValid = true
    out.push(typeof x === 'bigint' ? Number(x) : x)
  }
  if (!anyValid) return null
  return n === 1 ? out[0] : out
}

/* ───────────────────────── Messages ───────────────────────── */

export interface FitDevValue {
  /** developer_data_index of the app that wrote it. */
  devIndex: number
  /** field_definition_number within that app. */
  field: number
  value: FitValue
}

export interface FitMessage {
  /** Global message number (0 file_id, 18 session, 19 lap, 20 record, 21 event, 206/207 developer, 225 set…). */
  num: number
  /** Raw values by field number; invalid values are left out. A compressed-header timestamp is field 253. */
  fields: Record<number, FitValue>
  /** Developer fields, raw. */
  dev: FitDevValue[]
}

export interface FitDecodeResult {
  messages: FitMessage[]
  /** Every chained file's data CRC matched (a missing CRC counts as a match). */
  crcOk: boolean
  /** The bytes ended inside a file's data. */
  truncated: boolean
}

interface FieldDef {
  num: number
  size: number
  baseType: number
}
interface DevFieldDef {
  num: number
  size: number
  devIndex: number
}
interface Definition {
  num: number
  little: boolean
  fields: FieldDef[]
  dev: DevFieldDef[]
  size: number
}

const FIELD_DESCRIPTION = 206
const TIMESTAMP_FIELD = 253

/** True when the buffer starts with a FIT file header. */
export function isFit(bytes: Uint8Array): boolean {
  return bytes.length >= 12 && (bytes[0] === 12 || bytes[0] === 14) && bytes[8] === 0x2e && bytes[9] === 0x46 && bytes[10] === 0x49 && bytes[11] === 0x54
}

/** Decodes every message of every (chained) FIT file in `bytes`. */
export function decodeFitMessages(bytes: Uint8Array): FitDecodeResult {
  if (!isFit(bytes)) throw new FitError('not-fit')
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  const messages: FitMessage[] = []
  let crcOk = true
  let truncated = false
  let pos = 0
  while (pos + 12 <= bytes.length && isFit(bytes.subarray(pos))) {
    const headerSize = bytes[pos]
    const dataSize = view.getUint32(pos + 4, true)
    const dataStart = pos + headerSize
    let dataEnd = dataStart + dataSize
    if (dataEnd > bytes.length) {
      truncated = true
      dataEnd = bytes.length
    } else if (dataEnd + 2 <= bytes.length) {
      const stored = view.getUint16(dataEnd, true)
      if (stored !== 0 && fitCrc(bytes, pos, dataEnd) !== stored) crcOk = false
    } else truncated = true
    if (readRecords(view, dataStart, dataEnd, messages)) truncated = true
    // Nothing readable at all: not an import that can be offered.
    if (pos === 0 && messages.length === 0 && dataSize > 0) throw new FitError('damaged')
    pos = dataEnd + 2
  }
  return { messages, crcOk, truncated }
}

/** Reads the records in [start, end). Returns true when a record was cut off by `end`. */
function readRecords(view: DataView, start: number, end: number, out: FitMessage[]): boolean {
  const defs = new Map<number, Definition>()
  // Developer field base types, from field_description messages: key devIndex * 256 + field.
  const devTypes = new Map<number, number>()
  let lastTimestamp = 0
  let at = start
  while (at < end) {
    const header = view.getUint8(at)
    at += 1
    if (header & 0x80) {
      // Compressed timestamp header: local type in bits 5–6, a 5-bit offset from the last timestamp.
      const local = (header >> 5) & 0x03
      const offset = header & 0x1f
      const def = defs.get(local)
      if (!def) return true
      if (at + def.size > end) return true
      let ts = (lastTimestamp & ~0x1f) + offset
      if (offset < (lastTimestamp & 0x1f)) ts += 0x20
      lastTimestamp = ts >>> 0
      const msg = readData(view, at, def, devTypes)
      msg.fields[TIMESTAMP_FIELD] = lastTimestamp
      out.push(msg)
      at += def.size
      continue
    }
    const local = header & 0x0f
    if (header & 0x40) {
      // Definition message.
      if (at + 5 > end) return true
      const little = view.getUint8(at + 1) === 0
      const num = view.getUint16(at + 2, little)
      const count = view.getUint8(at + 4)
      at += 5
      if (at + count * 3 > end) return true
      const fields: FieldDef[] = []
      let size = 0
      for (let i = 0; i < count; i++) {
        const f = { num: view.getUint8(at), size: view.getUint8(at + 1), baseType: view.getUint8(at + 2) }
        fields.push(f)
        size += f.size
        at += 3
      }
      const dev: DevFieldDef[] = []
      if (header & 0x20) {
        if (at + 1 > end) return true
        const devCount = view.getUint8(at)
        at += 1
        if (at + devCount * 3 > end) return true
        for (let i = 0; i < devCount; i++) {
          const f = { num: view.getUint8(at), size: view.getUint8(at + 1), devIndex: view.getUint8(at + 2) }
          dev.push(f)
          size += f.size
          at += 3
        }
      }
      defs.set(local, { num, little, fields, dev, size })
      continue
    }
    const def = defs.get(local)
    if (!def) return true
    if (at + def.size > end) return true
    const msg = readData(view, at, def, devTypes)
    at += def.size
    const ts = msg.fields[TIMESTAMP_FIELD]
    if (typeof ts === 'number') lastTimestamp = ts
    if (msg.num === FIELD_DESCRIPTION) {
      const devIndex = msg.fields[0]
      const field = msg.fields[1]
      const baseType = msg.fields[2]
      if (typeof devIndex === 'number' && typeof field === 'number' && typeof baseType === 'number') devTypes.set(devIndex * 256 + field, baseType)
    }
    out.push(msg)
  }
  return false
}

function readData(view: DataView, at: number, def: Definition, devTypes: Map<number, number>): FitMessage {
  const fields: Record<number, FitValue> = {}
  let p = at
  for (const f of def.fields) {
    const v = readValue(view, p, f.size, f.baseType, def.little)
    if (v != null) fields[f.num] = v
    p += f.size
  }
  const dev: FitDevValue[] = []
  for (const f of def.dev) {
    const baseType = devTypes.get(f.devIndex * 256 + f.num) ?? 0x0d
    const v = readValue(view, p, f.size, baseType, def.little)
    if (v != null) dev.push({ devIndex: f.devIndex, field: f.num, value: v })
    p += f.size
  }
  return { num: def.num, fields, dev }
}
