import { describe, expect, it } from 'vitest'
import { FIT_MESG, readFitActivity, SPOTTER_APP_ID } from './activity'
import { decodeFitMessages, FitError, fitCrc, fitTimeMs, FIT_EPOCH_S, isFit } from './decode'
import { readFitFixture } from './testing/fixtures'
import { buildActivityFit, FitWriter, fitTime, MESG } from './testing/fitWriter'

/** Synthetic files written by Garmin's own FIT SDK encoder (made-up values, no personal data). */
const FIXTURES = {
  run: await readFitFixture('garmin-sdk-run'),
  strength: await readFitFixture('garmin-sdk-strength'),
  spotter: await readFitFixture('garmin-sdk-spotter'),
}
const fixture = (name: 'garmin-sdk-run' | 'garmin-sdk-strength' | 'garmin-sdk-spotter') => FIXTURES[name.slice(11) as keyof typeof FIXTURES]

const START = Date.UTC(2026, 10, 3, 6, 30)

describe('FIT decoding against files from the official encoder', () => {
  it('a run: session, lap, records, timer events, CRC', () => {
    const a = readFitActivity(fixture('garmin-sdk-run'))
    expect(a).toMatchObject({ fileType: 4, manufacturer: 1, product: 4313, crcOk: true, truncated: false, spotter: false })
    expect(a.sessions).toHaveLength(1)
    expect(a.sessions[0]).toEqual({
      start: START,
      end: START + 630_000,
      elapsedSec: 630,
      timerSec: 600,
      sport: 1,
      subSport: 0,
      distanceM: 1806,
      kcal: 140,
      hrAvg: 142,
      hrMax: 160,
      ascentM: 12,
    })
    expect(a.laps).toHaveLength(1)
    expect(a.records).toHaveLength(602)
    expect(a.records[0]).toEqual({ t: START, hr: 120, distanceM: 3 })
    expect(a.records.at(-1)).toEqual({ t: START + 630_000, hr: 160, distanceM: 1806 })
    expect(a.timer).toEqual([
      { t: START, running: true },
      { t: START + 300_000, running: false },
      { t: START + 330_000, running: true },
      { t: START + 630_000, running: false },
    ])
  })

  it("Garmin's Strength activity: sets with reps, weight (scale 16) and the rests", () => {
    const a = readFitActivity(fixture('garmin-sdk-strength'))
    expect(a.sessions[0]).toMatchObject({ sport: 10, subSport: 20, kcal: 180, elapsedSec: 1200 })
    expect(a.sets).toHaveLength(5)
    expect(a.sets.filter((s) => s.active).map((s) => [s.reps, s.weightKg])).toEqual([
      [8, 80],
      [8, 82.5],
      [6, 85],
    ])
    expect(a.sets[1]).toEqual({ start: Date.UTC(2026, 10, 4, 17, 1, 40), durationSec: 120, active: false })
    expect(a.sets[0].category).toEqual([0])
  })

  it("Spotter's own recording: the developer fields of laps and session are read back (§7.2)", () => {
    const a = readFitActivity(fixture('garmin-sdk-spotter'))
    expect(a.spotter).toBe(true)
    expect(a.sessions[0].spotter).toEqual({ sets: 3, reps: 22, volumeKg: 1805 })
    expect(a.laps.map((l) => l.spotter)).toEqual([
      { exercise: 12, set: 1, reps: 8, loadKg: 80, seconds: 45 },
      { exercise: 12, set: 2, reps: 8, loadKg: 82.5, seconds: 45 },
      { exercise: 12, set: 3, reps: 6, loadKg: 85, seconds: 45 },
    ])
    // Heart rate every 5 s.
    expect(a.records).toHaveLength(181)
  })
})

describe('FIT protocol details', () => {
  it('header check, epoch and CRC', () => {
    expect(isFit(fixture('garmin-sdk-run'))).toBe(true)
    expect(isFit(new TextEncoder().encode('{"not":"fit"}'))).toBe(false)
    expect(fitTimeMs(0)).toBeNull() // relative (seconds since power-up)
    expect(fitTimeMs(1_000_000_000)).toBe((1_000_000_000 + FIT_EPOCH_S) * 1000)
    // The CRC of a buffer followed by its own CRC (little-endian) is 0.
    const b = new Uint8Array([1, 2, 3, 4, 5, 0, 0])
    const c = fitCrc(b, 0, 5)
    b[5] = c & 0xff
    b[6] = c >> 8
    expect(fitCrc(b)).toBe(0)
  })

  it('big-endian fields, invalid markers, strings and arrays', () => {
    const w = new FitWriter({ bigEndian: true })
    w.message(MESG.record, [
      { num: 253, type: 'uint32', value: fitTime(START) },
      { num: 3, type: 'uint8', value: null }, // invalid heart rate: left out
      { num: 5, type: 'uint32', value: 123_456 },
      { num: 6, type: 'uint16', value: 3000 },
    ])
    w.message(1000, [
      { num: 0, type: 'string', value: 'טניס', size: 16 },
      { num: 1, type: 'uint16', value: [1, 65535, 3] },
      { num: 2, type: 'sint16', value: -5 },
      { num: 3, type: 'float32', value: 1.5 },
    ])
    const { messages, crcOk } = decodeFitMessages(w.bytes())
    expect(crcOk).toBe(true)
    expect(messages[0]).toEqual({ num: MESG.record, fields: { 253: fitTime(START), 5: 123_456, 6: 3000 }, dev: [] })
    expect(messages[1].fields[0]).toBe('טניס')
    expect(messages[1].fields[1]).toEqual([1, NaN, 3])
    expect(messages[1].fields[2]).toBe(-5)
    expect(messages[1].fields[3]).toBe(1.5)
  })

  it('compressed timestamp headers roll over the 5-bit offset', () => {
    const t0 = fitTime(START) // any value
    const w = new FitWriter()
    const rec = (ts: number | null, hr: number) => [
      ...(ts != null ? [{ num: 253, type: 'uint32' as const, value: ts }] : []),
      { num: 3, type: 'uint8' as const, value: hr },
    ]
    w.message(MESG.record, rec(t0, 100))
    w.define(1, MESG.record, rec(null, 0))
    const off = (t0 + 10) & 0x1f
    w.data(1, rec(null, 101), [], off)
    w.data(1, rec(null, 102), [], (t0 + 40) & 0x1f) // more than 31 s later: rolls over
    const { messages } = decodeFitMessages(w.bytes())
    expect(messages.map((m) => [m.fields[253], m.fields[3]])).toEqual([
      [t0, 100],
      [t0 + 10, 101],
      [t0 + 40, 102],
    ])
  })

  it('chained files are read one after the other', () => {
    const a = buildActivityFit({ start: START, elapsedSec: 600, sport: 1 })
    const b = buildActivityFit({ start: START + 3600_000, elapsedSec: 900, sport: 8 })
    const both = new Uint8Array(a.length + b.length)
    both.set(a)
    both.set(b, a.length)
    const act = readFitActivity(both)
    expect(act.sessions.map((s) => s.sport)).toEqual([1, 8])
    expect(act.crcOk).toBe(true)
  })

  it('a wrong CRC or a cut file still decodes what is there and says so', () => {
    const w = new FitWriter()
    w.message(MESG.fileId, [{ num: 0, type: 'enum', value: 4 }])
    w.message(MESG.record, [
      { num: 253, type: 'uint32', value: fitTime(START) },
      { num: 3, type: 'uint8', value: 120 },
    ])
    const bad = decodeFitMessages(w.bytes({ badCrc: true }))
    expect(bad.crcOk).toBe(false)
    expect(bad.messages).toHaveLength(2)

    const full = buildActivityFit({ start: START, elapsedSec: 600, sport: 1, hr: { everySec: 1, bpm: () => 130 } })
    const cut = readFitActivity(full.subarray(0, Math.floor(full.length * 0.6)))
    expect(cut.truncated).toBe(true)
    expect(cut.sessions).toEqual([])
    expect(cut.records.length).toBeGreaterThan(100)
  })

  it('not FIT, or nothing readable, throws FitError', () => {
    expect(() => decodeFitMessages(new TextEncoder().encode('hello world, not a FIT file'))).toThrow(FitError)
    try {
      decodeFitMessages(new Uint8Array(20))
    } catch (e) {
      expect((e as FitError).code).toBe('not-fit')
    }
    const w = new FitWriter()
    w.message(MESG.record, [{ num: 3, type: 'uint8', value: 120 }])
    const bytes = w.bytes()
    // Keep the header, damage the first record header byte to an undefined local type.
    const broken = bytes.slice()
    broken[14] = 0x05
    let code = ''
    try {
      decodeFitMessages(broken)
    } catch (e) {
      code = (e as FitError).code
    }
    expect(code).toBe('damaged')
  })

  it('developer data of another app is not taken for Spotter', () => {
    const w = new FitWriter()
    w.message(MESG.fileId, [{ num: 0, type: 'enum', value: 4 }])
    w.message(MESG.developerDataId, [
      { num: 1, type: 'byte', value: new Uint8Array(16).fill(0x11) },
      { num: 3, type: 'uint8', value: 0 },
    ])
    const act = readFitActivity(w.bytes())
    expect(act.spotter).toBe(false)
    expect(SPOTTER_APP_ID).toHaveLength(32)
    expect(FIT_MESG.session).toBe(18)
  })
})
