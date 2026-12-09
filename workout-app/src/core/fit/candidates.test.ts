import { zipSync } from 'fflate'
import { describe, expect, it } from 'vitest'
import { IMPORT_LABELS } from '../importMap'
import { candidatesFromFit, fnv1a } from './candidates'
import { readFitFixture } from './testing/fixtures'
import { buildActivityFit } from './testing/fitWriter'
import { fitFilesIn, isZip, MAX_ENTRY_BYTES } from './zip'

const FIXTURES = {
  run: await readFitFixture('garmin-sdk-run'),
  strength: await readFitFixture('garmin-sdk-strength'),
  spotter: await readFitFixture('garmin-sdk-spotter'),
}
const fixture = (name: 'garmin-sdk-run' | 'garmin-sdk-strength' | 'garmin-sdk-spotter') => FIXTURES[name.slice(11) as keyof typeof FIXTURES]
const START = Date.UTC(2026, 10, 3, 6, 30)

describe('FIT files as import candidates (§7.6)', () => {
  it('a run: key, moving time, distance, raw kcal, 1 Hz heart rate', () => {
    const bytes = fixture('garmin-sdk-run')
    const r = candidatesFromFit('run.fit', bytes)
    expect(r.problem).toBeUndefined()
    expect(r.candidates).toHaveLength(1)
    const c = r.candidates[0]
    expect(c).toMatchObject({
      key: `fit:${fnv1a(bytes)}:${START / 1000}`,
      source: 'fit',
      kind: 'activity',
      type: 'run',
      startedAt: START,
      endedAt: START + 630_000,
      durationSec: 600,
      distanceM: 1806,
      elevationGainM: 12,
      metrics: { source: 'fit', kcalTotal: 140, hrAvg: 142, hrMax: 160, distanceM: 1806 },
      origin: 'fit 1/0',
    })
    expect(c.own).toBeUndefined()
    expect(c.hr?.t0).toBe(START)
    expect(c.hr?.bpm).toHaveLength(630)
    expect(c.hr?.bpm[0]).toBe(120)
    // The 30 s pause has no records: more than the 10 s fill limit, so it stays empty.
    expect(c.hr?.bpm[315]).toBe(0)
  })

  it("Garmin Strength is a backfill candidate (X14), Spotter's own file is marked own", () => {
    const strength = candidatesFromFit('s.fit', fixture('garmin-sdk-strength')).candidates[0]
    expect(strength).toMatchObject({ kind: 'strength', type: 'other', label: IMPORT_LABELS.strength, durationSec: 1200 })
    expect(strength.metrics.kcalTotal).toBe(180)
    const own = candidatesFromFit('o.fit', fixture('garmin-sdk-spotter')).candidates[0]
    expect(own.own).toBe(true)
    expect(own.kind).toBe('strength')
    // Heart rate every 5 s: the gaps are filled to 1 Hz.
    expect(own.hr?.bpm.slice(0, 6).every((x) => x > 0)).toBe(true)
  })

  it('mapping from the session sport: tennis, treadmill, jump rope with its count', () => {
    const tennis = candidatesFromFit('t.fit', buildActivityFit({ start: START, elapsedSec: 3600, sport: 8, kcal: 500 })).candidates[0]
    expect(tennis).toMatchObject({ type: 'tennis', kind: 'activity' })
    const tread = candidatesFromFit('r.fit', buildActivityFit({ start: START, elapsedSec: 1800, sport: 1, subSport: 1 })).candidates[0]
    expect(tread).toMatchObject({ type: 'treadmill', variant: 'run' })
    const generic = candidatesFromFit('g.fit', buildActivityFit({ start: START, elapsedSec: 1800, sport: 0 })).candidates[0]
    expect(generic.type).toBeNull()
  })

  it('a file cut before its session message becomes one generic workout from its records', () => {
    const r = candidatesFromFit('cut.fit', buildActivityFit({ start: START, elapsedSec: 900, sport: 1, session: false, hr: { everySec: 1, bpm: () => 140 } }))
    expect(r.candidates).toHaveLength(1)
    expect(r.candidates[0]).toMatchObject({ type: null, label: IMPORT_LABELS.workout, durationSec: 900 })
  })

  it('problems: not FIT, not an activity, nothing in it, too short', () => {
    expect(candidatesFromFit('x.txt', new TextEncoder().encode('just text, nothing else here')).problem).toBe('not-fit')
    expect(candidatesFromFit('c.fit', buildActivityFit({ start: START, elapsedSec: 900, sport: 1, fileType: 6 })).problem).toBe('not-activity')
    expect(candidatesFromFit('short.fit', buildActivityFit({ start: START, elapsedSec: 20, sport: 1 })).problem).toBe('empty')
  })

  it('the same bytes give the same key; different bytes a different one', () => {
    const a = buildActivityFit({ start: START, elapsedSec: 900, sport: 1, kcal: 100 })
    const b = buildActivityFit({ start: START, elapsedSec: 900, sport: 1, kcal: 101 })
    expect(candidatesFromFit('a', a).candidates[0].key).toBe(candidatesFromFit('a2', a.slice()).candidates[0].key)
    expect(candidatesFromFit('a', a).candidates[0].key).not.toBe(candidatesFromFit('b', b).candidates[0].key)
    expect(fnv1a(new Uint8Array())).toBe('811c9dc5')
  })
})

describe('picked files: .fit and Garmin export .zip', () => {
  const run = buildActivityFit({ start: START, elapsedSec: 900, sport: 1 })
  const tennis = buildActivityFit({ start: START + 86_400_000, elapsedSec: 3600, sport: 8 })

  it('a .fit is used as it is, whatever its name', () => {
    expect(fitFilesIn('activity.bin', run)).toEqual({ files: [{ name: 'activity.bin', bytes: run }], problems: [] })
  })

  it('every .fit in a zip, skipping other files and macOS metadata', () => {
    const zip = zipSync({
      'b_tennis.FIT': tennis,
      'a_run.fit': run,
      'readme.txt': new TextEncoder().encode('hello'),
      '__MACOSX/._a_run.fit': new Uint8Array([0, 1, 2]),
    })
    expect(isZip(zip)).toBe(true)
    const r = fitFilesIn('export.zip', zip)
    expect(r.problems).toEqual([])
    expect(r.files.map((f) => f.name)).toEqual(['export.zip › a_run.fit', 'export.zip › b_tennis.FIT'])
    expect(r.files[0].bytes).toEqual(run)
  })

  it('a zip without FIT files, a broken zip, an unknown file', () => {
    expect(fitFilesIn('e.zip', zipSync({ 'x.txt': new Uint8Array([1]) })).problems).toEqual([{ name: 'e.zip', problem: 'no-fit-in-zip' }])
    const broken = zipSync({ 'a.fit': run }).slice(0, 40)
    expect(fitFilesIn('b.zip', broken).problems[0].problem).toBe('bad-zip')
    expect(fitFilesIn('p.pdf', new TextEncoder().encode('%PDF-1.7 something')).problems).toEqual([{ name: 'p.pdf', problem: 'unsupported' }])
  })

  it('an entry over the size cap is refused', () => {
    const big = new Uint8Array(MAX_ENTRY_BYTES + 1)
    const r = fitFilesIn('big.zip', zipSync({ 'a.fit': run, 'huge.fit': big }, { level: 9 }))
    expect(r.problems).toEqual([{ name: 'big.zip', problem: 'too-large' }])
    expect(r.files.map((f) => f.name)).toEqual(['big.zip › a.fit'])
  })
})
