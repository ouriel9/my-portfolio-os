// @vitest-environment node
/**
 * Clip-accuracy audit (V3-SPEC §8.8): every clip's key joints stay within a documented,
 * cited range (± 5°), and bars stay over the mid-foot where the clip has one. The same check
 * runs inside `validateClip` (validate.test.ts); this file reports it per clip, pins the waived
 * expectations, checks the source table and sanity-checks the angle measures themselves.
 * The audit table: docs/v3-research/clip-audit.md.
 */
import { describe, expect, it } from 'vitest'
import { listClips } from './clips/registry'
import { checkClipExpectations, expectLabel, isPathExpect, ROM_TOLERANCE_DEG } from './clips/rom'
import { ROM_SOURCES, type RomSourceId } from './clips/rom-sources'
import { solvePose, type PoseSpec } from './rig/pose'
import { ROM_JOINTS, SIDED_JOINTS, measureJoint } from './rig/rom'

/** Expectations a clip is known to miss, each with its cited reason in the clip file (`waive`). */
const WAIVED = ['barbell-bent-over-row: forearmIncline (l) end']

const clips = listClips().filter((c) => c.id !== 'idle-stand')

describe('clip ranges of motion (V3-SPEC §8.8)', () => {
  it('the tolerance is the spec value', () => {
    expect(ROM_TOLERANCE_DEG).toBe(5)
  })

  it('every exercise clip declares its key joints with cited sources', () => {
    expect(clips.length).toBe(44)
    for (const c of clips) {
      const list = c.expect ?? []
      expect(list.length, c.id).toBeGreaterThanOrEqual(3)
      for (const e of list) {
        expect(e.source.length, `${c.id} ${expectLabel(e)}`).toBeGreaterThan(0)
        expect(e.note.length, `${c.id} ${expectLabel(e)}`).toBeGreaterThan(10)
        if (!isPathExpect(e)) {
          expect(e.min, `${c.id} ${expectLabel(e)}`).toBeLessThanOrEqual(e.max)
          expect(ROM_JOINTS).toContain(e.joint)
          if (e.side) expect(SIDED_JOINTS.has(e.joint), `${c.id} ${expectLabel(e)}: side on an unsided joint`).toBe(true)
        } else {
          expect(e.max).toBeGreaterThan(0)
          expect(Object.keys(c.props)).toContain(e.prop)
        }
      }
    }
  })

  for (const c of clips) {
    it(`${c.id} stays inside its documented ranges`, () => {
      const results = checkClipExpectations(c)
      const bad = results.filter((r) => !r.ok && !r.waived).map((r) => r.message)
      expect(bad, bad.join('\n')).toEqual([])
      // a waiver is only allowed while the clip really misses the range
      for (const r of results.filter((x) => x.waived)) expect(r.ok, `${c.id}: ${r.message} passes now: drop the waiver`).toBe(false)
    })
  }

  it('the waived expectations are exactly the documented ones', () => {
    const waived = clips.flatMap((c) => (c.expect ?? []).filter((e) => e.waive).map((e) => `${c.id}: ${expectLabel(e)}`))
    expect(waived.sort()).toEqual([...WAIVED].sort())
    for (const c of clips) {
      for (const e of c.expect ?? []) {
        if (!e.waive) continue
        expect(e.waive.length).toBeGreaterThan(80)
        // the reason cites a source of the table, by its id in brackets
        const cited = [...e.waive.matchAll(/\[([a-z0-9]+)\]/gi)].map((m) => m[1])
        expect(cited.length, `${c.id} ${expectLabel(e)}: the waiver cites no source`).toBeGreaterThan(0)
        for (const id of cited) expect(Object.keys(ROM_SOURCES), `${c.id}: [${id}]`).toContain(id)
      }
    }
  })

  it('the main lifts keep the bar within 5 cm of the mid-foot', () => {
    const withPath = clips.filter((c) => (c.expect ?? []).some(isPathExpect)).map((c) => c.id)
    expect(withPath.sort()).toEqual(
      ['barbell-back-squat', 'barbell-bent-over-row', 'conventional-deadlift', 'romanian-deadlift', 'standing-overhead-press'].sort(),
    )
  })
})

describe('range-of-motion sources', () => {
  it('every source has a citation, a link and a check level, and is used', () => {
    const used = new Set<RomSourceId>()
    for (const c of clips) for (const e of c.expect ?? []) for (const s of e.source) used.add(s)
    for (const [id, s] of Object.entries(ROM_SOURCES)) {
      expect(s.cite.length, id).toBeGreaterThan(10)
      expect(s.url.length, id).toBeGreaterThan(5)
      expect(['repo', 'reported', 'recalled'], id).toContain(s.checked)
      expect(s.supports.length, id).toBeGreaterThan(20)
      const waivers = clips.flatMap((c) => (c.expect ?? []).map((e) => e.waive ?? ''))
      if ('waiverOnly' in s) expect(waivers.some((w) => w.includes(`[${id}]`)), `${id} is not cited by any waiver`).toBe(true)
      else if (!('gapOnly' in s)) expect(used.has(id as RomSourceId), `${id} is not cited by any clip`).toBe(true)
    }
  })

  it('only repository texts are marked as checked in the repo', () => {
    for (const [id, s] of Object.entries(ROM_SOURCES)) if (s.checked === 'repo') expect(s.url.startsWith('workout-app/'), id).toBe(true)
  })
})

describe('angle measures', () => {
  const near = (v: number, want: number, tol = 1.5) => expect(Math.abs(v - want), `${v.toFixed(2)} vs ${want}`).toBeLessThan(tol)
  const stand: PoseSpec = {
    root: { pos: [0, 0.95, 0] },
    arms: { l: { fk: { flex: 0, abduct: 0, elbow: 0 } }, r: { fk: { flex: 0, abduct: 0, elbow: 0 } } },
    legs: { l: { fk: { flex: 0, abduct: 0, knee: 0 } }, r: { fk: { flex: 0, abduct: 0, knee: 0 } } },
  }

  it('read zero in the neutral standing pose', () => {
    const s = solvePose(stand)
    for (const j of ['hipFlex', 'hipAbduct', 'kneeFlex', 'elbowFlex', 'shoulderElev', 'upperArmIncline', 'thighIncline', 'trunkIncline', 'spineFlex', 'spineLateral', 'clavicleProtraction', 'forearmIncline'] as const) {
      near(measureJoint(s, j), 0, 3)
    }
  })

  it('follow the forward kinematics they measure', () => {
    const abd = solvePose({ ...stand, arms: { l: { fk: { abduct: 90, elbow: 0 } }, r: { fk: { flex: 90, elbow: 0 } } } })
    near(measureJoint(abd, 'shoulderAbduct', 'l'), 90, 3)
    near(measureJoint(abd, 'shoulderElev', 'l'), 90, 3)
    near(measureJoint(abd, 'shoulderHoriz', 'l'), 90, 3)
    near(measureJoint(abd, 'shoulderFlex', 'r'), 90, 3)
    near(measureJoint(abd, 'shoulderHoriz', 'r'), 0, 3)
    const hip = solvePose({ ...stand, legs: { l: { fk: { flex: 90, knee: 90 } }, r: { fk: { abduct: 30, knee: 0 } } } })
    near(measureJoint(hip, 'hipFlex', 'l'), 90, 3)
    near(measureJoint(hip, 'kneeFlex', 'l'), 90, 1)
    near(measureJoint(hip, 'thighIncline', 'l'), 90, 3)
    near(measureJoint(hip, 'hipAbduct', 'r'), 30, 3)
    const lean = solvePose({ ...stand, root: { pos: [0, 0.95, 0], pitch: 40 } })
    near(measureJoint(lean, 'trunkIncline'), 40, 3)
    near(measureJoint(lean, 'trunkThigh', 'l'), 0, 3) // FK legs pitch with the pelvis
    near(measureJoint(hip, 'trunkThigh', 'l'), 90, 3)
    const curl = solvePose({ ...stand, spine: { flex: 30 } })
    near(measureJoint(curl, 'spineFlex'), 30, 3)
  })

  it('see shoulder-blade travel as clavicle protraction and retraction', () => {
    const fwd = solvePose({ ...stand, scapula: { l: { protraction: 1 } } })
    const back = solvePose({ ...stand, scapula: { l: { protraction: -1 } } })
    expect(measureJoint(fwd, 'clavicleProtraction', 'l')).toBeGreaterThan(10)
    expect(measureJoint(back, 'clavicleProtraction', 'l')).toBeLessThan(-10)
  })
})
