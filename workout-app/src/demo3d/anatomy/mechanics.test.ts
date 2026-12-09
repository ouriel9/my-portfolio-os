/**
 * Muscle length from the solved pose (V3-SPEC §8.1, §8.5): the computed shortening / lengthening /
 * stretched signal, kept apart from the cited activation; and the optional bulge, capped at 6 mm.
 */
import { describe, expect, it } from 'vitest'
import { MUSCLE_DEFS, type MuscleDef, bandsOf, insetOf } from '@/data/anatomy/muscles'
import { getClip } from '../clips/registry'
import { evaluateClip } from '../clips/evaluate'
import { REST_POSE } from '../rig/body'
import { sideMuscles } from './ids'
import { HOLD_RATE, INSET_SLOT, MAX_BULGE, MuscleMechanics, STRETCHED, bulgeOffset, classify, lengthCurve, measuredRegions, muscleLength } from './mechanics'

const pecs = sideMuscles(REST_POSE.frames)

function curve(clipId: string, n = 48) {
  const clip = getClip(clipId)!
  return Array.from({ length: n }, (_, i) => {
    const e = evaluateClip(clip, i / n)
    return { t: i / n, e, ratio: muscleLength(pecs[0], e.solved.frames) / muscleLength(pecs[0], REST_POSE.frames) }
  })
}

describe('muscle mechanics', () => {
  it('the pec is longest with the bar on the chest and shortest at lockout (bench press)', () => {
    const c = curve('barbell-bench-press')
    const bottom = c.reduce((a, b) => (b.e.solved.angles.lElbow > a.e.solved.angles.lElbow ? b : a))
    const top = c.reduce((a, b) => (b.e.solved.angles.lElbow < a.e.solved.angles.lElbow ? b : a))
    expect(bottom.ratio).toBeGreaterThan(top.ratio + 0.2)
    expect(bottom.ratio).toBeGreaterThan(STRETCHED) // the stretched position of the lift
    expect(Math.max(...c.map((x) => x.ratio))).toBeCloseTo(bottom.ratio, 1)
  })

  it('shortens while the bar goes up and lengthens while it comes down', () => {
    const clip = getClip('barbell-bench-press')!
    const mech = new MuscleMechanics(pecs, REST_POSE.frames)
    const c = curve('barbell-bench-press', 96)
    const signals: { elbowRate: number; action: string }[] = []
    const dt = clip.durationSec / 96
    let prevElbow = c[0].e.solved.angles.lElbow
    mech.update(c[0].e.solved, 0)
    for (const x of c.slice(1)) {
      mech.update(x.e.solved, dt)
      const elbow = x.e.solved.angles.lElbow
      // band 1: the sternocostal part (u 0.3 … 0.85), the middle of the fan
      signals.push({ elbowRate: (elbow - prevElbow) / dt, action: mech.signal(pecs[0].id, 1).action })
      prevElbow = elbow
    }
    // pressing (elbows extending fast) → shortening; lowering (elbows flexing fast) → lengthening
    const pressing = signals.filter((s) => s.elbowRate < -40)
    const lowering = signals.filter((s) => s.elbowRate > 40)
    expect(pressing.length).toBeGreaterThan(3)
    expect(lowering.length).toBeGreaterThan(3)
    expect(pressing.filter((s) => s.action === 'shortening').length / pressing.length).toBeGreaterThan(0.7)
    expect(lowering.filter((s) => s.action === 'lengthening').length / lowering.length).toBeGreaterThan(0.7)
  })

  it('the cable crossover shortens the pec toward the end of the fly', () => {
    const r = lengthCurve(pecs[0], REST_POSE.frames, (t) => evaluateClip(getClip('cable-crossover')!, t).solved)
    expect(Math.max(...r) - Math.min(...r)).toBeGreaterThan(0.15)
  })

  it('classifies the rate and the stretch', () => {
    expect(classify(1, -2 * HOLD_RATE).action).toBe('shortening')
    expect(classify(1, 2 * HOLD_RATE).action).toBe('lengthening')
    expect(classify(1, HOLD_RATE / 2).action).toBe('holding')
    expect(classify(STRETCHED + 0.01, 0).stretched).toBe(true)
    expect(classify(1, 0).stretched).toBe(false)
  })

  it('a still (dt = 0) resets the rates; the state packs two vec4 per muscle id, one component per band and the inset', () => {
    const mech = new MuscleMechanics(pecs, REST_POSE.frames)
    mech.update(REST_POSE, 0)
    expect(mech.state.length).toBe(pecs.length * 8)
    for (const m of pecs) {
      const bands = bandsOf(m.def).length
      for (let b = 0; b < 4; b++) {
        expect(mech.state[m.id * 8 + b], `${m.def.id}.${m.side} slot ${b}`).toBeCloseTo(1, 5) // L / L_rest at the bind pose
        expect(mech.state[m.id * 8 + 4 + b]).toBe(0) // dL/dt of a still
      }
      expect(bands).toBeLessThanOrEqual(3)
    }
  })

  it('measures the medial head of the triceps on its own line (slot 3): it does not take the long head\'s state', () => {
    const tri = pecs.find((m) => m.def.id === 'triceps-brachii' && m.side === 'l')!
    expect(insetOf(tri.def)?.id).toBe('triceps.medial')
    const slots = measuredRegions(tri.def)
    expect(slots.map((r) => r?.id)).toEqual(['triceps.long', 'triceps.lateral', undefined, 'triceps.medial'])
    for (const m of pecs) if (m.def.id !== 'triceps-brachii') expect(measuredRegions(m.def)[INSET_SLOT], m.def.id).toBeUndefined()
    // overhead extension: the long head crosses the flexed shoulder and stays long; the medial head
    // (humerus → olecranon) follows the elbow alone
    const clip = getClip('overhead-cable-triceps-extension')!
    const mech = new MuscleMechanics(pecs, REST_POSE.frames)
    let maxGap = 0
    for (let i = 0; i < 24; i++) {
      mech.update(evaluateClip(clip, i / 24).solved, i === 0 ? 0 : clip.durationSec / 24)
      const long = mech.state[tri.id * 8 + 0]
      const medial = mech.state[tri.id * 8 + INSET_SLOT]
      expect(Number.isFinite(medial)).toBe(true)
      maxGap = Math.max(maxGap, long - medial)
    }
    expect(maxGap).toBeGreaterThan(0.05)
  })

  it('the bulge is off for the pec (§8.1 lists the muscles that bulge) and never exceeds 6 mm', () => {
    expect(MUSCLE_DEFS[0].bulge).toBe(0)
    expect(bulgeOffset(MUSCLE_DEFS[0], 1, 0.6)).toBe(0)
    const thick: MuscleDef = { ...MUSCLE_DEFS[0], bulge: 4, belly: { ...MUSCLE_DEFS[0].belly, thickness: 0.025 } }
    for (const ratio of [0.3, 0.6, 0.8, 1, 1.2, 2]) expect(Math.abs(bulgeOffset(thick, 1, ratio))).toBeLessThanOrEqual(MAX_BULGE)
    expect(bulgeOffset(thick, 1, 0.7)).toBeGreaterThan(0) // shorter → thicker
    expect(bulgeOffset(thick, 1, 1.3)).toBeLessThan(0)
  })
})
