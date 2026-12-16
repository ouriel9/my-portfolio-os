// @vitest-environment node
/**
 * The owner's set-up corrections (docs/V2-SPEC.md §0–§2) and the content requests
 * (docs/v2-requests/content-*.md) pinned to the clips: pulley heights relative to the body,
 * the crossed reverse fly, the 65° bench of the seated curls, lockouts and joint angles the cue
 * diagrams describe. A clip edit that drifts away from them fails here, not in a cue sheet.
 */
import { describe, expect, it } from 'vitest'
import { getClip } from './registry'
import { evaluateClip } from './evaluate'
import { landmark } from '../rig/landmarks'
import { HEIGHT, LEG_PROFILE, sampleLimb } from '../rig/proportions'
import type { V3 } from '../rig/math'
import type { AnyClip } from './types'
import { Bench } from '../props'
import { CURL_BENCH_ANGLE } from './seated-dumbbell-curl'

const RAD = 180 / Math.PI
const sub = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
const dot = (a: V3, b: V3) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
const len = (a: V3) => Math.hypot(a[0], a[1], a[2])
const angle = (a: V3, b: V3) => Math.acos(Math.max(-1, Math.min(1, dot(a, b) / len(a) / len(b)))) * RAD
const clip = (id: string): AnyClip => {
  const c = getClip(id)
  if (!c) throw new Error(`no clip ${id}`)
  return c
}
const samples = (n: number) => Array.from({ length: n }, (_, i) => i / n)
/** The acromion (top of the shoulder) sits ~4–5 cm above the glenohumeral joint centre the rig solves. */
const ACROMION_ABOVE_JOINT = 0.045

/** Every pulley anchor of the clip's props at t = 0 (world). */
function pulleys(c: AnyClip): V3[] {
  const e = evaluateClip(c, 0)
  const out: V3[] = []
  for (const [k, m] of Object.entries(c.props)) {
    const a = (m as { anchors(s: unknown): Record<string, { p: V3 }> }).anchors(e.propStates[k])
    for (const [name, an] of Object.entries(a)) if (name.startsWith('pulley')) out.push(an.p)
  }
  return out
}

function segDist(p: V3, a: V3, b: V3) {
  const ab = sub(b, a)
  const t = Math.max(0, Math.min(1, dot(sub(p, a), ab) / dot(ab, ab)))
  return len(sub(p, [a[0] + ab[0] * t, a[1] + ab[1] * t, a[2] + ab[2] * t]))
}

describe('pulley heights (spec §2, relative to the body)', () => {
  it('rope pushdown: the top hole', () => {
    const [p] = pulleys(clip('rope-triceps-pushdown'))
    expect(p[1]).toBeGreaterThan(2.05)
  })
  it('overhead cable triceps extension: chest height (1.20–1.30 m at 1.78 m, D65), back to the tower', () => {
    const c = clip('overhead-cable-triceps-extension')
    const [p] = pulleys(c)
    expect(p[1]).toBeGreaterThan(0.67 * HEIGHT)
    expect(p[1]).toBeLessThan(0.74 * HEIGHT)
    // the tower is behind the lifter (the chest faces away from it)
    const s = evaluateClip(c, 0).solved
    expect(dot(sub(p, s.joints.thorax), s.frames.thorax.z)).toBeLessThan(0)
    // the cable resists the elbow all the way: it is shortest at the deep stretch (t = 0) and
    // lengthens through the extension to lockout, so the stack never drops while the elbow opens
    const tower = c.props.tower as { anchors(s: unknown): Record<string, { p: V3 }> }
    const cable = (t: number) => {
      const a = tower.anchors(evaluateClip(c, t).propStates.tower)
      return len(sub(a.connect.p, a.pulley.p))
    }
    const end = c.phases[1].at
    let prev = cable(0)
    for (let i = 1; i <= 12; i++) {
      const now = cable((end * i) / 12)
      expect(now).toBeGreaterThan(prev - 1e-4)
      prev = now
    }
  })
  it('cable lateral raise: both pulleys at the floor', () => {
    const ps = pulleys(clip('cable-lateral-raise-bilateral'))
    expect(ps).toHaveLength(2)
    for (const p of ps) expect(p[1]).toBeLessThan(0.25)
  })
  it('face pull: forehead / eye height, clearly above the shoulders and below the top of the head', () => {
    const c = clip('face-pull')
    const [p] = pulleys(c)
    const sh = evaluateClip(c, 0).solved.joints.lShoulder
    expect(p[1]).toBeGreaterThan(0.92 * HEIGHT)
    expect(p[1]).toBeLessThan(0.97 * HEIGHT)
    expect(p[1] - sh[1]).toBeGreaterThan(0.15)
  })
  it('cable crossover: both pulleys above the head', () => {
    const ps = pulleys(clip('cable-crossover'))
    expect(ps).toHaveLength(2)
    for (const p of ps) expect(p[1]).toBeGreaterThan(HEIGHT + 0.1)
  })
})

describe('cable reverse fly (spec §0, §1.4)', () => {
  const c = clip('cable-reverse-fly')
  it('two pulleys 8–10 cm above the acromion line (≈ the shoulder-joint centre + 4.5 cm)', () => {
    const ps = pulleys(c)
    const sh = evaluateClip(c, 0).solved.joints.lShoulder
    const acromion = sh[1] + ACROMION_ABOVE_JOINT
    expect(ps).toHaveLength(2)
    for (const p of ps) {
      expect(p[1] - acromion).toBeGreaterThanOrEqual(0.075)
      expect(p[1] - acromion).toBeLessThanOrEqual(0.105)
    }
  })
  it('cables crossed: each hand holds the other tower', () => {
    const pairs = (c.contacts ?? []).map((k) => `${k.landmark}>${k.anchor}`)
    expect(pairs).toContain('lGrip>gripR')
    expect(pairs).toContain('rGrip>gripL')
  })
  it('soft, fixed elbows; out to a T at shoulder height; back to crossed in front', () => {
    for (const t of samples(24)) {
      const s = evaluateClip(c, t).solved
      expect(s.angles.lElbow).toBeGreaterThan(9)
      expect(s.angles.lElbow).toBeLessThan(16)
      expect(Math.abs(s.joints.lGrip[1] - s.joints.lShoulder[1])).toBeLessThan(0.05)
    }
    const hold = c.phases[1].at + (c.phases[2].at - c.phases[1].at) / 2
    const T = evaluateClip(c, hold).solved.joints
    expect(T.lGrip[0] - T.lShoulder[0]).toBeGreaterThan(0.55) // arm out to the side
    expect(Math.abs(T.lElbow[2] - T.lShoulder[2])).toBeLessThan(0.02) // upper arm in the frontal plane, not behind it
    expect(T.lGrip[2] - T.lShoulder[2]).toBeGreaterThan(0) // the hand past the soft elbow, in front of the plane
    expect(T.lGrip[2] - T.lShoulder[2]).toBeLessThan(0.1)
    const X = evaluateClip(c, 0).solved.joints
    expect(X.lGrip[0]).toBeLessThan(0) // the left hand crosses past the midline
    expect(X.rGrip[0]).toBeGreaterThan(0)
  })
  it('the cables clear the face and the chest over the whole rep', () => {
    for (const t of samples(48)) {
      const e = evaluateClip(c, t)
      const a = (c.props.cross as { anchors(s: unknown): Record<string, { p: V3 }> }).anchors(e.propStates.cross)
      const head = e.solved.frames.head
      const face: V3 = [head.o[0] + head.z[0] * 0.1, head.o[1] + head.z[1] * 0.1 + 0.06, head.o[2] + head.z[2] * 0.1]
      const chest = landmark(e.solved, 'chest')
      for (const [g, p] of [['gripL', 'pulleyL'], ['gripR', 'pulleyR']]) {
        expect(segDist(face, a[g].p, a[p].p)).toBeGreaterThan(0.1)
        expect(segDist(chest, a[g].p, a[p].p)).toBeGreaterThan(0.1)
      }
    }
  })
})

/** Points on a dumbbell's two heads (discs at ±0.105 along the handle, radius 0.075). */
function dumbbellPoints(center: V3, axis: V3): V3[] {
  const a: V3 = [axis[0] / len(axis), axis[1] / len(axis), axis[2] / len(axis)]
  const ref: V3 = Math.abs(a[1]) < 0.9 ? [0, 1, 0] : [1, 0, 0]
  const u0: V3 = [a[1] * ref[2] - a[2] * ref[1], a[2] * ref[0] - a[0] * ref[2], a[0] * ref[1] - a[1] * ref[0]]
  const u: V3 = [u0[0] / len(u0), u0[1] / len(u0), u0[2] / len(u0)]
  const v: V3 = [a[1] * u[2] - a[2] * u[1], a[2] * u[0] - a[0] * u[2], a[0] * u[1] - a[1] * u[0]]
  const out: V3[] = []
  for (const s of [-1, 1])
    for (const off of [0.076, 0.134]) {
      const c: V3 = [center[0] + a[0] * s * off, center[1] + a[1] * s * off, center[2] + a[2] * s * off]
      for (let i = 0; i < 16; i++) {
        const th = (i / 16) * Math.PI * 2
        const r = (k: number) => c[k] + 0.075 * (Math.cos(th) * u[k] + Math.sin(th) * v[k])
        out.push([r(0), r(1), r(2)])
      }
    }
  return out
}
/** Signed distance to an oriented box (centre, unit axes, half sizes). */
function boxDist(p: V3, c: V3, ax: [V3, V3, V3], h: V3) {
  const r = sub(p, c)
  const q = ax.map((a, i) => Math.abs(dot(r, a)) - h[i])
  const out = Math.hypot(...q.map((x) => Math.max(0, x)))
  return out > 0 ? out : Math.max(...q)
}

describe('seated incline curls on a 65° bench (spec §0, §1.3)', () => {
  for (const id of ['seated-dumbbell-curl', 'seated-hammer-curl']) {
    const c = clip(id)
    const bench = c.props.bench as Bench
    it(`${id}: adjustable bench, seat at its lowest (flat), backrest ≈ 65°`, () => {
      expect(bench).toBeInstanceOf(Bench)
      expect(CURL_BENCH_ANGLE).toBe(65)
      expect(bench.angle).toBe(65)
      expect(bench.seatAngle).toBe(0)
      const pads = (c.contacts ?? []).filter((k) => k.prop === 'bench').map((k) => `${k.landmark}>${k.anchor}`)
      expect(pads).toEqual(expect.arrayContaining(['sitBones>seatPad', 'upperBack>backPad', 'headBack>backPad']))
    })
    it(`${id}: trunk ~25° back from vertical; upper arms hang vertically and stay still`, () => {
      const s0 = evaluateClip(c, 0).solved
      const recline = angle(s0.frames.thorax.y, [0, 1, 0])
      expect(recline).toBeGreaterThan(18)
      expect(recline).toBeLessThan(32)
      for (const t of samples(24)) {
        const j = evaluateClip(c, t).solved.joints
        const ua = sub(j.lElbow, j.lShoulder)
        const tilt = Math.atan2(ua[2], -ua[1]) * RAD // + = elbow ahead of the shoulder (world)
        expect(tilt).toBeGreaterThan(-3)
        expect(tilt).toBeLessThan(10)
      }
      expect(Math.abs(Math.atan2(sub(s0.joints.lElbow, s0.joints.lShoulder)[2], -sub(s0.joints.lElbow, s0.joints.lShoulder)[1]) * RAD)).toBeLessThan(2)
      expect(s0.angles.lElbow).toBeLessThan(10) // arms straight at the bottom (phase 0)
    })
    it(`${id}: phase 0.33 is inside the top squeeze (forearms short of vertical)`, () => {
      const [, hold, back] = c.phases
      expect(0.33).toBeGreaterThan(hold.at)
      expect(0.33).toBeLessThan(back.at)
      const j = evaluateClip(c, 0.33).solved
      expect(j.angles.lElbow).toBeGreaterThan(128)
      const fore = angle(sub(j.joints.lWrist, j.joints.lElbow), [0, 1, 0])
      expect(fore).toBeGreaterThan(30)
      expect(fore).toBeLessThan(50)
    })
    it(`${id}: the dumbbells clear the seat, the back pad and the thighs`, () => {
      const A = bench.angle / RAD
      const N: V3 = [0, Math.cos(A), Math.sin(A)]
      const D: V3 = [0, Math.sin(A), -Math.cos(A)]
      const hinge = bench.padPoint(0)
      const padC: V3 = [0, hinge[1] + D[1] * 0.432 - N[1] * 0.0325, hinge[2] + D[2] * 0.432 - N[2] * 0.0325]
      for (const t of samples(64)) {
        const e = evaluateClip(c, t)
        const j = e.solved.joints
        for (const side of ['L', 'R'] as const) {
          const st = e.propStates[`db${side}`] as { center: V3; axis: V3 }
          for (const p of dumbbellPoints(st.center, st.axis)) {
            expect(boxDist(p, [0, hinge[1] - 0.0325, hinge[2] + 0.177], [[1, 0, 0], [0, 1, 0], [0, 0, 1]], [0.135, 0.0325, 0.165])).toBeGreaterThan(0)
            expect(boxDist(p, padC, [[1, 0, 0], N, D], [0.135, 0.0325, 0.42])).toBeGreaterThan(0)
            const hip = side === 'L' ? j.lHip : j.rHip
            const knee = side === 'L' ? j.lKnee : j.rKnee
            const ab = sub(knee, hip)
            const u = Math.max(0, Math.min(1, dot(sub(p, hip), ab) / dot(ab, ab)))
            const st2 = sampleLimb(LEG_PROFILE, u * len(ab))
            expect(segDist(p, hip, knee) - Math.max(st2.rl, st2.rap)).toBeGreaterThan(0)
          }
        }
      }
    })
  }
})

describe('content requests (docs/v2-requests/content-*.md)', () => {
  it('standing overhead press: wrists bent back only slightly in the rack (L1 #1)', () => {
    const s = evaluateClip(clip('standing-overhead-press'), 0.95).solved
    const ext = angle(sub(s.joints.lWrist, s.joints.lElbow), s.frames.lHand.y)
    expect(ext).toBeLessThan(35)
    expect(s.angles.lElbow).toBeLessThan(149)
  })
  it('dumbbell bench press: upper arms ~55–60° from the torso at the bottom, forearms vertical (L1 #2)', () => {
    const s = evaluateClip(clip('dumbbell-bench-press'), 0.59).solved
    const ua = sub(s.joints.lElbow, s.joints.lShoulder)
    const a = angle(ua, [-s.frames.thorax.y[0], -s.frames.thorax.y[1], -s.frames.thorax.y[2]])
    expect(a).toBeGreaterThan(54)
    expect(a).toBeLessThan(62)
    expect(angle(sub(s.joints.lWrist, s.joints.lElbow), [0, 1, 0])).toBeLessThan(5)
  })
  it('push-up: arms straight at the top (L2 #1); at the bottom the hands are under the elbows with a ~40° flare (L2 #2)', () => {
    const c = clip('push-up')
    for (const t of [0, 0.96]) expect(evaluateClip(c, t).solved.angles.lElbow).toBeLessThan(8)
    const s = evaluateClip(c, 0.58).solved
    const j = s.joints
    const fore = sub(j.lWrist, j.lElbow)
    expect(Math.abs(Math.atan2(fore[0], -fore[1]) * RAD)).toBeLessThan(11) // front view lean
    expect(Math.abs(Math.atan2(fore[2], -fore[1]) * RAD)).toBeLessThan(13) // side view lean
    expect(Math.abs(j.lElbow[0] - j.lWrist[0])).toBeLessThan(0.05) // elbow within 5 cm of over the wrist
    const up = s.frames.thorax.y
    const flare = angle(sub(j.lElbow, j.lShoulder), [-up[0], -up[1], -up[2]])
    expect(flare).toBeGreaterThan(35)
    expect(flare).toBeLessThan(45)
    // both hands (palm ~9 cm wide) rest on the mat, not over its edges
    const mat = c.props.mat as unknown as { width: number }
    for (const t of samples(24))
      for (const w of [evaluateClip(c, t).solved.joints.lWrist, evaluateClip(c, t).solved.joints.rWrist])
        expect(Math.abs(w[0]) + 0.05).toBeLessThan(mat.width / 2)
  })
  it('face pull: the pulley level is between the eyes and the top of the head (P2 #1)', () => {
    const c = clip('face-pull')
    const [p] = pulleys(c)
    const head = evaluateClip(c, 0.96).solved.joints.headPivot
    expect(p[1]).toBeGreaterThan(head[1] + 0.06)
    expect(p[1]).toBeLessThan(head[1] + 0.18)
  })
})
