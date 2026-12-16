/**
 * Items lying or sitting on the floor (docs/v3-research/stretching.md §6.2): the modified sleeper
 * stretch (2), the supine hamstring stretch with the hands behind the thigh instead of a strap (7,
 * V3-SPEC decision 40), the supine figure-4 (8) and the 90/90 switches (14). Left side = the arm on
 * the floor, the raised leg, the crossed leg.
 */
import { floor9090, mirrorPose, palmOn, restAt, sideLying, sideLyingHeight, supine } from '../../rig/ground-poses'
import { type V3, add, addScaled, cross, normalize, rejectFrom, scale, sub } from '../../rig/math'
import { type PoseSpec, type RootSpec, type Side, type SolvedPose, solvePose } from '../../rig/pose'
import { FOREARM, THIGH, UPPER_ARM } from '../../rig/proportions'
import { bonesOf } from '../../rig/skin-probe'
import { facing, thighSurface } from './parts'
import type { StretchStillDef } from './types'

/* ───────────────────────── 2. modified sleeper ───────────────────────── */

export const sleeperModified: StretchStillDef = {
  item: 2,
  slug: 'sleeper-modified',
  title: 'Modified sleeper stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the arm on the floor',
  stretched: [{ muscle: 'rear-delts', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 82, elevationDeg: 26 },
  closeOn: ['lShoulder', 'rShoulder', 'lElbow', 'lWrist', 'rElbow', 'rWrist', 'headPivot', 'pelvis', 'lKnee', 'rKnee'],
  frames: () => {
    // on the left side, rolled back 25°, knees bent for balance
    const legs: PoseSpec['legs'] = { l: { fk: { flex: 42, knee: 70 }, ankleFlex: -12 }, r: { fk: { flex: 36, knee: 64 }, ankleFlex: -12 } }
    // the bottom upper arm out in front at shoulder height, resting on the floor; elbow bent 90°
    const build = (y: number, ey: number, ease = 38): { pose: PoseSpec; E: V3; W: V3; u: V3 } => {
      const body = sideLying({ rollBack: 25, legs, y })
      const S = solvePose(body).joints.lShoulder
      const dy = Math.max(-0.95, Math.min(0.95, (ey - S[1]) / UPPER_ARM))
      const E: V3 = [S[0] + UPPER_ARM * Math.sqrt(1 - dy * dy), ey, S[2]]
      // the forearm from pointing at the ceiling eased toward the floor on the feet side (internal rotation)
      const a = (ease * Math.PI) / 180
      // at a right angle to the upper arm (which slopes down to the floor)
      const u: V3 = normalize(rejectFrom([0, Math.cos(a), Math.sin(a)], sub(E, S)))
      const W = addScaled(E, u, FOREARM)
      const pose: PoseSpec = { ...body, arms: { l: { wrist: W, poleTarget: add(E, [0.3, -0.2, 0]), palm: [1, 0, 0], hand: 'relaxed' } } }
      return { pose, E, W, u }
    }
    // the body lies on its shoulder (the trunk, or the top of the upper arm, whichever is lower),
    // then the elbow comes down to the floor
    const y0 = sideLyingHeight({ rollBack: 25 })
    const y = restAt((v) => build(v, v).pose, bonesOf('lUpperArm', 'lGirdle'), y0, y0 + 0.2)
    const ey = restAt((e) => build(y, e).pose, bonesOf('lUpperArm'), 0.0, 0.3)
    const { pose: withL, E, u } = build(y, ey)
    // the top hand on the forearm just below the wrist, easing it down toward the feet
    const push: V3 = normalize(rejectFrom([0, -1, 1], u))
    const at = addScaled(addScaled(E, u, FOREARM - 0.05), push, -0.03)
    const fingers = facing(normalize(cross(u, push)), [1, 0, 0])
    const rArm = palmOn(withL, 'r', at, push, fingers, { pole: [0.3, -0.4, -1], poleSpace: 'body' })
    return [{ pose: { ...withL, arms: { ...withL.arms, r: rArm } } }]
  },
}

/* ───────────────────────── hands behind a thigh (7, 8) ───────────────────────── */

/**
 * Both palms on the back of a raised thigh `along` its length, one on each side of it, the
 * fingers wrapping around: `back` is the thigh's back (hamstring) direction.
 */
function handsBehindThigh(base: PoseSpec, s: SolvedPose, leg: Side, along: number, back: V3, pole: { l: V3; r: V3 }): PoseSpec {
  const hip = s.joints[`${leg}Hip`]
  const knee = s.joints[`${leg}Knee`]
  const axis = normalize(sub(knee, hip))
  const b = normalize(rejectFrom(back, axis))
  const side = normalize(cross(axis, b))
  const place = (hand: Side, p: PoseSpec) => {
    const out = facing(side, [hand === 'l' ? 1 : -1, 0, 0])
    const sp = thighSurface(hip, knee, along, add(scale(b, 0.75), scale(out, 0.66)))
    // the fingers wrap around the back of the thigh, toward the other hand
    const fingers = normalize(rejectFrom(scale(out, -1), sp.into))
    return palmOn(p, hand, sp.at, sp.into, fingers, { pole: pole[hand], poleSpace: 'world' })
  }
  const rArm = place('r', base)
  const lArm = place('l', { ...base, arms: { r: rArm } })
  return { ...base, arms: { l: lArm, r: rArm } }
}

/* ───────────────────────── 7. supine hamstring, hands behind the thigh ───────────────────────── */

export const supineHamstring: StretchStillDef = {
  item: 7,
  slug: 'supine-hamstring',
  title: 'Supine hamstring stretch, hands behind the thigh (no strap)',
  visual: 'single',
  sided: true,
  sideRef: 'the raised leg',
  stretched: [{ muscle: 'hamstrings', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 70, elevationDeg: 18 },
  frames: () => {
    const legs: PoseSpec['legs'] = { l: { fk: { flex: 84, abduct: 2, knee: 12 }, ankleFlex: -6 }, r: { fk: { flex: 0, abduct: 3, knee: 4 }, ankleFlex: -14 } }
    const base = supine({ legs, scapula: { l: { protraction: 0.9 }, r: { protraction: 0.9 } } })
    const s = solvePose(base)
    const pose = handsBehindThigh(base, s, 'l', THIGH * 0.34, [0, -0.3, 1], { l: [1, -0.2, 0], r: [-1, -0.2, 0] })
    return [{ pose }]
  },
}

/* ───────────────────────── 8. supine figure-4 ───────────────────────── */

export const figure4: StretchStillDef = {
  item: 8,
  slug: 'figure-4',
  title: 'Supine figure-4 stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the crossed leg',
  stretched: [{ muscle: 'glutes', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 110, elevationDeg: 16, zoom: 0.95 },
  frames: () => {
    // the right (bottom) thigh drawn toward the chest (hip ~115°, so the crossed hip passes 90°), knee bent
    const rLeg = { fk: { flex: 115, abduct: 0, knee: 90 }, ankleFlex: 4 }
    const lower = supine({ legs: { r: rLeg }, scapula: { l: { protraction: 0.9 }, r: { protraction: 0.9 } } })
    const s0 = solvePose(lower)
    const Hr = s0.joints.rHip
    const Kr = s0.joints.rKnee
    const axis = normalize(sub(Kr, Hr))
    // the front of the right thigh faces the chest: the left ankle rests on it below the knee
    const front = normalize(rejectFrom([0, 0.2, -1], axis))
    const sp = thighSurface(Hr, Kr, THIGH * 0.84, add(front, [0.25, 0, 0]))
    const A = addScaled(addScaled(sp.at, scale(sp.into, -1), 0.045), [1, 0, 0], 0.02)
    // the left knee falls out to the left
    const lLeg = { ankle: A, poleTarget: add(s0.joints.lHip, [0.6, 0.35, 0.25]) as V3, ankleFlex: 14, toeOut: -10 }
    const both: PoseSpec = { ...lower, legs: { l: lLeg, r: rLeg } }
    const s = solvePose(both)
    const pose = handsBehindThigh(both, s, 'r', THIGH * 0.5, [0, -0.2, 1], { l: [0.6, 0.2, 0.4], r: [-1, -0.2, 0] })
    return [{ pose }]
  },
}

/* ───────────────────────── 14. 90/90 switches ───────────────────────── */

/** Sitting tall between switches: both knees up, feet flat and wide, the sit bones on the floor. */
function kneesUp(): PoseSpec {
  const build = (y: number): PoseSpec => {
    const root: RootSpec = { pos: [0, y, 0], pitch: -6 }
    return {
      root,
      spine: { flex: 6 },
      neck: { flex: 6 },
      arms: { l: { fk: { flex: 42, abduct: 14, elbow: 34 }, hand: 'relaxed' }, r: { fk: { flex: 42, abduct: 14, elbow: 34 }, hand: 'relaxed' } },
      legs: {
        l: { plant: [0.3, 0, 0.4], toe: [0.25, 0, 1], pole: [0.45, 1, 0.4], poleSpace: 'body' },
        r: { plant: [-0.3, 0, 0.4], toe: [-0.25, 0, 1], pole: [0.45, 1, 0.4], poleSpace: 'body' },
      },
    }
  }
  return build(restAt(build, bonesOf('pelvis'), 0.04, 0.3))
}

export const hip9090: StretchStillDef = {
  item: 14,
  slug: 'hip-90-90',
  title: '90/90 hip switches',
  visual: 'strip',
  sided: false,
  stretched: [],
  props: {},
  camera: { azimuthDeg: 24, elevationDeg: 30 },
  frames: () => {
    const arms: PoseSpec['arms'] = { l: { fk: { flex: 30, abduct: 20, elbow: 40 }, hand: 'relaxed' }, r: { fk: { flex: 30, abduct: 20, elbow: 40 }, hand: 'relaxed' } }
    const left = floor9090({ lean: 8, frontAngle: 28, arms, spine: { flex: 4 } }).pose
    return [{ pose: left }, { pose: kneesUp() }, { pose: mirrorPose(left) }]
  },
}

