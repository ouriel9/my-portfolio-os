/**
 * Items at a wall (docs/v3-research/stretching.md §6.2), the owner's no-equipment set-up (V3-SPEC
 * decisions 32, 40): the low pec stretch with the forearm on a wall instead of a door frame (3), the
 * couch stretch (6), the wall calf stretches (9, 10), the leg swings with a hand on the wall instead
 * of a fence (18, 19) and the external rotation pressing into a wall instead of a band (24).
 * Left side = the arm on the wall, the leg against it, the back leg, the swinging leg, the working arm.
 */
import { SINK, palmOn, palmOnNatural, poleThrough, restAt } from '../../rig/ground-poses'
import { type V3, add, normalize, sub } from '../../rig/math'
import { type LegSpec, type PoseSpec, type RootSpec, solvePose } from '../../rig/pose'
import { FOREARM, HIP_HALF_WIDTH, SHANK, THIGH, UPPER_ARM } from '../../rig/proportions'
import { bonesOf, forEachVertex } from '../../rig/skin-probe'
import type { Wall } from '../../props/wall'
import { arc, stand, thighSurface, wallPair } from './parts'
import type { StretchStillDef } from './types'

type WallSet = { wall: Wall }

/** Wall-set defs: the left-side wall, and its mirror for the right side. */
function withWall(cfg: Parameters<typeof wallPair>[0]): { props: WallSet; mirrorProps: () => WallSet } {
  const w = wallPair({ width: 0.9, height: 1.75, thickness: 0.1, ...cfg })
  return { props: { wall: w.left() }, mirrorProps: () => ({ wall: w.right() }) }
}

/** The extreme skin coordinate of some bones along an axis (max of v·axis). */
function extreme(pose: PoseSpec, bones: string[], axis: V3): number {
  let m = -Infinity
  forEachVertex(solvePose(pose), bonesOf(...bones), (x, y, z) => {
    m = Math.max(m, x * axis[0] + y * axis[1] + z * axis[2])
  })
  return m
}

/* ───────────────────────── 3. low pec stretch on a wall ───────────────────────── */

/** The figure, its left side to the wall: shoulder, elbow below shoulder height and the wall's x. */
function pecSetup() {
  // the shoulder blade of the arm on the wall set back and down, so the front of the shoulder does not poke forward
  const base: PoseSpec = {
    ...stand({ spine: { flex: 0, twist: -12 }, neck: { flex: 3, twist: -10 } }),
    root: { pos: [0, 0.9394, 0], yaw: -8 },
    scapula: { l: { protraction: -0.3, elevation: -0.2 } },
  }
  const S = solvePose(base).joints.lShoulder
  // the upper arm out at about 50° and a little behind the body (the chest turns away from it)
  const dy = 0.2
  const dz = 0.12
  const dx = Math.sqrt(UPPER_ARM * UPPER_ARM - dy * dy - dz * dz)
  const E: V3 = [S[0] + dx, S[1] - dy, S[2] - dz]
  const wallX = E[0] + 0.042
  return { base, S, E, wallX }
}
const PEC = pecSetup()

export const wallPecLow: StretchStillDef<WallSet> = {
  item: 3,
  slug: 'doorway-pec-low',
  title: 'Low pec stretch on a wall',
  visual: 'single',
  sided: true,
  sideRef: 'the arm on the wall',
  stretched: [
    { muscle: 'chest', side: 'same' },
    { muscle: 'upper-chest', side: 'same' },
    { muscle: 'front-delts', side: 'same' },
  ],
  ...withWall({ position: [PEC.wallX, 0, -0.1], yaw: -90 }),
  camera: { azimuthDeg: -42, elevationDeg: 12 },
  frames: () => {
    const { base, S, E, wallX } = PEC
    // forearm up the wall, palm flat on it
    const dyW = Math.sqrt(FOREARM * FOREARM - 0.023 * 0.023 - 0.02 * 0.02)
    const W: V3 = [wallX - 0.017, E[1] + dyW, E[2] + 0.02]
    const at: V3 = [wallX - SINK * 0.4, W[1] + 0.055, W[2]]
    const lArm = palmOn(base, 'l', at, [1, 0, 0], [0, 1, 0.05], { poleTarget: poleThrough(S, E, W) })
    return [{ pose: { ...base, arms: { ...base.arms, l: lArm } } }]
  },
}

/* ───────────────────────── 6. couch stretch ───────────────────────── */

const COUCH_KNEE_FLEX = 140
const COUCH_SHIN_BACK = 16
const COUCH_PELVIS = -7 // posterior tilt (the cue's tuck), degrees

/** The couch stretch, before the wall is placed: left knee down, shin up behind, right foot ahead. */
function couchBuild(kneeY: number, frontZ = 0.62): PoseSpec {
  const x = 0.1
  const knee: V3 = [x, kneeY, 0]
  const sb = (COUCH_SHIN_BACK * Math.PI) / 180
  const shinDir: V3 = [0, Math.cos(sb), -Math.sin(sb)]
  const a = ((180 - COUCH_KNEE_FLEX - COUCH_SHIN_BACK) * Math.PI) / 180
  const thighDir: V3 = [0, Math.cos(a), Math.sin(a)]
  const hipL = add(knee, [thighDir[0] * THIGH, thighDir[1] * THIGH, thighDir[2] * THIGH])
  const ankle = add(knee, [shinDir[0] * SHANK, shinDir[1] * SHANK, shinDir[2] * SHANK])
  // the pelvis tucked (posterior tilt) and the low back neutral, not arched; the spine brings the trunk upright over it
  const root: RootSpec = { pos: [hipL[0] - HIP_HALF_WIDTH, hipL[1], hipL[2]], pitch: COUCH_PELVIS }
  return {
    root,
    spine: { flex: 10, lumbar: { flex: 3 } },
    neck: { flex: 2 },
    legs: {
      l: { ankle, poleTarget: poleThrough(hipL, knee, ankle), ankleFlex: -45, toeOut: 0 },
      r: { plant: [-0.12, 0, hipL[2] + frontZ - 0.18], toe: [-0.05, 0, 1], pole: [0.2, 0, 1], poleSpace: 'body' },
    },
  }
}

let couchCache: { pose: PoseSpec; wallZ: number } | null = null
function couchSolved() {
  if (couchCache) return couchCache
  // the knee on the floor (its joint no lower than a kneecap's depth: the mesh's knee is slim)
  const kneeY = Math.max(0.03, restAt((k) => couchBuild(k), bonesOf('lShank', 'lThigh'), 0, 0.2))
  const lower = couchBuild(kneeY)
  const s = solvePose(lower)
  // hands on the front thigh, just above the knee
  const top = thighSurface(s.joints.rHip, s.joints.rKnee, THIGH * 0.8, [0, 1, 0])
  const along = normalize(sub(s.joints.rKnee, s.joints.rHip))
  const rArm = palmOnNatural(lower, 'r', top.at, top.into, { pole: [0.6, -0.3, -0.7], poleSpace: 'body' }, along, 0.5)
  const top2 = thighSurface(s.joints.rHip, s.joints.rKnee, THIGH * 0.62, [0.5, 1, 0])
  const lArm = palmOnNatural({ ...lower, arms: { r: rArm } }, 'l', top2.at, top2.into, { pole: [0.6, -0.3, -0.7], poleSpace: 'body' }, along, 0.5)
  const pose: PoseSpec = { ...lower, arms: { l: lArm, r: rArm } }
  // the wall just touches the back of the shin and the top of the foot
  const wallZ = -extreme(pose, ['lShank', 'lFoot'], [0, 0, -1]) + SINK * 0.6
  couchCache = { pose, wallZ }
  return couchCache
}
function COUCH_WALL_Z() {
  return couchSolved().wallZ
}
const couchPose = () => couchSolved().pose

export const couchStretch: StretchStillDef<WallSet> = {
  item: 6,
  slug: 'couch-stretch',
  title: 'Couch stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the leg against the wall',
  stretched: [
    { muscle: 'quads', regions: ['rectus-femoris'], side: 'same' },
    { muscle: 'hip-flexors', side: 'same', deepOnly: true },
  ],
  // the wall behind the kneeling knee (placed against the shin below)
  ...withWall({ position: [0, 0, COUCH_WALL_Z()], yaw: 0, width: 0.8, height: 1.15 }),
  camera: { azimuthDeg: 80, elevationDeg: 10 },
  frames: () => [{ pose: couchPose() }],
}

/* ───────────────────────── 9–10. wall calf, straight and bent knee ───────────────────────── */

/**
 * Facing the wall, hands on it at shoulder height, right foot ahead with the knee bent, the left
 * (back) heel down. `lean` (deg) tips the whole line from the back heel to the head; `backZ` /
 * `frontZ` the ankles; `hipY` the pelvis height (lower = the back knee bends: soleus).
 */
function calfSetup(o: { lean: number; backZ: number; frontZ: number; hipY: number; hipZ: number; spine?: PoseSpec['spine'] }) {
  const root: RootSpec = { pos: [0, o.hipY, o.hipZ], pitch: o.lean }
  const lower: PoseSpec = {
    root,
    spine: o.spine ?? { flex: 0 },
    neck: { flex: -2 },
    legs: {
      l: { plant: [0.1, 0, o.backZ], toe: [0.03, 0, 1], pole: [0.05, 0, 1], poleSpace: 'body' },
      r: { plant: [-0.11, 0, o.frontZ], toe: [-0.06, 0, 1], pole: [0.15, 0, 1], poleSpace: 'body' },
    },
  }
  const s = solvePose(lower)
  // hands at shoulder height, arms nearly straight: the wall where the hands land
  const reach = (UPPER_ARM + FOREARM) * 0.86
  const sh = s.joints.lShoulder
  const wallZ = sh[2] + Math.sqrt(Math.max(0.01, reach * reach - 0.05 * 0.05)) + 0.04
  const hand = (side: 'l' | 'r', base: PoseSpec) => {
    const S = s.joints[`${side}Shoulder`]
    const sx = side === 'l' ? 1 : -1
    return palmOn(base, side, [S[0] + sx * 0.04, S[1] - 0.04, wallZ - SINK * 0.4], [0, 0, 1], [sx * 0.25, 1, 0], { pole: [0.7, -0.7, 0], poleSpace: 'body' })
  }
  const rArm = hand('r', lower)
  const lArm = hand('l', { ...lower, arms: { r: rArm } })
  return { pose: { ...lower, arms: { l: lArm, r: rArm } } as PoseSpec, wallZ }
}

const CALF_STRAIGHT = () => calfSetup({ lean: 30, backZ: -0.5, frontZ: 0.2, hipY: 0.825, hipZ: -0.075 })
const CALF_BENT = () => calfSetup({ lean: 12, backZ: -0.22, frontZ: 0.24, hipY: 0.87, hipZ: -0.1, spine: { flex: 4 } })
let calfS: ReturnType<typeof calfSetup> | null = null
let calfB: ReturnType<typeof calfSetup> | null = null
const calfStraight = () => (calfS ??= CALF_STRAIGHT())
const calfBent = () => (calfB ??= CALF_BENT())

export const calfWallStraight: StretchStillDef<WallSet> = {
  item: 9,
  slug: 'calf-wall-straight',
  title: 'Wall calf stretch, straight knee',
  visual: 'single',
  sided: true,
  sideRef: 'the back leg',
  stretched: [{ muscle: 'calves', side: 'same' }],
  ...withWall({ position: [0, 0, calfStraight().wallZ], yaw: 180 }),
  camera: { azimuthDeg: 74, elevationDeg: 8 },
  frames: () => [{ pose: calfStraight().pose }],
}

export const calfWallBent: StretchStillDef<WallSet> = {
  item: 10,
  slug: 'calf-wall-bent',
  title: 'Wall calf stretch, bent knee',
  visual: 'single',
  sided: true,
  sideRef: 'the back leg',
  stretched: [{ muscle: 'calves', side: 'same' }],
  ...withWall({ position: [0, 0, calfBent().wallZ], yaw: 180 }),
  camera: { azimuthDeg: 74, elevationDeg: 8 },
  frames: () => [{ pose: calfBent().pose }],
}

/* ───────────────────────── 18–19. leg swings ───────────────────────── */

/** Standing on the right leg (the left one swings), root shifted over the right foot. */
function onRightLeg(leftLeg: LegSpec, spine: PoseSpec['spine'] = { flex: 0 }): PoseSpec {
  return {
    root: { pos: [-0.04, 0.93, 0], roll: 2 },
    spine,
    neck: { flex: 3 },
    arms: { l: { fk: { flex: 6, abduct: 24, elbow: 20 }, hand: 'relaxed' }, r: { fk: { flex: 6, abduct: 12, elbow: 16 }, hand: 'relaxed' } },
    legs: { r: { plant: [-0.1, 0, 0], toe: [-0.1, 0, 1] }, l: leftLeg },
  }
}

const SWING_WALL_X = -0.62

export const legSwingSagittal: StretchStillDef<WallSet> = {
  item: 18,
  slug: 'leg-swing-sagittal',
  title: 'Front-to-back leg swings',
  visual: 'arrow',
  sided: true,
  sideRef: 'the swinging leg',
  stretched: [
    { muscle: 'hamstrings', side: 'same' },
    { muscle: 'hip-flexors', side: 'same', deepOnly: true },
  ],
  // the wall on the right, the right hand on it (instead of the fence)
  ...withWall({ position: [SWING_WALL_X, 0, 0], yaw: 90 }),
  camera: { azimuthDeg: 76, elevationDeg: 8 },
  frames: () => {
    const lower = onRightLeg({ fk: { flex: 38, knee: 10 }, ankleFlex: 0 })
    const s = solvePose(lower)
    const S = s.joints.rShoulder
    const rArm = palmOn(lower, 'r', [SWING_WALL_X + SINK * 0.4, S[1] - 0.12, S[2] + 0.08], [-1, 0, 0], [0, 1, 0.25], { pole: [0.2, -1, -0.3], poleSpace: 'body' })
    const pose: PoseSpec = { ...lower, arms: { ...lower.arms, r: rArm } }
    // the foot's path, a hand's width out from the leg: from behind (25°) to in front (55°) and back
    const hip = s.joints.lHip
    const path = arc(hip, [1, 0, 0], add(hip, [0.1, -0.97, 0]), -58, 24, 16)
    return [{ pose, arrows: [{ path, both: true }] }]
  },
}

const FRONT_WALL_Z = 0.58

export const legSwingFrontal: StretchStillDef<WallSet> = {
  item: 19,
  slug: 'leg-swing-frontal',
  title: 'Side-to-side leg swings',
  visual: 'arrow',
  sided: true,
  sideRef: 'the swinging leg',
  stretched: [
    { muscle: 'adductors', side: 'same' },
    { muscle: 'abductors', side: 'same' },
  ],
  // facing the wall, both hands on it
  ...withWall({ position: [0, 0, FRONT_WALL_Z], yaw: 180 }),
  camera: { azimuthDeg: 160, elevationDeg: 12 },
  frames: () => {
    const lower: PoseSpec = { ...onRightLeg({ fk: { flex: 6, abduct: 26, knee: 8 }, ankleFlex: 0 }), root: { pos: [-0.04, 0.93, 0], pitch: 6, roll: 2 } }
    const s = solvePose(lower)
    const hand = (side: 'l' | 'r', base: PoseSpec) => {
      const S = s.joints[`${side}Shoulder`]
      const sx = side === 'l' ? 1 : -1
      return palmOn(base, side, [S[0] + sx * 0.06, S[1] - 0.08, FRONT_WALL_Z - SINK * 0.4], [0, 0, 1], [sx * 0.2, 1, 0], { pole: [0.6, -0.8, 0], poleSpace: 'body' })
    }
    const rArm = hand('r', lower)
    const lArm = hand('l', { ...lower, arms: { r: rArm } })
    const pose: PoseSpec = { ...lower, arms: { l: lArm, r: rArm } }
    // the foot's path in front of the legs: across the standing leg (−22°) out to the side (40°)
    const hip = s.joints.lHip
    const path = arc(hip, [0, 0, 1], add(hip, [0, -0.97, 0.12]), -22, 42, 14)
    return [{ pose, arrows: [{ path, both: true }] }]
  },
}

/* ───────────────────────── 24. external rotation into a wall ───────────────────────── */

let erCache: { pose: PoseSpec; wallX: number; arrow: V3[] } | null = null
function erSolved() {
  if (erCache) return erCache
  // elbow bent 90° at the side (a folded towel between elbow and ribs), forearm ahead
  const base: PoseSpec = {
    ...stand({ spine: { flex: 0 }, neck: { flex: 3, twist: 6 } }),
  }
  const lArm = { fk: { flex: 2, abduct: 10, rotate: -12, elbow: 90 }, pronation: 0, wristFlex: 0, hand: 'relaxed' as const }
  const pose: PoseSpec = { ...base, arms: { ...base.arms, l: lArm } }
  // the wall touches the outside of the left forearm and hand
  const wallX = extreme(pose, ['lForearm', 'lForearmT1', 'lForearmT2', 'lForearmT3', 'lHandRelaxed'], [1, 0, 0]) - SINK * 0.6
  const s = solvePose(pose)
  const E = s.joints.lElbow
  const W = s.joints.lWrist
  // the push: the forearm turning out about the upper arm (it cannot move: an isometric press)
  const start = add(W, [-0.02, 0.07, 0.04])
  const arrow = arc([E[0], W[1] + 0.07, E[2]], [0, 1, 0], start, 0, 26, 8)
  erCache = { pose, wallX, arrow }
  return erCache
}

export const wallExternalRotation: StretchStillDef<WallSet> = {
  item: 24,
  slug: 'band-er-0',
  title: 'External rotation into a wall (no band)',
  visual: 'arrow',
  sided: true,
  sideRef: 'the working arm',
  stretched: [],
  ...withWall({ position: [erSolved().wallX, 0, 0.1], yaw: -90 }),
  camera: { azimuthDeg: -34, elevationDeg: 16 },
  frames: () => [{ pose: erSolved().pose, arrows: [{ path: erSolved().arrow }] }],
}

