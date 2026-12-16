/**
 * Standing items without a wall (docs/v3-research/stretching.md §6.2): the cross-body shoulder
 * stretch (1), the wrist-flexor and wrist-extensor stretches (11, 12), arm circles (21), the
 * pull-apart without a band (25) and the single-leg balance (26). Left side = the arm being
 * stretched or the standing leg.
 */
import { palmOn } from '../../rig/ground-poses'
import { type V3, add, addScaled, cross, normalize, scale, sub } from '../../rig/math'
import { type FkArmSpec, type PoseSpec, type ReachArmSpec, solvePose } from '../../rig/pose'
import { FOREARM, UPPER_ARM } from '../../rig/proportions'
import { arc, facing, handFrame, stand, upperArmSurface } from './parts'
import type { StretchStillDef } from './types'

/* ───────────────────────── 1. cross-body posterior shoulder ───────────────────────── */

export const crossBodyShoulder: StretchStillDef = {
  item: 1,
  slug: 'cross-body-shoulder',
  title: 'Cross-body posterior shoulder stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the arm being pulled across',
  stretched: [{ muscle: 'rear-delts', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 38, elevationDeg: 10 },
  frames: () => {
    // the left shoulder blade held back and down on the ribs (not wrapped forward around them)
    const base: PoseSpec = { ...stand({ spine: { flex: -1, twist: 4 } }), scapula: { l: { protraction: -0.2, elevation: -0.25 }, r: { protraction: 0.05, elevation: -0.1 } } }
    const s0 = solvePose(base)
    const sh = s0.joints.lShoulder
    // the left arm across the chest at shoulder height, toward the right and a little forward, elbow soft
    const across = normalize([-0.8, -0.02, 0.6])
    const reach = (UPPER_ARM + FOREARM) * 0.985
    const lArm = { wrist: addScaled(sh, across, reach), pole: [0, -1, 0.35] as V3, palm: [0, 0, -1] as V3, hand: 'relaxed' as const }
    const withL: PoseSpec = { ...base, arms: { ...base.arms, l: lArm } }
    const s1 = solvePose(withL)
    // the right palm on the back of the left upper arm just above the elbow, pulling it to the chest
    const grip = upperArmSurface(s1.joints.lShoulder, s1.joints.lElbow, UPPER_ARM - 0.07, [0, 0.15, 1])
    const fingers = normalize(cross(normalize(sub(s1.joints.lElbow, s1.joints.lShoulder)), grip.into))
    const rArm = palmOn(withL, 'r', grip.at, grip.into, scale(fingers, -1), { pole: [0.4, -0.6, -0.6], poleSpace: 'body' })
    return [{ pose: { ...withL, arms: { l: lArm, r: rArm }, neck: { flex: 4, twist: -6 } } }]
  },
}

/* ───────────────────────── 11–12. wrist flexor and extensor ───────────────────────── */

/**
 * The stretched (left) arm straight ahead at shoulder height; the right palm presses on the left
 * hand ('palm' side of the fingers for the flexors, 'back' of the hand for the extensors).
 */
function wristStretch(arm: { palm: V3; wristFlex: number; wristDev?: number; hand: 'flat' | 'grip' }, on: 'palm' | 'back'): PoseSpec {
  const base = stand({ spine: { flex: 0 }, neck: { flex: 8 } })
  // the arm straight ahead toward the midline, so the other hand reaches it with a soft elbow
  const sh = solvePose(base).joints.lShoulder
  const lArm: ReachArmSpec = { wrist: addScaled(sh, normalize([-0.52, -0.16, 1]), (UPPER_ARM + FOREARM) * 0.985), pole: [0.3, -1, 0], ...arm }
  const withL: PoseSpec = { ...base, arms: { ...base.arms, l: lArm } }
  const s = solvePose(withL)
  const H = handFrame(s, 'l')
  const at = on === 'palm' ? add(addScaled(H.o, H.y, 0.125), scale(H.z, 0.012)) : add(addScaled(H.o, H.y, 0.06), scale(H.z, -0.03))
  const into = on === 'palm' ? scale(H.z, -1) : H.z
  // the right hand comes from the right: its fingers point across toward the figure's left
  const fingers = facing(H.x, [1, 0, 0.2])
  const rArm = palmOn(withL, 'r', at, into, fingers, { pole: [0.5, -0.8, -0.3], poleSpace: 'body' })
  return { ...withL, arms: { l: lArm, r: rArm } }
}

const WRIST_CLOSE = ['lShoulder', 'rShoulder', 'lElbow', 'lWrist', 'lGrip', 'rWrist', 'rElbow', 'headPivot'] as const

export const wristFlexor: StretchStillDef = {
  item: 11,
  slug: 'wrist-flexor',
  title: 'Wrist-flexor stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the stretched arm',
  stretched: [{ muscle: 'forearms', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 62, elevationDeg: 12 },
  closeOn: WRIST_CLOSE,
  // elbow straight, palm up and the fingers pulled down and back: the palm faces forward
  frames: () => [{ pose: wristStretch({ palm: [0, 1, 0], wristFlex: -62, hand: 'flat' }, 'palm') }],
}

export const wristExtensor: StretchStillDef = {
  item: 12,
  slug: 'wrist-extensor',
  title: 'Wrist-extensor stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the stretched arm',
  stretched: [{ muscle: 'forearms', side: 'same' }],
  props: {},
  camera: { azimuthDeg: 62, elevationDeg: 12 },
  closeOn: WRIST_CLOSE,
  // elbow straight, forearm fully pronated (palm down, a touch outward), a soft fist bent down and toward the little finger
  frames: () => [{ pose: wristStretch({ palm: [0.1, -1, 0], wristFlex: 62, wristDev: 15, hand: 'grip' }, 'back') }],
}

/* ───────────────────────── 21. arm circles ───────────────────────── */

export const armCircles: StretchStillDef = {
  item: 21,
  slug: 'arm-circles',
  title: 'Arm circles',
  visual: 'arrow',
  sided: false,
  stretched: [],
  props: {},
  camera: { azimuthDeg: 34, elevationDeg: 14 },
  frames: () => {
    const base = stand({ spine: { flex: 0 } })
    const arm: FkArmSpec = { fk: { flex: 0, abduct: 88, rotate: 0, elbow: 4 }, pronation: 10, hand: 'relaxed' }
    const pose: PoseSpec = { ...base, arms: { l: arm, r: arm } }
    const s = solvePose(pose)
    // a circle at each hand, about the line through the shoulders (most of a turn)
    const circle = (side: 'l' | 'r'): V3[] => {
      const sh = s.joints[`${side}Shoulder`]
      const w = s.joints[`${side}Wrist`]
      const center = addScaled(w, normalize(sub(w, sh)), 0.02)
      return arc(center, [1, 0, 0], add(center, [0, 0.14, 0]), 20, 320, 24)
    }
    return [{ pose, arrows: [{ path: circle('l') }, { path: circle('r') }] }]
  },
}

/* ───────────────────────── 25. pull-apart (no band) ───────────────────────── */

export const pullApart: StretchStillDef = {
  item: 25,
  slug: 'band-pull-apart',
  title: 'Pull-apart (no band)',
  visual: 'arrow',
  sided: false,
  stretched: [],
  props: {},
  camera: { azimuthDeg: 8, elevationDeg: 46 },
  frames: () => {
    const base: PoseSpec = { ...stand({ spine: { flex: 0 } }), scapula: { l: { protraction: -0.4 }, r: { protraction: -0.4 } } }
    const s = solvePose(base)
    const reach = (UPPER_ARM + FOREARM) * 0.99
    // straight arms at chest height, part way open (40° out from straight ahead), palms down
    const armAt = (side: 'l' | 'r', deg: number): ReachArmSpec => {
      const sx = side === 'l' ? 1 : -1
      const a = (deg * Math.PI) / 180
      const sh = s.joints[`${side}Shoulder`]
      return { wrist: addScaled(sh, [sx * Math.sin(a), -0.02, Math.cos(a)], reach), pole: [sx * 0.2, -1, 0], palm: [0, -1, 0], hand: 'flat' }
    }
    const pose: PoseSpec = { ...base, arms: { l: armAt('l', 30), r: armAt('r', 30) } }
    const sp = solvePose(pose)
    // the arrows: each hand's path from here out to the side, level with the hand
    const sweep = (side: 'l' | 'r'): V3[] => {
      const sh = sp.joints[`${side}Shoulder`]
      const w = sp.joints[`${side}Wrist`]
      return arc(sh, [0, side === 'l' ? 1 : -1, 0], add(w, [0, 0.03, 0]), 8, 52, 10)
    }
    return [{ pose, arrows: [{ path: sweep('l') }, { path: sweep('r') }] }]
  },
}

/* ───────────────────────── 26. single-leg balance ───────────────────────── */

export const singleLegBalance: StretchStillDef = {
  item: 26,
  slug: 'single-leg-balance',
  title: 'Single-leg balance',
  visual: 'single',
  sided: true,
  sideRef: 'the standing leg',
  stretched: [],
  props: {},
  camera: { azimuthDeg: 30, elevationDeg: 8 },
  frames: () => {
    // the pelvis over the left foot and level (no drop on the lifted side), trunk upright,
    // the right foot lifted beside the standing calf, soft knee
    const pose: PoseSpec = {
      root: { pos: [0.05, 0.936, 0] },
      spine: { flex: 0 },
      neck: { flex: 4 },
      arms: {
        l: { fk: { flex: 4, abduct: 22, elbow: 18 }, hand: 'relaxed' },
        r: { fk: { flex: 4, abduct: 22, elbow: 18 }, hand: 'relaxed' },
      },
      legs: {
        l: { plant: [0.1, 0, 0], toe: [0.1, 0, 1] },
        r: { fk: { flex: 32, abduct: 2, knee: 78 }, ankleFlex: -10 },
      },
    }
    return [{ pose }]
  },
}
