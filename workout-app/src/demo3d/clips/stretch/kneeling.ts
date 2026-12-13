/**
 * Kneeling stretches (docs/v3-research/stretching.md §6.2): the half-kneeling hip-flexor stretch
 * (5), the couch stretch against a wall (6), the kneeling lat stretch on the floor (4, the no-bench
 * version) and thread the needle (13). Left side = the kneeling leg / the threading arm.
 */
import { halfKneeling, palmOn, poleThrough, proneAxes, quadruped, restAt } from '../../rig/ground-poses'
import { type V3, add, normalize, sub } from '../../rig/math'
import { type ArmSpec, type PoseSpec, type RootSpec, type SolvedPose, solvePose } from '../../rig/pose'
import { HIP_HALF_WIDTH, SHANK, THIGH } from '../../rig/proportions'
import { bonesOf } from '../../rig/skin-probe'
import { floorPalm, thighSurface } from './parts'
import type { StretchStillDef } from './types'

/* ───────────────────────── 5. half-kneeling hip flexor ───────────────────────── */

export const halfKneelingHipFlexor: StretchStillDef = {
  item: 5,
  slug: 'half-kneeling-hip-flexor',
  title: 'Half-kneeling hip-flexor stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the kneeling (back) leg',
  stretched: [
    { muscle: 'hip-flexors', side: 'same', deepOnly: true },
    { muscle: 'quads', regions: ['rectus-femoris'], side: 'same' },
  ],
  props: {},
  camera: { azimuthDeg: 68, elevationDeg: 8 },
  frames: () => {
    const hk = halfKneeling({ hipExtension: 20, stride: 0.6, trunkPitch: -8, spine: { flex: 2, lateral: -12, lumbar: { flex: -2 } }, neck: { flex: 0, lateral: -4 } })
    const base: PoseSpec = { ...hk.pose, scapula: { l: { elevation: 0.35 } } }
    const s = solvePose(base)
    // the same-side arm reaches up and over; the other hand rests on the front thigh
    const lArm = { fk: { flex: 165, abduct: 12, rotate: 0, elbow: 12 }, hand: 'relaxed' as const, pronation: 0 }
    const top = thighSurface(s.joints.rHip, s.joints.rKnee, THIGH * 0.78, [0, 1, 0])
    const rArm = palmOn({ ...base, arms: { l: lArm } }, 'r', top.at, top.into, normalize(sub(s.joints.rKnee, s.joints.rHip)), { pole: [0.6, -0.2, -0.8], poleSpace: 'body' })
    return [{ pose: { ...base, arms: { l: lArm, r: rArm } } }]
  },
}

/* ───────────────────────── 4. kneeling lat stretch on the floor ───────────────────────── */

/**
 * The no-bench version (V3-SPEC decision 40): kneeling, the hips sat back toward the heels, the
 * arms straight ahead with the palms on the floor and the chest sinking between them.
 */
function latBuild(kneeY: number, ankleY = kneeY, hipRise = 48, pitch = -16): PoseSpec {
  const th = (hipRise * Math.PI) / 180
  const leg = (sx: 1 | -1) => {
    const knee: V3 = [sx * 0.1, kneeY, 0]
    const hip: V3 = [sx * HIP_HALF_WIDTH, kneeY + THIGH * Math.sin(th), -THIGH * Math.cos(th)]
    // shin flat on the floor behind the knee, the top of the foot down
    const dz = Math.sqrt(Math.max(0.01, SHANK * SHANK - (ankleY - kneeY) ** 2))
    const ankle: V3 = [sx * 0.1, ankleY, -dz]
    return { ankle, poleTarget: poleThrough(hip, knee, ankle), ankleFlex: -48, toeOut: 0 }
  }
  const { up, forward } = proneAxes(pitch)
  const root: RootSpec = { pos: [0, kneeY + THIGH * Math.sin(th), -THIGH * Math.cos(th)], up, forward }
  return { root, spine: { flex: -6, thorax: { flex: -4 } }, neck: { flex: 22 }, scapula: { l: { elevation: 0.5 }, r: { elevation: 0.5 } }, legs: { l: leg(1), r: leg(-1) } }
}

export const kneelingLatFloor: StretchStillDef = {
  item: 4,
  slug: 'kneeling-lat-bench',
  title: 'Kneeling lat stretch on the floor (no bench)',
  visual: 'single',
  sided: false,
  stretched: [
    { muscle: 'lats', side: 'both' },
    { muscle: 'triceps', regions: ['triceps.long'], side: 'both' },
  ],
  props: {},
  camera: { azimuthDeg: 62, elevationDeg: 20 },
  frames: () => {
    // the knees and shins rest on the floor, then the tops of the feet (the ankles rise to clear the toes)
    let kneeY = restAt((k) => latBuild(k), bonesOf('lShank', 'rShank'), 0, 0.2)
    const ankleY = restAt((a) => latBuild(kneeY, a), bonesOf('lFoot', 'rFoot'), kneeY - 0.02, kneeY + 0.12)
    kneeY = Math.max(kneeY, restAt((k) => latBuild(k, ankleY), bonesOf('lShank', 'rShank'), 0, 0.2))
    const lower = latBuild(kneeY, ankleY)
    const s = solvePose(lower)
    // palms on the floor straight ahead of the shoulders, the arms nearly straight
    const hand = (side: 'l' | 'r', base: PoseSpec) => {
      const S = s.joints[`${side}Shoulder`]
      const sx = side === 'l' ? 1 : -1
      const reach = 0.6
      const z = S[2] + Math.sqrt(Math.max(0.01, reach * reach - S[1] * S[1]))
      return floorPalm(base, side, S[0] + sx * 0.04, z, [1, 0, -0.4])
    }
    const rArm = hand('r', lower)
    const lArm = hand('l', { ...lower, arms: { r: rArm } })
    return [{ pose: { ...lower, arms: { l: lArm, r: rArm } } }]
  },
}

/* ───────────────────────── 13. thread the needle ───────────────────────── */

export const threadTheNeedle: StretchStillDef = {
  item: 13,
  slug: 'thread-the-needle',
  title: 'Thread the needle',
  visual: 'strip',
  sided: true,
  sideRef: 'the arm that threads under',
  stretched: [],
  props: {},
  camera: { azimuthDeg: -38, elevationDeg: 26 },
  frames: () => {
    // the chest sinks as it turns under (the supporting elbow bends): a flatter trunk for frame 1
    const qLow = quadruped({ trunkPitch: 2 })
    const qHigh = quadruped({ trunkPitch: 15 })
    const frame = (twist: number, neck: PoseSpec['neck'], left: (s: SolvedPose) => ArmSpec): PoseSpec => {
      const q = twist < 0 ? qLow : qHigh
      const body: PoseSpec = { ...q.pose, spine: { flex: 4, twist }, neck }
      const s = solvePose(body)
      const R = s.joints.rShoulder
      // the right hand stays planted under the right shoulder
      const rArm = floorPalm(body, 'r', R[0] - 0.02, R[2] + 0.06, [0.5, -0.3, -1])
      return { ...body, arms: { r: rArm, l: left(s) } }
    }
    // 1. the left arm slides under the body to the right, palm up, the left shoulder low; the wrist
    //    flexes a little so the back of the hand rests on the floor (the forearm slopes down to it)
    const under = frame(-34, { flex: 14, twist: -30 }, (s) => {
      const L = s.joints.lShoulder
      return { wrist: [-0.27, 0.045, L[2] - 0.02] as V3, palm: [0, 1, 0] as V3, wristFlex: 24, pole: [0, 0.4, -1] as V3, hand: 'relaxed' as const }
    })
    // 2. it opens to the ceiling, the chest turning with it, the eyes following the hand
    const open = frame(34, { flex: -18, twist: 38 }, (s) => {
      const L = s.joints.lShoulder
      return { wrist: add(L, [0.12, 0.58, 0.02]), palm: [0, 0, 1] as V3, pole: [1, 0, -0.3] as V3, hand: 'relaxed' as const }
    })
    return [{ pose: under }, { pose: open }]
  },
}

