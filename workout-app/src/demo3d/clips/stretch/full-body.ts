/**
 * The four items of the weekly whole-body session (3.1.0, docs/v31-research/stretch-40.md §5):
 * the side neck stretch (31), the overhead triceps stretch (32), the seated butterfly (33) and the
 * supine knee-drop twist (34). Left side = the stretched side of the neck, the bent arm overhead,
 * the arm out on the floor (the knees drop to the right).
 */
import { palmOn, palmOnNatural, poleThrough, restAt } from '../../rig/ground-poses'
import { type V3, add, addScaled, normalize, rejectFrom, scale, sub } from '../../rig/math'
import { type PoseSpec, type RootSpec, solvePose } from '../../rig/pose'
import { FOREARM, SHANK, THIGH, UPPER_ARM } from '../../rig/proportions'
import { bonesOf } from '../../rig/skin-probe'
import { facing, stand, upperArmSurface } from './parts'
import type { StretchStillDef } from './types'

/* ───────────────────────── 31. side neck stretch ───────────────────────── */

export const neckSide: StretchStillDef = {
  item: 31,
  slug: 'neck-side',
  title: 'Side neck stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the stretched side (the shoulder kept down)',
  stretched: [{ muscle: 'traps', regions: ['trapezius.upper'], side: 'same' }],
  props: {},
  // from behind on the stretched side: the upper trapezius it stretches faces the camera
  camera: { azimuthDeg: 152, elevationDeg: 14 },
  closeOn: ['lShoulder', 'rShoulder', 'lElbow', 'rElbow', 'rWrist', 'headPivot', 'neckBase', 'thorax', 'lumbar'],
  frames: () => {
    // the left shoulder held down, the head tilted to the right (ear toward the right shoulder), chin a little down, not turned
    const base: PoseSpec = {
      ...stand({ spine: { flex: 0 }, neck: { flex: 15, lateral: -30, twist: 0 } }),
      head: { lateral: -8 },
      scapula: { l: { elevation: -0.7 }, r: { elevation: 0 } },
    }
    const lArm = { fk: { flex: 2, abduct: 12, elbow: 8 }, hand: 'relaxed' as const }
    const withL: PoseSpec = { ...base, arms: { ...base.arms, l: lArm } }
    const s = solvePose(withL)
    // the right palm resting on the left side of the head, above the ear, fingers down toward it
    const h = s.frames.head
    const c = add(h.o, add(scale(h.y, 0.1), scale(h.z, 0.01)))
    const at = addScaled(c, h.x, 0.075)
    const rArm = palmOn(withL, 'r', at, scale(h.x, -1), normalize(add(scale(h.y, -1), scale(h.z, 0.25))), { pole: [0.6, 0.3, 0.2], poleSpace: 'body' })
    return [{ pose: { ...withL, arms: { l: lArm, r: rArm } } }]
  },
}

/* ───────────────────────── 32. overhead triceps stretch ───────────────────────── */

export const overheadTriceps: StretchStillDef = {
  item: 32,
  slug: 'overhead-triceps',
  title: 'Overhead triceps stretch',
  visual: 'single',
  sided: true,
  sideRef: 'the bent arm overhead',
  stretched: [
    { muscle: 'triceps', side: 'same' },
    { muscle: 'lats', side: 'same' },
  ],
  props: {},
  // from the front, a little to the stretched side: with the arm overhead the back of the upper arm faces forward
  camera: { azimuthDeg: 28, elevationDeg: 6 },
  closeOn: ['lShoulder', 'rShoulder', 'lElbow', 'rElbow', 'lWrist', 'rWrist', 'headPivot', 'pelvis'],
  frames: () => {
    // a little lean to the right; the left arm up beside the head, the elbow fully bent, the hand behind the neck
    const base: PoseSpec = { ...stand({ spine: { flex: 0, lateral: -6 }, neck: { flex: 10, lateral: -4 } }), scapula: { l: { elevation: 0.45 } } }
    const lArm = { fk: { flex: 166, abduct: 14, rotate: 0, elbow: 145 }, pronation: 0, hand: 'relaxed' as const }
    const withL: PoseSpec = { ...base, arms: { ...base.arms, l: lArm } }
    const s = solvePose(withL)
    // the right palm on the inside of the left arm just below the elbow, easing it back toward the head
    const sh = s.joints.lShoulder
    const el = s.joints.lElbow
    const grip = upperArmSurface(sh, el, UPPER_ARM - 0.06, [-1, 0.1, 0.4])
    const fingers = normalize(rejectFrom(normalize(sub(el, sh)), grip.into))
    const rArm = palmOn(withL, 'r', grip.at, grip.into, fingers, { pole: [0.7, 0.2, 0.4], poleSpace: 'body' })
    return [{ pose: { ...withL, arms: { l: lArm, r: rArm } } }]
  },
}

/* ───────────────────────── 33. seated butterfly ───────────────────────── */

export const butterfly: StretchStillDef = {
  item: 33,
  slug: 'butterfly',
  title: 'Seated butterfly stretch',
  visual: 'single',
  sided: false,
  stretched: [{ muscle: 'adductors', side: 'both' }],
  props: {},
  camera: { azimuthDeg: 30, elevationDeg: 24 },
  frames: () => {
    // sitting on the sit bones, a slight hinge forward with a long back; the soles together in front,
    // the heels drawn in, the knees open to the sides
    const feet = (y: number) => {
      const z = 0.36
      const legs: PoseSpec['legs'] = {
        l: { ankle: [0.05, y + 0.02, z], poleTarget: [0.9, 0.3, 0.2], ankleFlex: -10, toeOut: -70 },
        r: { ankle: [-0.05, y + 0.02, z], poleTarget: [-0.9, 0.3, 0.2], ankleFlex: -10, toeOut: -70 },
      }
      return legs
    }
    const build = (y: number, ankleY = 0.07): PoseSpec => {
      const root: RootSpec = { pos: [0, y, 0], pitch: 4 }
      return { root, spine: { flex: 8, thorax: { flex: -4 } }, neck: { flex: 8 }, legs: feet(ankleY - 0.02) }
    }
    const y = restAt((v) => build(v), bonesOf('pelvis'), 0.04, 0.3)
    const ankleY = restAt((a) => build(y, a), bonesOf('Foot'), 0.02, 0.2)
    const legsOnly = build(y, ankleY)
    const s = solvePose(legsOnly)
    // each hand holds its foot from above (the fingers where the forearm points)
    const hand = (side: 'l' | 'r', p: PoseSpec) => {
      const f = s.frames[`${side}Foot`]
      const toe = s.joints[`${side}Toe`]
      const ankle = s.joints[`${side}Ankle`]
      const mid = add(scale(ankle, 0.45), scale(toe, 0.55))
      const out = normalize(add(facing(f.x, [side === 'l' ? 1 : -1, 0.6, 0]), [0, 1, 0]))
      return palmOnNatural(p, side, addScaled(mid, out, 0.04), scale(out, -1), { pole: [0.8, -0.2, -0.2], poleSpace: 'body' })
    }
    const rArm = hand('r', legsOnly)
    const lArm = hand('l', { ...legsOnly, arms: { r: rArm } })
    return [{ pose: { ...legsOnly, arms: { l: lArm, r: rArm } } }]
  },
}

/* ───────────────────────── 34. supine knee-drop twist ───────────────────────── */

export const supineTwist: StretchStillDef = {
  item: 34,
  slug: 'supine-twist',
  title: 'Supine knee-drop twist',
  visual: 'single',
  sided: true,
  sideRef: 'the arm out on the floor (the knees drop the other way)',
  stretched: [
    { muscle: 'lower-back', regions: ['erector-spinae.lumbar', 'quadratus-lumborum'], side: 'same' },
    { muscle: 'obliques', regions: ['external-oblique'], side: 'same' },
    { muscle: 'glutes', side: 'same' },
  ],
  props: {},
  // from above, on the side of the outstretched arm: the flank and hip that turn away face the camera
  camera: { azimuthDeg: 90, elevationDeg: 72 },
  frames: () => {
    // lying on the back, the pelvis turned 50° to the right under a flat chest (the low back bends to
    // let both rest on the floor); the knees bent about 90°, stacked, dropped to the floor on the right
    const roll = 50
    const r = (roll * Math.PI) / 180
    const root = (y: number): RootSpec => ({ pos: [0, y, 0], up: [0, 0, -1], forward: [-Math.sin(r), Math.cos(r), 0] })
    const spine: PoseSpec['spine'] = { flex: -8, lateral: -10, twist: roll - 8, thorax: { twist: 8 } }
    const y = restAt((v) => ({ root: root(v), spine }), bonesOf('torso'), 0.03, 0.4)
    const trunk = solvePose({ root: root(y), spine })
    // each knee THIGH from its hip at the height and head-ward offset given; the shin back toward the feet
    const leg = (side: 'l' | 'r', kneeY: number, kneeZ: number, ankleY: number, inward: number) => {
      const hip = trunk.joints[`${side}Hip`]
      const dx = Math.sqrt(THIGH * THIGH - (kneeY - hip[1]) ** 2 - (kneeZ - hip[2]) ** 2)
      const knee: V3 = [hip[0] - dx, kneeY, kneeZ]
      const dir = normalize([inward, 0, 1])
      const h = ankleY - kneeY
      const flat = Math.sqrt(SHANK * SHANK - h * h)
      const ankle: V3 = [knee[0] + dir[0] * flat, ankleY, knee[2] + dir[2] * flat]
      return { ankle, poleTarget: poleThrough(hip, knee, ankle), ankleFlex: -16, toeOut: 0 }
    }
    // the bottom (right) knee and ankle rest on the floor; the top (left) leg lies on it
    const legs: PoseSpec['legs'] = { r: leg('r', 0.062, -0.06, 0.062, 0.32), l: leg('l', 0.17, -0.03, 0.14, 0.38) }
    // both arms out to the sides at shoulder height, nearly straight, resting on the floor palms up
    const armOut = (side: 'l' | 'r', wy: number) => {
      const sh = trunk.joints[`${side}Shoulder`]
      const sx = side === 'l' ? 1 : -1
      const reach = (UPPER_ARM + FOREARM) * 0.985
      const dy = wy - sh[1]
      const wrist: V3 = [sh[0] + sx * Math.sqrt(reach * reach - dy * dy - 0.03 * 0.03), wy, sh[2] + 0.03]
      return { wrist, pole: [0, -1, 0] as V3, palm: [0, 1, 0] as V3, hand: 'relaxed' as const }
    }
    const wy = restAt((v) => ({ root: root(y), spine, arms: { l: armOut('l', v), r: armOut('r', v) } }), bonesOf('arm:l'), 0.02, 0.12)
    const build = (neck: number): PoseSpec => ({ root: root(y), spine, neck: { flex: neck, twist: 12 }, arms: { l: armOut('l', wy), r: armOut('r', wy) }, legs })
    return [{ pose: build(restAt(build, bonesOf('head'), 35, -45)) }]
  },
}
