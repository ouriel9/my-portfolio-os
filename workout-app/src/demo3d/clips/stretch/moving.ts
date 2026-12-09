/**
 * Moving items shown as a strip of 2–3 stills (docs/v3-research/stretching.md §6.2): the Cossack
 * squat (15), the walking lunge with rotation (20), the world's greatest stretch (22) and the
 * inchworm (23). The alternating items (15, 20) show the left side; the world's greatest stretch has
 * a side (the front leg).
 */
import { bisect, restAt } from '../../rig/ground-poses'
import { type V3, add, addScaled, dist, normalize, scale, sub, toWorld } from '../../rig/math'
import { type ArmSpec, type PoseSpec, type RootSpec, rootFrame, solvePose } from '../../rig/pose'
import { FOREARM, HIP_HALF_WIDTH, SHANK, THIGH, UPPER_ARM } from '../../rig/proportions'
import { bonesOf } from '../../rig/skin-probe'
import { solve1d } from '../helpers'
import { boardAxes, onToes } from '../b4-floor'
import { floorPalm } from './parts'
import type { StretchStillDef } from './types'



/* ───────────────────────── 15. Cossack squat ───────────────────────── */

const COSSACK_ARMS: PoseSpec['arms'] = {
  l: { fk: { flex: 78, abduct: 2, rotate: 10, elbow: 34 }, hand: 'relaxed' },
  r: { fk: { flex: 78, abduct: 2, rotate: 10, elbow: 34 }, hand: 'relaxed' },
}

export const cossackSquat: StretchStillDef = {
  item: 15,
  slug: 'cossack-squat',
  title: 'Cossack squat',
  visual: 'strip',
  sided: false,
  stretched: [{ muscle: 'adductors', side: 'r' }],
  props: {},
  camera: { azimuthDeg: 14, elevationDeg: 10 },
  frames: () => {
    const toeL: V3 = [0.5, 0, 0.87]
    const toeR: V3 = [-0.5, 0, 0.87]
    // 1. wide stance, tall
    const wide: PoseSpec = {
      root: { pos: [0, 0.85, 0] },
      spine: { flex: 0 },
      neck: { flex: 3 },
      arms: COSSACK_ARMS,
      legs: { l: { plant: [0.45, 0, 0], toe: toeL, pole: [0.4, 0, 1], poleSpace: 'body' }, r: { plant: [-0.45, 0, 0], toe: toeR, pole: [0.4, 0, 1], poleSpace: 'body' } },
    }
    // 2. sat into the left hip, heel down; the right leg straight, heel on the floor and toes up
    const sitBuild = (ay: number): PoseSpec => {
      const root: RootSpec = { pos: [0.22, 0.56, -0.12], pitch: 26, roll: -4 }
      const f = rootFrame(root)
      const hipR = toWorld(f, [-HIP_HALF_WIDTH, 0, 0])
      const L = (THIGH + SHANK) * 0.985
      const dy = hipR[1] - ay
      const ankle: V3 = [hipR[0] - Math.sqrt(Math.max(0.01, L * L - dy * dy)), ay, 0.02]
      return {
        root,
        spine: { flex: 10, lateral: -4 },
        neck: { flex: -6 },
        arms: COSSACK_ARMS,
        legs: {
          l: { plant: [0.47, 0, 0.04], toe: toeL, pole: [0.6, 0, 1], poleSpace: 'body' },
          r: { ankle, pole: [0, 0.2, 1], poleSpace: 'body', ankleFlex: 22, toeOut: -15 },
        },
      }
    }
    const ay = restAt(sitBuild, bonesOf('rFoot'), 0.02, 0.2)
    return [{ pose: wide }, { pose: sitBuild(ay) }]
  },
}

/* ───────────────────────── 20. walking lunge with rotation ───────────────────────── */

/** A lunge, left foot ahead, the back knee a hand's width above the floor, on the back toes. */
function lunge(spine: PoseSpec['spine'], arms: PoseSpec['arms'], neck: PoseSpec['neck'] = { flex: 2 }): PoseSpec {
  const back = onToes(-0.11, 0.012, -0.66, 58)
  return {
    root: { pos: [0, 0.55, -0.04], pitch: 2 },
    spine,
    neck,
    arms,
    legs: { l: { plant: [0.11, 0, 0.46], toe: [0.04, 0, 1], pole: [0.1, 0.4, 1], poleSpace: 'world' }, r: { ...back.leg, pole: [0, -0.6, 0.4], poleSpace: 'world' } },
  }
}

const REACH: PoseSpec['arms'] = {
  l: { fk: { flex: 84, abduct: 4, elbow: 8 }, pronation: 0, hand: 'relaxed' },
  r: { fk: { flex: 84, abduct: 4, elbow: 8 }, pronation: 0, hand: 'relaxed' },
}

export const lungeRotation: StretchStillDef = {
  item: 20,
  slug: 'lunge-rotation',
  title: 'Walking lunge with rotation',
  visual: 'strip',
  sided: false,
  stretched: [
    { muscle: 'quads', regions: ['rectus-femoris'], side: 'r' },
    { muscle: 'hip-flexors', side: 'r', deepOnly: true },
  ],
  props: {},
  camera: { azimuthDeg: 34, elevationDeg: 12 },
  // 1. the lunge, arms straight ahead; 2. the chest turned toward the front leg, the arms with it
  frames: () => [{ pose: lunge({ flex: 0 }, REACH) }, { pose: lunge({ flex: 0, twist: 42 }, REACH, { flex: 2, twist: 12 }) }],
}

/* ───────────────────────── 22. world's greatest stretch ───────────────────────── */

const WG_FRONT: V3 = [0.14, 0, 0.6]

/**
 * The back leg of a lunge on the ball of the foot, nearly straight: the toe tip placed where the
 * leg from the hip reaches with the knee a little soft.
 */
function backToes(root: RootSpec, lift: number, bend = 0.965): ReturnType<typeof onToes> {
  const hipR = toWorld(rootFrame(root), [-HIP_HALF_WIDTH, 0, 0])
  const L = (THIGH + SHANK) * bend
  const tip = bisect((z) => L - dist(onToes(-0.1, 0.012, z, lift).ankle, hipR), hipR[2] - 1.3, hipR[2] - 0.1)
  return onToes(-0.1, 0.012, tip, lift)
}

function wgLower(root: RootSpec, spine: PoseSpec['spine'], backLift: number): PoseSpec {
  const back = backToes(root, backLift)
  return {
    root,
    spine,
    neck: { flex: -4 },
    legs: { l: { plant: WG_FRONT, toe: [0.06, 0, 1], pole: [0.15, 0.5, 1], poleSpace: 'world' }, r: { ...back.leg, pole: [0, -0.6, 0.3], poleSpace: 'world' } },
  }
}

export const worldsGreatest: StretchStillDef = {
  item: 22,
  slug: 'worlds-greatest',
  title: "World's greatest stretch",
  visual: 'strip',
  sided: true,
  sideRef: 'the front leg',
  stretched: [
    { muscle: 'quads', regions: ['rectus-femoris'], side: 'other' },
    { muscle: 'hip-flexors', side: 'other', deepOnly: true },
  ],
  props: {},
  camera: { azimuthDeg: 52, elevationDeg: 20 },
  frames: () => {
    // 1. a deep lunge, the right hand on the floor inside the left foot, the left elbow down to the instep
    const low = wgLower({ pos: [0, 0.44, 0.17], pitch: 60 }, { flex: 18 }, 62)
    const rHand = floorPalm(low, 'r', WG_FRONT[0] - 0.2, WG_FRONT[2] - 0.06, [-0.4, 0, -1], 'world')
    const elbow: V3 = [WG_FRONT[0] - 0.05, 0.16, WG_FRONT[2] - 0.1]
    const lDown: ArmSpec = { wrist: add(elbow, [0.02, 0.02, FOREARM * 0.96]), poleTarget: add(elbow, [0, -0.4, -0.1]), palm: [-1, 0, 0], hand: 'relaxed' }
    const f1: PoseSpec = { ...low, arms: { r: rHand, l: lDown }, neck: { flex: 8, twist: 0 } }
    // 2. the left arm turns up to the sky, the chest with it; the eyes follow the hand
    const turned: PoseSpec = { ...low, spine: { flex: 10, twist: 46 }, neck: { flex: -14, twist: 34 } }
    const s2 = solvePose(turned)
    const rHand2 = floorPalm(turned, 'r', WG_FRONT[0] - 0.2, WG_FRONT[2] - 0.06, [-0.4, 0, -1], 'world')
    const lUp: ArmSpec = { wrist: add(s2.joints.lShoulder, [0.06, (UPPER_ARM + FOREARM) * 0.98, -0.06]), pole: [1, 0, -0.3], palm: [0, 0, 1], hand: 'relaxed' }
    const f2: PoseSpec = { ...turned, arms: { r: rHand2, l: lUp } }
    // 3. both hands on the floor either side of the front foot, the hips back, the front leg straightening
    const fold = wgLower({ pos: [0, 0.6, 0.02], pitch: 84 }, { flex: 26 }, 52)
    const lH = floorPalm(fold, 'l', WG_FRONT[0] + 0.22, WG_FRONT[2] - 0.04, [0.4, 0, -1], 'world')
    const rH = floorPalm({ ...fold, arms: { l: lH } }, 'r', WG_FRONT[0] - 0.2, WG_FRONT[2] - 0.04, [-0.4, 0, -1], 'world')
    const f3: PoseSpec = { ...fold, arms: { l: lH, r: rH }, neck: { flex: 6 } }
    return [{ pose: f1 }, { pose: f2 }, { pose: f3 }]
  },
}

/* ───────────────────────── 23. inchworm ───────────────────────── */

const LEG = (THIGH + SHANK) * 0.995
/** A straight-body board on the toes (high plank), the shoulders over the hands. */
function highPlank(): { pose: PoseSpec; hands: { l: V3; r: V3 } } {
  const board = (beta: number): PoseSpec => {
    const l = onToes(0.1, 0.012, -0.6, 62)
    const r = onToes(-0.1, 0.012, -0.6, 62)
    const { up, forward } = boardAxes(beta)
    const mid = scale(add(l.ankle, r.ankle), 0.5)
    return {
      root: { pos: addScaled(mid, up, LEG), up, forward },
      spine: { flex: 1 },
      neck: { flex: -6 },
      scapula: { l: { protraction: 0.35 }, r: { protraction: 0.35 } },
      legs: { l: l.leg, r: r.leg },
    }
  }
  // forearm vertical over a flat palm: the shoulder one arm (and the palm's depth) above the floor
  const armReach = UPPER_ARM + FOREARM + 0.021
  const beta = solve1d((b) => solvePose(board(b)).joints.lShoulder[1] - armReach * 0.985, 0, 40)
  const base = board(beta)
  const s = solvePose(base)
  const hands = { l: [s.joints.lShoulder[0], 0, s.joints.lShoulder[2] + 0.055] as V3, r: [s.joints.rShoulder[0], 0, s.joints.rShoulder[2] + 0.055] as V3 }
  const lA = floorPalm(base, 'l', hands.l[0], hands.l[2], [0.25, -1, 0])
  const rA = floorPalm({ ...base, arms: { l: lA } }, 'r', hands.r[0], hands.r[2], [0.25, -1, 0])
  return { pose: { ...base, arms: { l: lA, r: rA } }, hands }
}

export const inchworm: StretchStillDef = {
  item: 23,
  slug: 'inchworm',
  title: 'Inchworm',
  visual: 'strip',
  sided: false,
  stretched: [{ muscle: 'hamstrings', side: 'both' }],
  props: {},
  camera: { azimuthDeg: 70, elevationDeg: 14 },
  frames: () => {
    // 1. hinged down from standing, knees soft, palms on the floor ahead of the feet
    const fold: PoseSpec = {
      root: { pos: [0, 0.89, -0.17], pitch: 96 },
      spine: { flex: 40, thorax: { flex: 14 } },
      neck: { flex: 10 },
      legs: { l: { plant: [0.11, 0, 0], toe: [0.1, 0, 1] }, r: { plant: [-0.11, 0, 0], toe: [-0.1, 0, 1] } },
    }
    const fl = floorPalm(fold, 'l', 0.15, 0.26, [0.3, 0, -1])
    const f1: PoseSpec = { ...fold, arms: { l: fl, r: floorPalm({ ...fold, arms: { l: fl } }, 'r', -0.15, 0.26, [0.3, 0, -1]) } }
    // 2. walked out to a high plank
    const plank = highPlank()
    // 3. the feet walked in toward the hands, hips high, knees soft
    const hz = plank.hands.l[2]
    const hip: V3 = [0, 0.84, hz - 0.46]
    const up = normalize(sub([0, 0.56, hz - 0.08], hip))
    const forward = normalize([0, -up[2], up[1]])
    const pike: PoseSpec = {
      root: { pos: hip, up, forward },
      spine: { flex: 10 },
      neck: { flex: 16 },
      scapula: { l: { protraction: 0.2, elevation: 0.3 }, r: { protraction: 0.2, elevation: 0.3 } },
      legs: { l: { plant: [0.11, 0, hz - 0.84], toe: [0.08, 0, 1], heelLift: 14 }, r: { plant: [-0.11, 0, hz - 0.84], toe: [-0.08, 0, 1], heelLift: 14 } },
    }
    const pl = floorPalm(pike, 'l', plank.hands.l[0], hz, [0.3, 0, -1])
    const f3: PoseSpec = { ...pike, arms: { l: pl, r: floorPalm({ ...pike, arms: { l: pl } }, 'r', plank.hands.r[0], hz, [0.3, 0, -1]) } }
    return [{ pose: f1 }, { pose: plank.pose }, { pose: f3 }]
  },
}

