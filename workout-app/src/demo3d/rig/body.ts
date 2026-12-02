/**
 * Procedural mannequin body: bone list, rest pose, and the skinned geometry
 * (base body + muscle overlays). Built once per module and shared.
 *
 * All geometry is authored in each bone's LOCAL frame (or rest-world for the
 * torso), moved to rest-world with the rest frames, and skinned with
 * boneInverse = inverse(rest frame). At runtime a bone's world matrix is simply
 * its SolvedPose frame.
 */
import * as THREE from 'three'
import { MUSCLES, type MuscleId } from '@/core/types'
import { ellipsoid, loftRings, superXY, sweep } from './geometry'
import { type Frame, type V3, clamp, frameToMatrixArray, normalize, rotateLocal, signedAngle, smoothstep } from './math'
import {
  FOREARM,
  FOREARM_PROFILE,
  type LimbStation,
  HANDLE_RADIUS,
  SHANK,
  SHANK_PROFILE,
  THIGH,
  THIGH_PROFILE,
  UPPER_ARM,
  UPPER_ARM_PROFILE,
  sampleLimb,
  sampleTorso,
} from './proportions'
import { type HandShape, type Side, type SolvedPose, SIDES, solvePose, standingPose } from './pose'

/* ───────────────────────── Bones ───────────────────────── */

const SIDE_BONES = [
  'Girdle',
  'UpperArm',
  'Forearm',
  'ForearmT1',
  'ForearmT2',
  'ForearmT3',
  'HandGrip',
  'HandRelaxed',
  'HandFlat',
  'Thigh',
  'Shank',
  'Foot',
] as const
type SideBone = (typeof SIDE_BONES)[number]
export type BoneName = 'pelvis' | 'lumbar' | 'thorax' | 'neck' | 'head' | `${Side}${SideBone}`

export const BONES: BoneName[] = [
  'pelvis',
  'lumbar',
  'thorax',
  'neck',
  'head',
  ...SIDES.flatMap((s) => SIDE_BONES.map((b) => `${s}${b}` as BoneName)),
]
export const BONE_INDEX: Record<BoneName, number> = Object.fromEntries(BONES.map((b, i) => [b, i])) as Record<
  BoneName,
  number
>

const HAND_BONE: Record<HandShape, SideBone> = { grip: 'HandGrip', relaxed: 'HandRelaxed', flat: 'HandFlat' }

/** Forearm twist frames T0..T3 (T0 = hinge frame, T3 = fully aligned with the hand). */
function forearmFrames(p: SolvedPose, side: Side): Frame[] {
  const f0 = p.frames[`${side}Forearm`]
  const f3 = p.frames[`${side}ForearmTwist`]
  const a = signedAngle(f0.z, f3.z, f0.y)
  return [f0, rotateLocal(f0, 'y', a / 3), rotateLocal(f0, 'y', (2 * a) / 3), f3]
}

/** Bone frames for a solved pose; inactive hand shapes get `null` (collapsed). */
export function boneFrames(p: SolvedPose): (Frame | null)[] {
  const out: (Frame | null)[] = new Array(BONES.length).fill(null)
  out[BONE_INDEX.pelvis] = p.frames.pelvis
  out[BONE_INDEX.lumbar] = p.frames.lumbar
  out[BONE_INDEX.thorax] = p.frames.thorax
  out[BONE_INDEX.neck] = p.frames.neck
  out[BONE_INDEX.head] = p.frames.head
  for (const s of SIDES) {
    out[BONE_INDEX[`${s}Girdle`]] = p.frames[`${s}Girdle`]
    out[BONE_INDEX[`${s}UpperArm`]] = p.frames[`${s}UpperArm`]
    const fa = forearmFrames(p, s)
    out[BONE_INDEX[`${s}Forearm`]] = fa[0]
    out[BONE_INDEX[`${s}ForearmT1`]] = fa[1]
    out[BONE_INDEX[`${s}ForearmT2`]] = fa[2]
    out[BONE_INDEX[`${s}ForearmT3`]] = fa[3]
    for (const shape of ['grip', 'relaxed', 'flat'] as HandShape[]) {
      out[BONE_INDEX[`${s}${HAND_BONE[shape]}`]] = p.hands[s] === shape ? p.frames[`${s}Hand`] : null
    }
    out[BONE_INDEX[`${s}Thigh`]] = p.frames[`${s}Thigh`]
    out[BONE_INDEX[`${s}Shank`]] = p.frames[`${s}Shank`]
    out[BONE_INDEX[`${s}Foot`]] = p.frames[`${s}Foot`]
  }
  return out
}

/** The bind pose: standing, arms relaxed at the sides. */
export const REST_POSE: SolvedPose = solvePose(standingPose())
const REST_FRAMES = (() => {
  const f = boneFrames(REST_POSE)
  // every hand shape binds to the rest hand frame
  for (const s of SIDES) {
    for (const b of ['HandGrip', 'HandRelaxed', 'HandFlat'] as SideBone[]) f[BONE_INDEX[`${s}${b}`]] = REST_POSE.frames[`${s}Hand`]
  }
  return f as Frame[]
})()
const ROOT_Y = REST_POSE.frames.pelvis.o[1]

export function restBoneInverses(): THREE.Matrix4[] {
  return REST_FRAMES.map((f) => {
    const m = new THREE.Matrix4()
    m.fromArray(frameToMatrixArray(f) as number[])
    return m.invert()
  })
}

/* ───────────────────────── Geometry accumulation ───────────────────────── */

type Influence = [BoneName, number]

class SkinBuilder {
  pos: number[] = []
  nrm: number[] = []
  col: number[] = []
  si: number[] = []
  sw: number[] = []
  idx: number[] = []
  muscle: number[] = []
  edge: number[] = []

  /**
   * Append a geometry authored in `frame`-local coordinates (or rest-world when frame is null).
   * `skin(pLocal, pWorld)` returns the bone influences of a vertex.
   */
  add(
    g: THREE.BufferGeometry,
    frame: Frame | null,
    skin: (pl: V3, pw: V3) => Influence[],
    color: (pl: V3) => V3 = () => [1, 1, 1],
    extra?: { muscle: number; edge: (i: number) => number },
  ) {
    const p = g.attributes.position as THREE.BufferAttribute
    const n = g.attributes.normal as THREE.BufferAttribute
    const base = this.pos.length / 3
    const m = new THREE.Matrix4()
    if (frame) m.fromArray(frameToMatrixArray(frame) as number[])
    const nm = new THREE.Matrix3().getNormalMatrix(m)
    const v = new THREE.Vector3()
    const vn = new THREE.Vector3()
    for (let i = 0; i < p.count; i++) {
      const pl: V3 = [p.getX(i), p.getY(i), p.getZ(i)]
      v.set(pl[0], pl[1], pl[2])
      if (frame) v.applyMatrix4(m)
      vn.set(n.getX(i), n.getY(i), n.getZ(i))
      if (frame) vn.applyMatrix3(nm).normalize()
      this.pos.push(v.x, v.y, v.z)
      this.nrm.push(vn.x, vn.y, vn.z)
      const c = color(pl)
      this.col.push(c[0], c[1], c[2])
      const inf = skin(pl, [v.x, v.y, v.z])
        .filter((x) => x[1] > 1e-4)
        .sort((a, b) => b[1] - a[1])
        .slice(0, 4)
      const tot = inf.reduce((s, x) => s + x[1], 0) || 1
      for (let k = 0; k < 4; k++) {
        this.si.push(inf[k] ? BONE_INDEX[inf[k][0]] : 0)
        this.sw.push(inf[k] ? inf[k][1] / tot : 0)
      }
      if (extra) {
        this.muscle.push(extra.muscle)
        this.edge.push(extra.edge(i))
      }
    }
    const index = g.index!
    for (let i = 0; i < index.count; i++) this.idx.push(base + index.getX(i))
  }

  build(withMuscle: boolean): THREE.BufferGeometry {
    const g = new THREE.BufferGeometry()
    g.setAttribute('position', new THREE.Float32BufferAttribute(this.pos, 3))
    g.setAttribute('normal', new THREE.Float32BufferAttribute(this.nrm, 3))
    g.setAttribute('color', new THREE.Float32BufferAttribute(this.col, 3))
    g.setAttribute('skinIndex', new THREE.Uint16BufferAttribute(this.si, 4))
    g.setAttribute('skinWeight', new THREE.Float32BufferAttribute(this.sw, 4))
    if (withMuscle) {
      g.setAttribute('aMuscle', new THREE.Float32BufferAttribute(this.muscle, 1))
      g.setAttribute('aEdge', new THREE.Float32BufferAttribute(this.edge, 1))
    }
    g.setIndex(this.idx)
    g.computeBoundingSphere()
    return g
  }
}

/* ───────────────────────── Skin weights ───────────────────────── */

/** Torso / neck weights from rest-world position. */
function torsoSkin(pw: V3): Influence[] {
  const x = pw[0]
  const r = pw[1] - ROOT_Y
  const wPL = smoothstep((r - 0.02) / 0.13)
  const wLT = smoothstep((r - 0.19) / 0.13)
  const wTN = smoothstep((r - 0.535) / 0.07)
  const wNH = smoothstep((r - 0.64) / 0.05)
  let pelvis = 1 - wPL
  const lumbar = wPL * (1 - wLT)
  let thorax = wLT * (1 - wTN)
  const neck = wTN * (1 - wNH)
  const head = wNH
  const g = smoothstep((Math.abs(x) - 0.06) / 0.11) * smoothstep((r - 0.37) / 0.12) * 0.85
  const girdle = thorax * g
  thorax -= girdle
  if (pelvis < 0) pelvis = 0
  return [
    ['pelvis', pelvis],
    ['lumbar', lumbar],
    ['thorax', thorax],
    ['neck', neck],
    ['head', head],
    [x >= 0 ? 'lGirdle' : 'rGirdle', girdle],
  ]
}

const rigid =
  (b: BoneName) =>
  (): Influence[] => [[b, 1]]

/* ───────────────────────── Part generators ───────────────────────── */

const RADIAL = 40

/** Torso + neck loft in rest-world coordinates. */
function torsoGeometry(): THREE.BufferGeometry {
  const rs: number[] = []
  // dense near the rounded bottom, regular above
  for (let r = -0.108; r < -0.07; r += 0.006) rs.push(r)
  for (let r = -0.07; r <= 0.555; r += 0.0175) rs.push(r)
  rs.push(0.555)
  const rings: V3[][] = []
  for (const r of rs) {
    const s = sampleTorso(r)
    const ring: V3[] = []
    const zc = (s.front + s.back) / 2
    for (let j = 0; j < RADIAL; j++) {
      const th = (j / RADIAL) * Math.PI * 2
      const [cx, cy] = superXY(th, s.n)
      const depth = cy >= 0 ? s.front - zc : zc - s.back
      ring.push([cx * Math.max(s.hw, 0.002), ROOT_Y + r, zc + cy * Math.max(depth, 0.002)])
    }
    rings.push(ring)
  }
  // neck
  const neck: [number, number, number][] = [
    // r, zc, radius
    [0.575, -0.033, 0.061],
    [0.6, -0.031, 0.058],
    [0.63, -0.029, 0.056],
    [0.66, -0.028, 0.055],
    [0.69, -0.03, 0.053],
    [0.715, -0.035, 0.045],
  ]
  for (const [r, zc, rad] of neck) {
    const ring: V3[] = []
    for (let j = 0; j < RADIAL; j++) {
      const th = (j / RADIAL) * Math.PI * 2
      ring.push([Math.cos(th) * rad * 1.02, ROOT_Y + r, zc + Math.sin(th) * rad])
    }
    rings.push(ring)
  }
  return loftRings(rings)
}

/** Elliptic lathe along +Y from 0 to length with rounded end caps. */
function limbGeometry(profile: LimbStation[], length: number, capStart = true, capEnd = true): THREE.BufferGeometry {
  const rings: V3[][] = []
  const radial = 32
  const ring = (t: number, k: number, yOff: number) => {
    const s = sampleLimb(profile, t)
    const out: V3[] = []
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      out.push([Math.cos(th) * s.rl * k, t * length + yOff, (s.ap ?? 0) + Math.sin(th) * s.rap * k])
    }
    return out
  }
  const capN = 5
  if (capStart) {
    const s = sampleLimb(profile, 0)
    const cr = Math.min(s.rl, s.rap)
    for (let i = capN; i >= 1; i--) {
      const a = (i / capN) * (Math.PI / 2)
      rings.push(ring(0, Math.max(Math.cos(a), 0.03), -Math.sin(a) * cr))
    }
  }
  const n = 22
  for (let i = 0; i <= n; i++) rings.push(ring(i / n, 1, 0))
  if (capEnd) {
    const s = sampleLimb(profile, 1)
    const cr = Math.min(s.rl, s.rap)
    for (let i = 1; i <= capN; i++) {
      const a = (i / capN) * (Math.PI / 2)
      rings.push(ring(1, Math.max(Math.cos(a), 0.03), Math.sin(a) * cr))
    }
  }
  return loftRings(rings)
}

/** Hand in its local frame (Y = fingers, Z = palm normal). `t` = thumb side sign in local X. */
function handGeometries(side: Side, shape: HandShape): THREE.BufferGeometry[] {
  const t = side === 'l' ? -1 : 1
  const parts: THREE.BufferGeometry[] = []
  // palm
  parts.push(ellipsoid([0, 0.05, 0.0], [0.04, 0.056, 0.0165], [0, 0, 0], { n: 3, taper: -0.12, w: 28, h: 18 }))
  // thenar eminence
  parts.push(ellipsoid([t * 0.024, 0.036, 0.011], [0.019, 0.032, 0.014], [0, 0, t * 12]))
  // fingers (mitten)
  let path: V3[]
  if (shape === 'grip') {
    const gy = 0.082
    const gz = 0.03
    const rho = HANDLE_RADIUS + 0.011
    path = [[0, 0.098, 0.004]]
    for (const deg of [-25, 10, 45, 80, 115, 150, 182]) {
      const a = (deg * Math.PI) / 180
      const rr = deg < 0 ? rho + 0.004 : rho
      path.push([0, gy + Math.cos(a) * rr, gz + Math.sin(a) * rr])
    }
  } else if (shape === 'relaxed') {
    path = [
      [0, 0.098, 0.002],
      [0, 0.128, 0.008],
      [0, 0.152, 0.024],
      [0, 0.163, 0.048],
    ]
  } else {
    path = [
      [0, 0.098, 0.0],
      [0, 0.135, 0.002],
      [0, 0.168, 0.006],
      [0, 0.186, 0.01],
    ]
  }
  parts.push(
    sweep(path, (s) => [0.04 - 0.005 * s, 0.0118 - 0.0022 * s, 3], {
      segments: 24,
      radial: 24,
      widthAxis: [1, 0, 0],
    }),
  )
  // thumb
  let thumb: V3[]
  if (shape === 'grip') {
    thumb = [
      [t * 0.033, 0.024, 0.006],
      [t * 0.045, 0.044, 0.028],
      [t * 0.041, 0.062, 0.056],
      [t * 0.024, 0.079, 0.07],
      [t * 0.006, 0.092, 0.069],
    ]
  } else if (shape === 'relaxed') {
    thumb = [
      [t * 0.033, 0.024, 0.006],
      [t * 0.048, 0.05, 0.02],
      [t * 0.052, 0.075, 0.032],
      [t * 0.046, 0.094, 0.04],
    ]
  } else {
    thumb = [
      [t * 0.033, 0.024, 0.004],
      [t * 0.052, 0.05, 0.006],
      [t * 0.064, 0.077, 0.005],
      [t * 0.07, 0.098, 0.003],
    ]
  }
  parts.push(sweep(thumb, (s) => [0.0118 - 0.0025 * s, 0.0108 - 0.002 * s, 2.2], { segments: 16, radial: 16 }))
  return parts
}

/** Shoe in the foot frame (origin ankle, Y up, Z toes). */
function shoeGeometry(): THREE.BufferGeometry {
  // z, half width, top y, bottom y, lateral shift
  const st: [number, number, number, number][] = [
    [-0.069, 0.004, -0.04, -0.06],
    [-0.067, 0.02, -0.022, -0.065],
    [-0.062, 0.03, 0.0, -0.068],
    [-0.05, 0.035, 0.018, -0.069],
    [-0.03, 0.038, 0.027, -0.069],
    [0.0, 0.041, 0.03, -0.069],
    [0.03, 0.044, 0.016, -0.069],
    [0.07, 0.048, -0.008, -0.069],
    [0.11, 0.051, -0.022, -0.069],
    [0.15, 0.052, -0.031, -0.069],
    [0.18, 0.048, -0.037, -0.068],
    [0.198, 0.04, -0.042, -0.067],
    [0.208, 0.028, -0.047, -0.065],
    [0.213, 0.012, -0.052, -0.063],
    [0.214, 0.003, -0.055, -0.062],
  ]
  const rings: V3[][] = []
  const radial = 36
  for (const [z, hw, top, bot] of st) {
    const ring: V3[] = []
    const mid = (top + bot) / 2
    const half = (top - bot) / 2
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      const lower = Math.sin(th) < 0
      const [cx, cy] = superXY(th, lower ? 5 : 2.4)
      ring.push([cx * hw, mid + cy * half, z])
    }
    rings.push(ring)
  }
  return loftRings(rings)
}

/** Egg-shaped head in the head frame (origin at the head pivot). */
function headGeometry(): THREE.BufferGeometry {
  const g = new THREE.SphereGeometry(1, 40, 30)
  g.deleteAttribute('uv')
  const p = g.attributes.position as THREE.BufferAttribute
  for (let i = 0; i < p.count; i++) {
    const ux = p.getX(i)
    const uy = p.getY(i)
    const uz = p.getZ(i)
    const lower = uy < 0
    const taper = lower ? 1 - 0.3 * uy * uy : 1 - 0.06 * uy * uy
    const x = ux * 0.077 * taper
    const y = uy * 0.118
    let z = uz * 0.098 * (lower ? 1 - 0.1 * uy * uy : 1)
    if (lower && uz > 0) z += 0.012 * -uy * uz // jaw slightly forward
    if (uz < 0 && uy > -0.2) z *= 1.04 // occiput
    p.setXYZ(i, x, y, z)
  }
  g.computeVertexNormals()
  g.translate(0, 0.08, 0.022)
  return g
}

/* ───────────────────────── Muscles ───────────────────────── */

type BlobSeg = 'torso' | 'UpperArm' | 'Forearm' | 'Thigh' | 'Shank'
interface Blob {
  m: MuscleId
  seg: BlobSeg
  /** torso: rest [x(left), r, z]; limbs: local [lateral, y, z(anterior)] */
  c: V3
  r: V3
  rot?: V3
  taper?: number
  /** outward reference point (defaults to the segment axis) */
  from?: V3
}

const BLOBS: Blob[] = [
  // ── chest
  { m: 'chest', seg: 'torso', c: [0.078, 0.36, 0.108], r: [0.072, 0.052, 0.026], rot: [8, 18, -14] },
  { m: 'upper-chest', seg: 'torso', c: [0.08, 0.425, 0.096], r: [0.064, 0.034, 0.024], rot: [-10, 18, 14] },
  // ── abs (4 rows) and lower abs
  { m: 'abs', seg: 'torso', c: [0.031, 0.305, 0.104], r: [0.03, 0.027, 0.012], rot: [8, 10, 0] },
  { m: 'abs', seg: 'torso', c: [0.031, 0.25, 0.098], r: [0.03, 0.027, 0.012], rot: [4, 10, 0] },
  { m: 'abs', seg: 'torso', c: [0.031, 0.195, 0.096], r: [0.029, 0.027, 0.012], rot: [0, 10, 0] },
  { m: 'abs', seg: 'torso', c: [0.03, 0.12, 0.093], r: [0.029, 0.05, 0.012], rot: [-6, 8, 0] },
  // ── obliques
  { m: 'obliques', seg: 'torso', c: [0.112, 0.19, 0.06], r: [0.035, 0.1, 0.05], rot: [0, 35, -12] },
  { m: 'obliques', seg: 'torso', c: [0.13, 0.3, 0.05], r: [0.03, 0.05, 0.045], rot: [0, 40, -25] },
  // ── back
  { m: 'lats', seg: 'torso', c: [0.085, 0.25, -0.076], r: [0.06, 0.1, 0.022], rot: [0, -20, 12] },
  { m: 'lats', seg: 'torso', c: [0.135, 0.355, -0.06], r: [0.045, 0.1, 0.04], rot: [0, -40, 14] },
  { m: 'upper-back', seg: 'torso', c: [0.092, 0.41, -0.098], r: [0.052, 0.048, 0.02], rot: [0, -12, 0] },
  { m: 'upper-back', seg: 'torso', c: [0.14, 0.385, -0.085], r: [0.028, 0.045, 0.024], rot: [0, -35, 25] },
  { m: 'upper-back', seg: 'torso', c: [0.042, 0.42, -0.104], r: [0.03, 0.055, 0.014], rot: [0, 0, 12] },
  { m: 'traps', seg: 'torso', c: [0.085, 0.52, -0.04], r: [0.075, 0.026, 0.048], rot: [0, 0, -24] },
  { m: 'traps', seg: 'torso', c: [0.032, 0.45, -0.1], r: [0.036, 0.095, 0.016], rot: [6, 0, -6] },
  { m: 'lower-back', seg: 'torso', c: [0.034, 0.17, -0.079], r: [0.024, 0.11, 0.017], rot: [-6, 0, 0] },
  // ── hips
  { m: 'glutes', seg: 'torso', c: [0.075, -0.032, -0.1], r: [0.083, 0.085, 0.045], rot: [10, -12, 0] },
  { m: 'abductors', seg: 'torso', c: [0.145, 0.045, -0.035], r: [0.04, 0.055, 0.06], rot: [0, -30, 8] },
  { m: 'hip-flexors', seg: 'torso', c: [0.085, 0.0, 0.066], r: [0.03, 0.06, 0.025], rot: [10, 15, 28] },
  // ── upper arm (local: lateral, y down the bone, z anterior)
  { m: 'side-delts', seg: 'UpperArm', c: [0.026, 0.035, 0.0], r: [0.034, 0.078, 0.046], taper: 0.35, from: [0, 0, 0] },
  { m: 'front-delts', seg: 'UpperArm', c: [0.008, 0.028, 0.03], r: [0.034, 0.072, 0.03], rot: [0, 0, 8], taper: 0.4, from: [0, 0, 0] },
  { m: 'rear-delts', seg: 'UpperArm', c: [0.008, 0.028, -0.03], r: [0.034, 0.07, 0.029], rot: [0, 0, 8], taper: 0.4, from: [0, 0, 0] },
  { m: 'biceps', seg: 'UpperArm', c: [-0.004, 0.18, 0.022], r: [0.03, 0.1, 0.03], taper: 0.1 },
  { m: 'brachialis', seg: 'UpperArm', c: [0.03, 0.245, 0.008], r: [0.017, 0.05, 0.021] },
  { m: 'triceps', seg: 'UpperArm', c: [-0.008, 0.15, -0.022], r: [0.031, 0.12, 0.028], taper: -0.15 },
  { m: 'triceps', seg: 'UpperArm', c: [0.024, 0.115, -0.016], r: [0.022, 0.07, 0.022] },
  // ── forearm
  { m: 'forearms', seg: 'Forearm', c: [-0.01, 0.075, 0.014], r: [0.027, 0.08, 0.022], taper: 0.25 },
  { m: 'forearms', seg: 'Forearm', c: [0.021, 0.06, 0.002], r: [0.021, 0.08, 0.024], taper: 0.3 },
  // ── thigh
  { m: 'quads', seg: 'Thigh', c: [0.0, 0.2, 0.044], r: [0.034, 0.15, 0.034], taper: 0.15 },
  { m: 'quads', seg: 'Thigh', c: [0.046, 0.23, 0.008], r: [0.038, 0.15, 0.046], taper: 0.1 },
  { m: 'quads', seg: 'Thigh', c: [-0.036, 0.335, 0.02], r: [0.03, 0.06, 0.031], taper: -0.25 },
  { m: 'hamstrings', seg: 'Thigh', c: [0.022, 0.21, -0.043], r: [0.038, 0.14, 0.034] },
  { m: 'hamstrings', seg: 'Thigh', c: [-0.022, 0.21, -0.042], r: [0.036, 0.14, 0.032] },
  { m: 'adductors', seg: 'Thigh', c: [-0.05, 0.12, 0.0], r: [0.038, 0.1, 0.045], rot: [0, 0, 8], taper: 0.3 },
  // ── shank
  { m: 'calves', seg: 'Shank', c: [-0.016, 0.125, -0.036], r: [0.028, 0.085, 0.03] },
  { m: 'calves', seg: 'Shank', c: [0.019, 0.115, -0.032], r: [0.025, 0.075, 0.028] },
  { m: 'calves', seg: 'Shank', c: [0.0, 0.22, -0.026], r: [0.038, 0.08, 0.024] },
]

/* ───────────────────────── Build ───────────────────────── */

export interface MannequinGeometry {
  body: THREE.BufferGeometry
  muscles: THREE.BufferGeometry
}

let cache: MannequinGeometry | null = null

export function buildMannequinGeometry(): MannequinGeometry {
  if (cache) return cache
  const body = new SkinBuilder()
  const mus = new SkinBuilder()
  const F = (name: BoneName) => REST_FRAMES[BONE_INDEX[name]]
  const white = (): V3 => [1, 1, 1]

  // torso + neck
  body.add(torsoGeometry(), null, (_pl, pw) => torsoSkin(pw), white)
  // head
  body.add(headGeometry(), F('head'), rigid('head'))

  for (const s of SIDES) {
    // shoulder ball
    body.add(ellipsoid([0, 0.004, 0], [0.05, 0.052, 0.05]), F(`${s}UpperArm`), rigid(`${s}UpperArm`))
    body.add(limbGeometry(UPPER_ARM_PROFILE, UPPER_ARM), F(`${s}UpperArm`), rigid(`${s}UpperArm`))
    body.add(ellipsoid([0, 0, 0], [0.04, 0.04, 0.038]), F(`${s}Forearm`), rigid(`${s}Forearm`))
    // forearm with twist distribution
    body.add(limbGeometry(FOREARM_PROFILE, FOREARM), F(`${s}Forearm`), (pl) => {
      const t = clamp(pl[1] / FOREARM, 0, 1)
      const k = clamp((t - 0.12) / 0.8, 0, 1) * 3
      const i = Math.min(2, Math.floor(k))
      const f = k - i
      const names: BoneName[] = [`${s}Forearm`, `${s}ForearmT1`, `${s}ForearmT2`, `${s}ForearmT3`]
      return [
        [names[i], 1 - f],
        [names[i + 1], f],
      ]
    })
    body.add(ellipsoid([0, FOREARM + 0.004, 0], [0.021, 0.022, 0.028]), F(`${s}Forearm`), rigid(`${s}ForearmT3`))
    for (const shape of ['grip', 'relaxed', 'flat'] as HandShape[]) {
      for (const g of handGeometries(s, shape)) body.add(g, F(`${s}${HAND_BONE[shape]}`), rigid(`${s}${HAND_BONE[shape]}`))
    }
    // legs
    body.add(limbGeometry(THIGH_PROFILE, THIGH), F(`${s}Thigh`), rigid(`${s}Thigh`))
    body.add(ellipsoid([0, THIGH - 0.012, 0.043], [0.03, 0.034, 0.018]), F(`${s}Thigh`), rigid(`${s}Thigh`))
    body.add(ellipsoid([0, 0.004, -0.002], [0.051, 0.052, 0.05]), F(`${s}Shank`), rigid(`${s}Shank`))
    body.add(limbGeometry(SHANK_PROFILE, SHANK), F(`${s}Shank`), rigid(`${s}Shank`))
    body.add(ellipsoid([0, SHANK - 0.004, -0.004], [0.037, 0.03, 0.032]), F(`${s}Shank`), rigid(`${s}Shank`))
    const shoeCol = (pl: V3): V3 => (pl[1] < -0.058 ? [0.2, 0.2, 0.21] : [0.38, 0.38, 0.4])
    body.add(shoeGeometry(), F(`${s}Foot`), rigid(`${s}Foot`), shoeCol)
  }

  // muscles
  for (const b of BLOBS) {
    const mi = MUSCLES.indexOf(b.m)
    for (const s of SIDES) {
      const sign = s === 'l' ? 1 : -1
      const rot: V3 = b.rot ?? [0, 0, 0]
      if (b.seg === 'torso') {
        const c: V3 = [b.c[0] * sign, ROOT_Y + b.c[1], b.c[2]]
        const rotM: V3 = [rot[0], rot[1] * sign, rot[2] * sign]
        const st = sampleTorso(b.c[1])
        const axisPt: V3 = [0, ROOT_Y + b.c[1], (st.front + st.back) / 2]
        const out = normalize([c[0] - axisPt[0], c[1] - axisPt[1], c[2] - axisPt[2]])
        const g = ellipsoid(c, b.r, rotM, { taper: b.taper })
        const edge = edgeFn(rotM, out)
        mus.add(g, null, (_pl, pw) => torsoSkin(pw), white, { muscle: mi, edge })
      } else {
        // limb local: X_local = −lateral on the left side, +lateral on the right
        const lx = s === 'l' ? -1 : 1
        const c: V3 = [b.c[0] * lx, b.c[1], b.c[2]]
        const rotM: V3 = lx < 0 ? [rot[0], -rot[1], -rot[2]] : rot
        const fromPt: V3 = b.from ? [b.from[0] * lx, b.from[1], b.from[2]] : [0, b.c[1], 0]
        const out = normalize([c[0] - fromPt[0], c[1] - fromPt[1], c[2] - fromPt[2]])
        const g = ellipsoid(c, b.r, rotM, { taper: b.taper })
        const edge = edgeFn(rotM, out)
        const bone: BoneName = `${s}${b.seg}` as BoneName
        mus.add(g, F(bone), rigid(bone), white, { muscle: mi, edge })
      }
    }
  }

  cache = { body: body.build(false), muscles: mus.build(true) }
  return cache
}

/** Per-vertex "crown" factor of an ellipsoid blob: 1 at the outward crown, 0 at its rim. */
function edgeFn(rotDeg: V3, outward: V3): (i: number) => number {
  // the generator is a SphereGeometry(1, 24, 16): recompute unit directions in the same order
  const unit = new THREE.SphereGeometry(1, 24, 16).attributes.position as THREE.BufferAttribute
  const m = new THREE.Matrix4().makeRotationFromEuler(
    new THREE.Euler((rotDeg[0] * Math.PI) / 180, (rotDeg[1] * Math.PI) / 180, (rotDeg[2] * Math.PI) / 180),
  )
  const v = new THREE.Vector3()
  return (i: number) => {
    v.set(unit.getX(i), unit.getY(i), unit.getZ(i)).applyMatrix4(m)
    return clamp(v.x * outward[0] + v.y * outward[1] + v.z * outward[2], 0, 1)
  }
}

export { MUSCLES }
