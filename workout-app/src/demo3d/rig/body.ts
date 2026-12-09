/**
 * Procedural mannequin body: bone list, bind pose, and ONE skinned geometry.
 *
 *  - Torso + neck: a lofted superellipse surface, linearly skinned across
 *    pelvis → lumbar → thorax → neck → head (+ shoulder girdles).
 *  - Arms / legs: one continuous lathe per limb (shoulder dome → wrist,
 *    hip dome → ankle) blended across the elbow / knee, with the forearm
 *    twist spread over four bones so pronation never pinches.
 *  - Hands (grip / relaxed / flat variants on separate bones), shoes, head.
 *  - Muscles: surface patches (centre given as height + angle on the body)
 *    that both SCULPT the surface (displacement along the normal) and carry
 *    soft per-vertex weights used to tint highlighted muscles in the shader.
 */
import * as THREE from 'three'
import { MUSCLES, type MuscleId } from '@/core/types'
import { ellipsoid, loftRings, superXY, sweep } from './geometry'
import {
  type Frame,
  type V3,
  clamp,
  cross,
  dirToWorld,
  dot,
  frameToMatrixArray,
  normalize,
  rotateAxis,
  rotateLocal,
  signedAngle,
  smoothstep,
  sub,
  toWorld,
} from './math'
import {
  ARM_PROFILE,
  FOREARM,
  HANDLE_RADIUS,
  HIP_HEIGHT,
  LEG_PROFILE,
  type LimbStation,
  SHANK,
  THIGH,
  UPPER_ARM,
  sampleLimb,
  sampleTorso,
} from './proportions'
import { type HandShape, type Side, type SolvedPose, SIDES, solvePose } from './pose'
import { type Candidate, CandidateStore, assignSlots, candidatesAt, reliefAt } from '../anatomy/bake'
import { buildSheets, type Sheet, sheetSize } from '../anatomy/sheet'
import type { SheetSize } from '../anatomy/pattern'
import { sideMuscles } from '../anatomy/ids'
import type { AnatSegment } from '@/data/anatomy/muscles'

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

/** The bind pose: standing, straight limbs, arms 10° out. */
export const REST_POSE: SolvedPose = solvePose({
  root: { pos: [0, HIP_HEIGHT, 0] },
  arms: { l: { fk: { abduct: 10, elbow: 0 } }, r: { fk: { abduct: 10, elbow: 0 } } },
  legs: { l: { fk: { abduct: 1.5, knee: 0 } }, r: { fk: { abduct: 1.5, knee: 0 } } },
})
const REST_FRAMES = (() => {
  const f = boneFrames(REST_POSE)
  for (const s of SIDES) {
    for (const b of ['HandGrip', 'HandRelaxed', 'HandFlat'] as SideBone[]) f[BONE_INDEX[`${s}${b}`]] = REST_POSE.frames[`${s}Hand`]
  }
  return f as Frame[]
})()
const ROOT_Y = REST_POSE.frames.pelvis.o[1]

export function restBoneInverses(): THREE.Matrix4[] {
  return REST_FRAMES.map((f) => new THREE.Matrix4().fromArray(frameToMatrixArray(f) as number[]).invert())
}

/* ───────────────────────── Muscle patches ───────────────────────── */

type PatchSpace = 'torso' | 'arm' | 'leg'
interface Patch {
  m: MuscleId | null // null = bony landmark (relief only)
  space: PatchSpace
  /** torso: height above the hip line; limbs: metres from the proximal joint */
  y: number
  /** around the body: 0 = front, +90 = the figure's left / limb's lateral side, 180 = back */
  ang: number
  /** half-width across, half-height along (metres, on the surface) */
  w: number
  h: number
  tilt?: number
  /** relief amplitude (metres) */
  amp: number
}

const UA = UPPER_ARM
const TH = THIGH
const PATCHES: Patch[] = [
  // chest: highlight weights only. Its relief comes from the pectoralis major sheet's belly profile
  // (V3-SPEC §8.1: the belly profile replaces the hand-placed muscle patches; bony landmarks stay).
  { m: 'chest', space: 'torso', y: 0.352, ang: 27, w: 0.078, h: 0.06, tilt: -10, amp: 0 },
  { m: 'upper-chest', space: 'torso', y: 0.43, ang: 30, w: 0.07, h: 0.036, tilt: 12, amp: 0 },
  // abs: the segments between the tendinous intersections (the rectus sheet gives the whole belly)
  { m: 'abs', space: 'torso', y: 0.302, ang: 9, w: 0.028, h: 0.026, amp: 0.0045 },
  { m: 'abs', space: 'torso', y: 0.247, ang: 9, w: 0.028, h: 0.026, amp: 0.0045 },
  { m: 'abs', space: 'torso', y: 0.192, ang: 9, w: 0.028, h: 0.026, amp: 0.0045 },
  { m: 'abs', space: 'torso', y: 0.118, ang: 8.5, w: 0.027, h: 0.046, amp: 0.004 },
  // obliques / serratus line (the relief comes from the external oblique and serratus sheets)
  { m: 'obliques', space: 'torso', y: 0.19, ang: 60, w: 0.048, h: 0.085, tilt: -14, amp: 0 },
  { m: 'obliques', space: 'torso', y: 0.3, ang: 70, w: 0.034, h: 0.04, tilt: -25, amp: 0 },
  // back: highlight weights only for the shoulder-girdle groups; their relief comes from the trapezius,
  // rhomboid, rotator cuff, teres major and latissimus sheets' belly profiles (P2b)
  { m: 'lats', space: 'torso', y: 0.29, ang: 132, w: 0.072, h: 0.11, tilt: -22, amp: 0 },
  { m: 'lats', space: 'torso', y: 0.385, ang: 107, w: 0.045, h: 0.075, tilt: -8, amp: 0 },
  { m: 'upper-back', space: 'torso', y: 0.415, ang: 150, w: 0.05, h: 0.045, amp: 0 },
  { m: 'upper-back', space: 'torso', y: 0.38, ang: 122, w: 0.03, h: 0.03, amp: 0 },
  { m: 'upper-back', space: 'torso', y: 0.43, ang: 170, w: 0.024, h: 0.045, amp: 0 },
  { m: 'traps', space: 'torso', y: 0.54, ang: 132, w: 0.075, h: 0.042, amp: 0 },
  { m: 'traps', space: 'torso', y: 0.47, ang: 167, w: 0.034, h: 0.06, amp: 0 },
  { m: 'traps', space: 'torso', y: 0.39, ang: 172, w: 0.024, h: 0.06, amp: 0 },
  { m: 'lower-back', space: 'torso', y: 0.17, ang: 165, w: 0.026, h: 0.1, amp: 0 },
  // hips (the gluteus maximus' and medius' relief comes from their sheets; the cleft stays)
  { m: 'glutes', space: 'torso', y: -0.035, ang: 146, w: 0.08, h: 0.075, amp: 0 },
  { m: null, space: 'torso', y: -0.05, ang: 179, w: 0.014, h: 0.07, amp: -0.004 },
  { m: 'abductors', space: 'torso', y: 0.045, ang: 96, w: 0.045, h: 0.05, amp: 0 },
  { m: 'hip-flexors', space: 'torso', y: -0.02, ang: 36, w: 0.034, h: 0.055, tilt: 35, amp: 0.003 },
  // shoulders (arm space): highlight weights only; the relief comes from the deltoid sheet
  { m: 'side-delts', space: 'arm', y: 0.02, ang: 90, w: 0.046, h: 0.078, amp: 0 },
  { m: 'front-delts', space: 'arm', y: 0.015, ang: 32, w: 0.04, h: 0.07, tilt: 12, amp: 0 },
  { m: 'rear-delts', space: 'arm', y: 0.025, ang: 148, w: 0.04, h: 0.066, tilt: -12, amp: 0 },
  // upper arm (the triceps' and the biceps' relief comes from their sheets; the brachialis is a deep
  // sheet with no relief, so its bulge low on the outside of the arm stays here)
  { m: 'biceps', space: 'arm', y: 0.18, ang: -6, w: 0.032, h: 0.095, amp: 0 },
  { m: 'brachialis', space: 'arm', y: 0.245, ang: 72, w: 0.02, h: 0.05, amp: 0.004 },
  { m: 'triceps', space: 'arm', y: 0.15, ang: -158, w: 0.03, h: 0.1, amp: 0 },
  { m: 'triceps', space: 'arm', y: 0.12, ang: 128, w: 0.026, h: 0.07, amp: 0 },
  // elbow (bony)
  { m: null, space: 'arm', y: UA + 0.004, ang: 180, w: 0.016, h: 0.022, amp: 0.006 },
  // forearm: highlight weights only; the relief comes from the brachioradialis and the two forearm sheets
  { m: 'forearms', space: 'arm', y: UA + 0.075, ang: -32, w: 0.03, h: 0.08, amp: 0 },
  { m: 'forearms', space: 'arm', y: UA + 0.06, ang: 70, w: 0.026, h: 0.08, amp: 0 },
  // thigh (the quadriceps', the hamstrings' and the adductors' relief comes from their sheets)
  { m: 'quads', space: 'leg', y: 0.2, ang: 0, w: 0.036, h: 0.15, amp: 0 },
  { m: 'quads', space: 'leg', y: 0.22, ang: 68, w: 0.046, h: 0.15, amp: 0 },
  { m: 'quads', space: 'leg', y: 0.34, ang: -45, w: 0.03, h: 0.06, amp: 0 },
  { m: 'hamstrings', space: 'leg', y: 0.21, ang: 155, w: 0.035, h: 0.14, amp: 0 },
  { m: 'hamstrings', space: 'leg', y: 0.21, ang: -155, w: 0.035, h: 0.14, amp: 0 },
  { m: 'adductors', space: 'leg', y: 0.1, ang: -100, w: 0.045, h: 0.1, amp: 0 },
  // knee (bony)
  { m: null, space: 'leg', y: TH - 0.004, ang: 0, w: 0.024, h: 0.03, amp: 0.011 },
  { m: null, space: 'leg', y: TH, ang: 90, w: 0.02, h: 0.03, amp: 0.003 },
  { m: null, space: 'leg', y: TH, ang: -90, w: 0.02, h: 0.03, amp: 0.004 },
  // highlight regions (no relief): make multi-head muscles read as one area
  { m: 'quads', space: 'leg', y: 0.24, ang: 15, w: 0.085, h: 0.19, amp: 0 },
  { m: 'hamstrings', space: 'leg', y: 0.22, ang: 180, w: 0.07, h: 0.17, amp: 0 },
  { m: 'calves', space: 'leg', y: TH + 0.15, ang: 180, w: 0.055, h: 0.13, amp: 0 },
  { m: 'triceps', space: 'arm', y: 0.15, ang: 175, w: 0.045, h: 0.12, amp: 0 },
  { m: 'forearms', space: 'arm', y: UA + 0.08, ang: 20, w: 0.05, h: 0.1, amp: 0 },
  { m: 'abs', space: 'torso', y: 0.21, ang: 0, w: 0.06, h: 0.13, amp: 0 },
  { m: 'lats', space: 'torso', y: 0.32, ang: 118, w: 0.09, h: 0.13, amp: 0 },
  { m: 'chest', space: 'torso', y: 0.36, ang: 22, w: 0.085, h: 0.065, amp: 0 },
  { m: 'glutes', space: 'torso', y: -0.03, ang: 150, w: 0.095, h: 0.085, amp: 0 },
  { m: 'traps', space: 'torso', y: 0.5, ang: 150, w: 0.07, h: 0.07, amp: 0 },
  { m: 'lower-back', space: 'torso', y: 0.16, ang: 170, w: 0.045, h: 0.1, amp: 0 },
  // calves (the relief comes from the gastrocnemius sheet)
  { m: 'calves', space: 'leg', y: TH + 0.12, ang: -148, w: 0.032, h: 0.085, amp: 0 },
  { m: 'calves', space: 'leg', y: TH + 0.11, ang: 148, w: 0.028, h: 0.075, amp: 0 },
  { m: 'calves', space: 'leg', y: TH + 0.23, ang: 180, w: 0.045, h: 0.08, amp: 0 },
]

interface PatchFrame {
  m: number // muscle index or -1
  c: V3
  u: V3
  v: V3
  n: V3
  w: number
  h: number
  dep: number
  amp: number
}

/** Surface point + normal of the torso at height r (above the hip line) and angle (deg, 0 = front, 90 = left). */
function torsoSurface(r: number, angDeg: number): { p: V3; n: V3 } {
  const at = (rr: number, th: number): V3 => {
    const s = sampleTorso(rr)
    const zc = (s.front + s.back) / 2
    const [cx, cy] = superXY(th, s.n)
    const depth = cy >= 0 ? s.front - zc : zc - s.back
    return [cx * s.hw, ROOT_Y + rr, zc + cy * depth]
  }
  const s = sampleTorso(r)
  const zc = (s.front + s.back) / 2
  const target = (angDeg * Math.PI) / 180
  let best = 0
  let bestErr = Infinity
  for (let i = 0; i < 1440; i++) {
    const th = (i / 1440) * Math.PI * 2
    const p = at(r, th)
    const a = Math.atan2(p[0], p[2] - zc)
    const err = Math.abs(Math.atan2(Math.sin(a - target), Math.cos(a - target)))
    if (err < bestErr) {
      bestErr = err
      best = th
    }
  }
  const p = at(r, best)
  const t1 = sub(at(r, best + 0.01), at(r, best - 0.01))
  const t2 = sub(at(r + 0.01, best), at(r - 0.01, best))
  let n = normalize(cross(t1, t2))
  if (dot(n, [p[0], 0, p[2] - zc]) < 0) n = [-n[0], -n[1], -n[2]]
  return { p, n }
}

function patchFrame(pt: Patch, side: Side): PatchFrame {
  const m = pt.m ? MUSCLES.indexOf(pt.m) : -1
  let c: V3
  let n: V3
  if (pt.space === 'torso') {
    const ang = side === 'l' ? pt.ang : -pt.ang
    const s = torsoSurface(pt.y, ang)
    c = s.p
    n = s.n
  } else {
    // limb local: lateral = −X on the left, +X on the right
    const lat = side === 'l' ? -1 : 1
    const prof = pt.space === 'arm' ? ARM_PROFILE : LEG_PROFILE
    const st = sampleLimb(prof, pt.y)
    const a = (pt.ang * Math.PI) / 180
    c = [lat * Math.sin(a) * st.rl, pt.y, (st.ap ?? 0) + Math.cos(a) * st.rap]
    n = normalize([(lat * Math.sin(a)) / st.rl, 0, Math.cos(a) / st.rap])
  }
  let v: V3 = pt.space === 'torso' ? normalize(sub([0, 1, 0], [n[0] * n[1], n[1] * n[1], n[2] * n[1]])) : [0, 1, 0]
  let u = normalize(cross(v, n))
  const mirror = side === 'l' ? 1 : -1
  const tilt = (((pt.tilt ?? 0) * Math.PI) / 180) * mirror * (pt.space === 'torso' ? 1 : -1)
  if (tilt) {
    u = rotateAxis(u, n, tilt)
    v = rotateAxis(v, n, tilt)
  }
  return { m, c, u, v, n, w: pt.w, h: pt.h, dep: Math.max(pt.w, pt.h), amp: pt.amp }
}

const PATCH_FRAMES: Record<string, PatchFrame[]> = {}
function patchesFor(space: PatchSpace, side: Side): PatchFrame[] {
  const key = `${space}-${side}`
  if (!PATCH_FRAMES[key]) PATCH_FRAMES[key] = PATCHES.filter((p) => p.space === space).map((p) => patchFrame(p, side))
  return PATCH_FRAMES[key]
}

/* ───────────────────────── Anatomy bake ───────────────────────── */

/**
 * The anatomy bake (V3-SPEC §8.1, `../anatomy/bake.ts`): the muscle sheets in the bind pose, the skin
 * projected onto them, the belly relief and the packed slots. In the app it runs in a Web Worker
 * (`./anatomyBake.ts`, `./bake.worker.ts`) after a clay geometry has drawn the first frame, so the main
 * thread never runs it (§8.6, budget 200 ms on the owner's phone); `buildMannequinGeometry` bakes in
 * place (node, tests, a page without workers). `anatomyBakeStats` reports how long it took (dev harness).
 */
export interface AnatomyBakeStats {
  /** Total bake time in ms (sheets + projection + relief + slots). */
  ms: number
  sheetsMs: number
  projectMs: number
  slotsMs: number
  /** Skin vertices inside each muscle's outline (weight ≥ 0.5), by muscle id. */
  covered: Record<number, number>
  conflicts: [number, number][]
  /** Vertices where more muscles are needed than there are slots (0 expected). */
  overfull: number
  /**
   * The geometry build on this thread (ms): the whole mannequin with the bake when it baked in place;
   * the clay geometry alone when the bake ran in a worker; the bake's own run inside the worker.
   */
  buildMs: number
  /** True when the bake ran in a Web Worker (the main thread only built the clay and landed the result). */
  worker?: boolean
  /** Main thread: the clay geometry build before the first frame (ms). */
  clayMs?: number
  /** Main thread: landing the worker's result (copying the attributes, the sheet sizes), ms. */
  applyMs?: number
  /** From the start of the clay build to the bake landing (ms): how long the clay shows alone. */
  landedMs?: number
  /** Why the worker was not used, when it was not (the bake then ran here, after the first frame). */
  workerError?: string
}
let bakeStats: AnatomyBakeStats | null = null
export const anatomyBakeStats = (): AnatomyBakeStats | null => bakeStats

let bakedSheets: Sheet[] = []
/** The bind-pose sheets of the last bake on this thread (dev overlay, tests). Empty before it, and when the bake ran in a worker. */
export const anatomySheets = (): readonly Sheet[] => bakedSheets
let bakedSizes = new Map<number, SheetSize>()
/** Bind-pose size of each baked sheet and of its bands, by muscle id (shader parameters). Empty until the bake lands. */
export const anatomySheetSizes = (): ReadonlyMap<number, SheetSize> => bakedSizes

interface AnatomyPass {
  frame: Frame | null
  /** The body part this mesh is (arm, leg); null for the torso. */
  part: AnatSegment | null
  sheets: Sheet[]
  out: (Candidate[] | null)[]
  ms: number
}

const now = () => (typeof performance !== 'undefined' ? performance.now() : Date.now())

/**
 * Apply muscle relief to a geometry authored in the patch space and return the
 * per-vertex muscle weights (top 4). With `anat`, also projects every vertex onto the muscle sheets
 * (bind-pose world space through `anat.frame`) and adds the belly relief.
 */
function sculpt(g: THREE.BufferGeometry, patches: PatchFrame[], anat?: AnatomyPass): { idx: Float32Array; w: Float32Array } {
  g.computeVertexNormals()
  const p = g.attributes.position as THREE.BufferAttribute
  const nrm = g.attributes.normal as THREE.BufferAttribute
  const n = p.count
  const idx = new Float32Array(n * 4)
  const wts = new Float32Array(n * 4)
  const acc = new Map<number, number>()
  const defs = anat ? new Map(anat.sheets.map((s) => [s.muscle.id, s.muscle.def])) : null
  for (let i = 0; i < n; i++) {
    const x = p.getX(i)
    const y = p.getY(i)
    const z = p.getZ(i)
    let disp = 0
    if (anat) {
      const t0 = now()
      const f = anat.frame
      const pl: V3 = [x, y, z]
      const nl: V3 = [nrm.getX(i), nrm.getY(i), nrm.getZ(i)]
      const pw = f ? toWorld(f, pl) : pl
      const nw = f ? dirToWorld(f, nl) : nl
      const c = candidatesAt(anat.sheets, pw, nw, anat.part)
      let relief = 0
      for (const k of c) relief = Math.max(relief, reliefAt(defs!.get(k.id)!, k))
      disp += relief
      anat.out.push(c.length ? c : null)
      anat.ms += now() - t0
    }
    acc.clear()
    for (const f of patches) {
      const dx = x - f.c[0]
      const dy = y - f.c[1]
      const dz = z - f.c[2]
      const a = (dx * f.u[0] + dy * f.u[1] + dz * f.u[2]) / f.w
      const b = (dx * f.v[0] + dy * f.v[1] + dz * f.v[2]) / f.h
      const c = (dx * f.n[0] + dy * f.n[1] + dz * f.n[2]) / f.dep
      const d2 = a * a + b * b + c * c
      if (d2 >= 1.7) continue
      const d = Math.sqrt(d2)
      if (d2 < 1) {
        const dome = (1 - d2) * (1 - d2)
        disp += f.amp * (0.65 * dome + 0.35 * smoothstep((1 - d) / 0.6))
      }
      if (f.m >= 0) {
        const w = smoothstep((1.3 - d) / 0.7)
        acc.set(f.m, Math.max(acc.get(f.m) ?? 0, w))
      }
    }
    if (disp) {
      p.setXYZ(i, x + nrm.getX(i) * disp, y + nrm.getY(i) * disp, z + nrm.getZ(i) * disp)
    }
    const top = [...acc.entries()].sort((q, r) => r[1] - q[1]).slice(0, 4)
    const tot = top.reduce((s, e) => s + e[1], 0)
    const k = tot > 1 ? 1 / tot : 1
    for (let j = 0; j < 4; j++) {
      idx[i * 4 + j] = top[j] ? top[j][0] : 0
      wts[i * 4 + j] = top[j] ? top[j][1] * k : 0
    }
  }
  g.computeVertexNormals()
  return { idx, w: wts }
}

/* ───────────────────────── Geometry accumulation ───────────────────────── */

type Influence = [BoneName, number]

/** A geometry's positions and normals in rest-world space (the frame applied, normals renormalised). */
function restWorld(g: THREE.BufferGeometry, frame: Frame | null): { pos: Float32Array; nrm: Float32Array } {
  const p = g.attributes.position as THREE.BufferAttribute
  if (!g.attributes.normal) g.computeVertexNormals()
  const n = g.attributes.normal as THREE.BufferAttribute
  const pos = new Float32Array(p.count * 3)
  const nrm = new Float32Array(p.count * 3)
  const m = new THREE.Matrix4()
  if (frame) m.fromArray(frameToMatrixArray(frame) as number[])
  const nm = new THREE.Matrix3().getNormalMatrix(m)
  const v = new THREE.Vector3()
  const vn = new THREE.Vector3()
  for (let i = 0; i < p.count; i++) {
    v.set(p.getX(i), p.getY(i), p.getZ(i))
    if (frame) v.applyMatrix4(m)
    vn.set(n.getX(i), n.getY(i), n.getZ(i))
    if (frame) vn.applyMatrix3(nm).normalize()
    pos[i * 3] = v.x
    pos[i * 3 + 1] = v.y
    pos[i * 3 + 2] = v.z
    nrm[i * 3] = vn.x
    nrm[i * 3 + 1] = vn.y
    nrm[i * 3 + 2] = vn.z
  }
  return { pos, nrm }
}

/** The four strongest bone influences of a vertex, normalised: bone indices and weights. */
function skinSlots(influences: Influence[], si: { [k: number]: number }, sw: { [k: number]: number }, o: number) {
  const inf = influences
    .filter((x) => x[1] > 1e-4)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 4)
  const tot = inf.reduce((s, x) => s + x[1], 0) || 1
  for (let k = 0; k < 4; k++) {
    si[o + k] = inf[k] ? BONE_INDEX[inf[k][0]] : 0
    sw[o + k] = inf[k] ? inf[k][1] / tot : 0
  }
}

class SkinBuilder {
  pos: number[] = []
  nrm: number[] = []
  col: number[] = []
  si: number[] = []
  sw: number[] = []
  mi: number[] = []
  mw: number[] = []
  idx: number[] = []
  /** Anatomy candidates per vertex (null = no muscle sheet near it). */
  anat = new CandidateStore()

  /**
   * Append a geometry authored in `frame`-local coordinates (or rest-world when frame is null).
   * `skin(pLocal)` returns the bone influences of a vertex.
   */
  add(
    g: THREE.BufferGeometry,
    frame: Frame | null,
    skin: (pl: V3) => Influence[],
    color: (pl: V3) => V3 = () => [1, 1, 1],
    muscles?: { idx: Float32Array; w: Float32Array },
    anatomy?: (Candidate[] | null)[],
  ) {
    const p = g.attributes.position as THREE.BufferAttribute
    const base = this.pos.length / 3
    const { pos, nrm } = restWorld(g, frame)
    for (let i = 0; i < p.count; i++) {
      // without a frame the local position is the rest-world one: the skin reads it either way
      const pl: V3 = [p.getX(i), p.getY(i), p.getZ(i)]
      this.pos.push(pos[i * 3], pos[i * 3 + 1], pos[i * 3 + 2])
      this.nrm.push(nrm[i * 3], nrm[i * 3 + 1], nrm[i * 3 + 2])
      const c = color(pl)
      this.col.push(c[0], c[1], c[2])
      skinSlots(skin(pl), this.si, this.sw, (base + i) * 4)
      for (let k = 0; k < 4; k++) {
        this.mi.push(muscles ? muscles.idx[i * 4 + k] : 0)
        this.mw.push(muscles ? muscles.w[i * 4 + k] : 0)
      }
      this.anat.push(anatomy ? anatomy[i] : null)
    }
    const index = g.index!
    for (let i = 0; i < index.count; i++) this.idx.push(base + index.getX(i))
  }

  build(): THREE.BufferGeometry {
    const g = new THREE.BufferGeometry()
    g.setAttribute('position', new THREE.Float32BufferAttribute(this.pos, 3))
    g.setAttribute('normal', new THREE.Float32BufferAttribute(this.nrm, 3))
    g.setAttribute('color', new THREE.Float32BufferAttribute(this.col, 3))
    g.setAttribute('skinIndex', new THREE.Uint16BufferAttribute(this.si, 4))
    g.setAttribute('skinWeight', new THREE.Float32BufferAttribute(this.sw, 4))
    g.setAttribute('aMusIdx', new THREE.Float32BufferAttribute(this.mi, 4))
    g.setAttribute('aMusW', new THREE.Float32BufferAttribute(this.mw, 4))
    g.setIndex(this.idx)
    g.computeBoundingSphere()
    return g
  }

  get vertexCount(): number {
    return this.pos.length / 3
  }

  /** The anatomy attributes (V3-SPEC §8.1): four muscles per vertex, slots fixed per muscle, packed. */
  bakeSlots(g: THREE.BufferGeometry): ReturnType<typeof assignSlots> {
    const slots = assignSlots(this.anat, this.idx)
    setSlotAttributes(g, slots)
    return slots
  }
}

/** The four packed anatomy attributes; all zero (no muscle anywhere) until the bake fills them. */
function setSlotAttributes(g: THREE.BufferGeometry, slots: { id: Uint8Array; w: Uint8Array; uv0: Uint16Array; uv1: Uint16Array }) {
  g.setAttribute('aAnatId', new THREE.BufferAttribute(slots.id, 4, false))
  g.setAttribute('aAnatW', new THREE.BufferAttribute(slots.w, 4, true))
  g.setAttribute('aAnatUV0', new THREE.BufferAttribute(slots.uv0, 4, true))
  g.setAttribute('aAnatUV1', new THREE.BufferAttribute(slots.uv1, 4, true))
}

/* ───────────────────────── Skin weights ───────────────────────── */

/** Torso / neck weights from rest-world position. */
function torsoSkin(pw: V3): Influence[] {
  const x = pw[0]
  const r = pw[1] - ROOT_Y
  const wPL = smoothstep((r - 0.02) / 0.13)
  const wLT = smoothstep((r - 0.19) / 0.13)
  const wTN = smoothstep((r - 0.56) / 0.07)
  const wNH = smoothstep((r - 0.655) / 0.05)
  const pelvis = 1 - wPL
  const lumbar = wPL * (1 - wLT)
  let thorax = wLT * (1 - wTN)
  const neck = wTN * (1 - wNH)
  const head = wNH
  const g = smoothstep((Math.abs(x) - 0.06) / 0.11) * smoothstep((r - 0.37) / 0.12) * 0.85
  const girdle = thorax * g
  thorax -= girdle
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

/** Torso + neck loft in rest-world coordinates. */
function torsoGeometry(): THREE.BufferGeometry {
  const radial = 72
  const rs: number[] = []
  for (let r = -0.108; r < -0.07; r += 0.005) rs.push(r)
  for (let r = -0.07; r < 0.592; r += 0.0085) rs.push(r)
  rs.push(0.592)
  const rings: V3[][] = []
  for (const r of rs) {
    const s = sampleTorso(r)
    const ring: V3[] = []
    const zc = (s.front + s.back) / 2
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      const [cx, cy] = superXY(th, s.n)
      const depth = cy >= 0 ? s.front - zc : zc - s.back
      ring.push([cx * Math.max(s.hw, 0.002), ROOT_Y + r, zc + cy * Math.max(depth, 0.002)])
    }
    rings.push(ring)
  }
  // neck (r, centre z, radius)
  const neck: [number, number, number][] = [
    [0.606, -0.032, 0.0655],
    [0.628, -0.03, 0.063],
    [0.65, -0.029, 0.061],
    [0.675, -0.028, 0.06],
    [0.7, -0.03, 0.058],
    [0.725, -0.034, 0.05],
  ]
  for (const [r, zc, rad] of neck) {
    const ring: V3[] = []
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      ring.push([Math.cos(th) * rad * 1.08, ROOT_Y + r, zc + Math.sin(th) * rad])
    }
    rings.push(ring)
  }
  return loftRings(rings)
}

/** Continuous limb lathe along +Y from a proximal dome to a distal cap (local coordinates). */
function limbGeometry(profile: LimbStation[], radial: number, step: number, domeH: number, capH: number): THREE.BufferGeometry {
  const rings: V3[][] = []
  const ring = (y: number, k: number, yAt = y) => {
    const s = sampleLimb(profile, y)
    const out: V3[] = []
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      out.push([Math.cos(th) * s.rl * k, yAt, (s.ap ?? 0) + Math.sin(th) * s.rap * k])
    }
    return out
  }
  const capN = 7
  for (let i = capN; i >= 1; i--) {
    const a = (i / capN) * (Math.PI / 2)
    rings.push(ring(0, Math.max(Math.cos(a), 0.03), -Math.sin(a) * domeH))
  }
  const L = profile[profile.length - 1].y
  const n = Math.ceil(L / step)
  for (let i = 0; i <= n; i++) rings.push(ring((i / n) * L, 1))
  for (let i = 1; i <= capN; i++) {
    const a = (i / capN) * (Math.PI / 2)
    rings.push(ring(L, Math.max(Math.cos(a), 0.03), L + Math.sin(a) * capH))
  }
  return loftRings(rings)
}

/**
 * Hand in its local frame (Y = fingers, Z = palm normal). Thumb on local −X
 * (left) / +X (right). Palm + fingers are ONE mitten sweep from the wrist to
 * the fingertips, so there is no seam at the knuckles.
 */
function handGeometries(side: Side, shape: HandShape): THREE.BufferGeometry[] {
  const t = side === 'l' ? -1 : 1
  const parts: THREE.BufferGeometry[] = []
  // centre line of the mitten (in the YZ plane)
  let path: V3[]
  if (shape === 'grip') {
    const gy = 0.082
    const gz = 0.03
    const rho = HANDLE_RADIUS + 0.0118
    path = [
      [0, -0.004, -0.002],
      [0, 0.03, -0.001],
      [0, 0.07, 0.0],
      [0, 0.099, 0.004],
    ]
    for (const deg of [-26, 10, 46, 82, 118, 152, 178]) {
      const a = (deg * Math.PI) / 180
      const rr = deg < 0 ? rho + 0.005 : rho
      path.push([0, gy + Math.cos(a) * rr, gz + Math.sin(a) * rr])
    }
  } else if (shape === 'relaxed') {
    path = [
      [0, -0.004, -0.002],
      [0, 0.035, -0.001],
      [0, 0.075, 0.0],
      [0, 0.105, 0.003],
      [0, 0.135, 0.01],
      [0, 0.16, 0.025],
      [0, 0.174, 0.044],
    ]
  } else {
    path = [
      [0, -0.004, -0.002],
      [0, 0.04, -0.001],
      [0, 0.09, 0.0],
      [0, 0.13, 0.002],
      [0, 0.165, 0.005],
      [0, 0.188, 0.009],
    ]
  }
  // palm fraction of the path length (approx.) → width/thickness profile
  const curve = new THREE.CatmullRomCurve3(path.map((p) => new THREE.Vector3(...p)), false, 'centripetal')
  const total = curve.getLength()
  const knuckleS = 0.1 / total
  parts.push(
    sweep(
      path,
      (s) => {
        if (s < knuckleS) {
          const k = s / knuckleS
          const w = 0.031 + 0.011 * Math.sin(Math.min(1, k * 1.25) * Math.PI * 0.5)
          const h = 0.0195 - 0.0065 * k
          return [w, h, 3]
        }
        const k = (s - knuckleS) / (1 - knuckleS)
        return [0.042 - 0.006 * k, 0.013 - 0.0028 * k, 3]
      },
      { segments: shape === 'grip' ? 40 : 28, radial: 24, widthAxis: [1, 0, 0] },
    ),
  )
  // wrist bridge
  parts.push(ellipsoid([0, 0.002, -0.001], [0.031, 0.024, 0.0225], [0, 0, 0], { w: 24, h: 14 }))
  // thenar eminence (thumb base)
  parts.push(ellipsoid([t * 0.026, shape === 'grip' ? 0.04 : 0.035, shape === 'grip' ? 0.014 : 0.009], [0.021, 0.034, 0.017], [0, 0, t * 16]))
  // thumb
  let thumb: V3[]
  if (shape === 'grip') {
    // wraps the near side of the handle and lies across the curled fingers
    thumb = [
      [t * 0.03, 0.036, 0.014],
      [t * 0.032, 0.052, 0.04],
      [t * 0.02, 0.068, 0.062],
      [t * 0.003, 0.078, 0.07],
    ]
  } else if (shape === 'relaxed') {
    thumb = [
      [t * 0.028, 0.026, 0.008],
      [t * 0.038, 0.054, 0.02],
      [t * 0.036, 0.079, 0.03],
      [t * 0.029, 0.094, 0.033],
    ]
  } else {
    thumb = [
      [t * 0.03, 0.026, 0.004],
      [t * 0.05, 0.054, 0.006],
      [t * 0.06, 0.08, 0.005],
      [t * 0.064, 0.098, 0.003],
    ]
  }
  const tr = shape === 'grip' ? 0.0158 : 0.0138
  parts.push(sweep(thumb, (s) => [tr - 0.004 * s, tr - 0.0025 - 0.0022 * s, 2.2], { segments: 18, radial: 18 }))
  return parts
}

/** Shoe in the foot frame (origin ankle, Y up, Z toes). */
function shoeGeometry(): THREE.BufferGeometry {
  // z, half width, top y, bottom y
  const st: [number, number, number, number][] = [
    [-0.069, 0.014, -0.03, -0.062],
    [-0.067, 0.024, -0.016, -0.066],
    [-0.063, 0.03, 0.002, -0.068],
    [-0.05, 0.036, 0.02, -0.069],
    [-0.03, 0.039, 0.03, -0.069],
    [0.0, 0.042, 0.033, -0.069],
    [0.03, 0.045, 0.018, -0.069],
    [0.07, 0.049, -0.006, -0.069],
    [0.11, 0.052, -0.02, -0.069],
    [0.15, 0.053, -0.029, -0.069],
    [0.18, 0.049, -0.035, -0.068],
    [0.198, 0.041, -0.04, -0.067],
    [0.208, 0.029, -0.045, -0.065],
    [0.212, 0.016, -0.05, -0.063],
    [0.2135, 0.008, -0.052, -0.0625],
  ]
  const rings: V3[][] = []
  const radial = 40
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
  return loftRings(rings, true)
}

/** Egg-shaped head in the head frame (origin at the head pivot). */
function headGeometry(): THREE.BufferGeometry {
  const g = new THREE.SphereGeometry(1, 44, 32)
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
    let z = uz * 0.097 * (lower ? 1 - 0.1 * uy * uy : 1)
    if (lower && uz > 0) z += 0.012 * -uy * uz // jaw slightly forward
    if (uz < 0 && uy > -0.2) z *= 1.04 // occiput
    p.setXYZ(i, x, y, z)
  }
  g.computeVertexNormals()
  g.translate(0, 0.08, 0.022)
  return g
}

/* ───────────────────────── Build ───────────────────────── */

const restFrame = (name: BoneName): Frame => REST_FRAMES[BONE_INDEX[name]]

/** The meshes the muscle sheets project onto: the torso, and each side's arm and leg. */
export type AnatPartKey = 'torso' | `${Side}Arm` | `${Side}Leg`

interface AnatPartSource {
  g: THREE.BufferGeometry
  patches: PatchFrame[]
  frame: Frame | null
  part: AnatSegment | null
  skin: (pl: V3) => Influence[]
}

/**
 * One anatomy mesh as authored (before the relief): the same in the clay build, the in-place bake and
 * the worker's bake, which builds it again from this.
 */
function anatomyPartSource(key: AnatPartKey): AnatPartSource {
  if (key === 'torso') {
    // torso + neck (rest-world)
    return { g: torsoGeometry(), patches: [...patchesFor('torso', 'l'), ...patchesFor('torso', 'r')], frame: null, part: null, skin: torsoSkin }
  }
  const s = key[0] as Side
  if (key === `${s}Arm`) {
    // arm: shoulder dome → wrist (upper-arm local; the rest arm is straight)
    const fore: BoneName[] = [`${s}Forearm`, `${s}ForearmT1`, `${s}ForearmT2`, `${s}ForearmT3`]
    return {
      g: limbGeometry(ARM_PROFILE, 40, 0.009, 0.052, 0.012),
      patches: patchesFor('arm', s),
      frame: restFrame(`${s}UpperArm`),
      part: 'UpperArm',
      skin: (pl) => {
        const y = pl[1]
        const e = smoothstep((y - (UPPER_ARM - 0.035)) / 0.07)
        const tF = clamp((y - UPPER_ARM) / FOREARM, 0, 1)
        const k = clamp((tF - 0.12) / 0.8, 0, 1) * 3
        const i = Math.min(2, Math.floor(k))
        const f = k - i
        return [
          [`${s}UpperArm`, 1 - e],
          [fore[i], e * (1 - f)],
          [fore[i + 1], e * f],
        ]
      },
    }
  }
  // leg: hip dome → ankle (thigh local)
  return {
    g: limbGeometry(LEG_PROFILE, 48, 0.011, 0.075, 0.02),
    patches: patchesFor('leg', s),
    frame: restFrame(`${s}Thigh`),
    part: 'Thigh',
    skin: (pl) => {
      const e = smoothstep((pl[1] - (THIGH - 0.045)) / 0.09)
      return [
        [`${s}Thigh`, 1 - e],
        [`${s}Shank`, e],
      ]
    },
  }
}

/** Where the anatomy meshes sit in the geometry: what a bake elsewhere (the worker) needs. */
export interface BakeLayout {
  parts: { key: AnatPartKey; base: number; count: number }[]
  vertexCount: number
  /** The geometry's triangles (the slot packing walks the mesh across the parts). */
  index: Uint32Array
}

interface Built {
  g: THREE.BufferGeometry
  layout: BakeLayout
}

/**
 * The whole mannequin as one skinned geometry. With `anatomy`, the bake runs here: the muscle sheets in
 * the bind pose (V3-SPEC §8.1), the relief, the packed slots. Without it, the clay: the same mesh with
 * the patch relief only and empty slot attributes, for `bakeAnatomy` to fill later.
 */
function build(anatomy: boolean): Built {
  const tBuild = now()
  const B = new SkinBuilder()
  const F = restFrame

  const t0 = now()
  const sheets = anatomy ? buildSheets(sideMuscles(REST_POSE.frames), REST_POSE.frames) : []
  const sheetsMs = now() - t0
  let projectMs = 0
  const parts: BakeLayout['parts'] = []
  const addPart = (key: AnatPartKey) => {
    const src = anatomyPartSource(key)
    const pass: AnatomyPass | undefined = anatomy ? { frame: src.frame, part: src.part, sheets, out: [], ms: 0 } : undefined
    const muscles = sculpt(src.g, src.patches, pass)
    if (pass) projectMs += pass.ms
    parts.push({ key, base: B.vertexCount, count: (src.g.attributes.position as THREE.BufferAttribute).count })
    B.add(src.g, src.frame, src.skin, undefined, muscles, pass?.out)
  }

  addPart('torso')
  B.add(headGeometry(), F('head'), rigid('head'))
  for (const s of SIDES) {
    addPart(`${s}Arm`)
    for (const shape of ['grip', 'relaxed', 'flat'] as HandShape[]) {
      for (const g of handGeometries(s, shape)) B.add(g, F(`${s}${HAND_BONE[shape]}`), rigid(`${s}${HAND_BONE[shape]}`))
    }
    addPart(`${s}Leg`)
    // ankle bones (malleoli) inside the shoe collar
    B.add(ellipsoid([0, SHANK - 0.006, -0.004], [0.037, 0.028, 0.032]), F(`${s}Shank`), rigid(`${s}Shank`))
    const shoeCol = (pl: V3): V3 => (pl[1] < -0.059 ? [0.045, 0.045, 0.048] : [0.115, 0.112, 0.11])
    B.add(shoeGeometry(), F(`${s}Foot`), rigid(`${s}Foot`), shoeCol)
  }

  const g = B.build()
  const n = B.vertexCount
  const layout: BakeLayout = { parts, vertexCount: n, index: Uint32Array.from(B.idx) }
  if (!anatomy) {
    setSlotAttributes(g, { id: new Uint8Array(n * 4), w: new Uint8Array(n * 4), uv0: new Uint16Array(n * 4), uv1: new Uint16Array(n * 4) })
    clayMs = now() - tBuild
    return { g, layout }
  }
  const t1 = now()
  const slots = B.bakeSlots(g)
  const slotsMs = now() - t1
  bakeStats = {
    ms: sheetsMs + projectMs + slotsMs,
    sheetsMs,
    projectMs,
    slotsMs,
    covered: coveredBy(slots),
    conflicts: slots.conflicts,
    overfull: slots.overfull,
    buildMs: now() - tBuild,
  }
  bakedSheets = sheets
  bakedSizes = new Map(sheets.map((s) => [s.muscle.id, sheetSize(s)]))
  return { g, layout }
}

function coveredBy(slots: { id: Uint8Array; w: Uint8Array }): Record<number, number> {
  const covered: Record<number, number> = {}
  for (let i = 0; i < slots.w.length; i++) {
    if (slots.w[i] >= 128) covered[slots.id[i]] = (covered[slots.id[i]] ?? 0) + 1
  }
  return covered
}

/** What the bake hands back for one anatomy mesh: its final shape and skin, at `base` in the geometry. */
export interface BakedPart {
  base: number
  position: Float32Array
  normal: Float32Array
  skinIndex: Uint16Array
  skinWeight: Float32Array
}

/** The bake's result: plain typed arrays (a worker transfers them), applied by `landAnatomyBake`. */
export interface BakeResult {
  parts: BakedPart[]
  id: Uint8Array
  w: Uint8Array
  uv0: Uint16Array
  uv1: Uint16Array
  sizes: [number, SheetSize][]
  stats: AnatomyBakeStats
}

/**
 * The anatomy bake on its own (V3-SPEC §8.1, §8.6): pure arithmetic, no DOM, so a Web Worker runs it.
 * Rebuilds the anatomy meshes, projects them onto the muscle sheets, adds the belly relief and packs the
 * slots of the whole geometry. Applied to the clay geometry of the same `layout` it gives exactly what
 * the in-place build gives (`anatomyBake.test.ts`).
 */
export function bakeAnatomy(layout: BakeLayout): BakeResult {
  const tAll = now()
  const t0 = now()
  const sheets = buildSheets(sideMuscles(REST_POSE.frames), REST_POSE.frames)
  const sheetsMs = now() - t0
  let projectMs = 0
  const store = new CandidateStore()
  const parts: BakedPart[] = []
  for (const at of [...layout.parts].sort((a, b) => a.base - b.base)) {
    while (store.count < at.base) store.push(null)
    const src = anatomyPartSource(at.key)
    const pass: AnatomyPass = { frame: src.frame, part: src.part, sheets, out: [], ms: 0 }
    sculpt(src.g, src.patches, pass)
    projectMs += pass.ms
    const p = src.g.attributes.position as THREE.BufferAttribute
    if (p.count !== at.count) throw new Error(`bake layout: ${at.key} has ${p.count} vertices, the geometry ${at.count}`)
    for (const c of pass.out) store.push(c)
    const { pos, nrm } = restWorld(src.g, src.frame)
    const skinIndex = new Uint16Array(p.count * 4)
    const skinWeight = new Float32Array(p.count * 4)
    for (let i = 0; i < p.count; i++) skinSlots(src.skin([p.getX(i), p.getY(i), p.getZ(i)]), skinIndex, skinWeight, i * 4)
    parts.push({ base: at.base, position: pos, normal: nrm, skinIndex, skinWeight })
  }
  while (store.count < layout.vertexCount) store.push(null)
  const t1 = now()
  const slots = assignSlots(store, layout.index)
  const slotsMs = now() - t1
  return {
    parts,
    id: slots.id,
    w: slots.w,
    uv0: slots.uv0,
    uv1: slots.uv1,
    sizes: sheets.map((s) => [s.muscle.id, sheetSize(s)]),
    stats: {
      ms: sheetsMs + projectMs + slotsMs,
      sheetsMs,
      projectMs,
      slotsMs,
      covered: coveredBy(slots),
      conflicts: slots.conflicts,
      overfull: slots.overfull,
      buildMs: now() - tAll,
    },
  }
}

/** The buffers of a bake result (a worker transfers them instead of copying). */
export function bakeTransferables(r: BakeResult): ArrayBuffer[] {
  const views: ArrayBufferView[] = [r.id, r.w, r.uv0, r.uv1]
  for (const p of r.parts) views.push(p.position, p.normal, p.skinIndex, p.skinWeight)
  return views.map((v) => v.buffer as ArrayBuffer)
}

let cache: Built | null = null
let baked = false
let clayMs = 0

/**
 * Drop the cached geometry so the next build bakes again (tests: warm bake timings).
 * Views that hold the old geometry keep it; it is not disposed here.
 */
export function clearMannequinGeometryCache(): void {
  cache = null
  baked = false
}

/** True once the shared geometry carries the bake (in place, or landed from the worker). */
export const isMannequinBaked = (): boolean => baked

/**
 * The shared geometry without waiting for the bake: the cached one (baked or not), else a new clay one
 * (empty slot attributes, no belly relief) and its layout for `bakeAnatomy`. `./anatomyBake.ts` runs the
 * bake in a worker and lands it.
 */
export function clayMannequinGeometry(): { geometry: THREE.BufferGeometry; layout: BakeLayout; baked: boolean } {
  if (!cache) {
    cache = build(false)
    baked = false
  }
  return { geometry: cache.g, layout: cache.layout, baked }
}

/** Add the main thread's timings to the stats of the bake that landed (`./anatomyBake.ts`). */
export function amendAnatomyBakeStats(x: Partial<AnatomyBakeStats>): void {
  if (bakeStats) bakeStats = { ...bakeStats, ...x }
}

/** Main-thread ms of the last clay build (0 when the geometry was built with the bake in place). */
export const clayBuildMs = (): number => clayMs

/**
 * Land a bake on the shared geometry: the slot attributes, the skin of the anatomy meshes, the sheet
 * sizes and the stats. The shape (positions, normals) is the caller's: `applyBakedShape` sets it, at once
 * or over a short reveal.
 */
export function landAnatomyBake(r: BakeResult, extra: Partial<AnatomyBakeStats> = {}): void {
  if (!cache || baked) return
  const a = cache.g.attributes as Record<string, THREE.BufferAttribute>
  const copy = (name: string, src: ArrayLike<number>, at = 0) => {
    ;(a[name].array as Float32Array | Uint16Array | Uint8Array).set(src, at)
    a[name].needsUpdate = true
  }
  copy('aAnatId', r.id)
  copy('aAnatW', r.w)
  copy('aAnatUV0', r.uv0)
  copy('aAnatUV1', r.uv1)
  for (const p of r.parts) {
    copy('skinIndex', p.skinIndex, p.base * 4)
    copy('skinWeight', p.skinWeight, p.base * 4)
  }
  bakedSizes = new Map(r.sizes)
  bakeStats = { ...r.stats, ...extra }
  baked = true
}

/**
 * Write the baked shape of the anatomy meshes into the shared geometry: `t` = 1 is the baked shape
 * exactly; below 1, a blend from `from` (the clay shape of the same vertices, per part) for the reveal.
 */
export function applyBakedShape(parts: readonly BakedPart[], t = 1, from?: readonly { position: Float32Array; normal: Float32Array }[]): void {
  if (!cache) return
  const a = cache.g.attributes as Record<string, THREE.BufferAttribute>
  const pos = a.position.array as Float32Array
  const nrm = a.normal.array as Float32Array
  parts.forEach((p, k) => {
    const o = p.base * 3
    const f = from?.[k]
    if (t >= 1 || !f) {
      pos.set(p.position, o)
      nrm.set(p.normal, o)
      return
    }
    for (let i = 0; i < p.position.length; i++) {
      pos[o + i] = f.position[i] + (p.position[i] - f.position[i]) * t
      nrm[o + i] = f.normal[i] + (p.normal[i] - f.normal[i]) * t
    }
  })
  a.position.needsUpdate = true
  a.normal.needsUpdate = true
}

/** The clay shape of the anatomy meshes, copied out of the shared geometry (the reveal's start). */
export function clayShapeOf(parts: readonly BakedPart[]): { position: Float32Array; normal: Float32Array }[] {
  if (!cache) return []
  const a = cache.g.attributes as Record<string, THREE.BufferAttribute>
  return parts.map((p) => ({
    position: (a.position.array as Float32Array).slice(p.base * 3, p.base * 3 + p.position.length),
    normal: (a.normal.array as Float32Array).slice(p.base * 3, p.base * 3 + p.normal.length),
  }))
}

/**
 * The whole mannequin as one skinned geometry with the anatomy baked (cached, shared between
 * instances). Bakes here, on this thread: node, tests, tools. The app's views take
 * `mannequinGeometry()` from `./anatomyBake.ts`, which bakes in a worker after a clay first frame.
 */
export function buildMannequinGeometry(): THREE.BufferGeometry {
  if (cache && baked) return cache.g
  if (cache) {
    // a clay geometry waits for its worker: bake it here instead (the worker's result is then ignored)
    const r = bakeAnatomy(cache.layout)
    landAnatomyBake(r, { worker: false, workerError: 'baked in place before the worker landed' })
    applyBakedShape(r.parts)
    return cache.g
  }
  cache = build(true)
  baked = true
  clayMs = 0
  return cache.g
}

export { MUSCLES }
