/**
 * Pose helpers for the floor and the wall (V3-SPEC §9.7): kneeling, all fours, lying on the back
 * or the side, sitting in 90/90, palms flat on a surface, and the mirror that turns a left-side
 * pose into the right-side one.
 *
 * Every contact with the floor or a wall is SOLVED against the mannequin's own skin
 * (rig/skin-probe): a body part is lowered until its lowest vertex sinks `SINK` into the surface
 * (soft tissue and a sports floor give a few millimetres), so nothing floats and nothing passes
 * through. Joint heights are never guessed.
 *
 * Conventions (CLIPS.md): Y up, floor at y = 0; standing figures face +Z with their left at +X.
 *  - all fours and kneeling: facing +Z, head toward +Z;
 *  - lying on the back: head toward −Z, belly up, left at +X;
 *  - lying on the side: head toward −Z, the down side toward the floor.
 * Poses are written for the figure's LEFT side; `mirrorPose` gives the right side as a real pose
 * (the image is rendered again, never flipped, so the light, the overlays and the props stay right).
 */
import { GRIP_OFFSET, HIP_HALF_WIDTH, PALM_CENTER, SHANK, THIGH } from './proportions'
import { landmark } from './landmarks'
import {
  type ArmSpec,
  type FreeLegSpec,
  type GripArmSpec,
  type LegSpec,
  type PoseSpec,
  type RootSpec,
  type ScapulaSpec,
  type Side,
  type SolvedPose,
  rootFrame,
  solvePose,
} from './pose'
import { DEG, type V3, add, addScaled, cross, dot, normalize, rejectFrom, scale, sub, toWorld } from './math'
import { type BoneName, FLOOR, type Plane, bonesOf, nearest } from './skin-probe'

/** How far a resting body part sinks into the floor or a wall (m). */
export const SINK = 0.005

/* ───────────────────────── mirror ───────────────────────── */

export const mirrorV = (v: V3): V3 => [-v[0], v[1], v[2]]
const mv = (v: V3 | undefined) => (v ? mirrorV(v) : undefined)

function mirrorRoot(r: RootSpec): RootSpec {
  if (r.forward && r.up) return { pos: mirrorV(r.pos), forward: mirrorV(r.forward), up: mirrorV(r.up) }
  return { pos: mirrorV(r.pos), yaw: r.yaw === undefined ? undefined : -r.yaw, pitch: r.pitch, roll: r.roll === undefined ? undefined : -r.roll }
}

const mirrorAngles = <T extends { flex?: number; lateral?: number; twist?: number } | undefined>(a: T): T =>
  (a ? { ...a, lateral: a.lateral === undefined ? undefined : -a.lateral, twist: a.twist === undefined ? undefined : -a.twist } : a) as T

function mirrorArm(a: ArmSpec | undefined): ArmSpec | undefined {
  if (!a) return a
  const pole = a.poleSpace === 'body' ? a.pole : mv(a.pole)
  const base = { pole, poleSpace: a.poleSpace, poleTarget: mv(a.poleTarget) }
  if ('grip' in a) return { ...a, ...base, grip: mirrorV(a.grip), thumb: mirrorV(a.thumb) }
  if ('wrist' in a) return { ...a, ...base, wrist: mirrorV(a.wrist), palm: mv(a.palm) }
  return { ...a, ...base }
}

function mirrorLeg(l: LegSpec | undefined): LegSpec | undefined {
  if (!l) return l
  const pole = l.poleSpace === 'body' ? l.pole : mv(l.pole)
  const base = { pole, poleSpace: l.poleSpace, poleTarget: mv(l.poleTarget) }
  if ('plant' in l) return { ...l, ...base, plant: mirrorV(l.plant), toe: mv(l.toe), normal: mv(l.normal) }
  if ('ankle' in l) return { ...l, ...base, ankle: mirrorV(l.ankle) }
  return { ...l, ...base }
}

/**
 * The same pose for the other side: reflected across the body's sagittal plane (world x → −x) with
 * the limbs swapped. The figure is symmetric, so this is the true pose of the other side; world
 * points and directions are reflected, body-space poles and FK angles stay as they are.
 */
export function mirrorPose(p: PoseSpec): PoseSpec {
  const sw = <T>(s: { l?: T; r?: T } | undefined, f: (x: T | undefined) => T | undefined) => (s ? { l: f(s.r), r: f(s.l) } : undefined)
  return {
    root: mirrorRoot(p.root),
    spine: p.spine && { ...mirrorAngles(p.spine), lumbar: mirrorAngles(p.spine.lumbar), thorax: mirrorAngles(p.spine.thorax) },
    neck: mirrorAngles(p.neck),
    head: mirrorAngles(p.head),
    scapula: sw<ScapulaSpec>(p.scapula, (x) => x),
    arms: sw<ArmSpec>(p.arms, mirrorArm),
    legs: sw<LegSpec>(p.legs, mirrorLeg),
  }
}

/* ───────────────────────── solving ───────────────────────── */

/** Bisection for f(x) = 0 on [lo, hi] (f changes sign once). */
export function bisect(f: (x: number) => number, lo: number, hi: number, iters = 32): number {
  let a = lo
  let b = hi
  let fa = f(a)
  for (let i = 0; i < iters; i++) {
    const m = (a + b) / 2
    const fm = f(m)
    if (fa * fm <= 0) b = m
    else {
      a = m
      fa = fm
    }
  }
  return (a + b) / 2
}

/** Signed distance of the given bones' skin to a plane (negative = sunk in). */
export const clearance = (s: SolvedPose, bones: readonly BoneName[], plane: Plane = FLOOR) => nearest(s, plane, bones).d

/**
 * The value of `x` in [lo, hi] at which the given bones just rest on the plane (sunk `SINK`):
 * `build(x)` must move them toward / away from it monotonically.
 */
export function restAt(build: (x: number) => PoseSpec, bones: readonly BoneName[], lo: number, hi: number, plane: Plane = FLOOR, sink = SINK): number {
  return bisect((x) => clearance(solvePose(build(x)), bones, plane) + sink, lo, hi)
}

/** Translate a whole pose (root and every world-space target) by `d`. */
export function shiftPose(p: PoseSpec, d: V3): PoseSpec {
  const t = (v: V3 | undefined) => (v ? add(v, d) : undefined)
  const arm = (a: ArmSpec | undefined): ArmSpec | undefined =>
    !a ? a : 'grip' in a ? { ...a, grip: add(a.grip, d), poleTarget: t(a.poleTarget) } : 'wrist' in a ? { ...a, wrist: add(a.wrist, d), poleTarget: t(a.poleTarget) } : { ...a, poleTarget: t(a.poleTarget) }
  const leg = (l: LegSpec | undefined): LegSpec | undefined =>
    !l ? l : 'plant' in l ? { ...l, plant: add(l.plant, d), poleTarget: t(l.poleTarget) } : 'ankle' in l ? { ...l, ankle: add(l.ankle, d), poleTarget: t(l.poleTarget) } : { ...l, poleTarget: t(l.poleTarget) }
  return {
    ...p,
    root: { ...p.root, pos: add(p.root.pos, d) },
    arms: p.arms && { l: arm(p.arms.l), r: arm(p.arms.r) },
    legs: p.legs && { l: leg(p.legs.l), r: leg(p.legs.r) },
  }
}

/* ───────────────────────── hands flat on a surface ───────────────────────── */

export type ElbowAim = { pole: V3; poleSpace?: 'world' | 'body' } | { poleTarget: V3 }

/**
 * A palm flat on a surface: the centre of the palm's skin at `at`, the palm facing `into` (the
 * direction from the hand into the surface), the fingers along `fingers` (made perpendicular to
 * `into`). Returns a flat-hand grip spec on a virtual handle under the palm whose wrist angle lays
 * the fingers along `fingers` for the forearm the solve gives (two refining passes). The thumb is
 * where the hand's chirality puts it.
 */
export function palmOn(base: PoseSpec, side: Side, at: V3, into: V3, fingers: V3, aim: ElbowAim, passes = 3): GripArmSpec {
  const Z = normalize(into)
  const F = normalize(rejectFrom(fingers, Z))
  const T = side === 'l' ? cross(Z, F) : cross(F, Z)
  const Xh = side === 'l' ? scale(T, -1) : T
  const wrist = sub(sub(at, scale(F, PALM_CENTER[1])), scale(Z, 0.017))
  const grip = add(add(wrist, scale(F, GRIP_OFFSET[1])), scale(Z, GRIP_OFFSET[2]))
  const withArm = (a: ArmSpec): PoseSpec => ({ ...base, arms: { ...base.arms, [side]: a } })
  const flexFor = (s: SolvedPose) => {
    const D = normalize(sub(s.joints[`${side}Wrist`], s.joints[`${side}Elbow`]))
    const F0 = normalize(rejectFrom(D, T))
    return Math.atan2(dot(cross(F0, F), Xh), dot(F0, F)) / DEG
  }
  let s = solvePose(withArm({ wrist, ...aim }))
  let spec: GripArmSpec = { grip, thumb: T, wristFlex: flexFor(s), hand: 'flat', ...aim }
  for (let i = 0; i < passes; i++) {
    s = solvePose(withArm(spec))
    spec = { ...spec, wristFlex: flexFor(s) }
  }
  return spec
}

/**
 * `palmOn` with the fingers laid where the forearm points (no sideways bend at the wrist): the
 * forearm direction of a first solve, projected onto the surface, nudged toward `bias` by `w`.
 */
export function palmOnNatural(base: PoseSpec, side: Side, at: V3, into: V3, aim: ElbowAim, bias: V3 = [0, 0, 0], w = 0): GripArmSpec {
  const Z = normalize(into)
  const guess = Math.abs(Z[1]) < 0.9 ? cross(Z, [0, 1, 0]) : cross(Z, [1, 0, 0])
  const first = palmOn(base, side, at, into, guess, aim, 1)
  const s = solvePose({ ...base, arms: { ...base.arms, [side]: first } })
  const D = normalize(sub(s.joints[`${side}Wrist`], s.joints[`${side}Elbow`]))
  const F = normalize(add(normalize(rejectFrom(D, Z)), scale(rejectFrom(bias, Z), w)))
  return palmOn(base, side, at, into, F, aim)
}

/* ───────────────────────── legs by joint positions ───────────────────────── */

/**
 * The pole that makes the two-bone IK put the middle joint exactly at `mid` (when |root − mid| and
 * |mid − end| are the bone lengths): a point beyond `mid`, away from the root–end line.
 */
export function poleThrough(root: V3, mid: V3, end: V3): V3 {
  const axis = normalize(sub(end, root))
  const foot = add(root, scale(axis, dot(sub(mid, root), axis)))
  return add(mid, scale(normalize(sub(mid, foot)), 0.5))
}

/** A point `length` from `from` along the unit direction `dir`. */
export const along = (from: V3, dir: V3, length: number): V3 => addScaled(from, normalize(dir), length)

/**
 * A kneeling leg with the toes tucked under: knee joint at `knee` (on the hip's thigh sphere), the
 * shin running back along the horizontal direction `back` and rising `rise` degrees (the tucked
 * foot lifts the ankle), the kneecap toward the floor. The callers solve `knee` (the front of the
 * knee rests on the floor) and `rise` (the toe tips touch it).
 */
export function tuckedLeg(hip: V3, knee: V3, back: V3, rise: number): FreeLegSpec {
  const b = normalize([back[0], 0, back[2]])
  const r = rise * DEG
  const ankle: V3 = add(knee, [b[0] * SHANK * Math.cos(r), SHANK * Math.sin(r), b[2] * SHANK * Math.cos(r)])
  return { ankle, poleTarget: poleThrough(hip, knee, ankle), ankleFlex: TUCK_FLEX, toeOut: 0 }
}

/** Dorsiflexion of a tucked foot: the toes bent under, the foot near upright behind the shin. */
const TUCK_FLEX = 14

/** Toe-tip height of a leg in a solved pose. */
export const toeY = (s: SolvedPose, side: Side) => Math.min(landmark(s, `${side}Toe`)[1], landmark(s, `${side}Ball`)[1])

/**
 * Solve a kneeling build `(kneeY, rise) → pose` so the given kneeling legs' knees rest on the
 * floor and their toe tips touch it. Returns the solved parameters.
 */
export function solveKneeling(build: (kneeY: number, rise: number) => PoseSpec, sides: readonly Side[]): { kneeY: number; rise: number } {
  const legBones = bonesOf(...sides.flatMap((s) => [`${s}Shank`, `${s}Thigh`]))
  const footBones = bonesOf(...sides.map((s) => `${s}Foot`))
  let kneeY = 0.05
  let rise = 15
  for (let i = 0; i < 3; i++) {
    kneeY = restAt((k) => build(k, rise), legBones, 0.0, 0.2)
    // the toes rest on the floor: the lowest vertex of the shoe sinks by the soft give, no more
    rise = bisect((r) => clearance(solvePose(build(kneeY, r)), footBones) + SINK, 0, 50)
  }
  return { kneeY, rise }
}

/* ───────────────────────── postures ───────────────────────── */

const TORSO: BoneName[] = bonesOf('torso')

/** Prone trunk axes rising `pitch` degrees toward +Z: head-ward and belly (down) directions. */
export function proneAxes(pitch: number): { up: V3; forward: V3 } {
  const a = pitch * DEG
  return { up: [0, Math.sin(a), Math.cos(a)], forward: [0, -Math.cos(a), Math.sin(a)] }
}

export interface Quadruped {
  pose: PoseSpec
  /** Shoulder joints (world), where the hands go under. */
  shoulders: { l: V3; r: V3 }
}

/**
 * On all fours, facing +Z: knees under the hips (hip-width apart) resting on the floor, toes
 * tucked, the trunk rising `trunkPitch` degrees toward the head (the shoulders sit higher than the
 * hips over straight arms). `hipsBack` (m) slides the hips back behind the knees (toward a child's
 * pose). Arms are left to the caller (`palmOn` under the shoulders).
 */
export function quadruped(opts: { hipsBack?: number; trunkPitch?: number; spine?: PoseSpec['spine']; neckFlex?: number; scapula?: PoseSpec['scapula'] } = {}): Quadruped {
  const back = opts.hipsBack ?? 0
  const { up, forward } = proneAxes(opts.trunkPitch ?? 12)
  const build = (kneeY: number, rise: number): PoseSpec => {
    const dy = Math.sqrt(Math.max(0.01, THIGH * THIGH - back * back))
    const root: RootSpec = { pos: [0, kneeY + dy, -back], up, forward }
    const f = rootFrame(root)
    const leg = (sx: 1 | -1) => tuckedLeg(toWorld(f, [sx * HIP_HALF_WIDTH, 0, 0]), [sx * HIP_HALF_WIDTH, kneeY, 0], [0, 0, -1], rise)
    return { root, spine: opts.spine ?? { flex: 0 }, neck: { flex: opts.neckFlex ?? -6 }, scapula: opts.scapula, legs: { l: leg(1), r: leg(-1) } }
  }
  const k = solveKneeling(build, ['l', 'r'])
  const pose = build(k.kneeY, k.rise)
  const s = solvePose(pose)
  return { pose, shoulders: { l: s.joints.lShoulder, r: s.joints.rShoulder } }
}

export interface HalfKneeling {
  pose: PoseSpec
  /** The kneeling (back) knee joint and the front foot's plant point (world). */
  knee: V3
  plant: V3
}

/**
 * Half-kneeling, LEFT knee down (the back leg) and the right foot planted in front, facing +Z.
 * `hipExtension` (deg) is how far the back thigh points behind vertical (the hips shift forward
 * into the stretch), `stride` the front ankle's distance ahead of the back knee (m), `trunkPitch`
 * the pelvis' tilt (deg, + forward; a tucked pelvis is a small negative tilt), `stance` the
 * half-distance between the knees across (m).
 */
export function halfKneeling(
  opts: { hipExtension?: number; stride?: number; trunkPitch?: number; spine?: PoseSpec['spine']; stance?: number; frontToeOut?: number; neck?: PoseSpec['neck'] } = {},
): HalfKneeling {
  const ext = (opts.hipExtension ?? 15) * DEG
  const stride = opts.stride ?? 0.62
  const stance = opts.stance ?? 0.1
  const toeOut = (opts.frontToeOut ?? 4) * DEG
  const build = (kneeY: number, rise: number): PoseSpec => {
    const knee: V3 = [stance, kneeY, 0]
    const hipL: V3 = [stance, kneeY + THIGH * Math.cos(ext), THIGH * Math.sin(ext)]
    const root: RootSpec = { pos: [hipL[0] - HIP_HALF_WIDTH, hipL[1], hipL[2]], pitch: opts.trunkPitch ?? -4 }
    return {
      root,
      spine: opts.spine ?? { flex: 0 },
      neck: opts.neck ?? { flex: 2 },
      legs: {
        l: tuckedLeg(hipL, knee, [0, 0, -1], rise),
        r: { plant: [-stance, 0, hipL[2] + stride - THIGH * Math.sin(ext)], toe: [-Math.sin(toeOut), 0, Math.cos(toeOut)] },
      },
    }
  }
  const k = solveKneeling(build, ['l'])
  const pose = build(k.kneeY, k.rise)
  const plant = (pose.legs!.r as { plant: V3 }).plant
  return { pose, knee: [stance, k.kneeY, 0], plant }
}

/**
 * Lying on the back, head toward −Z, belly up (left at +X), the hip midpoint over the origin. The
 * trunk rests on the floor (its lowest skin sunk SINK) and so does the head: the neck angle is
 * solved for it. Legs and arms come from the caller; world targets must be built around x = 0,
 * z = 0, and the returned pose carries them unchanged.
 */
export function supine(opts: { legs?: PoseSpec['legs']; arms?: PoseSpec['arms']; spine?: PoseSpec['spine']; pelvisTilt?: number; scapula?: PoseSpec['scapula']; y?: number } = {}): PoseSpec {
  const tilt = (opts.pelvisTilt ?? 0) * DEG
  // a posterior tilt (+) turns the pelvis' head-ward axis up off the floor
  const up: V3 = [0, Math.sin(tilt), -Math.cos(tilt)]
  const forward: V3 = [0, Math.cos(tilt), Math.sin(tilt)]
  const build = (y: number, neck = 0): PoseSpec => ({
    root: { pos: [0, y, 0], up, forward },
    spine: opts.spine ?? { flex: 0 },
    neck: { flex: neck },
    scapula: opts.scapula,
    arms: opts.arms,
    legs: opts.legs,
  })
  const y = opts.y ?? restAt((v) => build(v), TORSO, 0.03, 0.3)
  const neck = restAt((n) => build(y, n), bonesOf('head'), 35, -45)
  return build(y, neck)
}

/** The supine trunk height alone (to build limbs around before calling `supine`). */
export function supineHeight(opts: { spine?: PoseSpec['spine']; pelvisTilt?: number } = {}): number {
  const tilt = (opts.pelvisTilt ?? 0) * DEG
  const up: V3 = [0, Math.sin(tilt), -Math.cos(tilt)]
  const forward: V3 = [0, Math.cos(tilt), Math.sin(tilt)]
  return restAt((y) => ({ root: { pos: [0, y, 0], up, forward }, spine: opts.spine ?? { flex: 0 } }), TORSO, 0.03, 0.3)
}

/**
 * Lying on the LEFT side, head toward −Z, rolled back `rollBack` degrees (the belly turns toward the
 * ceiling; the modified sleeper rolls back 20–30°). The trunk rests on the floor and so does the head
 * (the neck bends toward the floor). Limbs come from the caller, built around x = 0, z = 0.
 */
export function sideLying(opts: { rollBack?: number; legs?: PoseSpec['legs']; arms?: PoseSpec['arms']; spine?: PoseSpec['spine']; scapula?: PoseSpec['scapula']; headTurn?: number; y?: number } = {}): PoseSpec {
  const { up, forward } = sideAxes(opts.rollBack ?? 0)
  const build = (y: number, lateral = 0): PoseSpec => ({
    root: { pos: [0, y, 0], up, forward },
    spine: opts.spine ?? { flex: 0 },
    neck: { lateral, twist: opts.headTurn ?? 0 },
    scapula: opts.scapula,
    arms: opts.arms,
    legs: opts.legs,
  })
  const y = opts.y ?? restAt((v) => build(v), TORSO, 0.05, 0.4)
  const lat = restAt((n) => build(y, n), bonesOf('head'), -10, 45)
  return build(y, lat)
}

/** Root axes lying on the left side, head toward −Z, rolled back `rollBack` degrees. */
export function sideAxes(rollBack: number): { up: V3; forward: V3 } {
  const r = rollBack * DEG
  // the body's left (+x) points down: with up = −Z, forward = +X; rolling back turns it toward +Y
  return { up: [0, 0, -1], forward: [Math.cos(r), Math.sin(r), 0] }
}

/** The side-lying trunk height alone (to build limbs around before calling `sideLying`). */
export function sideLyingHeight(opts: { rollBack?: number; spine?: PoseSpec['spine'] } = {}): number {
  const { up, forward } = sideAxes(opts.rollBack ?? 0)
  return restAt((y) => ({ root: { pos: [0, y, 0], up, forward }, spine: opts.spine ?? { flex: 0 } }), TORSO, 0.05, 0.4)
}

export interface FloorSeat {
  pose: PoseSpec
  /** Hip joints (world). */
  hips: { l: V3; r: V3 }
}

/**
 * Sitting on the floor in 90/90 with the LEFT leg in front, facing +Z: the left thigh points
 * forward and out `frontAngle` degrees, the knee bent 90° with the shin across in front of the body
 * (its outer side on the floor); the right thigh points out to the side (90° from the left one),
 * its knee bent 90° with the shin back (the inner side of the knee on the floor). `lean` tips the
 * pelvis forward (deg). The sit bones, both knees and both shins rest on the floor (solved).
 */
export function floor9090(opts: { lean?: number; frontAngle?: number; spine?: PoseSpec['spine']; arms?: PoseSpec['arms']; neck?: PoseSpec['neck'] } = {}): FloorSeat {
  const fa = (opts.frontAngle ?? 30) * DEG
  const lean = opts.lean ?? 6
  const legFor = (hip: V3, plan: V3, turn: 1 | -1, kneeY: number, shinY: number): FreeLegSpec => {
    // thigh from the hip down to the knee resting on the floor, along `plan` seen from above
    const drop = Math.asin(Math.max(-0.9, Math.min(0.9, (hip[1] - kneeY) / THIGH)))
    const p = normalize([plan[0], 0, plan[2]])
    const knee = add(hip, [p[0] * THIGH * Math.cos(drop), -THIGH * Math.sin(drop), p[2] * THIGH * Math.cos(drop)])
    // shin 90° from the thigh in the horizontal plane (turn +1 = counter-clockwise seen from above)
    const shin: V3 = turn === 1 ? [p[2], 0, -p[0]] : [-p[2], 0, p[0]]
    const rise = Math.asin(Math.max(-0.9, Math.min(0.9, (shinY - kneeY) / SHANK)))
    const ankle = add(knee, [shin[0] * SHANK * Math.cos(rise), SHANK * Math.sin(rise), shin[2] * SHANK * Math.cos(rise)])
    return { ankle, poleTarget: poleThrough(hip, knee, ankle), ankleFlex: -15, toeOut: 0 }
  }
  const frontPlan: V3 = [Math.sin(fa), 0, Math.cos(fa)]
  // the back thigh: 90° clockwise of the front one, seen from above (out to the right, a little forward)
  const backPlan: V3 = [-Math.cos(fa), 0, Math.sin(fa)]
  const build = (y: number, kneeL = 0.06, kneeR = 0.06, shinL = 0.05, shinR = 0.05): PoseSpec => {
    const root: RootSpec = { pos: [0, y, 0], pitch: lean }
    const f = rootFrame(root)
    const hipL = toWorld(f, [HIP_HALF_WIDTH, 0, 0])
    const hipR = toWorld(f, [-HIP_HALF_WIDTH, 0, 0])
    return {
      root,
      spine: opts.spine ?? { flex: 4 },
      neck: opts.neck ?? { flex: 6 },
      arms: opts.arms,
      // front shin across to the right (clockwise from forward-left = −1); back shin turned back (clockwise again)
      legs: { l: legFor(hipL, frontPlan, -1, kneeL, shinL), r: legFor(hipR, backPlan, -1, kneeR, shinR) },
    }
  }
  // the sit bones rest; then each knee and each ankle end comes down to the floor
  let y = 0.12
  let kL = 0.06
  let kR = 0.06
  let sL = 0.05
  let sR = 0.05
  for (let i = 0; i < 3; i++) {
    y = restAt((v) => build(v, kL, kR, sL, sR), bonesOf('pelvis'), 0.04, 0.3)
    kL = restAt((v) => build(y, v, kR, sL, sR), bonesOf('lThigh'), -0.05, 0.2)
    kR = restAt((v) => build(y, kL, v, sL, sR), bonesOf('rThigh'), -0.05, 0.2)
    sL = restAt((v) => build(y, kL, kR, v, sR), bonesOf('lShank', 'lFoot'), -0.05, 0.2)
    sR = restAt((v) => build(y, kL, kR, sL, v), bonesOf('rShank', 'rFoot'), -0.05, 0.2)
  }
  const pose = build(y, kL, kR, sL, sR)
  const s = solvePose(pose)
  return { pose, hips: { l: s.joints.lHip, r: s.joints.rHip } }
}
