/**
 * Selectorised machines. Each machine is FITTED to the default mannequin: the
 * model solves the figure in its seat and derives pads, pivots and handles
 * from the figure's landmarks, so a clip that puts the pelvis at `hip` and the
 * limbs on the exposed anchors is in contact by construction.
 *
 * Common anchors: `hip` (pelvis centre), `seat` / `backrest` (surfaces with
 * normals), `handleL` / `handleR` (grips with axes), plus machine-specific ones.
 */
import * as THREE from 'three'
import { type Frame, type V3, DEG, add, addScaled, clamp, cross, dot, normalize, scale, sub, toWorld } from '../rig/math'
import { ANKLE_HEIGHT, LEG_PROFILE, SHANK, THIGH, sampleLimb } from '../rig/proportions'
import { type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, UNIT_GEOMETRIES, createMaterials, geo, stretchBetween } from './kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]
/** Side-handle axis: angled up-forward so it lies across the palm of an arm reaching down to it. */
const HANDLE_AXIS: V3 = normalize([0, 0.62, 0.78])

/* ───────────────────────── Shared helpers ───────────────────────── */

/** Distance from the shank axis to its front (dir 1) / back (dir −1) surface at fraction f of the shank. */
function shankSurface(f: number, dir: 1 | -1): number {
  const s = sampleLimb(LEG_PROFILE, THIGH + f * SHANK)
  return dir === 1 ? s.rap + (s.ap ?? 0) : s.rap - (s.ap ?? 0)
}
function thighFront(f: number): number {
  const s = sampleLimb(LEG_PROFILE, f * THIGH)
  return s.rap + (s.ap ?? 0)
}

/** Seated figure: pelvis at `hip`, reclined by `recline` degrees (pitch −recline). */
function seatedFigure(hip: V3, recline: number): SolvedPose {
  return solvePose({ root: { pos: hip, pitch: -recline } })
}

/** Vertical distance from the hip centre down to the seat surface for a given recline. */
function sitOffset(recline: number): number {
  const f = seatedFigure([0, 1, 0], recline)
  return 1 - landmark(f, 'sitBones')[1]
}

interface BackPlane {
  p: V3
  n: V3
  up: V3
}
/** Backrest plane through the figure's sacrum and upper back. */
function backPlane(f: SolvedPose): BackPlane {
  const a = landmark(f, 'sacrum')
  const b = landmark(f, 'upperBack')
  const up = normalize(sub(b, a))
  const n = normalize(cross(X, up)) // ⟂ to up, pointing forward (+Z-ish)
  const nn = dot(n, f.frames.pelvis.z) < 0 ? scale(n, -1) : n
  return { p: scale(add(a, b), 0.5), n: nn, up }
}

/**
 * Weight-stack tower: guide rods, shrouds, static + moving plates. Returns setLift(metres).
 * The whole tower is one occluder group: it fades when it hides the figure. It is built
 * with its OWN materials: the fade changes material opacity, so sharing the machine's
 * 'frame' / 'steel' instances would ghost the seat frame and the moving arms too.
 */
function stackTower(owner: THREE.Object3D, base: V3, height = 1.55) {
  const mats = createMaterials()
  const parent = new THREE.Group()
  parent.name = 'stack-tower'
  parent.userData.occluder = true
  owner.add(parent)
  const b = new PartBuilder()
  const [x, , z] = base
  for (const sx of [-1, 1]) {
    b.add('frame', geo.beam([x + sx * 0.19, 0.05, z - 0.14], [x + sx * 0.19, height, z - 0.14], 0.055, X))
    b.add('frame', geo.beam([x + sx * 0.19, 0.05, z + 0.14], [x + sx * 0.19, height, z + 0.14], 0.055, X))
    b.add('frameLight', geo.box([x + sx * 0.19, height / 2, z], [0.01, height - 0.15, 0.26], 0.004))
    b.add('steel', geo.rod([x + sx * 0.09, 0.06, z], [x + sx * 0.09, height - 0.06, z], 0.01, 12))
  }
  b.add('frame', geo.tube([x - 0.25, height, z], [x + 0.25, height, z], 0.07, 0.32, Z))
  b.add('frame', geo.tube([x - 0.25, 0.03, z], [x + 0.25, 0.03, z], 0.07, 0.36, Z))
  for (let i = 0; i < 8; i++) b.add('stack', geo.box([x, 0.09 + i * 0.04, z], [0.27, 0.036, 0.12], 0.006))
  parent.add(b.build(mats, 'stack'))
  const mb = new PartBuilder()
  for (let i = 8; i < 13; i++) mb.add('stack', geo.box([x, 0.09 + i * 0.04, z], [0.27, 0.036, 0.12], 0.006))
  mb.add('frameLight', geo.box([x, 0.09 + 13 * 0.04, z], [0.28, 0.02, 0.13], 0.005))
  mb.add('steel', geo.rod([x, 0.09 + 13 * 0.04, z], [x, 0.07, z], 0.006, 8) /* selector rod runs down through the stack */)
  const moving = mb.build(mats, 'stack-moving')
  parent.add(moving)
  return (lift: number) => {
    moving.position.y = clamp(lift, 0, 0.6)
  }
}

/** Seat + backrest built from a fitted figure. */
function addSeatAndBack(b: PartBuilder, seatTop: V3, bp: BackPlane, opts: { seatDepth?: number; backLen?: number; width?: number } = {}) {
  const depth = opts.seatDepth ?? 0.4
  const w = opts.width ?? 0.36
  b.add('upholstery', geo.pad(seatTop, Y, Z, depth, w, 0.075))
  b.add('frame', geo.pad(addScaled(seatTop, Y, -0.08), Y, Z, depth - 0.05, w - 0.12, 0.016))
  const L = opts.backLen ?? 0.6
  const bc = addScaled(addScaled(bp.p, bp.up, 0.06), bp.n, 0.0)
  b.add('upholstery', geo.pad(bc, bp.n, bp.up, L, w - 0.02, 0.075))
  b.add('frame', geo.pad(addScaled(bc, bp.n, -0.08), bp.n, bp.up, L - 0.05, w - 0.14, 0.016))
  return bc
}

/** Rubber-gripped side handle along `axis` centred at c. */
function addHandle(b: PartBuilder, c: V3, axis: V3, len = 0.14) {
  b.add('rubber', geo.rod(addScaled(c, axis, -len / 2), addScaled(c, axis, len / 2), 0.017, 18))
  b.add('frameLight', geo.disc(addScaled(c, axis, len / 2 + 0.005), axis, 0.02, 0.01, 18))
}

/* ───────────────────────── Leg extension ───────────────────────── */

export interface LeverState {
  /** Lever angle in degrees (meaning documented per machine). */
  lever: number
}

export interface LegExtensionConfig extends Placement {
  /** Seat surface height. Default 0.5. */
  seatHeight?: number
  /** Backrest recline from vertical, degrees. Default 15. */
  recline?: number
  /** Knee-pivot → roller distance along the shin (m). Default 0.36 (lower shin). */
  rollerDistance?: number
}

/**
 * Leg extension. The knee pivot is at local (0, pivotY, 0) on the X axis.
 * `lever` 0 = shin pad hanging straight down (knee 90°), + = extending (≈ 80
 * at lockout). The roller sits on the lower shin.
 */
export class LegExtension extends Assembly<LeverState> {
  readonly kind = 'leg-extension'
  readonly initial: LeverState = { lever: 0 }
  readonly seatHeight: number
  readonly recline: number
  readonly rollerDistance: number
  readonly rollerRadius = 0.045
  /** Local pivot (= fitted knee joint) and hip centre. */
  readonly pivotLocal: V3
  readonly hipLocal: V3
  private fig: SolvedPose
  private back: BackPlane
  constructor(cfg: LegExtensionConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.5
    this.recline = cfg.recline ?? 15
    this.rollerDistance = cfg.rollerDistance ?? 0.36
    const hipY = this.seatHeight + sitOffset(this.recline)
    this.pivotLocal = [0, hipY, 0]
    this.hipLocal = [0, hipY, -THIGH]
    this.fig = seatedFigure(this.hipLocal, this.recline)
    this.back = backPlane(this.fig)
  }
  /** Unit shin direction (knee → ankle) for a lever angle (local). */
  shinDir(lever: number): V3 {
    const a = lever * DEG
    return [0, -Math.cos(a), Math.sin(a)]
  }
  /** Unit "front of the shin" direction for a lever angle (local). */
  private frontDir(lever: number): V3 {
    const a = lever * DEG
    return [0, Math.sin(a), Math.cos(a)]
  }
  /** World knee-pivot position. */
  get pivot(): V3 {
    return this.w(this.pivotLocal)
  }
  /** World hip-centre position for the fitted figure. */
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** World ankle position for a lever angle and side (x = ±hip half-width). */
  ankleAt(lever: number, x: number): V3 {
    return this.w(addScaled(add(this.pivotLocal, [x, 0, 0]), this.shinDir(lever), SHANK))
  }
  private rollerCentre(lever: number): V3 {
    const off = shankSurface(this.rollerDistance / SHANK, 1) + this.rollerRadius + 0.002
    return addScaled(addScaled(this.pivotLocal, this.shinDir(lever), this.rollerDistance), this.frontDir(lever), off)
  }
  protected localAnchors(s: LeverState): Record<string, Anchor> {
    const rc = this.rollerCentre(s.lever)
    const contact = addScaled(rc, this.frontDir(s.lever), -this.rollerRadius - 0.002)
    const seatP = landmark(this.fig, 'sitBones')
    const hz = this.hipLocal[2] + 0.13
    return {
      pivot: { p: this.pivotLocal, axis: X },
      hip: { p: this.hipLocal },
      seat: { p: seatP, normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      shinPadL: { p: add(contact, [0.095, 0, 0]), normal: scale(this.frontDir(s.lever), -1) },
      shinPadR: { p: add(contact, [-0.095, 0, 0]), normal: scale(this.frontDir(s.lever), -1) },
      handleL: { p: [0.27, this.seatHeight + 0.05, hz], axis: HANDLE_AXIS },
      handleR: { p: [-0.27, this.seatHeight + 0.05, hz], axis: HANDLE_AXIS },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.85, 0, -0.85], max: [0.4, 1.4, 0.65] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const P = this.pivotLocal
    const seatZ = this.hipLocal[2] + 0.12
    const seatTop: V3 = [0, this.seatHeight, seatZ]
    const bc = addSeatAndBack(b, seatTop, this.back, { seatDepth: 0.44, backLen: 0.62 })
    // base frame
    b.add('frame', geo.tube([0, 0.045, -0.82], [0, 0.045, 0.3], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.32, 0.035, -0.8], [0.32, 0.035, -0.8], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.3, 0.035, 0.28], [0.3, 0.035, 0.28], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.08, seatZ], [0, this.seatHeight - 0.09, seatZ], 0.08, X))
    b.add('frame', geo.beam([0, 0.08, -0.72], addScaled(bc, this.back.n, -0.09), 0.07, X))
    // pivot tower on the user's right
    b.add('frame', geo.beam([-0.3, 0.06, 0.02], [-0.3, P[1] + 0.06, 0.02], 0.085, X))
    b.add('frame', geo.tube([-0.3, 0.06, 0.02], [0, 0.06, 0.25], 0.07, 0.06, Y))
    b.add('steel', geo.disc([-0.27, P[1], P[2]], X, 0.055, 0.04, 28))
    b.add('rubber', geo.disc([-0.245, P[1], P[2]], X, 0.02, 0.012, 18))
    // range dial
    b.add('frameLight', geo.disc([-0.345, P[1], P[2]], X, 0.11, 0.012, 40))
    // side handles
    for (const sx of [-1, 1]) {
      const h: V3 = [sx * 0.27, this.seatHeight + 0.05, this.hipLocal[2] + 0.13]
      addHandle(b, h, HANDLE_AXIS, 0.13)
      b.add('frame', geo.tube(addScaled(h, HANDLE_AXIS, -0.07), [sx * 0.2, this.seatHeight - 0.1, h[2] - 0.12], 0.035, 0.035, X))
    }
    root.add(b.build(mats, 'leg-ext'))
    const setLift = stackTower(root, [-0.62, 0, -0.35], 1.5)

    // lever (rotates about X through the pivot)
    const lever = new THREE.Group()
    lever.position.set(...P)
    const lb = new PartBuilder()
    const rc0 = sub(this.rollerCentre(0), P)
    lb.add('frame', geo.tube([-0.27, 0, 0], [-0.27, rc0[1], rc0[2] - 0.02], 0.06, 0.045, Z))
    lb.add('frame', geo.tube([-0.27, rc0[1], rc0[2]], [-0.2, rc0[1], rc0[2]], 0.05, 0.05, Y))
    lb.add('steel', geo.rod([-0.21, rc0[1], rc0[2]], [0.21, rc0[1], rc0[2]], 0.012))
    lb.add('foam', geo.roller([-0.205, rc0[1], rc0[2]], [-0.015, rc0[1], rc0[2]], this.rollerRadius))
    lb.add('foam', geo.roller([0.015, rc0[1], rc0[2]], [0.205, rc0[1], rc0[2]], this.rollerRadius))
    lb.add('frameLight', geo.box([-0.27, 0, 0], [0.05, 0.09, 0.09], 0.01))
    lever.add(lb.build(mats, 'lever'))
    root.add(lever)
    return (s: LeverState) => {
      lever.rotation.x = -s.lever * DEG
      setLift((s.lever / 85) * 0.36)
    }
  }
}

/* ───────────────────────── Seated leg curl ───────────────────────── */

export interface SeatedLegCurlConfig extends Placement {
  seatHeight?: number
  recline?: number
}

/**
 * Seated leg curl. `lever` 0 = legs straight out (shins horizontal), + =
 * curling down/back (≈ 100 at full flexion). The calf pad sits just above the
 * heels, the thigh pad holds the thighs down above the knees.
 */
export class SeatedLegCurl extends Assembly<LeverState> {
  readonly kind = 'seated-leg-curl'
  readonly initial: LeverState = { lever: 0 }
  readonly seatHeight: number
  readonly recline: number
  readonly rollerRadius = 0.045
  readonly pivotLocal: V3
  readonly hipLocal: V3
  private fig: SolvedPose
  private back: BackPlane
  private Lr = 0.85 * SHANK
  constructor(cfg: SeatedLegCurlConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.5
    this.recline = cfg.recline ?? 20
    const hipY = this.seatHeight + sitOffset(this.recline)
    this.pivotLocal = [0, hipY, 0]
    this.hipLocal = [0, hipY, -THIGH]
    this.fig = seatedFigure(this.hipLocal, this.recline)
    this.back = backPlane(this.fig)
  }
  shinDir(lever: number): V3 {
    const a = lever * DEG
    return [0, -Math.sin(a), Math.cos(a)]
  }
  private backDir(lever: number): V3 {
    const a = lever * DEG
    return [0, -Math.cos(a), -Math.sin(a)]
  }
  get pivot(): V3 {
    return this.w(this.pivotLocal)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  ankleAt(lever: number, x: number): V3 {
    return this.w(addScaled(add(this.pivotLocal, [x, 0, 0]), this.shinDir(lever), SHANK))
  }
  private rollerCentre(lever: number): V3 {
    return addScaled(addScaled(this.pivotLocal, this.shinDir(lever), this.Lr), this.backDir(lever), shankSurface(0.85, -1) + this.rollerRadius + 0.002)
  }
  private thighRoller(): V3 {
    return add(this.hipLocal, [0, thighFront(0.75) + this.rollerRadius + 0.002, 0.75 * THIGH])
  }
  protected localAnchors(s: LeverState): Record<string, Anchor> {
    const contact = addScaled(this.rollerCentre(s.lever), this.backDir(s.lever), -this.rollerRadius - 0.002)
    const tc = add(this.thighRoller(), [0, -this.rollerRadius - 0.002, 0])
    const hz = this.hipLocal[2] + 0.15
    return {
      pivot: { p: this.pivotLocal, axis: X },
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      calfPadL: { p: add(contact, [0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      calfPadR: { p: add(contact, [-0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      thighPadL: { p: add(tc, [0.1, 0, 0]), normal: [0, -1, 0] },
      thighPadR: { p: add(tc, [-0.1, 0, 0]), normal: [0, -1, 0] },
      handleL: { p: [0.28, this.seatHeight + 0.06, hz], axis: HANDLE_AXIS },
      handleR: { p: [-0.28, this.seatHeight + 0.06, hz], axis: HANDLE_AXIS },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.85, 0, -0.9], max: [0.4, 1.45, 0.7] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const P = this.pivotLocal
    const seatZ = this.hipLocal[2] + 0.12
    const bc = addSeatAndBack(b, [0, this.seatHeight, seatZ], this.back, { seatDepth: 0.44, backLen: 0.62 })
    b.add('frame', geo.tube([0, 0.045, -0.85], [0, 0.045, 0.55], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.32, 0.035, -0.82], [0.32, 0.035, -0.82], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.3, 0.035, 0.52], [0.3, 0.035, 0.52], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.08, seatZ], [0, this.seatHeight - 0.09, seatZ], 0.08, X))
    b.add('frame', geo.beam([0, 0.08, -0.75], addScaled(bc, this.back.n, -0.09), 0.07, X))
    // pivot tower (user's right)
    b.add('frame', geo.beam([-0.3, 0.06, 0.0], [-0.3, P[1] + 0.25, 0.0], 0.085, X))
    b.add('steel', geo.disc([-0.27, P[1], P[2]], X, 0.055, 0.04, 28))
    b.add('frameLight', geo.disc([-0.345, P[1], P[2]], X, 0.11, 0.012, 40))
    // thigh hold-down roller on an arm from the tower
    const tr = this.thighRoller()
    b.add('frame', geo.tube([-0.3, P[1] + 0.22, 0.0], [-0.3, tr[1], tr[2]], 0.05, 0.05, X))
    b.add('steel', geo.rod([-0.3, tr[1], tr[2]], [0.21, tr[1], tr[2]], 0.012))
    b.add('foam', geo.roller([-0.205, tr[1], tr[2]], [-0.015, tr[1], tr[2]], this.rollerRadius))
    b.add('foam', geo.roller([0.015, tr[1], tr[2]], [0.205, tr[1], tr[2]], this.rollerRadius))
    for (const sx of [-1, 1]) {
      const h: V3 = [sx * 0.28, this.seatHeight + 0.06, this.hipLocal[2] + 0.15]
      addHandle(b, h, HANDLE_AXIS, 0.13)
      b.add('frame', geo.tube(addScaled(h, HANDLE_AXIS, -0.07), [sx * 0.2, this.seatHeight - 0.1, h[2] - 0.12], 0.035, 0.035, X))
    }
    root.add(b.build(mats, 'seated-curl'))
    const setLift = stackTower(root, [-0.62, 0, -0.4], 1.5)
    const lever = new THREE.Group()
    lever.position.set(...P)
    const lb = new PartBuilder()
    const rc0 = sub(this.rollerCentre(0), P)
    lb.add('frame', geo.tube([-0.27, 0, 0], [-0.27, rc0[1], rc0[2]], 0.06, 0.045, X))
    lb.add('frame', geo.tube([-0.27, rc0[1], rc0[2]], [-0.2, rc0[1], rc0[2]], 0.05, 0.05, Y))
    lb.add('steel', geo.rod([-0.21, rc0[1], rc0[2]], [0.21, rc0[1], rc0[2]], 0.012))
    lb.add('foam', geo.roller([-0.205, rc0[1], rc0[2]], [-0.015, rc0[1], rc0[2]], this.rollerRadius))
    lb.add('foam', geo.roller([0.015, rc0[1], rc0[2]], [0.205, rc0[1], rc0[2]], this.rollerRadius))
    lb.add('frameLight', geo.box([-0.27, 0, 0], [0.05, 0.09, 0.09], 0.01))
    lever.add(lb.build(mats, 'lever'))
    root.add(lever)
    return (s: LeverState) => {
      // rotating +Z (straight) about +X by a gives (0, −sin a, cos a)
      lever.rotation.x = s.lever * DEG
      setLift((s.lever / 100) * 0.36)
    }
  }
}

/* ───────────────────────── Lying leg curl ───────────────────────── */

export interface LyingLegCurlConfig extends Placement {
  /** Height of the knee pivot above the floor. Default 0.72. */
  pivotHeight?: number
}

/**
 * Lying (prone) leg curl. The user lies face down with the HEAD toward +Z,
 * knees just past the pad end at the local origin. `lever` 0 = legs straight,
 * + = curling the heels up toward the glutes (≈ 115 max).
 */
export class LyingLegCurl extends Assembly<LeverState> {
  readonly kind = 'lying-leg-curl'
  readonly initial: LeverState = { lever: 0 }
  readonly rollerRadius = 0.045
  readonly pivotLocal: V3
  readonly hipLocal: V3
  private fig: SolvedPose
  private Lr = 0.84 * SHANK
  constructor(cfg: LyingLegCurlConfig = {}) {
    super(cfg)
    const py = cfg.pivotHeight ?? 0.72
    this.pivotLocal = [0, py, 0]
    this.hipLocal = [0, py, THIGH]
    this.fig = solvePose({ root: { pos: this.hipLocal, forward: [0, -1, 0], up: [0, 0, 1] } })
  }
  shinDir(lever: number): V3 {
    const a = lever * DEG
    return [0, Math.sin(a), -Math.cos(a)]
  }
  private backDir(lever: number): V3 {
    const a = lever * DEG
    return [0, Math.cos(a), Math.sin(a)]
  }
  get pivot(): V3 {
    return this.w(this.pivotLocal)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  ankleAt(lever: number, x: number): V3 {
    return this.w(addScaled(add(this.pivotLocal, [x, 0, 0]), this.shinDir(lever), SHANK))
  }
  private rollerCentre(lever: number): V3 {
    return addScaled(addScaled(this.pivotLocal, this.shinDir(lever), this.Lr), this.backDir(lever), shankSurface(0.84, -1) + this.rollerRadius + 0.002)
  }
  private thighPadTop(): number {
    return this.pivotLocal[1] - thighFront(0.5) + 0.004
  }
  private chestPadTop(): number {
    return landmark(this.fig, 'chest')[1] + 0.006
  }
  protected localAnchors(s: LeverState): Record<string, Anchor> {
    const contact = addScaled(this.rollerCentre(s.lever), this.backDir(s.lever), -this.rollerRadius - 0.002)
    const chest = landmark(this.fig, 'chest')
    return {
      pivot: { p: this.pivotLocal, axis: X },
      hip: { p: this.hipLocal },
      thighPad: { p: [0, this.thighPadTop(), 0.5 * THIGH], normal: Y },
      chestPad: { p: [0, this.chestPadTop(), chest[2]], normal: Y },
      calfPadL: { p: add(contact, [0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      calfPadR: { p: add(contact, [-0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      handleL: { p: [0.22, this.chestPadTop() - 0.12, chest[2] + 0.42], axis: X },
      handleR: { p: [-0.22, this.chestPadTop() - 0.12, chest[2] + 0.42], axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.8, 0, -0.65], max: [0.45, 1.2, 1.75] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const P = this.pivotLocal
    const tTop = this.thighPadTop()
    const cTop = this.chestPadTop()
    const chestZ = landmark(this.fig, 'chest')[2]
    // thigh pad (knee end at z ≈ 0.07), hip transition, chest pad
    b.add('upholstery', geo.pad([0, tTop, 0.26], Y, Z, 0.38, 0.34, 0.08))
    const hipA: V3 = [0, tTop, 0.45]
    const hipB: V3 = [0, cTop, 0.62]
    const dir = normalize(sub(hipB, hipA))
    b.add('upholstery', geo.pad(scale(add(hipA, hipB), 0.5), normalize(cross(X, dir)), dir, 0.22, 0.34, 0.08))
    b.add('upholstery', geo.pad([0, cTop, (0.62 + chestZ + 0.3) / 2 + 0.02], Y, Z, chestZ + 0.3 - 0.62, 0.34, 0.08))
    b.add('frame', geo.tube([0, tTop - 0.1, 0.05], [0, cTop - 0.1, chestZ + 0.32], 0.08, 0.08, X))
    // legs of the bench
    for (const z of [0.12, chestZ + 0.28]) {
      const yTop = z < 0.5 ? tTop - 0.1 : cTop - 0.1
      b.add('frame', geo.beam([0, 0.06, z], [0, yTop, z], 0.075, X))
      b.add('frame', geo.tube([-0.3, 0.035, z], [0.3, 0.035, z], 0.07, 0.07, Z))
    }
    b.add('frame', geo.tube([0, 0.045, -0.4], [0, 0.045, chestZ + 0.3], 0.1, 0.07, X))
    // handles at the head end
    for (const sx of [-1, 1]) {
      const h: V3 = [sx * 0.22, cTop - 0.12, chestZ + 0.42]
      addHandle(b, h, X, 0.12)
      b.add('frame', geo.tube([sx * 0.12, cTop - 0.08, chestZ + 0.3], [sx * 0.16, h[1], h[2]], 0.03, 0.03, X))
    }
    // pivot tower (user's right)
    b.add('frame', geo.beam([-0.3, 0.06, 0.0], [-0.3, P[1] + 0.05, 0.0], 0.085, X))
    b.add('steel', geo.disc([-0.27, P[1], P[2]], X, 0.055, 0.04, 28))
    root.add(b.build(mats, 'lying-curl'))
    const setLift = stackTower(root, [-0.62, 0, -0.25], 1.45)
    const lever = new THREE.Group()
    lever.position.set(...P)
    const lb = new PartBuilder()
    const rc0 = sub(this.rollerCentre(0), P)
    lb.add('frame', geo.tube([-0.27, 0, 0], [-0.27, rc0[1], rc0[2]], 0.06, 0.045, X))
    lb.add('frame', geo.tube([-0.27, rc0[1], rc0[2]], [-0.2, rc0[1], rc0[2]], 0.05, 0.05, Y))
    lb.add('steel', geo.rod([-0.21, rc0[1], rc0[2]], [0.21, rc0[1], rc0[2]], 0.012))
    lb.add('foam', geo.roller([-0.205, rc0[1], rc0[2]], [-0.015, rc0[1], rc0[2]], this.rollerRadius))
    lb.add('foam', geo.roller([0.015, rc0[1], rc0[2]], [0.205, rc0[1], rc0[2]], this.rollerRadius))
    lever.add(lb.build(mats, 'lever'))
    root.add(lever)
    return (s: LeverState) => {
      // rotating (0,0,−1) about +X by a gives (0, sin a, −cos a)
      lever.rotation.x = s.lever * DEG
      setLift((s.lever / 115) * 0.36)
    }
  }
}

/* ───────────────────────── 45° leg press ───────────────────────── */

export interface LegPressState {
  /** Sled travel 0 (bottom stops, deep knee bend) … 1 (top, knees soft). */
  travel: number
}

export interface LegPressConfig extends Placement {
  /** Rail angle from the floor. Default 45. */
  railAngle?: number
  /** Pelvis recline from vertical (backrest). Default 52. */
  recline?: number
}

/**
 * 45° plate-loaded leg press. The user sits facing +Z, the sled runs up the
 * rail toward +Z. Use `footPlate(travel)` / `plant(travel, x)` for the feet.
 */
export class LegPress extends Assembly<LegPressState> {
  readonly kind = 'leg-press'
  readonly initial: LegPressState = { travel: 1 }
  readonly occluder = true
  readonly railAngle: number
  readonly recline: number
  readonly hipLocal: V3
  readonly rail: V3
  readonly plateNormal: V3
  readonly plateUp: V3
  readonly range = 0.36
  private plate0: V3
  private fig: SolvedPose
  private back: BackPlane
  private seatN: V3
  constructor(cfg: LegPressConfig = {}) {
    super(cfg)
    this.railAngle = cfg.railAngle ?? 45
    this.recline = cfg.recline ?? 52
    const a = this.railAngle * DEG
    this.rail = [0, Math.sin(a), Math.cos(a)]
    this.plateNormal = scale(this.rail, -1)
    this.plateUp = [0, Math.cos(a), -Math.sin(a)]
    this.hipLocal = [0, 0.56, 0]
    this.fig = seatedFigure(this.hipLocal, this.recline)
    this.back = backPlane(this.fig)
    this.seatN = normalize([0, Math.cos(18 * DEG), -Math.sin(18 * DEG)])
    // feet slightly above the hip line on the plate
    this.plate0 = addScaled(addScaled(this.hipLocal, this.rail, 0.5 + ANKLE_HEIGHT), this.plateUp, 0.06)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  private plateCentre(travel: number): V3 {
    return addScaled(this.plate0, this.rail, clamp(travel, -0.05, 1.05) * this.range)
  }
  /** World centre of the foot plate surface (with normal) at a travel. */
  footPlate(travel: number): Anchor {
    return { p: this.w(this.plateCentre(travel)), normal: this.wd(this.plateNormal), axis: this.wd(this.plateUp) }
  }
  /** World plant point for a foot at lateral offset x (+ = left), `up` metres up the plate. */
  plant(travel: number, x: number, up = 0): V3 {
    return this.w(addScaled(add(this.plateCentre(travel), [x, 0, 0]), this.plateUp, up))
  }
  protected localAnchors(s: LegPressState): Record<string, Anchor> {
    const c = this.plateCentre(s.travel)
    const sit = landmark(this.fig, 'sitBones')
    return {
      hip: { p: this.hipLocal },
      seat: { p: sit, normal: this.seatN },
      backrest: { p: this.back.p, normal: this.back.n },
      footPlate: { p: c, normal: this.plateNormal, axis: this.plateUp },
      plantL: { p: add(c, [0.15, 0, 0]), normal: this.plateNormal, axis: this.plateUp },
      plantR: { p: add(c, [-0.15, 0, 0]), normal: this.plateNormal, axis: this.plateUp },
      handleL: { p: this.handle('l'), axis: this.handleAxis },
      handleR: { p: this.handle('r'), axis: this.handleAxis },
    }
  }
  /** Side handle beside the hip, reachable with relaxed arms. */
  private handle(side: 'l' | 'r'): V3 {
    return toWorld(this.fig.frames.pelvis, [side === 'l' ? 0.27 : -0.27, 0.05, 0.06])
  }
  /** Handle axis: across the palm of a forearm reaching down to it (solved once). */
  private get handleAxis(): V3 {
    if (this._axis) return this._axis
    const fwd = this.fig.frames.pelvis.z
    const s = solvePose({
      root: { pos: this.hipLocal, pitch: -this.recline },
      arms: { l: { grip: this.handle('l'), thumb: fwd, pole: [0.6, 0, -1], poleSpace: 'body' } },
    })
    const D = normalize(sub(s.joints.lWrist, s.joints.lElbow))
    this._axis = normalize(sub(fwd, scale(D, dot(fwd, D))))
    return this._axis
  }
  private _axis?: V3
  protected localBounds(): Bounds {
    return { min: [-0.55, 0, -1.0], max: [0.55, 1.75, 1.5] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const sit = landmark(this.fig, 'sitBones')
    // seat pad (tilted) + backrest
    b.add('upholstery', geo.pad(addScaled(sit, this.seatN, 0.003), this.seatN, normalize(cross(X, this.seatN)), 0.38, 0.42, 0.08))
    const bc = addScaled(this.back.p, this.back.up, 0.12)
    b.add('upholstery', geo.pad(bc, this.back.n, this.back.up, 0.72, 0.44, 0.08))
    b.add('frame', geo.pad(addScaled(bc, this.back.n, -0.085), this.back.n, this.back.up, 0.66, 0.3, 0.02))
    // base frame
    const railStart: V3 = [0, 0.18, 0.0]
    const railEnd = addScaled(railStart, this.rail, 1.75)
    for (const sx of [-1, 1]) {
      b.add('frame', geo.tube([sx * 0.42, 0.045, -0.9], [sx * 0.42, 0.045, railEnd[2] + 0.1], 0.08, 0.07, X))
      b.add('steel', geo.rod(add(railStart, [sx * 0.32, 0, 0]), add(railEnd, [sx * 0.32, 0, 0]), 0.022))
      b.add('frame', geo.beam([sx * 0.42, 0.06, railEnd[2]], [sx * 0.42, railEnd[1], railEnd[2]], 0.08, X))
      b.add('frame', geo.tube(add(railEnd, [sx * 0.42, 0, 0]), add(railEnd, [sx * 0.32, 0, 0]), 0.06, 0.06, Y))
      b.add('frame', geo.beam([sx * 0.42, 0.06, 0.25], add(railStart, [sx * 0.42, 0, 0.25]), 0.07, X))
      // safety stops
      b.add('frameLight', geo.box(add(addScaled(railStart, this.rail, 0.62), [sx * 0.32, -0.04, 0]), [0.05, 0.05, 0.08], 0.008))
    }
    b.add('frame', geo.tube([-0.45, 0.035, -0.9], [0.45, 0.035, -0.9], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.45, 0.035, railEnd[2] + 0.08], [0.45, 0.035, railEnd[2] + 0.08], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.07, -0.25], addScaled(bc, this.back.n, -0.1), 0.08, X))
    b.add('frame', geo.beam([0, 0.07, sit[2]], addScaled(sit, this.seatN, -0.1), 0.08, X))
    for (const sx of [-1, 1]) {
      const h = this.handle(sx > 0 ? 'l' : 'r')
      const ax = this.handleAxis
      addHandle(b, h, ax, 0.13)
      b.add('frame', geo.tube(addScaled(h, ax, -0.065), [sx * 0.3, 0.1, h[2] - 0.1], 0.035, 0.035, X))
    }
    root.add(b.build(mats, 'leg-press'))
    // sled
    const sled = new THREE.Group()
    const sb = new PartBuilder()
    const c0 = this.plateCentre(0)
    sb.add('frameLight', geo.pad(c0, this.plateNormal, this.plateUp, 0.62, 0.74, 0.025))
    sb.add('rubber', geo.pad(addScaled(c0, this.plateNormal, 0.003), this.plateNormal, this.plateUp, 0.56, 0.68, 0.004))
    const back0 = addScaled(c0, this.rail, 0.06)
    sb.add('frame', geo.pad(back0, this.plateNormal, this.plateUp, 0.66, 0.78, 0.07))
    // the plates are a part of their own (their rubber is not the platform's grip the feet rest
    // on: a pose still outlines them on their own)
    const pb = new PartBuilder()
    for (const sx of [-1, 1]) {
      // sled bearings on the rails
      const onRail = addScaled(add(c0, [sx * 0.32, 0, 0]), this.plateUp, -0.28)
      sb.add('frameLight', geo.box(addScaled(onRail, this.rail, 0.05), [0.08, 0.1, 0.14], 0.01))
      // plate horns with plates
      const horn = addScaled(addScaled(add(c0, [sx * 0.36, 0, 0]), this.plateUp, -0.05), this.rail, 0.12)
      pb.add('steel', geo.rod(horn, add(horn, [sx * 0.24, 0, 0]), 0.025))
      for (let i = 0; i < 2; i++) {
        const pc = add(horn, [sx * (0.03 + i * 0.04), 0, 0])
        pb.add('rubber', geo.disc(pc, X, 0.225, 0.036, 48))
        pb.add('rimBlue', geo.ring(add(pc, [sx * 0.016, 0, 0]), X, 0.205, 0.003, 48))
      }
    }
    sled.add(sb.build(mats, 'sled'), pb.build(mats, 'sled-plates'))
    root.add(sled)
    return (s: LegPressState) => {
      const d = scale(this.rail, clamp(s.travel, -0.05, 1.05) * this.range)
      sled.position.set(d[0], d[1], d[2])
    }
  }
}

/* ───────────────────────── Pec deck ───────────────────────── */

export interface PecDeckState {
  /** 0 = handles out to the sides (stretch), 90 = in front of each shoulder, ≈ 105 = handles together. */
  angle: number
}

export interface PecDeckConfig extends Placement {
  seatHeight?: number
  /** Shoulder-to-handle radius (m). Default 0.6. */
  radius?: number
}

/**
 * Pec deck (rear-pivot fly machine) with vertical handles. Each arm rotates
 * about a vertical axis through the fitted shoulder joint. The user sits
 * facing +Z with the back on the pad.
 */
export class PecDeck extends Assembly<PecDeckState> {
  readonly kind = 'pec-deck'
  readonly initial: PecDeckState = { angle: 20 }
  readonly seatHeight: number
  readonly radius: number
  readonly hipLocal: V3
  readonly shoulderLocal: { l: V3; r: V3 }
  private fig: SolvedPose
  private back: BackPlane
  constructor(cfg: PecDeckConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.48
    this.radius = cfg.radius ?? 0.6
    this.hipLocal = [0, this.seatHeight + sitOffset(6), 0]
    this.fig = seatedFigure(this.hipLocal, 6)
    this.back = backPlane(this.fig)
    this.shoulderLocal = { l: this.fig.joints.lShoulder, r: this.fig.joints.rShoulder }
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  private handleLocal(side: 'l' | 'r', angle: number): V3 {
    const sx = side === 'l' ? 1 : -1
    const s = this.shoulderLocal[side]
    const a = angle * DEG
    return [s[0] + sx * this.radius * Math.cos(a), s[1] - 0.03, s[2] + this.radius * Math.sin(a) - 0.04]
  }
  /** World handle centres (thumbs point up along +Y). */
  handlePositions(angle: number): { l: V3; r: V3 } {
    return { l: this.w(this.handleLocal('l', angle)), r: this.w(this.handleLocal('r', angle)) }
  }
  protected localAnchors(s: PecDeckState): Record<string, Anchor> {
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      handleL: { p: this.handleLocal('l', s.angle), axis: Y },
      handleR: { p: this.handleLocal('r', s.angle), axis: Y },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.95, 0, -0.7], max: [0.95, 2.1, 0.7] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const seatTop: V3 = [0, this.seatHeight, 0.05]
    const bc = addSeatAndBack(b, seatTop, this.back, { seatDepth: 0.4, backLen: 0.7 })
    b.add('frame', geo.beam([0, 0.07, 0.05], [0, this.seatHeight - 0.09, 0.05], 0.08, X))
    const colZ = bc[2] - 0.2
    b.add('frame', geo.beam([0, 0.05, colZ], [0, 2.05, colZ], 0.1, X))
    b.add('frame', geo.tube([0, 0.045, colZ - 0.4], [0, 0.045, 0.45], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.35, 0.035, 0.42], [0.35, 0.035, 0.42], 0.07, 0.07, Z))
    b.add('frame', geo.beam(addScaled(bc, this.back.n, -0.09), [0, bc[1], colZ], 0.06, X))
    // top beam carrying the two pivots
    const topY = 2.0
    const l = this.shoulderLocal.l
    b.add('frame', geo.tube([-l[0] - 0.08, topY, colZ], [l[0] + 0.08, topY, colZ], 0.09, 0.08, Z))
    for (const sx of [-1, 1]) {
      b.add('frame', geo.tube([sx * l[0], topY, colZ], [sx * l[0], topY, l[2]], 0.08, 0.07, X))
      b.add('steel', geo.disc([sx * l[0], topY - 0.06, l[2]], Y, 0.05, 0.05, 24))
    }
    root.add(b.build(mats, 'pec-deck'))
    const setLift = stackTower(root, [0, 0, colZ - 0.3], 1.85)
    // arms: vertical post at the pivot → horizontal arm → handle post
    const arms = (['l', 'r'] as const).map((side) => {
      const g = new THREE.Group()
      const s = this.shoulderLocal[side]
      g.position.set(s[0], 0, s[2] - 0.04)
      const ab = new PartBuilder()
      const sx = side === 'l' ? 1 : -1
      const R = this.radius
      ab.add('frame', geo.tube([0, topY - 0.08, 0.04], [0, topY - 0.2, 0.04], 0.05, 0.05, X))
      ab.add('frame', geo.tube([0, topY - 0.2, 0.04], [sx * R, topY - 0.2, 0], 0.05, 0.05, Y))
      ab.add('frame', geo.tube([sx * R, topY - 0.2, 0], [sx * R, s[1] + 0.07, 0], 0.045, 0.045, X))
      ab.add('rubber', geo.rod([sx * R, s[1] - 0.03 - 0.085, 0], [sx * R, s[1] - 0.03 + 0.085, 0], 0.019))
      ab.add('frameLight', geo.disc([sx * R, s[1] - 0.03 - 0.09, 0], Y, 0.024, 0.01))
      g.add(ab.build(mats, `arm-${side}`))
      root.add(g)
      return { g, sx }
    })
    return (st: PecDeckState) => {
      const a = st.angle * DEG
      // handle at (sx·R·cos a, ·, R·sin a): rotate the arm group about Y
      for (const { g, sx } of arms) g.rotation.y = sx > 0 ? -a : a
      setLift((st.angle / 100) * 0.35)
    }
  }
}

/* ───────────────────────── Hip abduction / adduction ───────────────────────── */

export interface HipMachineState {
  /** Hip abduction per side in degrees (0 = knees together/forward, ≈ 40 = wide). */
  spread: number
}

export interface HipMachineConfig extends Placement {
  mode?: 'abduction' | 'adduction'
  seatHeight?: number
}

/**
 * Seated hip abduction / adduction machine. Thighs horizontal, knees bent 90°
 * with the feet on footrests that swing with the leg arms about vertical axes
 * through the hip joints. Pads press on the outer (abduction) or inner
 * (adduction) side of the knees.
 */
export class HipMachine extends Assembly<HipMachineState> {
  readonly kind = 'hip-machine'
  readonly initial: HipMachineState = { spread: 0 }
  readonly mode: 'abduction' | 'adduction'
  readonly seatHeight: number
  readonly hipLocal: V3
  private fig: SolvedPose
  private back: BackPlane
  constructor(cfg: HipMachineConfig = {}) {
    super(cfg)
    this.mode = cfg.mode ?? 'abduction'
    this.seatHeight = cfg.seatHeight ?? 0.48
    this.hipLocal = [0, this.seatHeight + sitOffset(12), 0]
    this.fig = seatedFigure(this.hipLocal, 12)
    this.back = backPlane(this.fig)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  private hipJoint(side: 'l' | 'r'): V3 {
    return side === 'l' ? this.fig.joints.lHip : this.fig.joints.rHip
  }
  /** Local knee joint position for a spread angle. */
  kneeLocal(side: 'l' | 'r', spread: number): V3 {
    const sx = side === 'l' ? 1 : -1
    const a = spread * DEG
    const h = this.hipJoint(side)
    return [h[0] + sx * THIGH * Math.sin(a), h[1], h[2] + THIGH * Math.cos(a)]
  }
  /** World knee joint position (put the leg IK there). */
  knee(side: 'l' | 'r', spread: number): V3 {
    return this.w(this.kneeLocal(side, spread))
  }
  /** World footrest plant point under the ankle (shin vertical). */
  plant(side: 'l' | 'r', spread: number): V3 {
    return this.w(add(this.kneeLocal(side, spread), [0, -SHANK - ANKLE_HEIGHT, 0]))
  }
  /** World toe direction on the footrest. */
  toe(side: 'l' | 'r', spread: number): V3 {
    const sx = side === 'l' ? 1 : -1
    const a = spread * DEG
    return this.wd([sx * Math.sin(a), 0, Math.cos(a)])
  }
  private padContact(side: 'l' | 'r', spread: number): { p: V3; n: V3 } {
    const sx = side === 'l' ? 1 : -1
    const a = spread * DEG
    const lateral: V3 = [sx * Math.cos(a), 0, -Math.sin(a)]
    const dir = this.mode === 'abduction' ? 1 : -1
    const k = addScaled(this.kneeLocal(side, spread), [sx * -Math.sin(a), 0, -Math.cos(a)], 0.06)
    return { p: addScaled(k, lateral, dir * 0.058), n: scale(lateral, -dir) }
  }
  protected localAnchors(s: HipMachineState): Record<string, Anchor> {
    const pl = this.padContact('l', s.spread)
    const pr = this.padContact('r', s.spread)
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      kneePadL: { p: pl.p, normal: pl.n },
      kneePadR: { p: pr.p, normal: pr.n },
      handleL: { p: [0.27, this.seatHeight + 0.05, -0.02], axis: HANDLE_AXIS },
      handleR: { p: [-0.27, this.seatHeight + 0.05, -0.02], axis: HANDLE_AXIS },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.75, 0, -0.75], max: [0.75, 1.5, 0.7] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const bc = addSeatAndBack(b, [0, this.seatHeight, 0.06], this.back, { seatDepth: 0.4, backLen: 0.6, width: 0.4 })
    b.add('frame', geo.beam([0, 0.07, 0.06], [0, this.seatHeight - 0.09, 0.06], 0.08, X))
    b.add('frame', geo.tube([0, 0.045, -0.7], [0, 0.045, 0.6], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.4, 0.035, -0.68], [0.4, 0.035, -0.68], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.07, -0.6], addScaled(bc, this.back.n, -0.09), 0.07, X))
    for (const sx of [-1, 1]) {
      const h: V3 = [sx * 0.27, this.seatHeight + 0.05, -0.02]
      addHandle(b, h, HANDLE_AXIS, 0.13)
      b.add('frame', geo.tube(addScaled(h, HANDLE_AXIS, -0.07), [sx * 0.2, this.seatHeight - 0.1, -0.12], 0.035, 0.035, X))
    }
    root.add(b.build(mats, 'hip-machine'))
    const setLift = stackTower(root, [0, 0, -0.95], 1.4)
    const arms = (['l', 'r'] as const).map((side) => {
      const sx = side === 'l' ? 1 : -1
      const h = this.hipJoint(side)
      const g = new THREE.Group()
      g.position.set(h[0], 0, h[2])
      const ab = new PartBuilder()
      const knee0 = sub(this.kneeLocal(side, 0), [h[0], 0, h[2]])
      const pad0 = sub(this.padContact(side, 0).p, [h[0], 0, h[2]])
      const n0 = this.padContact(side, 0).n
      // pivot post under the hip, arm to the knee, pad + footrest
      ab.add('frame', geo.beam([0, 0.07, 0], [0, this.seatHeight - 0.12, 0], 0.06, X))
      ab.add('frame', geo.tube([0, 0.2, 0], [knee0[0], 0.2, knee0[2]], 0.05, 0.05, Y))
      ab.add('frame', geo.beam([knee0[0], 0.2, knee0[2]], [knee0[0], knee0[1] + 0.08, knee0[2] - 0.08], 0.045, X))
      ab.add('upholstery', geo.pad(addScaled(pad0, n0, 0.0), n0, Y, 0.22, 0.14, 0.06))
      ab.add('frameLight', geo.pad([knee0[0], 0.1, knee0[2] + 0.06], Y, Z, 0.28, 0.13, 0.02))
      ab.add('frame', geo.tube([knee0[0], 0.2, knee0[2]], [knee0[0], 0.1, knee0[2] + 0.06], 0.04, 0.04, X))
      g.add(ab.build(mats, `arm-${side}`))
      root.add(g)
      return { g, sx }
    })
    return (s: HipMachineState) => {
      for (const { g, sx } of arms) g.rotation.y = sx * s.spread * DEG
      setLift((this.mode === 'abduction' ? s.spread / 45 : 1 - s.spread / 45) * 0.32)
    }
  }
}

/* ───────────────────────── Ab crunch machine ───────────────────────── */

export interface AbCrunchState {
  /** Total spine flexion in degrees (0 upright … ≈ 45 crunched). */
  flex: number
}

/**
 * Seated ab crunch machine: feet hooked under rollers, hands on handles beside
 * the head that travel with the upper torso. `handles(flex)` gives the grips
 * for a figure seated at `hip` with `spine: { flex }`.
 */
export class AbCrunch extends Assembly<AbCrunchState> {
  readonly kind = 'ab-crunch'
  readonly initial: AbCrunchState = { flex: 0 }
  readonly seatHeight: number
  readonly hipLocal: V3
  private fig0: SolvedPose
  private back: BackPlane
  constructor(cfg: Placement & { seatHeight?: number } = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.48
    this.hipLocal = [0, this.seatHeight + sitOffset(0), 0]
    this.fig0 = seatedFigure(this.hipLocal, 0)
    this.back = backPlane(this.fig0)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  private thorax(flex: number): Frame {
    return solvePose({ root: { pos: this.hipLocal }, spine: { flex } }).frames.thorax
  }
  private handleLocal(side: 'l' | 'r', flex: number): V3 {
    const sx = side === 'l' ? 1 : -1
    return toWorld(this.thorax(flex), [sx * 0.2, 0.55, 0.2])
  }
  /** World grip points for a flexion (thumbs point back along the thorax). */
  handles(flex: number): { l: Anchor; r: Anchor } {
    const t = this.thorax(flex)
    const axis = this.wd(scale(t.z, -1))
    return { l: { p: this.w(this.handleLocal('l', flex)), axis }, r: { p: this.w(this.handleLocal('r', flex)), axis } }
  }
  protected localAnchors(s: AbCrunchState): Record<string, Anchor> {
    const t = this.thorax(s.flex)
    const axis = scale(t.z, -1)
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig0, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      handleL: { p: this.handleLocal('l', s.flex), axis },
      handleR: { p: this.handleLocal('r', s.flex), axis },
      footRollerL: { p: [0.1, 0.17, 0.52], normal: [0, -1, 0] },
      footRollerR: { p: [-0.1, 0.17, 0.52], normal: [0, -1, 0] },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.55, 0, -0.65], max: [0.55, 1.75, 0.7] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const bc = addSeatAndBack(b, [0, this.seatHeight, 0.05], this.back, { seatDepth: 0.4, backLen: 0.55 })
    b.add('frame', geo.beam([0, 0.07, 0.05], [0, this.seatHeight - 0.09, 0.05], 0.08, X))
    b.add('frame', geo.tube([0, 0.045, -0.6], [0, 0.045, 0.62], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.35, 0.035, -0.58], [0.35, 0.035, -0.58], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.07, -0.5], addScaled(bc, this.back.n, -0.09), 0.07, X))
    // foot rollers
    b.add('frame', geo.beam([0, 0.07, 0.6], [0, 0.26, 0.6], 0.06, X))
    b.add('steel', geo.rod([-0.2, 0.22, 0.6], [0.2, 0.22, 0.6], 0.012))
    b.add('foam', geo.roller([-0.19, 0.22, 0.6], [-0.01, 0.22, 0.6], 0.045))
    b.add('foam', geo.roller([0.01, 0.22, 0.6], [0.19, 0.22, 0.6], 0.045))
    // pivot tower (right side)
    const pv: V3 = [-0.33, this.hipLocal[1] + 0.12, -0.05]
    b.add('frame', geo.beam([-0.33, 0.06, -0.05], pv, 0.08, X))
    b.add('steel', geo.disc(pv, X, 0.05, 0.05, 24))
    root.add(b.build(mats, 'ab-crunch'))
    const setLift = stackTower(root, [-0.6, 0, -0.35], 1.5)
    // handle arms: stretched tubes from the pivot to each handle
    const hb = new PartBuilder()
    hb.add('rubber', geo.rod([0, -0.07, 0], [0, 0.07, 0], 0.018))
    const mkHandle = () => {
      const g = hb.build(mats, 'handle')
      root.add(g)
      return g
    }
    const hL = mkHandle()
    const hR = mkHandle()
    const UNIT = UNIT_GEOMETRIES.cylinder
    const armR = new THREE.Mesh(UNIT, mats.frame)
    const bridge = new THREE.Mesh(UNIT, mats.frame)
    root.add(armR, bridge)
    const q = new THREE.Quaternion()
    return (s: AbCrunchState) => {
      const l = this.handleLocal('l', s.flex)
      const r = this.handleLocal('r', s.flex)
      const axis = scale(this.thorax(s.flex).z, -1)
      for (const [g, p] of [
        [hL, l],
        [hR, r],
      ] as const) {
        g.position.set(...p)
        q.setFromUnitVectors(new THREE.Vector3(0, 1, 0), new THREE.Vector3(...axis))
        g.quaternion.copy(q)
      }
      const behindR = addScaled(r, axis, 0.09)
      const behindL = addScaled(l, axis, 0.09)
      stretchBetween(armR, pv, add(behindR, [-0.05, 0, 0]), 0.022)
      stretchBetween(bridge, add(behindR, [-0.05, 0, 0]), behindL, 0.016)
      setLift((s.flex / 45) * 0.33)
    }
  }
}
