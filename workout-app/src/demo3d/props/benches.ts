/**
 * Benches and bodyweight stations: adjustable bench, bench uprights (J-hooks),
 * pull-up bar, dip station, floor mat, preacher bench, 45° back extension.
 */
import * as THREE from 'three'
import { type V3, DEG, add, addScaled, rotateAxis, scale, sub } from '../rig/math'
import { ANKLE_HEIGHT, ARM_PROFILE, SHANK, THIGH, sampleLimb } from '../rig/proportions'
import { solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, addPlate, geo, plateSpec } from './kit'

type Static = Record<string, never>
const STATIC: Static = {}
const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

/** Small rubber foot cap at the end of a floor member. */
function foot(b: PartBuilder, p: V3) {
  b.add('rubber', geo.box([p[0], 0.012, p[2]], [0.07, 0.024, 0.06], 0.006))
}

/* ───────────────────────── Adjustable bench ───────────────────────── */

export interface BenchConfig extends Placement {
  /** Back-pad angle in degrees: 0 flat, + incline (head end up), − decline (head end down). */
  angle?: number
  /** Seat tilt (front edge up), degrees. Default 0 (flat) or 8 for inclines. */
  seatAngle?: number
  /**
   * Decline by raising the FOOT end (+Z) of a flat bench on stacked 20 kg
   * plates (1–6). Overrides `angle`.
   */
  raisePlates?: number
}

/**
 * Flat / adjustable bench. Local frame: the junction between seat and back
 * pad (the "hinge") is at (0, 0.43, 0); the back pad extends toward −Z (head
 * end), the seat toward +Z (foot end). Pad width 0.27 m.
 */
export class Bench extends Assembly<Static> {
  readonly kind = 'bench'
  readonly initial = STATIC
  static readonly PAD_TOP = 0.43
  static readonly PAD_WIDTH = 0.27
  static readonly PAD_THICK = 0.065
  readonly angle: number
  readonly seatAngle: number
  readonly backLength = 0.84
  readonly seatLength = 0.33
  readonly gap = 0.012
  readonly raisePlates: number
  /** Decline tilt from raising the foot end (radians, + = foot end up). */
  readonly tilt: number
  private static readonly REAR_Z = -0.62
  private static readonly FRONT_Z = 0.4

  constructor(cfg: BenchConfig = {}) {
    super(cfg)
    this.raisePlates = Math.max(0, Math.min(6, Math.round(cfg.raisePlates ?? 0)))
    this.angle = this.raisePlates ? 0 : (cfg.angle ?? 0)
    this.seatAngle = cfg.seatAngle ?? (this.angle > 5 ? 8 : 0)
    const raise = this.raisePlates * (plateSpec(20).t + 0.002)
    this.tilt = Math.asin(raise / (Bench.FRONT_Z - Bench.REAR_Z))
  }

  /** Bench-local (untilted) → assembly-local. */
  private T(p: V3): V3 {
    if (!this.tilt) return p
    const o: V3 = [0, 0, Bench.REAR_Z]
    return add(o, rotateAxis(sub(p, o), X, -this.tilt))
  }
  private TD(d: V3): V3 {
    return this.tilt ? rotateAxis(d, X, -this.tilt) : d
  }
  private get dBack(): V3 {
    const a = this.angle * DEG
    return [0, Math.sin(a), -Math.cos(a)]
  }
  private get nBack(): V3 {
    const a = this.angle * DEG
    return [0, Math.cos(a), Math.sin(a)]
  }
  private get dSeat(): V3 {
    const a = this.seatAngle * DEG
    return [0, Math.sin(a), Math.cos(a)]
  }
  private get nSeat(): V3 {
    const a = this.seatAngle * DEG
    return [0, Math.cos(a), -Math.sin(a)]
  }
  private hingeLocal(): V3 {
    return [0, Bench.PAD_TOP, 0]
  }

  /**
   * World point on the TOP surface centre line at distance `s` (m) from the
   * hinge: s > 0 along the back pad toward the head end, s < 0 along the seat.
   */
  padPoint(s: number, x = 0): V3 {
    const h = this.hingeLocal()
    const p = s >= 0 ? addScaled(h, this.dBack, s) : addScaled(h, this.dSeat, -s)
    return this.w(this.T([x, p[1], p[2]]))
  }
  /** World normal of the back pad (s ≥ 0) or seat (s < 0). */
  padNormal(s = 1): V3 {
    return this.wd(this.TD(s >= 0 ? this.nBack : this.nSeat))
  }
  /** World unit direction along the back pad toward the head end. */
  get headward(): V3 {
    return this.wd(this.TD(this.dBack))
  }

  protected localAnchors(): Record<string, Anchor> {
    const h = this.hingeLocal()
    const back = addScaled(h, this.dBack, 0.45)
    const seat = addScaled(h, this.dSeat, this.seatLength / 2)
    return {
      hinge: { p: this.T(h), normal: this.TD(this.nBack) },
      backPad: { p: this.T(back), normal: this.TD(this.nBack), axis: this.TD(this.dBack) },
      seatPad: { p: this.T(seat), normal: this.TD(this.nSeat), axis: this.TD(this.dSeat) },
      headEnd: { p: this.T(addScaled(h, this.dBack, this.backLength)), normal: this.TD(this.nBack) },
      footEnd: { p: this.T(addScaled(h, this.dSeat, this.seatLength)), normal: this.TD(this.nSeat) },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.3, 0, -0.95], max: [0.3, 0.75 + Math.max(0, Math.sin(this.angle * DEG)) * 0.85, 0.55] }
  }

  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const T = (p: V3) => this.T(p)
    const R = Bench.REAR_Z
    const F = Bench.FRONT_Z
    const top = Bench.PAD_TOP
    const th = Bench.PAD_THICK
    // floor frame
    b.add('frame', geo.tube(T([0, 0.075, R + 0.03]), T([0, 0.075, F - 0.03]), 0.08, 0.06, X))
    b.add('frame', geo.tube(T([-0.25, 0.035, R]), T([0.25, 0.035, R]), 0.07, 0.07, Z))
    b.add('frame', geo.tube(T([-0.23, 0.035, F]), T([0.23, 0.035, F]), 0.07, 0.07, Z))
    for (const sx of [-1, 1]) {
      foot(b, T([sx * 0.235, 0, F]))
      // transport wheels at the rear
      b.add('rubber', geo.disc(T([sx * 0.275, 0.04, R]), X, 0.04, 0.03, 24))
    }
    // front post + seat sub-frame
    b.add('frame', geo.beam(T([0, 0.08, 0.17]), T([0, top - th - 0.012, 0.17]), 0.065, X))
    // seat
    const h: V3 = [0, top, 0]
    const seatC = addScaled(h, this.dSeat, this.gap + this.seatLength / 2)
    b.add('upholstery', geo.pad(T(seatC), this.TD(this.nSeat), this.TD(this.dSeat), this.seatLength, Bench.PAD_WIDTH, th))
    b.add('frame', geo.pad(T(addScaled(seatC, this.nSeat, -th)), this.TD(this.nSeat), this.TD(this.dSeat), this.seatLength - 0.04, 0.16, 0.014))
    // back pad
    const backC = addScaled(h, this.dBack, this.gap + this.backLength / 2)
    b.add('upholstery', geo.pad(T(backC), this.TD(this.nBack), this.TD(this.dBack), this.backLength, Bench.PAD_WIDTH, th))
    const backUnder = addScaled(backC, this.nBack, -th)
    b.add('frame', geo.pad(T(backUnder), this.TD(this.nBack), this.TD(this.dBack), this.backLength - 0.06, 0.16, 0.014))
    // hinge bracket
    b.add('frameLight', geo.box(T([0, top - th - 0.03, 0]), [0.12, 0.05, 0.08], 0.01))
    b.add('frame', geo.beam(T([0, 0.09, 0.0]), T([0, top - th - 0.03, 0.0]), 0.06, X))
    // back support
    if (Math.abs(this.angle) < 1) {
      b.add('frame', geo.beam(T([0, 0.08, -0.42]), T([0, top - th - 0.014, -0.42]), 0.065, X))
    } else {
      const under = addScaled(addScaled(h, this.dBack, 0.5), this.nBack, -th - 0.012)
      const baseZ = this.angle > 0 ? -0.5 : -0.3
      b.add('frame', geo.beam(T([0, 0.1, baseZ]), T(under), 0.055, X))
      // ladder adjuster
      for (let i = 0; i < 6; i++) b.add('frameLight', geo.box(T([0, 0.115, -0.15 - i * 0.065]), [0.09, 0.022, 0.025], 0.004))
      if (this.angle < 0) {
        // leg hold-down rollers for an adjustable decline
        b.add('frame', geo.beam(T([0, 0.07, F - 0.02]), T([0, 0.6, F + 0.1]), 0.06, X))
        for (const yy of [0.62, 0.48]) b.add('foam', geo.roller(T([-0.19, yy, F + 0.1 - (0.62 - yy) * 0.2]), T([0.19, yy, F + 0.1 - (0.62 - yy) * 0.2]), 0.055))
      }
    }
    root.add(b.build(mats, 'bench'))
    // plates under the foot end (not tilted: they sit on the floor)
    if (this.raisePlates) {
      const pb = new PartBuilder()
      const ps = plateSpec(20)
      const zf = this.T([0, 0, F])[2]
      for (let i = 0; i < this.raisePlates; i++) addPlate(pb, [0, ps.t / 2 + i * (ps.t + 0.002), zf], Y, 20)
      root.add(pb.build(mats, 'bench-plates'))
    }
    return () => {}
  }
}

/* ───────────────────────── Bench uprights / J-hooks ───────────────────────── */

export interface RackConfig extends Placement {
  /** Height of the bar centre when racked, metres. Default 1.05. */
  hookHeight?: number
  /** Half distance between the uprights. Default 0.56 (inside the 0.655 m collars). */
  halfWidth?: number
}

/** Pair of bench uprights with J-hooks facing +Z (toward the lifter). */
export class BenchRack extends Assembly<Static> {
  readonly kind = 'bench-rack'
  readonly initial = STATIC
  readonly hookHeight: number
  readonly halfWidth: number
  constructor(cfg: RackConfig = {}) {
    super(cfg)
    this.hookHeight = cfg.hookHeight ?? 1.05
    this.halfWidth = cfg.halfWidth ?? 0.56
  }
  protected localAnchors(): Record<string, Anchor> {
    return { barRest: { p: [0, this.hookHeight, 0.06], axis: X } }
  }
  protected localBounds(): Bounds {
    return { min: [-this.halfWidth - 0.1, 0, -0.35], max: [this.halfWidth + 0.1, this.hookHeight + 0.3, 0.3] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const hw = this.halfWidth
    const H = this.hookHeight + 0.26
    for (const sx of [-1, 1]) {
      const x = sx * hw
      b.add('frame', geo.beam([x, 0.04, 0], [x, H, 0], 0.07, X))
      b.add('frame', geo.tube([x, 0.035, -0.32], [x, 0.035, 0.28], 0.07, 0.07, X))
      foot(b, [x, 0, -0.3])
      foot(b, [x, 0, 0.26])
      // adjustment holes
      for (let i = 0; i < 9; i++) b.add('rubber', geo.box([x, 0.65 + i * 0.065, 0.0355], [0.022, 0.03, 0.002], 0.001))
      // J-hook
      const y = this.hookHeight - 0.025
      b.add('frameLight', geo.box([x, y, 0.065], [0.06, 0.03, 0.08], 0.006))
      b.add('frameLight', geo.box([x, y + 0.035, 0.105], [0.06, 0.07, 0.018], 0.006))
      b.add('rubber', geo.box([x, y + 0.018, 0.06], [0.062, 0.006, 0.07], 0.002))
    }
    b.add('frame', geo.tube([-hw, 0.1, -0.12], [hw, 0.1, -0.12], 0.06, 0.06, Z))
    b.add('frame', geo.tube([-hw, H - 0.02, 0], [hw, H - 0.02, 0], 0.06, 0.06, Z))
    root.add(b.build(mats, 'bench-rack'))
    return () => {}
  }
}

/* ───────────────────────── Floor mat ───────────────────────── */

export class FloorMat extends Assembly<Static> {
  readonly kind = 'floor-mat'
  readonly initial = STATIC
  readonly length: number
  readonly width: number
  static readonly THICK = 0.012
  constructor(cfg: Placement & { length?: number; width?: number } = {}) {
    super(cfg)
    this.length = cfg.length ?? 1.8
    this.width = cfg.width ?? 0.62
  }
  protected localAnchors(): Record<string, Anchor> {
    return { top: { p: [0, FloorMat.THICK, 0], normal: Y } }
  }
  protected localBounds(): Bounds {
    return { min: [-this.width / 2, 0, -this.length / 2], max: [this.width / 2, FloorMat.THICK, this.length / 2] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    b.add('mat', geo.box([0, FloorMat.THICK / 2, 0], [this.width, FloorMat.THICK, this.length], 0.005))
    root.add(b.build(mats, 'mat'))
    return () => {}
  }
}

/* ───────────────────────── Plate stack (a step for the feet) ───────────────────────── */

/**
 * Plates stacked flat on the floor: a step for the feet (the improvised decline bench puts each foot on
 * a stack about as high as the one under the bench's foot end). Origin at the floor under the stack's
 * centre; `top` is the centre of the top plate's face.
 */
export class PlateStack extends Assembly<Static> {
  readonly kind = 'plate-stack'
  readonly initial = STATIC
  readonly plates: number
  readonly kg: number
  /** Height of the top face above the floor (m). */
  readonly height: number
  constructor(cfg: Placement & { plates?: number; kg?: number } = {}) {
    super(cfg)
    this.plates = Math.max(1, Math.round(cfg.plates ?? 6))
    this.kg = cfg.kg ?? 20
    // the same spacing as `Bench` raisePlates: 2 mm between plates
    this.height = this.plates * plateSpec(this.kg).t + (this.plates - 1) * 0.002
  }
  protected localAnchors(): Record<string, Anchor> {
    return { top: { p: [0, this.height, 0], normal: Y } }
  }
  protected localBounds(): Bounds {
    const r = plateSpec(this.kg).r
    return { min: [-r, 0, -r], max: [r, this.height, r] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const pb = new PartBuilder()
    const ps = plateSpec(this.kg)
    for (let i = 0; i < this.plates; i++) addPlate(pb, [0, ps.t / 2 + i * (ps.t + 0.002), 0], Y, this.kg)
    root.add(pb.build(mats, 'plate-stack'))
    return () => {}
  }
}

/* ───────────────────────── Pull-up bar ───────────────────────── */

export interface PullUpConfig extends Placement {
  height?: number
  /** Grip centre distance from the middle. Default 0.4. */
  gripHalfWidth?: number
}

/** Free-standing pull-up station; the bar runs along X at `height`. */
export class PullUpBar extends Assembly<Static> {
  readonly kind = 'pull-up-bar'
  readonly initial = STATIC
  readonly height: number
  readonly gripHalfWidth: number
  static readonly BAR_RADIUS = 0.016
  constructor(cfg: PullUpConfig = {}) {
    super(cfg)
    this.height = cfg.height ?? 2.25
    this.gripHalfWidth = cfg.gripHalfWidth ?? 0.4
  }
  /** World grip point at lateral offset x (+ = the user's left). */
  gripAt(x: number): V3 {
    return this.w([x, this.height, 0])
  }
  protected localAnchors(): Record<string, Anchor> {
    return {
      gripL: { p: [this.gripHalfWidth, this.height, 0], axis: X },
      gripR: { p: [-this.gripHalfWidth, this.height, 0], axis: X },
      bar: { p: [0, this.height, 0], axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.85, 0, -0.6], max: [0.85, this.height + 0.1, 0.6] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const H = this.height
    for (const sx of [-1, 1]) {
      const x = sx * 0.78
      b.add('frame', geo.beam([x, 0.04, -0.02], [x, H + 0.06, -0.02], 0.075, X))
      b.add('frame', geo.tube([x, 0.035, -0.6], [x, 0.035, 0.55], 0.075, 0.07, X))
      foot(b, [x, 0, -0.57])
      foot(b, [x, 0, 0.52])
      b.add('frame', geo.beam([x, 0.05, -0.45], [x, 0.8, -0.04], 0.05, X))
      b.add('frameLight', geo.box([sx * 0.735, H, -0.0], [0.05, 0.08, 0.08], 0.008))
    }
    b.add('frame', geo.tube([-0.78, H + 0.08, -0.02], [0.78, H + 0.08, -0.02], 0.06, 0.06, Z))
    b.add('chrome', geo.rod([-0.74, H, 0], [0.74, H, 0], PullUpBar.BAR_RADIUS, 20))
    root.add(b.build(mats, 'pull-up'))
    return () => {}
  }
}

/* ───────────────────────── Dip station ───────────────────────── */

export interface DipConfig extends Placement {
  handleHeight?: number
  halfWidth?: number
}

/** Parallel dip bars running along Z (the user faces +Z between them). */
export class DipStation extends Assembly<Static> {
  readonly kind = 'dip-station'
  readonly initial = STATIC
  readonly handleHeight: number
  readonly halfWidth: number
  constructor(cfg: DipConfig = {}) {
    super(cfg)
    this.handleHeight = cfg.handleHeight ?? 1.25
    this.halfWidth = cfg.halfWidth ?? 0.27
  }
  protected localAnchors(): Record<string, Anchor> {
    const h = this.handleHeight
    return {
      handleL: { p: [this.halfWidth, h, 0.05], axis: Z },
      handleR: { p: [-this.halfWidth, h, 0.05], axis: Z },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-this.halfWidth - 0.12, 0, -0.45], max: [this.halfWidth + 0.12, this.handleHeight + 0.1, 0.5] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const h = this.handleHeight
    for (const sx of [-1, 1]) {
      const x = sx * this.halfWidth
      b.add('chrome', geo.rod([x, h, -0.22], [x, h, 0.36], 0.019, 20))
      b.add('rubber', geo.rod([x, h, 0.0], [x, h, 0.3], 0.021, 20))
      b.add('frame', geo.beam([x + sx * 0.05, 0.04, -0.3], [x + sx * 0.05, h - 0.01, -0.3], 0.07, X))
      b.add('frame', geo.tube([x + sx * 0.05, h - 0.01, -0.3], [x, h - 0.01, -0.2], 0.05, 0.05, Y))
      b.add('frame', geo.beam([x + sx * 0.05, 0.04, 0.38], [x + sx * 0.05, h - 0.01, 0.38], 0.06, X))
      b.add('frame', geo.tube([x + sx * 0.05, h - 0.01, 0.38], [x, h - 0.01, 0.36], 0.05, 0.05, Y))
      b.add('frame', geo.tube([x + sx * 0.05, 0.035, -0.45], [x + sx * 0.05, 0.035, 0.48], 0.07, 0.07, X))
      foot(b, [x + sx * 0.05, 0, -0.42])
      foot(b, [x + sx * 0.05, 0, 0.45])
    }
    b.add('frame', geo.tube([-this.halfWidth - 0.05, 0.6, -0.3], [this.halfWidth + 0.05, 0.6, -0.3], 0.06, 0.06, Z))
    root.add(b.build(mats, 'dip'))
    return () => {}
  }
}

/* ───────────────────────── Preacher bench ───────────────────────── */

export interface PreacherConfig extends Placement {
  seatHeight?: number
  /** Pad slope from vertical, degrees (upper arms lie along it). Default 45. */
  padAngle?: number
}

/**
 * Preacher curl bench. The model is fitted to the default mannequin sitting
 * upright on the seat: `hip` is where the pelvis goes, and the arm pad plane
 * passes under the backs of upper arms laid along the pad.
 */
export class PreacherBench extends Assembly<Static> {
  readonly kind = 'preacher-bench'
  readonly initial = STATIC
  readonly seatHeight: number
  readonly padAngle: number
  /** Local hip-centre position of the fitted figure. */
  readonly hipLocal: V3
  /** Local shoulder positions (l, r) of the fitted figure. */
  readonly shoulderLocal: { l: V3; r: V3 }
  /** Upper-arm direction along the pad (local). */
  readonly armDir: V3
  readonly padNormal: V3
  private padTopEdge: V3
  constructor(cfg: PreacherConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.58
    this.padAngle = cfg.padAngle ?? 45
    this.hipLocal = [0, this.seatHeight + 0.092, 0]
    const fig = solvePose({ root: { pos: this.hipLocal, pitch: 6 } })
    this.shoulderLocal = { l: fig.joints.lShoulder, r: fig.joints.rShoulder }
    const a = this.padAngle * DEG
    this.armDir = [0, -Math.cos(a), Math.sin(a)]
    this.padNormal = [0, Math.sin(a), Math.cos(a)]
    const st = sampleLimb(ARM_PROFILE, 0.16)
    const s = scale(add(this.shoulderLocal.l, this.shoulderLocal.r), 0.5)
    // the pad surface passes under the triceps of arms laid along armDir
    this.padTopEdge = addScaled(addScaled(s, this.armDir, 0.07), this.padNormal, -st.rap)
  }
  /** Point on the pad surface at distance d (m) down the slope from the top edge, lateral offset x. */
  padPoint(d: number, x = 0): V3 {
    return this.w(add(addScaled(this.padTopEdge, this.armDir, d), [x, 0, 0]))
  }
  protected localAnchors(): Record<string, Anchor> {
    return {
      hip: { p: this.hipLocal },
      seat: { p: [0, this.seatHeight, -0.03], normal: Y },
      armPad: { p: addScaled(this.padTopEdge, this.armDir, 0.16), normal: this.padNormal, axis: this.armDir },
      padTop: { p: this.padTopEdge, normal: this.padNormal },
      barRest: { p: addScaled(addScaled(this.padTopEdge, this.armDir, 0.36), this.padNormal, 0.05), axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.4, 0, -0.35], max: [0.4, this.padTopEdge[1] + 0.1, 0.75] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const len = 0.34
    const c = addScaled(this.padTopEdge, this.armDir, len / 2)
    b.add('upholstery', geo.pad(c, this.padNormal, this.armDir, len, 0.46, 0.07))
    b.add('frame', geo.pad(addScaled(c, this.padNormal, -0.07), this.padNormal, this.armDir, len - 0.04, 0.3, 0.014))
    // pad post
    const under = addScaled(c, this.padNormal, -0.09)
    b.add('frame', geo.beam([0, 0.07, under[2] + 0.05], under, 0.07, X))
    // seat
    const sh = this.seatHeight
    b.add('upholstery', geo.pad([0, sh, -0.03], Y, Z, 0.36, 0.34, 0.07))
    b.add('frame', geo.beam([0, 0.07, -0.05], [0, sh - 0.075, -0.05], 0.07, X))
    // base
    b.add('frame', geo.tube([0, 0.04, -0.35], [0, 0.04, under[2] + 0.2], 0.08, 0.06, X))
    b.add('frame', geo.tube([-0.3, 0.035, -0.33], [0.3, 0.035, -0.33], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.3, 0.035, under[2] + 0.2], [0.3, 0.035, under[2] + 0.2], 0.07, 0.07, Z))
    for (const sx of [-1, 1]) {
      foot(b, [sx * 0.28, 0, -0.33])
      foot(b, [sx * 0.28, 0, under[2] + 0.2])
      // bar catch
      const rest = addScaled(addScaled(this.padTopEdge, this.armDir, 0.36), this.padNormal, 0.05)
      b.add('frameLight', geo.tube([sx * 0.33, rest[1] - 0.12, rest[2] - 0.04], [sx * 0.33, rest[1] - 0.02, rest[2]], 0.04, 0.04, X))
      b.add('frameLight', geo.box([sx * 0.33, rest[1] - 0.03, rest[2] + 0.02], [0.045, 0.02, 0.06], 0.005))
    }
    root.add(b.build(mats, 'preacher'))
    return () => {}
  }
}

/* ───────────────────────── 45° back extension ───────────────────────── */

export interface HyperConfig extends Placement {
  /** Body-line angle from the floor at the top position, degrees. Default 45. */
  angle?: number
  /** Height of the hip joint above the floor at the top position. Default 0.98. */
  hipHeight?: number
}

/**
 * 45° hyperextension (back-extension) bench. The fitted figure stands on the
 * foot plate with the ankles under the rollers and the hip crease on the pad;
 * at the top the body is a straight line rising toward +Z at `angle`.
 */
export class Hyperextension extends Assembly<Static> {
  readonly kind = 'hyperextension'
  readonly initial = STATIC
  readonly angle: number
  /** Local hip-centre position of the fitted figure. */
  readonly hipLocal: V3
  /** Unit body line (feet → head) and belly direction at the top position (local). */
  readonly bodyUp: V3
  readonly bodyForward: V3
  private padPoint: V3
  private plantL: V3
  private plantR: V3
  constructor(cfg: HyperConfig = {}) {
    super(cfg)
    this.angle = cfg.angle ?? 45
    const a = this.angle * DEG
    this.bodyUp = [0, Math.sin(a), Math.cos(a)]
    this.bodyForward = [0, -Math.cos(a), Math.sin(a)]
    this.hipLocal = [0, cfg.hipHeight ?? 0.98, 0.1]
    const fig = solvePose({ root: { pos: this.hipLocal, forward: this.bodyForward, up: this.bodyUp } })
    // the pad supports the upper thighs just below the hip crease
    this.padPoint = scale(add(landmark(fig, 'lUpperThigh'), landmark(fig, 'rUpperThigh')), 0.5)
    const legLen = THIGH + SHANK
    const ankle = (sx: number) => addScaled(add(this.hipLocal, [sx * 0.1, 0, 0]), this.bodyUp, -legLen + 0.004)
    this.plantL = addScaled(ankle(1), this.bodyUp, -ANKLE_HEIGHT)
    this.plantR = addScaled(ankle(-1), this.bodyUp, -ANKLE_HEIGHT)
  }
  /** World anchor of the top of the hip pad (where the hip crease sits). */
  get hipPadTop(): Anchor {
    return this.anchors(STATIC).hipPadTop
  }
  /** World hip-centre position of the fitted figure. */
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** Back of the lower leg in contact with the roller (local). */
  private rollerContact(plant: V3): V3 {
    return addScaled(addScaled(plant, this.bodyUp, ANKLE_HEIGHT + 0.1), this.bodyForward, -0.045)
  }
  protected localAnchors(): Record<string, Anchor> {
    const n = scale(this.bodyForward, -1)
    return {
      hip: { p: this.hipLocal, axis: this.bodyUp, normal: this.bodyForward },
      hipPad: { p: this.padPoint, normal: n },
      hipPadTop: { p: addScaled(this.padPoint, this.bodyUp, 0.13), normal: n },
      footPlate: { p: addScaled(scale(add(this.plantL, this.plantR), 0.5), this.bodyForward, 0.07), normal: this.bodyUp },
      plantL: { p: this.plantL, normal: this.bodyUp, axis: this.bodyForward },
      plantR: { p: this.plantR, normal: this.bodyUp, axis: this.bodyForward },
      ankleRollerL: { p: this.rollerContact(this.plantL), normal: this.bodyForward },
      ankleRollerR: { p: this.rollerContact(this.plantR), normal: this.bodyForward },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.4, 0, -0.85], max: [0.4, 1.15, 0.6] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const up = this.bodyUp
    const fw = this.bodyForward
    const n = scale(fw, -1)
    // hip pads (two, angled to the body line)
    const padC = addScaled(this.padPoint, up, 0.05)
    for (const sx of [-1, 1]) b.add('upholstery', geo.pad(add(padC, [sx * 0.105, 0, 0]), n, up, 0.3, 0.19, 0.075))
    b.add('frame', geo.pad(addScaled(padC, n, -0.08), n, up, 0.26, 0.36, 0.016))
    // foot plate
    const mid = scale(add(this.plantL, this.plantR), 0.5)
    const plateC = addScaled(mid, fw, 0.07)
    b.add('frameLight', geo.pad(plateC, up, fw, 0.34, 0.42, 0.02))
    b.add('rubber', geo.pad(addScaled(plateC, up, 0.002), up, fw, 0.3, 0.38, 0.004))
    // ankle rollers
    for (const plant of [this.plantL, this.plantR]) {
      const c = addScaled(this.rollerContact(plant), fw, -0.045)
      b.add('foam', geo.roller(add(c, [-0.09, 0, 0]), add(c, [0.09, 0, 0]), 0.045))
    }
    const rc = addScaled(addScaled(mid, up, ANKLE_HEIGHT + 0.1), fw, -0.09)
    b.add('frame', geo.beam(rc, addScaled(rc, up, -0.18), 0.045, X))
    // main spine of the frame (parallel to the body line, under it)
    const spineTop = addScaled(padC, n, -0.1)
    const spineBot = addScaled(plateC, n, 0.0)
    b.add('frame', geo.tube(addScaled(spineBot, fw, 0.06), spineTop, 0.08, 0.07, X))
    b.add('frame', geo.beam(spineTop, [0, 0.06, spineTop[2] + 0.1], 0.07, X))
    b.add('frame', geo.beam(addScaled(spineBot, fw, 0.06), [0, 0.06, spineBot[2] + 0.06], 0.07, X))
    // base
    b.add('frame', geo.tube([0, 0.04, spineBot[2] - 0.15], [0, 0.04, spineTop[2] + 0.35], 0.08, 0.06, X))
    for (const z of [spineBot[2] - 0.12, spineTop[2] + 0.32]) {
      b.add('frame', geo.tube([-0.32, 0.035, z], [0.32, 0.035, z], 0.07, 0.07, Z))
      foot(b, [-0.3, 0, z])
      foot(b, [0.3, 0, z])
    }
    // side handles
    for (const sx of [-1, 1]) {
      const hc = addScaled(addScaled(padC, n, -0.05), up, -0.12)
      b.add('frameLight', geo.rod(add(hc, [sx * 0.2, 0, 0]), add(hc, [sx * 0.3, -0.05, 0.05]), 0.016))
    }
    root.add(b.build(mats, 'hyper'))
    return () => {}
  }
}

