/**
 * Lat pulldown station, FITTED to the mannequin like the machines in
 * `machines.ts`: the model solves the figure seated upright with the feet flat
 * on the floor and derives the seat, the thigh (knee) rollers, the foot
 * plants and the bar from its landmarks.
 *
 * LOCAL frame: the user sits at the origin facing +Z (the column and weight
 * stack are in front at +Z). A top arm reaches back from the column over the
 * user's head and carries the high pulley; a long lat bar hangs from the
 * cable. State: the bar centre (world) and the bar axis (toward the user's
 * left). The cable is a straight segment from the pulley rim to the bar's
 * swivel, so it can never detach.
 */
import * as THREE from 'three'
import { type V3, addScaled, clamp, cross, dist, normalize, rejectFrom, scale, sub } from '../rig/math'
import { SIT_DEPTH, TOE_FRONT } from '../rig/proportions'
import { type PoseSpec, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, UNIT_GEOMETRIES, createMaterials, geo, stretchBetween, worldDirToLocal, worldToLocal } from './kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

export interface LatPulldownState {
  /** Bar centre, world. */
  center?: V3
  /** Bar axis toward the user's left, world. Default +X of the machine. */
  axis?: V3
}

export interface LatPulldownConfig extends Placement {
  /** Seat surface height. Default 0.46. */
  seatHeight?: number
  /** Height of the pulley wheel centre. Default 2.22. */
  pulleyHeight?: number
  /** Pulley position along +Z relative to the hip centre (in front of the face). Default 0.16. */
  pulleyForward?: number
  /** Grip half-width on the bar (hand centre). Default 0.34 (~1.6× shoulder width). */
  gripHalfWidth?: number
  /** Lateral foot plant (half distance between the feet). Default 0.17. */
  footHalfWidth?: number
}

const PULLEY_R = 0.045
const ROLLER_R = 0.05
/** Bar half-length (bar is ~1.2 m) and the drop of its angled ends. */
const BAR_HALF = 0.6
const BAR_BEND = 0.47
/** Swivel: cable connection above the bar centre. */
const SWIVEL = 0.075

export class LatPulldown extends Assembly<LatPulldownState> {
  readonly kind = 'lat-pulldown'
  readonly initial: LatPulldownState = {}
  readonly seatHeight: number
  readonly pulleyHeight: number
  readonly gripHalfWidth: number
  readonly hipLocal: V3
  readonly pulleyLocal: V3
  private fig: SolvedPose
  private plant: { l: V3; r: V3 }
  private toe: { l: V3; r: V3 }
  private thighTop: { l: V3; r: V3 }
  private thighN: { l: V3; r: V3 }
  readonly columnZ: number

  constructor(cfg: LatPulldownConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.46
    this.pulleyHeight = cfg.pulleyHeight ?? 2.22
    this.gripHalfWidth = cfg.gripHalfWidth ?? 0.34
    this.hipLocal = [0, this.seatHeight + SIT_DEPTH, 0]
    this.pulleyLocal = [0, this.pulleyHeight, cfg.pulleyForward ?? 0.16]
    const fw = cfg.footHalfWidth ?? 0.17
    // feet flat, shins about vertical, toes slightly out → knees ≈ 90°, thighs about horizontal
    this.plant = { l: [fw, 0, 0.44], r: [-fw, 0, 0.44] }
    this.toe = { l: normalize([0.18, 0, 1]), r: normalize([-0.18, 0, 1]) }
    this.fig = solvePose({
      root: { pos: this.hipLocal },
      legs: { l: { plant: this.plant.l, toe: this.toe.l }, r: { plant: this.plant.r, toe: this.toe.r } },
    })
    this.thighTop = { l: landmark(this.fig, 'lThighFront'), r: landmark(this.fig, 'rThighFront') }
    this.thighN = { l: this.fig.frames.lThigh.z, r: this.fig.frames.rThigh.z }
    this.columnZ = Math.max(this.plant.l[2] + TOE_FRONT + 0.3, 0.95)
  }

  /** World hip-centre position for the fitted figure. */
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** The fitted lower body in WORLD space (feet flat, thighs under the rollers): use it as the clip's `legs`. */
  get legs(): NonNullable<PoseSpec['legs']> {
    return {
      l: { plant: this.w(this.plant.l), toe: this.wd(this.toe.l) },
      r: { plant: this.w(this.plant.r), toe: this.wd(this.toe.r) },
    }
  }
  /** World pulley wheel centre. */
  get pulley(): V3 {
    return this.w(this.pulleyLocal)
  }

  private localState(s: LatPulldownState): { c: V3; a: V3 } {
    const c = s.center ? worldToLocal(this, s.center) : [0, 1.7, this.pulleyLocal[2]]
    const a = normalize(s.axis ? worldDirToLocal(this, s.axis) : X)
    return { c: c as V3, a }
  }
  /** Cable connection point (top of the swivel), local. */
  private connect(c: V3, a: V3): V3 {
    return addScaled(c, normalize(rejectFrom(sub(this.pulleyLocal, c), a)), SWIVEL)
  }

  protected localAnchors(s: LatPulldownState): Record<string, Anchor> {
    const { c, a } = this.localState(s)
    const hw = this.gripHalfWidth
    const pad = (side: 'l' | 'r'): Anchor => ({ p: this.thighTop[side], normal: scale(this.thighN[side], -1) })
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      thighPadL: pad('l'),
      thighPadR: pad('r'),
      plantL: { p: this.plant.l, axis: this.toe.l },
      plantR: { p: this.plant.r, axis: this.toe.r },
      gripL: { p: addScaled(c, a, hw), axis: a },
      gripR: { p: addScaled(c, a, -hw), axis: a },
      center: { p: c, axis: a },
      connect: { p: this.connect(c, a) },
      pulley: { p: this.pulleyLocal },
    }
  }

  check(s: LatPulldownState): string[] {
    const { c, a } = this.localState(s)
    return dist(this.connect(c, a), this.pulleyLocal) < PULLEY_R + 0.06 ? ['bar pulled into the pulley'] : []
  }

  protected localBounds(): Bounds {
    return { min: [-0.65, 0, -0.55], max: [0.65, 2.45, this.columnZ + 0.25] }
  }

  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const sh = this.seatHeight
    const cz = this.columnZ
    const P = this.pulleyLocal
    const topY = Math.max(P[1] + 0.13, 2.3)

    // ── base: centre rail from behind the seat to the column + cross feet
    b.add('frame', geo.tube([0, 0.045, -0.45], [0, 0.045, cz + 0.2], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.34, 0.035, -0.42], [0.34, 0.035, -0.42], 0.07, 0.07, Z))
    for (const sx of [-1, 1]) b.add('rubber', geo.box([sx * 0.33, 0.006, -0.42], [0.08, 0.012, 0.08], 0.004))

    // ── seat (sit bones sit on it) on a post
    const seatTop: V3 = [0, sh, -0.02]
    b.add('upholstery', geo.pad(seatTop, Y, Z, 0.4, 0.38, 0.08))
    b.add('frame', geo.pad(addScaled(seatTop, Y, -0.085), Y, Z, 0.34, 0.24, 0.016))
    b.add('frame', geo.beam([0, 0.08, -0.02], [0, sh - 0.09, -0.02], 0.08, X))

    // ── thigh rollers: one across each thigh, on a post that rises between the knees
    const tl = this.thighTop.l
    const tr = this.thighTop.r
    const rc = (t: V3, n: V3): V3 => addScaled(t, n, -(ROLLER_R + 0.002)) // roller centre above the contact (n points down)
    const nL = scale(this.thighN.l, -1)
    const nR = scale(this.thighN.r, -1)
    const cL = rc(tl, nL)
    const cR = rc(tr, nR)
    const rollerZ = (cL[2] + cR[2]) / 2
    const rollerY = (cL[1] + cR[1]) / 2
    b.add('foam', geo.roller([cL[0] + 0.1, cL[1], cL[2]], [0.035, cL[1], cL[2]], ROLLER_R))
    b.add('foam', geo.roller([-0.035, cR[1], cR[2]], [cR[0] - 0.1, cR[1], cR[2]], ROLLER_R))
    b.add('steel', geo.rod([-0.04, rollerY, rollerZ], [0.04, rollerY, rollerZ], 0.013))
    b.add('frame', geo.beam([0, 0.08, rollerZ + 0.02], [0, rollerY - 0.025, rollerZ + 0.02], 0.055, X))
    b.add('frameLight', geo.box([0, rollerY - 0.06, rollerZ + 0.02], [0.07, 0.05, 0.07], 0.008))
    for (let i = 0; i < 5; i++) b.add('rubber', geo.disc([0, 0.25 + i * 0.05, rollerZ + 0.048], Z, 0.007, 0.002, 10))

    // ── tower: column uprights, top beam reaching back over the head to the pulley
    const tower = new PartBuilder()
    for (const sx of [-1, 1]) {
      tower.add('frame', geo.beam([sx * 0.22, 0.05, cz], [sx * 0.22, topY, cz], 0.075, X))
      tower.add('frameLight', geo.box([sx * 0.22, 1.05, cz], [0.012, 1.8, 0.26], 0.004))
      tower.add('steel', geo.rod([sx * 0.1, 0.07, cz], [sx * 0.1, 1.95, cz], 0.011, 12))
    }
    tower.add('frame', geo.tube([-0.36, 0.035, cz], [0.36, 0.035, cz], 0.07, 0.34, Z))
    tower.add('frame', geo.tube([-0.3, topY, cz], [0.3, topY, cz], 0.09, 0.1, Z))
    tower.add('frame', geo.tube([0, topY, cz + 0.05], [0, topY, P[2] - 0.08], 0.1, 0.08, X))
    // pulley housing under the end of the top arm, and a guide pulley above the stack
    tower.add('frameLight', geo.box([0, (topY + P[1]) / 2 + 0.01, P[2]], [0.07, topY - P[1] + 0.04, 0.12], 0.008))
    tower.add('steel', geo.disc(P, X, PULLEY_R, 0.022, 32))
    tower.add('frame', geo.ring(P, X, PULLEY_R - 0.002, 0.004, 32))
    tower.add('steel', geo.disc([0, topY - 0.09, cz], X, PULLEY_R, 0.022, 32))
    tower.add('frameLight', geo.box([0, topY - 0.06, cz], [0.07, 0.12, 0.12], 0.008))
    // static cable along the top arm
    tower.add('cable', geo.rod([0, P[1] + PULLEY_R, P[2]], [0, topY - 0.09 + PULLEY_R, cz], 0.0032, 8))
    // static lower stack
    for (let i = 0; i < 9; i++) tower.add('stack', geo.box([0, 0.09 + i * 0.042, cz], [0.3, 0.038, 0.13], 0.006))
    // The tower (column, top arm, stack) is ONE occluder with its OWN materials, so
    // fading it in front views leaves the seat, rollers and bar opaque.
    const towerMats = createMaterials()
    const towerG = tower.build(towerMats, 'pulldown-tower')
    towerG.userData.occluder = true
    root.add(towerG)
    root.add(b.build(mats, 'pulldown'))

    // moving stack top + its cable to the guide pulley
    const sb = new PartBuilder()
    for (let i = 9; i < 14; i++) sb.add('stack', geo.box([0, 0.09 + i * 0.042, cz], [0.3, 0.038, 0.13], 0.006))
    sb.add('frameLight', geo.box([0, 0.09 + 14 * 0.042, cz], [0.31, 0.02, 0.14], 0.005))
    const stack = sb.build(towerMats, 'pulldown-stack')
    towerG.add(stack)
    const stackTopY = 0.09 + 14 * 0.042 + 0.01
    const stackCable = new THREE.Mesh(UNIT_GEOMETRIES.cylinder, towerMats.cable)
    towerG.add(stackCable)

    // bar (moves): chrome shaft with angled ends, rubber grips, swivel + cable
    const bar = new THREE.Group()
    const bb = new PartBuilder()
    const hw = this.gripHalfWidth
    const drop = Math.tan(20 * (Math.PI / 180)) * (BAR_HALF - BAR_BEND)
    bb.add('chrome', geo.rod([-BAR_BEND, 0, 0], [BAR_BEND, 0, 0], 0.0135))
    for (const sx of [-1, 1]) {
      bb.add('chrome', geo.rod([sx * BAR_BEND, 0, 0], [sx * BAR_HALF, -drop, 0], 0.0135))
      bb.add('chrome', geo.disc([sx * BAR_BEND, 0, 0], X, 0.0145, 0.012, 16))
      bb.add('rubber', geo.rod([sx * (hw - 0.09), 0, 0], [sx * Math.min(hw + 0.09, BAR_BEND - 0.01), 0, 0], 0.0165))
      bb.add('rubber', geo.disc([sx * BAR_HALF, -drop, 0], normalize([sx, -drop / (BAR_HALF - BAR_BEND), 0]), 0.017, 0.012, 16))
    }
    bb.add('steel', geo.box([0, 0.022, 0], [0.05, 0.035, 0.035], 0.006))
    bb.add('steel', geo.rod([0, 0.035, 0], [0, SWIVEL - 0.012, 0], 0.008, 10))
    bb.add('steel', geo.ring([0, SWIVEL, 0], Z, 0.012, 0.0035, 16))
    bar.add(bb.build(mats, 'lat-bar'))
    root.add(bar)
    const cable = new THREE.Mesh(UNIT_GEOMETRIES.cylinder, mats.cable)
    root.add(cable)

    const restLen = 0.32
    return (s: LatPulldownState) => {
      const { c, a } = this.localState(s)
      const con = this.connect(c, a)
      // bar frame: x = axis, y = toward the cable (⟂ axis)
      const yb = normalize(sub(con, c))
      const zb = normalize(cross(a, yb))
      const m = new THREE.Matrix4().set(a[0], yb[0], zb[0], c[0], a[1], yb[1], zb[1], c[1], a[2], yb[2], zb[2], c[2], 0, 0, 0, 1)
      bar.matrixAutoUpdate = false
      bar.matrix.copy(m)
      const exit = addScaled(P, normalize(sub(con, P)), PULLEY_R)
      stretchBetween(cable, exit, con, 0.0032)
      const lift = clamp((dist(P, con) - restLen) * 1.0, 0, 0.7)
      stack.position.y = lift
      stretchBetween(stackCable, [0, stackTopY + lift, cz], [0, topY - 0.09, cz], 0.0032)
    }
  }
}
