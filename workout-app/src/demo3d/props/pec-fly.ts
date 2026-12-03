/**
 * Pec-deck fly machine with the arm pivots COAXIAL with the shoulder joints.
 *
 * Unlike `PecDeck` (pivots 4 cm behind the fitted shoulders, handles at
 * shoulder height, fixed radius), this machine is fitted to the figure WITH
 * its scapula setting, puts each vertical pivot axis exactly through the
 * shoulder joint and sizes the arm radius so the hands reach the handles with
 * a fixed elbow bend. The hands then travel a horizontal circle about the
 * shoulder at mid-chest height and the elbow angle stays constant over the
 * whole rep, as on a correctly adjusted machine. The backrest is tall enough
 * to support the head. The backrest and the column behind it are one occluder
 * (own materials): from behind they would hide the whole figure, so they fade.
 *
 * `angle`: 0 = handles out to the sides (stretch), 90 = straight ahead of
 * each shoulder, ≈ 105 = handles together in front of the sternum.
 */
import * as THREE from 'three'
import { type V3, DEG, addScaled, normalize } from '../rig/math'
import { type ScapulaSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, createMaterials, geo } from './kit'
import { type BackPlane, addSeatAndBack, backPlane, seatedFigure, sitOffset, stackTower } from './fitted-kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

export interface PecFlyState {
  /** 0 = open (hands out to the sides), 90 = ahead of the shoulders, ≈ 105 = handles together. */
  angle: number
}

export interface PecFlyConfig extends Placement {
  /** Seat surface height. Default 0.48. */
  seatHeight?: number
  /** Backrest recline from vertical, degrees. Default 6. */
  recline?: number
  /** Scapula setting the user holds for the whole set (moves the shoulder joints, hence the pivots). */
  scapula?: ScapulaSpec
  /** Handle centre below the shoulder joint (m). Default 0.11 (mid-chest). */
  handleDrop?: number
  /** Fixed elbow flexion the arm radius is sized for (deg). Default 18. */
  elbowFlex?: number
}

export class PecFly extends Assembly<PecFlyState> {
  readonly kind = 'pec-fly'
  readonly initial: PecFlyState = { angle: 20 }
  readonly occluder = false
  readonly seatHeight: number
  readonly recline: number
  readonly scapula: ScapulaSpec
  readonly handleDrop: number
  /** Horizontal distance from each pivot (shoulder) axis to the handle centre. */
  readonly radius: number
  readonly hipLocal: V3
  /** Shoulder joints of the fitted figure (with the scapula setting) = pivot axes. */
  readonly shoulderLocal: { l: V3; r: V3 }
  private back: BackPlane
  private fig: SolvedPose
  private topY = 2.02
  constructor(cfg: PecFlyConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.48
    this.recline = cfg.recline ?? 6
    this.scapula = cfg.scapula ?? { elevation: -0.2, protraction: -0.35 }
    this.handleDrop = cfg.handleDrop ?? 0.11
    this.hipLocal = [0, this.seatHeight + sitOffset(this.recline), 0]
    const sc = { l: this.scapula, r: this.scapula }
    const fig = seatedFigure(this.hipLocal, this.recline, { scapula: sc })
    this.fig = fig
    this.back = backPlane(fig)
    this.shoulderLocal = { l: fig.joints.lShoulder, r: fig.joints.rShoulder }
    // size the arm radius so a grip at the open position bends the elbow by `elbowFlex`
    const want = cfg.elbowFlex ?? 18
    const elbowAt = (R: number) => {
      const s = solvePose({
        root: { pos: this.hipLocal, pitch: -this.recline },
        scapula: sc,
        arms: { l: { grip: this.handleAt('l', 0, R), thumb: Y, pole: this.poleLocal('l', 0) } },
      })
      return s.angles.lElbow
    }
    let lo = 0.45
    let hi = 0.75
    for (let i = 0; i < 40; i++) {
      const m = (lo + hi) / 2
      if (elbowAt(m) > want) lo = m
      else hi = m
    }
    this.radius = (lo + hi) / 2
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  private handleAt(side: Side, angle: number, R: number): V3 {
    const sx = side === 'l' ? 1 : -1
    const s = this.shoulderLocal[side]
    const a = angle * DEG
    return [s[0] + sx * R * Math.cos(a), s[1] - this.handleDrop, s[2] + R * Math.sin(a)]
  }
  private handleLocal(side: Side, angle: number): V3 {
    return this.handleAt(side, angle, this.radius)
  }
  /** World handle centres (vertical handles: thumbs point up along +Y). */
  handlePositions(angle: number): { l: V3; r: V3 } {
    return { l: this.w(this.handleLocal('l', angle)), r: this.w(this.handleLocal('r', angle)) }
  }
  private poleLocal(side: Side, angle: number): V3 {
    const sx = side === 'l' ? 1 : -1
    const a = angle * DEG
    // the hand's closing direction of travel at this angle is (−sx·sin a, 0, cos a): the elbow trails it
    return normalize([sx * Math.sin(a), -0.75, -Math.cos(a)])
  }
  /**
   * World elbow-pole direction for a side at an angle: behind the arc the hand
   * travels on (the elbow trails the hand) and down, so the fixed elbow bend
   * stays in the same place relative to the swinging arm.
   */
  elbowPole(side: Side, angle: number): V3 {
    return this.wd(this.poleLocal(side, angle))
  }
  protected localAnchors(s: PecFlyState): Record<string, Anchor> {
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      handleL: { p: this.handleLocal('l', s.angle), axis: Y },
      handleR: { p: this.handleLocal('r', s.angle), axis: Y },
      pivotL: { p: [this.shoulderLocal.l[0], this.topY, this.shoulderLocal.l[2]], axis: Y },
      pivotR: { p: [this.shoulderLocal.r[0], this.topY, this.shoulderLocal.r[2]], axis: Y },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.95, 0, -0.75], max: [0.95, 2.15, 0.75] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    // backrest pad + its plate, the column and the brace between them: everything that
    // stands right behind the user (the seat, top beam and arms stay opaque)
    const back = new PartBuilder()
    const topY = this.topY
    const bc = addSeatAndBack(b, [0, this.seatHeight, 0.05], this.back, { seatDepth: 0.4, backLen: 0.86, backOffset: 0.15, backTo: back })
    b.add('frame', geo.beam([0, 0.07, 0.05], [0, this.seatHeight - 0.09, 0.05], 0.08, X))
    const colZ = bc[2] - 0.22
    back.add('frame', geo.beam([0, 0.05, colZ], [0, topY + 0.05, colZ], 0.1, X))
    b.add('frame', geo.tube([0, 0.045, colZ - 0.45], [0, 0.045, 0.45], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.35, 0.035, 0.42], [0.35, 0.035, 0.42], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.3, 0.035, colZ - 0.42], [0.3, 0.035, colZ - 0.42], 0.07, 0.07, Z))
    back.add('frame', geo.beam(addScaled(bc, this.back.n, -0.09), [0, bc[1], colZ], 0.06, X))
    // top beam carrying the two pivot housings right above the shoulders
    const l = this.shoulderLocal.l
    b.add('frame', geo.tube([-l[0] - 0.09, topY, colZ], [l[0] + 0.09, topY, colZ], 0.09, 0.08, Z))
    for (const sx of [-1, 1]) {
      b.add('frame', geo.tube([sx * l[0], topY, colZ], [sx * l[0], topY, l[2]], 0.08, 0.07, X))
      b.add('steel', geo.disc([sx * l[0], topY - 0.06, l[2]], Y, 0.05, 0.05, 24))
    }
    root.add(b.build(mats, 'pec-fly'))
    const backG = back.build(createMaterials(), 'pec-fly-back')
    backG.userData.occluder = true
    root.add(backG)
    const setLift = stackTower(root, mats, [0, 0, colZ - 0.32], 1.9, true)
    // swinging arms: short vertical post under the pivot → horizontal arm → handle post + vertical handle
    const arms = (['l', 'r'] as const).map((side) => {
      const g = new THREE.Group()
      const s = this.shoulderLocal[side]
      g.position.set(s[0], 0, s[2])
      const ab = new PartBuilder()
      const sx = side === 'l' ? 1 : -1
      const R = this.radius
      const hy = s[1] - this.handleDrop
      const armY = topY - 0.2
      ab.add('frame', geo.tube([0, topY - 0.08, 0], [0, armY - 0.03, 0], 0.05, 0.05, X))
      ab.add('frame', geo.tube([0, armY, 0], [sx * (R + 0.025), armY, 0], 0.05, 0.05, Y))
      ab.add('frame', geo.tube([sx * R, armY, 0], [sx * R, hy + 0.1, 0], 0.045, 0.045, X))
      ab.add('frameLight', geo.disc([sx * R, hy + 0.1, 0], Y, 0.026, 0.012))
      ab.add('rubber', geo.rod([sx * R, hy - 0.095, 0], [sx * R, hy + 0.095, 0], 0.019))
      ab.add('frameLight', geo.disc([sx * R, hy - 0.1, 0], Y, 0.026, 0.012))
      g.add(ab.build(mats, `arm-${side}`))
      root.add(g)
      return { g, sx }
    })
    return (st: PecFlyState) => {
      const a = st.angle * DEG
      // handle at (sx·R·cos a, ·, R·sin a): rotate each arm group about Y
      for (const { g, sx } of arms) g.rotation.y = sx > 0 ? -a : a
      setLift((st.angle / 105) * 0.35)
    }
  }
}
