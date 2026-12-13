/**
 * Seated ab crunch machine with a side lever, FITTED to the mannequin.
 *
 * Compared with `AbCrunch` (handles above the head, foot rollers far
 * forward), this machine is laid out like a typical selectorised crunch:
 *   - two handles in front of the shoulders at about shoulder height, held
 *     with the elbows bent ~90° and pointing forward and down; they ride with
 *     the upper torso (`handles(flex)` gives the grips for a figure seated at
 *     `hip` with `spine: { flex }`),
 *   - the lever pivot sits beside the lifter at navel height, roughly on the
 *     axis the ribcage curls around, with the arm reaching to the handle bar,
 *   - feet flat on the floor with the knees at ~90° and the lower shins
 *     resting against a pair of rollers (`footPlant`, `footToe`,
 *     `footRollerL/R` with the shin contact point).
 */
import * as THREE from 'three'
import { type Frame, type V3, add, addScaled, dot, normalize, rejectFrom, scale, sub, toWorld } from '../rig/math'
import { type Side, type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, UNIT_GEOMETRIES, geo, stretchBetween } from './kit'
import { type BackPlane, addSeatAndBack, backPlane, seatedFigure, sitOffset, stackTower } from './fitted-kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

export interface AbCrunchLeverState {
  /** Total spine flexion in degrees (0 upright … ≈ 45 crunched). */
  flex: number
}

export interface AbCrunchLeverConfig extends Placement {
  /** Seat surface height. Default 0.48. */
  seatHeight?: number
  /** Handle centre (left side) in the THORAX frame of the seated figure. Default [0.19, 0.3, 0.5]. */
  handle?: V3
  /** Knee flexion the foot rollers are fitted for (deg). Default 88. */
  kneeFlex?: number
  /** Feet lateral offset from the midline. Default 0.12. */
  footX?: number
}

export class AbCrunchLever extends Assembly<AbCrunchLeverState> {
  readonly kind = 'ab-crunch-lever'
  readonly initial: AbCrunchLeverState = { flex: 0 }
  readonly seatHeight: number
  readonly hipLocal: V3
  readonly footX: number
  readonly rollerRadius = 0.045
  /** Local roller axis centre (y, z) and the foot plant z. */
  readonly rollerLocal: V3
  readonly footZ: number
  /** Lever pivot beside the lifter (local). */
  readonly pivotLocal: V3
  private handleT: V3
  private axisT: V3
  private fig0: SolvedPose
  private back: BackPlane
  private shinContact: V3
  private shinNormal: V3
  constructor(cfg: AbCrunchLeverConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.48
    this.hipLocal = [0, this.seatHeight + sitOffset(0), 0]
    this.fig0 = seatedFigure(this.hipLocal, 0)
    this.back = backPlane(this.fig0)
    this.footX = cfg.footX ?? 0.12
    this.handleT = cfg.handle ?? [0.19, 0.3, 0.5]
    // handle axis (thorax frame): across the palm of a forearm reaching the handle, thumb up/back
    const T0 = this.fig0.frames.thorax
    const grip = toWorld(T0, this.handleT)
    const s = solvePose({
      root: { pos: this.hipLocal },
      arms: { l: { grip, thumb: T0.y, pole: [0.3, -0.8, 0.5], poleSpace: 'body' } },
    })
    const D = normalize(sub(s.joints.lWrist, s.joints.lElbow))
    const ax = normalize(rejectFrom(T0.y, D))
    this.axisT = [dot(ax, T0.x), dot(ax, T0.y), dot(ax, T0.z)]
    // feet: knees at `kneeFlex`, lower shins against the rollers
    const want = cfg.kneeFlex ?? 88
    const legsAt = (z: number) => solvePose({ root: { pos: this.hipLocal }, legs: { l: { plant: [this.footX, 0, z], toe: [0.12, 0, 1] } } })
    let lo = 0.2
    let hi = 0.7
    for (let i = 0; i < 40; i++) {
      const m = (lo + hi) / 2
      if (legsAt(m).angles.lKnee > want) lo = m
      else hi = m
    }
    this.footZ = (lo + hi) / 2
    const fl = legsAt(this.footZ)
    this.shinContact = landmark(fl, 'lShinFront')
    this.shinNormal = normalize(rejectFrom(fl.frames.lShank.z, X))
    this.rollerLocal = addScaled([0, this.shinContact[1], this.shinContact[2]], this.shinNormal, this.rollerRadius + 0.002)
    // pivot: beside the lifter at navel height, near the axis the ribcage curls around
    this.pivotLocal = [-0.34, this.hipLocal[1] + 0.17, -0.03]
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** World plant point under the ankle for a side. */
  footPlant(side: Side): V3 {
    return this.w([side === 'l' ? this.footX : -this.footX, 0, this.footZ])
  }
  /** World toe direction for a side (slight toe-out). */
  footToe(side: Side): V3 {
    return this.wd([side === 'l' ? 0.12 : -0.12, 0, 1])
  }
  private thorax(flex: number): Frame {
    return solvePose({ root: { pos: this.hipLocal }, spine: { flex } }).frames.thorax
  }
  private handleLocal(side: Side, t: Frame): { p: V3; axis: V3 } {
    const sx = side === 'l' ? 1 : -1
    const h = this.handleT
    const a = this.axisT
    return { p: toWorld(t, [sx * h[0], h[1], h[2]]), axis: normalize(add(add(scale(t.x, sx * a[0]), scale(t.y, a[1])), scale(t.z, a[2]))) }
  }
  /** World grip anchors for a spine flexion. */
  handles(flex: number): { l: Anchor; r: Anchor } {
    const t = this.thorax(flex)
    return { l: this.wa(this.handleLocal('l', t)), r: this.wa(this.handleLocal('r', t)) }
  }
  protected localAnchors(s: AbCrunchLeverState): Record<string, Anchor> {
    const t = this.thorax(s.flex)
    const l = this.handleLocal('l', t)
    const r = this.handleLocal('r', t)
    const n = scale(this.shinNormal, -1)
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig0, 'sitBones'), normal: Y },
      backrest: { p: this.back.p, normal: this.back.n },
      handleL: { p: l.p, axis: l.axis },
      handleR: { p: r.p, axis: r.axis },
      pivot: { p: this.pivotLocal, axis: X },
      footRollerL: { p: [this.footX, this.shinContact[1], this.shinContact[2]], normal: n },
      footRollerR: { p: [-this.footX, this.shinContact[1], this.shinContact[2]], normal: n },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.85, 0, -0.65], max: [0.5, 1.6, 0.95] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const bc = addSeatAndBack(b, [0, this.seatHeight, 0.05], this.back, { seatDepth: 0.4, backLen: 0.5 })
    b.add('frame', geo.beam([0, 0.07, 0.05], [0, this.seatHeight - 0.09, 0.05], 0.08, X))
    const R = this.rollerLocal
    b.add('frame', geo.tube([0, 0.045, -0.6], [0, 0.045, R[2] + 0.12], 0.1, 0.07, X))
    b.add('frame', geo.tube([-0.38, 0.035, -0.58], [0.38, 0.035, -0.58], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.32, 0.035, R[2] + 0.12], [0.32, 0.035, R[2] + 0.12], 0.07, 0.07, Z))
    b.add('frame', geo.beam([0, 0.07, -0.5], addScaled(bc, this.back.n, -0.09), 0.07, X))
    // foot rollers in front of the lower shins
    b.add('frame', geo.beam([0, 0.07, R[2] + 0.1], [0, R[1], R[2] + 0.06], 0.06, X))
    b.add('steel', geo.rod([-0.21, R[1], R[2]], [0.21, R[1], R[2]], 0.012))
    b.add('foam', geo.roller([-0.2, R[1], R[2]], [-0.02, R[1], R[2]], this.rollerRadius))
    b.add('foam', geo.roller([0.02, R[1], R[2]], [0.2, R[1], R[2]], this.rollerRadius))
    b.add('frame', geo.tube([0, R[1], R[2] + 0.04], [0, R[1], R[2] + 0.06], 0.05, 0.05, X))
    // pivot tower (user's right)
    const pv = this.pivotLocal
    b.add('frame', geo.beam([pv[0], 0.06, pv[2]], [pv[0], pv[1] + 0.06, pv[2]], 0.08, X))
    b.add('frame', geo.tube([pv[0], 0.04, pv[2] - 0.3], [pv[0], 0.04, pv[2] + 0.3], 0.08, 0.06, X))
    b.add('steel', geo.disc([pv[0] + 0.05, pv[1], pv[2]], X, 0.05, 0.05, 24))
    root.add(b.build(mats, 'ab-crunch-lever'))
    const setLift = stackTower(root, mats, [-0.66, 0, -0.38], 1.5, true)
    // moving parts: two handles, the cross bar joining their lower ends, the lever arm to the pivot
    const hb = new PartBuilder()
    hb.add('rubber', geo.rod([0, -0.065, 0], [0, 0.065, 0], 0.018))
    hb.add('frameLight', geo.disc([0, 0.07, 0], Y, 0.022, 0.01))
    const mkHandle = () => {
      const g = hb.build(mats, 'handle')
      root.add(g)
      return g
    }
    const hL = mkHandle()
    const hR = mkHandle()
    const cyl = () => {
      const m = new THREE.Mesh(UNIT_GEOMETRIES.cylinder, mats.frame)
      m.castShadow = true
      root.add(m)
      return m
    }
    const bar = cyl()
    const dropL = cyl()
    const dropR = cyl()
    const arm = cyl()
    const link = cyl()
    const q = new THREE.Quaternion()
    const up = new THREE.Vector3(0, 1, 0)
    return (s: AbCrunchLeverState) => {
      const t = this.thorax(s.flex)
      const l = this.handleLocal('l', t)
      const r = this.handleLocal('r', t)
      for (const [g, h] of [
        [hL, l],
        [hR, r],
      ] as const) {
        g.position.set(...h.p)
        q.setFromUnitVectors(up, new THREE.Vector3(...h.axis))
        g.quaternion.copy(q)
      }
      // the bar runs below and in front of the fists, out of the way of the face
      const fwd = t.z
      const lowL = addScaled(addScaled(l.p, l.axis, -0.075), fwd, 0.05)
      const lowR = addScaled(addScaled(r.p, r.axis, -0.075), fwd, 0.05)
      stretchBetween(dropL, addScaled(l.p, l.axis, -0.07), lowL, 0.014)
      stretchBetween(dropR, addScaled(r.p, r.axis, -0.07), lowR, 0.014)
      stretchBetween(bar, lowL, lowR, 0.016)
      // lever arm: from the pivot up to the bar's right end (via a short outrigger)
      const outR: V3 = [pv[0] + 0.02, lowR[1], lowR[2]]
      stretchBetween(arm, [pv[0] + 0.02, pv[1], pv[2]], outR, 0.024)
      stretchBetween(link, outR, lowR, 0.016)
      setLift((s.flex / 45) * 0.33)
    }
  }
}
