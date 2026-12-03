/**
 * Selectorised preacher-curl machine, FITTED to the mannequin.
 *
 * The user sits facing +Z with the chest and armpits against the top edge of
 * an arm pad sloping down and away at `padAngle`; the backs of the upper arms
 * lie flat on the pad. A lever rotates about a horizontal left-right axis
 * through both ELBOW joints (the pivot sits at the pad's lower-front edge),
 * carrying a straight bar held underhand by both hands. Because the pivot is
 * coaxial with the elbows, the bar travels on a circle around them and only
 * the elbows move.
 *
 * `lever` = elbow flexion in degrees: 0 = forearms continue the line of the
 * upper arms down the slope, ≈ 125 = forearms about vertical (top).
 * The weight stack stands at the user's right.
 */
import * as THREE from 'three'
import { type V3, DEG, add, addScaled, scale } from '../rig/math'
import { ARM_PROFILE, FOREARM, GRIP_OFFSET, UPPER_ARM, sampleLimb } from '../rig/proportions'
import { type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'
import { sitOffset, stackTower } from './fitted-kit'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

export interface PreacherMachineState {
  /** Elbow flexion (deg): 0 = arms straight down the pad, ≈ 125 = forearms about vertical. */
  lever: number
}

export interface PreacherMachineConfig extends Placement {
  /** Seat surface height. Default 0.58. */
  seatHeight?: number
  /** Arm-pad slope from horizontal, degrees. Default 45. */
  padAngle?: number
  /** Hand centre distance from the midline on the bar (m). Default 0.19. */
  gripHalfWidth?: number
  /** Forward lean of the seated torso (deg). Default 6. */
  lean?: number
}

export class PreacherCurlMachine extends Assembly<PreacherMachineState> {
  readonly kind = 'preacher-curl-machine'
  readonly initial: PreacherMachineState = { lever: 20 }
  readonly occluder = false
  readonly seatHeight: number
  readonly padAngle: number
  readonly gripHalfWidth: number
  readonly lean: number
  /** Local hip-centre position of the fitted figure. */
  readonly hipLocal: V3
  /** Local shoulder joints (l, r) of the fitted figure. */
  readonly shoulderLocal: { l: V3; r: V3 }
  /** Local elbow joints (on the pivot axis). */
  readonly elbowLocal: { l: V3; r: V3 }
  /** Local pivot centre (midway between the elbows, axis +X). */
  readonly pivotLocal: V3
  /** Upper-arm direction down the pad (local). */
  readonly armDir: V3
  /** Pad surface normal (local). */
  readonly padNormal: V3
  private padTopEdge: V3
  private fig: SolvedPose
  /** Lever radius components: along the forearm and toward the palm. */
  private rAlong = FOREARM + GRIP_OFFSET[1]
  private rPalm = GRIP_OFFSET[2]
  constructor(cfg: PreacherMachineConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.58
    this.padAngle = cfg.padAngle ?? 45
    this.gripHalfWidth = cfg.gripHalfWidth ?? 0.19
    this.lean = cfg.lean ?? 6
    this.hipLocal = [0, this.seatHeight + sitOffset(-this.lean), 0]
    this.fig = solvePose({ root: { pos: this.hipLocal, pitch: this.lean } })
    this.shoulderLocal = { l: this.fig.joints.lShoulder, r: this.fig.joints.rShoulder }
    const a = this.padAngle * DEG
    this.armDir = [0, -Math.cos(a), Math.sin(a)]
    this.padNormal = [0, Math.sin(a), Math.cos(a)]
    this.elbowLocal = {
      l: addScaled(this.shoulderLocal.l, this.armDir, UPPER_ARM),
      r: addScaled(this.shoulderLocal.r, this.armDir, UPPER_ARM),
    }
    this.pivotLocal = scale(add(this.elbowLocal.l, this.elbowLocal.r), 0.5)
    // the pad surface passes under the triceps of arms laid along armDir
    const st = sampleLimb(ARM_PROFILE, 0.16)
    const s = scale(add(this.shoulderLocal.l, this.shoulderLocal.r), 0.5)
    this.padTopEdge = addScaled(addScaled(s, this.armDir, 0.07), this.padNormal, -st.rap)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  get pivot(): V3 {
    return this.w(this.pivotLocal)
  }
  /** Forearm direction for an elbow flexion (local). */
  private foreDir(lever: number): V3 {
    const f = lever * DEG
    return add(scale(this.armDir, Math.cos(f)), scale(this.padNormal, Math.sin(f)))
  }
  /** Palm-side direction ⟂ the forearm (local): away from the pad at the bottom, toward the face at the top. */
  private palmDir(lever: number): V3 {
    const f = lever * DEG
    return add(scale(this.armDir, -Math.sin(f)), scale(this.padNormal, Math.cos(f)))
  }
  /** Local bar centre for an elbow flexion. */
  private barLocal(lever: number): V3 {
    return addScaled(addScaled(this.pivotLocal, this.foreDir(lever), this.rAlong), this.palmDir(lever), this.rPalm)
  }
  /** World bar centre for an elbow flexion. */
  barCenter(lever: number): V3 {
    return this.w(this.barLocal(lever))
  }
  /** World direction the olecranon points (into the pad) — use as the elbow pole. */
  get elbowPole(): V3 {
    return this.wd(scale(this.padNormal, -1))
  }
  /** World point on the pad surface at distance d down the slope from the top edge, lateral offset x. */
  padPoint(d: number, x = 0): V3 {
    return this.w(add(addScaled(this.padTopEdge, this.armDir, d), [x, 0, 0]))
  }
  protected localAnchors(s: PreacherMachineState): Record<string, Anchor> {
    const c = this.barLocal(s.lever)
    return {
      hip: { p: this.hipLocal },
      seat: { p: landmark(this.fig, 'sitBones'), normal: Y },
      armPad: { p: addScaled(this.padTopEdge, this.armDir, 0.16), normal: this.padNormal, axis: this.armDir },
      padTop: { p: this.padTopEdge, normal: this.padNormal },
      pivot: { p: this.pivotLocal, axis: X },
      bar: { p: c, axis: X },
      gripL: { p: add(c, [this.gripHalfWidth, 0, 0]), axis: X },
      gripR: { p: add(c, [-this.gripHalfWidth, 0, 0]), axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-1.0, 0, -0.4], max: [0.5, this.shoulderLocal.l[1] + 0.25, this.pivotLocal[2] + 0.55] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const ad = this.armDir
    const n = this.padNormal
    const P = this.pivotLocal
    // ── arm pad: from the top edge (armpits) to just past the elbows
    const padLen = UPPER_ARM - 0.07 + 0.025
    const pc = addScaled(this.padTopEdge, ad, padLen / 2)
    b.add('upholstery', geo.pad(pc, n, ad, padLen, 0.5, 0.075))
    b.add('frame', geo.pad(addScaled(pc, n, -0.075), n, ad, padLen - 0.05, 0.34, 0.016))
    const under = addScaled(pc, n, -0.1)
    b.add('frame', geo.beam([0, 0.07, under[2] + 0.04], under, 0.075, X))
    // ── seat
    const sh = this.seatHeight
    b.add('upholstery', geo.pad([0, sh, -0.03], Y, Z, 0.36, 0.36, 0.075))
    b.add('frame', geo.pad([0, sh - 0.08, -0.03], Y, Z, 0.3, 0.22, 0.016))
    b.add('frame', geo.beam([0, 0.07, -0.05], [0, sh - 0.085, -0.05], 0.075, X))
    // ── base
    const zf = P[2] + 0.12
    b.add('frame', geo.tube([0, 0.04, -0.36], [0, 0.04, zf], 0.09, 0.065, X))
    b.add('frame', geo.tube([-0.32, 0.035, -0.34], [0.32, 0.035, -0.34], 0.07, 0.07, Z))
    b.add('frame', geo.tube([-0.46, 0.035, zf], [0.46, 0.035, zf], 0.07, 0.07, Z))
    for (const x of [-0.3, 0.3]) b.add('rubber', geo.box([x, 0.012, -0.34], [0.07, 0.024, 0.06], 0.006))
    for (const x of [-0.42, 0.42]) b.add('rubber', geo.box([x, 0.012, zf], [0.07, 0.024, 0.06], 0.006))
    // ── pivot towers either side, bearing hubs on the elbow axis
    for (const sx of [-1, 1]) {
      b.add('frame', geo.beam([sx * 0.4, 0.06, zf], [sx * 0.4, P[1] - 0.05, P[2] + 0.03], 0.07, X))
      b.add('frame', geo.tube([sx * 0.4, P[1], P[2]], [sx * 0.345, P[1], P[2]], 0.08, 0.08, Y))
      b.add('steel', geo.disc([sx * 0.4, P[1], P[2]], X, 0.055, 0.03, 28))
    }
    // ── cam on the right hub + cable to the stack
    b.add('frameLight', geo.disc([-0.43, P[1], P[2]], X, 0.09, 0.022, 36))
    const stackX = -0.78
    const stackZ = P[2] - 0.05
    b.add('cable', geo.rod([-0.43, P[1] + 0.09, P[2]], [stackX, 1.5, stackZ], 0.004, 6))
    b.add('frame', geo.tube([-0.4, P[1] - 0.05, P[2] + 0.03], [stackX + 0.25, 1.0, stackZ], 0.05, 0.05, Y))
    root.add(b.build(mats, 'preacher-machine'))
    const setLift = stackTower(root, mats, [stackX, 0, stackZ], 1.55, true)
    // ── lever: side arms (outside the forearms) + straight bar with rubber grips
    const lever = new THREE.Group()
    lever.position.set(...P)
    const lb = new PartBuilder()
    const bar0 = addScaled(addScaled([0, 0, 0], this.foreDir(0), this.rAlong), this.palmDir(0), this.rPalm)
    const tip = addScaled(bar0, this.foreDir(0), 0.035)
    for (const sx of [-1, 1]) {
      const x = sx * 0.315
      lb.add('frame', geo.tube([x, 0, 0], [x, tip[1], tip[2]], 0.04, 0.05, X))
      lb.add('frameLight', geo.disc([x, 0, 0], X, 0.045, 0.05, 28))
      lb.add('frame', geo.tube([x, bar0[1], bar0[2]], [sx * 0.26, bar0[1], bar0[2]], 0.04, 0.04, Y))
    }
    lb.add('chrome', geo.rod([-0.27, bar0[1], bar0[2]], [0.27, bar0[1], bar0[2]], 0.0145, 20))
    for (const sx of [-1, 1]) {
      const x = sx * this.gripHalfWidth
      lb.add('rubber', geo.rod([x - 0.065, bar0[1], bar0[2]], [x + 0.065, bar0[1], bar0[2]], 0.0165, 20))
    }
    lever.add(lb.build(mats, 'lever'))
    root.add(lever)
    return (s: PreacherMachineState) => {
      // rotating about +X by −φ turns armDir into armDir·cos φ + padNormal·sin φ
      lever.rotation.x = -s.lever * DEG
      setLift(Math.max(0, s.lever / 130) * 0.32)
    }
  }
}
