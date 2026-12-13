/**
 * Prone leg curl on an ANGLED ("humped") bench, fitted to the mannequin.
 *
 * Same lever, pivot, roller and stack as `LyingLegCurl`, but the bench breaks
 * at the hips: the thigh pad is level (the knee pivot axis is unchanged) and
 * the torso pad slopes DOWN toward the head by `hipFlex` degrees, so the hips
 * sit highest and stay flexed (~15°) — the coached set-up "press your hips
 * into the pad, the angled bench keeps the hips slightly bent".
 *
 * Local frame: origin on the floor, head toward +Z, knees just past the thigh
 * pad end at the pivot (0, pivotHeight, 0). `lever` 0 = legs straight,
 * + = heels curling up toward the glutes (≈ 115 max).
 */
import * as THREE from 'three'
import { type V3, DEG, add, addScaled, dot, normalize, scale, sub } from '../rig/math'
import { LEG_PROFILE, SHANK, THIGH, sampleLimb } from '../rig/proportions'
import { type SolvedPose, solvePose } from '../rig/pose'
import { landmark } from '../rig/landmarks'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'
import { addHandle, stackTower } from './fitted-kit'
import type { LeverState } from './machines'

const X: V3 = [1, 0, 0]
const Y: V3 = [0, 1, 0]
const Z: V3 = [0, 0, 1]

export interface AngledLyingLegCurlConfig extends Placement {
  /** Knee-pivot height above the floor. Default 0.74. */
  pivotHeight?: number
  /** Bench break at the hips = hip flexion of the lifter, degrees. Default 15. */
  hipFlex?: number
  /** Handles: distance ahead of the chest along the torso pad (default 0.52), and below its surface (default 0.14), m. */
  handleAhead?: number
  handleDrop?: number
}

/** Distance from the shank axis to its back surface at fraction f of the shank. */
function shankBack(f: number): number {
  const s = sampleLimb(LEG_PROFILE, THIGH + f * SHANK)
  return s.rap - (s.ap ?? 0)
}
function thighFront(f: number): number {
  const s = sampleLimb(LEG_PROFILE, f * THIGH)
  return s.rap + (s.ap ?? 0)
}

export class AngledLyingLegCurl extends Assembly<LeverState> {
  readonly kind = 'lying-leg-curl-angled'
  readonly initial: LeverState = { lever: 0 }
  readonly occluder = false
  readonly rollerRadius = 0.045
  readonly hipFlex: number
  readonly pivotLocal: V3
  readonly hipLocal: V3
  /** Fitted figure's belly direction (toward the pads) and head-ward direction (local). */
  readonly figForward: V3
  readonly figUp: V3
  private fig: SolvedPose
  private Lr = 0.84 * SHANK
  private thighTop: number
  /** Torso pad: top-surface point under the chest, normal toward the body, axis toward the head. */
  private torsoTop: V3
  private torsoN: V3
  private torsoAxis: V3
  private handleAhead: number
  private handleDrop: number
  /** Where the level thigh pad and the sloped torso pad meet (top surface, local). */
  private hump: V3

  constructor(cfg: AngledLyingLegCurlConfig = {}) {
    super(cfg)
    const py = cfg.pivotHeight ?? 0.74
    this.hipFlex = cfg.hipFlex ?? 15
    const a = this.hipFlex * DEG
    this.pivotLocal = [0, py, 0]
    this.hipLocal = [0, py, THIGH]
    this.figForward = [0, -Math.cos(a), -Math.sin(a)]
    this.figUp = [0, -Math.sin(a), Math.cos(a)]
    this.fig = solvePose({ root: { pos: this.hipLocal, forward: this.figForward, up: this.figUp } })
    // thigh pad: level, under the fronts of the thighs (4 mm compression)
    this.thighTop = py - thighFront(0.5) + 0.004
    // torso pad: a plane resting on the front of the hips (the hump) and the chest, 6 mm into the
    // padding; the belly in between hovers on or just touches it
    const hf = landmark(this.fig, 'hipFront')
    const ch = landmark(this.fig, 'chest')
    this.torsoAxis = normalize([0, ch[1] - hf[1], ch[2] - hf[2]])
    let n: V3 = [0, -this.torsoAxis[2], this.torsoAxis[1]]
    if (dot(n, this.figForward) > 0) n = scale(n, -1) // toward the body
    this.torsoN = n
    this.torsoTop = addScaled(ch, n, 0.006)
    // hump: where the level thigh-pad plane meets the torso-pad plane
    const k = (this.thighTop - this.torsoTop[1]) / this.torsoAxis[1]
    this.hump = addScaled(this.torsoTop, this.torsoAxis, k)
    this.handleAhead = cfg.handleAhead ?? 0.52
    this.handleDrop = cfg.handleDrop ?? 0.14
  }

  shinDir(lever: number): V3 {
    const r = lever * DEG
    return [0, Math.sin(r), -Math.cos(r)]
  }
  private backDir(lever: number): V3 {
    const r = lever * DEG
    return [0, Math.cos(r), Math.sin(r)]
  }
  get pivot(): V3 {
    return this.w(this.pivotLocal)
  }
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** World belly / head-ward directions of the fitted figure (use them as the root's forward / up). */
  get forward(): V3 {
    return this.wd(this.figForward)
  }
  get up(): V3 {
    return this.wd(this.figUp)
  }
  ankleAt(lever: number, x: number): V3 {
    return this.w(addScaled(add(this.pivotLocal, [x, 0, 0]), this.shinDir(lever), SHANK))
  }
  private rollerCentre(lever: number): V3 {
    return addScaled(addScaled(this.pivotLocal, this.shinDir(lever), this.Lr), this.backDir(lever), shankBack(0.84) + this.rollerRadius + 0.002)
  }
  /** Handle centre (local, x = ±0.22): ahead of the head end of the torso pad, below its surface (arms reach forward-down). */
  private handle(sx: number): V3 {
    return add(addScaled(addScaled(this.torsoTop, this.torsoAxis, this.handleAhead), this.torsoN, -this.handleDrop), [sx * 0.22, 0, 0])
  }
  protected localAnchors(s: LeverState): Record<string, Anchor> {
    const contact = addScaled(this.rollerCentre(s.lever), this.backDir(s.lever), -this.rollerRadius - 0.002)
    return {
      pivot: { p: this.pivotLocal, axis: X },
      hip: { p: this.hipLocal },
      thighPad: { p: [0, this.thighTop, 0.5 * THIGH], normal: Y },
      chestPad: { p: this.torsoTop, normal: this.torsoN },
      calfPadL: { p: add(contact, [0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      calfPadR: { p: add(contact, [-0.095, 0, 0]), normal: scale(this.backDir(s.lever), -1) },
      handleL: { p: this.handle(1), axis: X },
      handleR: { p: this.handle(-1), axis: X },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.8, 0, -0.65], max: [0.45, 1.2, 1.7] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const P = this.pivotLocal
    const U = this.torsoAxis
    const n = this.torsoN
    // level thigh pad from just behind the knees (kneecaps free) to the hump
    const z0 = 0.07
    const z1 = this.hump[2]
    b.add('upholstery', geo.pad([0, this.thighTop, (z0 + z1) / 2], Y, Z, z1 - z0, 0.34, 0.08))
    // sloped torso pad from the hump to beyond the chest
    const L = dot(sub(this.torsoTop, this.hump), U) + 0.3
    const tc = addScaled(this.hump, U, L / 2)
    b.add('upholstery', geo.pad(tc, n, U, L, 0.34, 0.08))
    // frame: a beam under each pad, bent at the hump
    const under = (p: V3, nn: V3) => addScaled(p, nn, -0.11)
    const hb = [0, this.hump[1] - 0.11, this.hump[2]] as V3
    b.add('frame', geo.tube(under([0, this.thighTop, 0.05], Y), hb, 0.08, 0.08, X))
    const headEnd = addScaled(this.hump, U, L)
    b.add('frame', geo.tube(hb, under(headEnd, n), 0.08, 0.08, X))
    // legs of the bench down to a floor rail
    const legs: V3[] = [under([0, this.thighTop, 0.12], Y), under(addScaled(this.hump, U, L - 0.08), n)]
    for (const top of legs) {
      b.add('frame', geo.beam([0, 0.06, top[2]], top, 0.075, X))
      b.add('frame', geo.tube([-0.3, 0.035, top[2]], [0.3, 0.035, top[2]], 0.07, 0.07, Z))
    }
    b.add('frame', geo.tube([0, 0.045, -0.4], [0, 0.045, legs[1][2] + 0.02], 0.1, 0.07, X))
    // handles at the head end on short posts from the frame
    for (const sx of [-1, 1]) {
      const h = this.handle(sx)
      addHandle(b, h, X, 0.12)
      const post = addScaled(addScaled(headEnd, n, -0.09), U, -0.12)
      b.add('frame', geo.tube(add(post, [sx * 0.12, 0, 0]), add(h, [sx * -0.06, 0, 0]), 0.03, 0.03, X))
    }
    // pivot tower (user's right)
    b.add('frame', geo.beam([-0.3, 0.06, 0.0], [-0.3, P[1] + 0.05, 0.0], 0.085, X))
    b.add('steel', geo.disc([-0.27, P[1], P[2]], X, 0.055, 0.04, 28))
    root.add(b.build(mats, 'lying-curl-angled'))
    const setLift = stackTower(root, mats, [-0.62, 0, -0.25], 1.45, true)
    // lever with the ankle roller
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
      // rotating (0, 0, −1) about +X by a gives (0, sin a, −cos a)
      lever.rotation.x = s.lever * DEG
      setLift((s.lever / 115) * 0.36)
    }
  }
}

