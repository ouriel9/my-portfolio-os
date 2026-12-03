/**
 * 45° back-extension (hyperextension) bench FITTED to the mannequin, with the
 * thigh pad set LOW enough that the trunk can fold freely over its top edge
 * (the hip crease sits just above the pad, as coached), and a `side` stance for
 * side bends (the lateral hip on the pad, feet stacked under the roller).
 *
 * Local frame: origin on the floor; at the top position the body line rises
 * toward +Z at `angle`. `bodyUp` = feet → head along that line, `padSide` =
 * from the body toward the pad (perpendicular to the line, down-forward).
 *   - prone: the figure's belly faces `padSide`; the fronts of the thighs lie
 *     on the pad and the backs of the lower calves are under the roller.
 *   - side: the figure's RIGHT side faces `padSide` (belly toward +X); the
 *     right hip / upper thigh rests on the pad and the roller presses the
 *     outside of the top (left) ankle.
 * Same visual kit as the other benches (props/benches.ts).
 */
import type * as THREE from 'three'
import { type V3, DEG, add, addScaled, cross, dot, normalize, rejectFrom, scale, sub } from '../rig/math'
import { ANKLE_HEIGHT, HIP_HALF_WIDTH, LEG_PROFILE, SHANK, THIGH, sampleLimb } from '../rig/proportions'
import { type FkLegSpec, type PlantedLegSpec, type Side, type SolvedPose, solvePose } from '../rig/pose'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, geo } from './kit'

type Static = Record<string, never>
const STATIC: Static = {}
const X: V3 = [1, 0, 0]
const Z: V3 = [0, 0, 1]

export interface BackExtensionConfig extends Placement {
  /** Body-line angle from the floor at the top position, degrees. Default 45. */
  angle?: number
  /** Hip-joint height at the top position. Default 0.98. */
  hipHeight?: number
  /** 'prone' (classic back extension) or 'side' (right hip on the pad, side bends). Default 'prone'. */
  stance?: 'prone' | 'side'
  /**
   * Pad top edge BELOW the hip joint along the body line, metres (negative =
   * above). Default 0.085 prone (top edge at the hip crease, so the trunk folds
   * over it) and −0.03 side (just below the waist / iliac crest).
   */
  padDrop?: number
  /** Knee bend of the fitted figure, degrees. Default 4. */
  kneeBend?: number
}

/** Front (dir 1) / back (−1) / lateral surface point of a thigh or shank at distance y down the segment. */
function legSurface(s: SolvedPose, side: Side, seg: 'Thigh' | 'Shank', y: number, dir: V3 | 1 | -1): V3 {
  const f = s.frames[`${side}${seg}`]
  const st = sampleLimb(LEG_PROFILE, (seg === 'Shank' ? THIGH : 0) + y)
  const axisP = addScaled(f.o, f.y, y)
  if (dir === 1 || dir === -1) return addScaled(addScaled(axisP, f.z, st.ap ?? 0), f.z, dir * st.rap)
  // lateral: along a world direction, using the lateral radius
  return addScaled(axisP, normalize(rejectFrom(dir, f.y)), st.rl)
}

export class BackExtensionBench extends Assembly<Static> {
  readonly kind = 'back-extension-bench'
  readonly initial = STATIC
  readonly angle: number
  readonly stance: 'prone' | 'side'
  readonly kneeBend: number
  /** Local hip-centre position of the fitted figure (top position). */
  readonly hipLocal: V3
  /** Unit body line (feet → head) at the top position (local). */
  readonly bodyUp: V3
  /** Unit direction from the body toward the pad (local). */
  readonly padSide: V3
  /** Fitted figure's belly / left directions (local). */
  readonly figForward: V3
  readonly figLeft: V3
  private plants: { l: V3; r: V3 }
  private toeDir: V3
  private padTopLocal: V3
  private padAxis: V3
  private padNormal: V3
  private rollerContactLocal: V3
  private rollerCenterLocal: V3
  private plateCenterLocal: V3

  constructor(cfg: BackExtensionConfig = {}) {
    super(cfg)
    this.angle = cfg.angle ?? 45
    this.stance = cfg.stance ?? 'prone'
    this.kneeBend = cfg.kneeBend ?? 4
    const a = this.angle * DEG
    const U: V3 = [0, Math.sin(a), Math.cos(a)]
    const F: V3 = [0, -Math.cos(a), Math.sin(a)]
    this.bodyUp = U
    this.padSide = F
    this.hipLocal = [0, cfg.hipHeight ?? 0.98, 0.1]
    const side = this.stance === 'side'
    this.figForward = side ? normalize(cross(scale(F, -1), U)) : F
    this.figLeft = side ? scale(F, -1) : X
    const root = { pos: this.hipLocal, forward: this.figForward, up: U }

    // legs: straight lines from the hips with a soft knee; side stance → feet stacked (legs adducted)
    const legLen = Math.sqrt(THIGH * THIGH + SHANK * SHANK + 2 * THIGH * SHANK * Math.cos(this.kneeBend * DEG))
    const footHalf = side ? 0.055 : 0.1
    const ankle = (sx: number) => addScaled(addScaled(this.hipLocal, this.figLeft, sx * footHalf), U, -Math.sqrt(legLen * legLen - (footHalf - HIP_HALF_WIDTH) ** 2))
    this.plants = { l: addScaled(ankle(1), U, -ANKLE_HEIGHT), r: addScaled(ankle(-1), U, -ANKLE_HEIGHT) }
    this.toeDir = this.figForward
    const fig = solvePose({ root, legs: { l: this.legSpec('l', true), r: this.legSpec('r', true) } })

    // pad: a flat slab tangent to the thighs (prone: fronts; side: outside of the right hip/thigh)
    const drop = cfg.padDrop ?? (side ? -0.03 : 0.085)
    if (!side) {
      const y1 = Math.max(0.02, drop + 0.02)
      const p1 = scale(add(legSurface(fig, 'l', 'Thigh', y1, 1), legSurface(fig, 'r', 'Thigh', y1, 1)), 0.5)
      const p2 = scale(add(legSurface(fig, 'l', 'Thigh', 0.75 * THIGH, 1), legSurface(fig, 'r', 'Thigh', 0.75 * THIGH, 1)), 0.5)
      this.padAxis = normalize(sub(p1, p2))
      this.padNormal = normalize(rejectFrom(scale(F, -1), this.padAxis))
      // top edge on that plane at `drop` below the hip along the body line
      const along = dot(sub(addScaled(this.hipLocal, U, -drop), p1), this.padAxis)
      this.padTopLocal = addScaled(p1, this.padAxis, along)
    } else {
      const p1 = legSurface(fig, 'r', 'Thigh', 0.04, F)
      const p2 = legSurface(fig, 'r', 'Thigh', 0.24, F)
      this.padAxis = normalize(sub(p1, p2))
      this.padNormal = normalize(rejectFrom(scale(F, -1), this.padAxis))
      const along = dot(sub(addScaled(this.hipLocal, U, -drop), p1), this.padAxis)
      this.padTopLocal = addScaled(p1, this.padAxis, along)
    }

    // roller: prone → behind the lower calves; side → outside of the top (left) ankle
    const ROLLER_R = 0.045
    if (!side) {
      const c = scale(add(legSurface(fig, 'l', 'Shank', 0.85 * SHANK, -1), legSurface(fig, 'r', 'Shank', 0.85 * SHANK, -1)), 0.5)
      this.rollerContactLocal = c
      this.rollerCenterLocal = addScaled(c, F, -ROLLER_R)
    } else {
      const c = legSurface(fig, 'l', 'Shank', 0.85 * SHANK, scale(F, -1))
      this.rollerContactLocal = c
      this.rollerCenterLocal = addScaled(c, F, -ROLLER_R)
    }
    const midPlant = scale(add(this.plants.l, this.plants.r), 0.5)
    this.plateCenterLocal = addScaled(midPlant, this.toeDir, 0.07)
  }

  /** Planted-leg spec for the fitted stance (feet on the plate, soft knees). */
  legSpec(side: Side, local = false): PlantedLegSpec {
    const p = this.plants[side]
    return {
      plant: local ? p : this.w(p),
      normal: local ? this.bodyUp : this.wd(this.bodyUp),
      toe: local ? this.toeDir : this.wd(this.toeDir),
      // knee pole: the kneecap direction of the stance (belly side)
      pole: local ? this.figForward : this.wd(this.figForward),
    }
  }

  /** FK legs alternative (for clips that prefer them). */
  static straightLeg(knee = 4): FkLegSpec {
    return { fk: { flex: 0, knee } }
  }

  /** World hip-centre of the fitted figure (top position). */
  get hip(): V3 {
    return this.w(this.hipLocal)
  }
  /** World body line, pad side, figure forward / left at the top position. */
  get up(): V3 {
    return this.wd(this.bodyUp)
  }
  get toPad(): V3 {
    return this.wd(this.padSide)
  }
  get forward(): V3 {
    return this.wd(this.figForward)
  }
  get left(): V3 {
    return this.wd(this.figLeft)
  }

  protected localAnchors(): Record<string, Anchor> {
    const U = this.bodyUp
    return {
      hip: { p: this.hipLocal, axis: U, normal: this.figForward },
      /** Pad surface (normal toward the body), 15 cm below its top edge. */
      pad: { p: addScaled(this.padTopLocal, this.padAxis, -0.15), normal: this.padNormal, axis: this.padAxis },
      padTop: { p: this.padTopLocal, normal: this.padNormal },
      footPlate: { p: this.plateCenterLocal, normal: U },
      plantL: { p: this.plants.l, normal: U, axis: this.toeDir },
      plantR: { p: this.plants.r, normal: U, axis: this.toeDir },
      /** Where the roller touches the leg(s). */
      roller: { p: this.rollerContactLocal, normal: this.padSide },
    }
  }
  protected localBounds(): Bounds {
    return { min: [-0.42, 0, -0.9], max: [0.42, 1.15, 0.65] }
  }

  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const U = this.bodyUp
    const F = this.padSide
    const n = this.padNormal
    const ax = this.padAxis
    // thigh pads: two side by side, top edge at the hip crease
    const PAD_LEN = 0.32
    const padC = addScaled(this.padTopLocal, ax, -PAD_LEN / 2)
    for (const sx of [-1, 1]) b.add('upholstery', geo.pad(add(padC, [sx * 0.105, 0, 0]), n, ax, PAD_LEN, 0.19, 0.075))
    const backing = addScaled(padC, n, -0.075)
    b.add('frame', geo.pad(backing, n, ax, PAD_LEN - 0.04, 0.36, 0.016))
    // pad post: from the backing down to the main beam
    const plate = this.plateCenterLocal
    const beamTop = addScaled(addScaled(backing, n, -0.1), ax, -0.02)
    const beamBot = addScaled(plate, F, 0.1)
    b.add('frame', geo.tube(beamBot, addScaled(beamTop, U, 0.02), 0.08, 0.07, X))
    b.add('frameLight', geo.tube(addScaled(backing, n, -0.02), beamTop, 0.06, 0.05, X))
    // foot plate (perpendicular to the body line) with a rubber top
    const plateW = this.stance === 'side' ? 0.44 : 0.42
    b.add('frameLight', geo.pad(plate, U, F, 0.36, plateW, 0.02))
    b.add('rubber', geo.pad(addScaled(plate, U, 0.002), U, F, 0.32, plateW - 0.04, 0.004))
    b.add('frame', geo.tube(addScaled(plate, U, -0.02), beamBot, 0.07, 0.05, X))
    // ankle roller on a post rising from the plate bracket
    const rc = this.rollerCenterLocal
    b.add('foam', geo.roller(add(rc, [-0.19, 0, 0]), add(rc, [0.19, 0, 0]), 0.045))
    const postBase = addScaled(plate, F, -0.1)
    const postTop = addScaled(rc, U, -0.0)
    for (const sx of [-1, 1]) {
      b.add('frameLight', geo.tube(add(postBase, [sx * 0.21, 0, 0]), add(postTop, [sx * 0.21, 0, 0]), 0.035, 0.035, Z))
      b.add('steel', geo.disc(add(rc, [sx * 0.205, 0, 0]), X, 0.02, 0.02, 18))
    }
    b.add('frameLight', geo.tube(add(postBase, [-0.21, 0, 0]), add(postBase, [0.21, 0, 0]), 0.04, 0.04, Z))
    // legs of the frame down to a floor base
    const front: V3 = [0, 0.04, beamTop[2] + 0.12]
    const rear: V3 = [0, 0.04, beamBot[2] - 0.12]
    b.add('frame', geo.beam(addScaled(beamTop, U, 0.0), [0, 0.06, front[2]], 0.07, X))
    b.add('frame', geo.beam(beamBot, [0, 0.06, rear[2] + 0.04], 0.07, X))
    b.add('frame', geo.tube([0, 0.04, rear[2] - 0.04], [0, 0.04, front[2] + 0.28], 0.08, 0.06, X))
    for (const z of [rear[2], front[2] + 0.25]) {
      b.add('frame', geo.tube([-0.34, 0.035, z], [0.34, 0.035, z], 0.07, 0.07, Z))
      for (const sx of [-1, 1]) b.add('rubber', geo.box([sx * 0.32, 0.012, z], [0.07, 0.024, 0.06], 0.006))
    }
    // side grab handles beside the pads
    const hc = addScaled(addScaled(padC, n, -0.06), ax, -0.1)
    for (const sx of [-1, 1]) b.add('frameLight', geo.rod(add(hc, [sx * 0.2, 0, 0]), add(hc, [sx * 0.31, -0.05, 0.04]), 0.016))
    root.add(b.build(mats, 'back-extension-bench'))
    return () => {}
  }
}
