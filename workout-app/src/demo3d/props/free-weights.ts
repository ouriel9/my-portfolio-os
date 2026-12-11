/**
 * Free weights: barbell, dumbbell, EZ bar. They have no fixed placement — the
 * clip moves them every frame through their state (centre + axis).
 */
import * as THREE from 'three'
import { type V3, add, cross, normalize, rejectFrom, scale, sub } from '../rig/math'
import type { Anchor, Bounds, PropModel, PropView } from './types'
import { PartBuilder, addPlate, createMaterials, disposeTree, geo, plateSpec } from './kit'

/** Orientation for a bar-like object: local X along `axis`, local Z along `up` (orthogonalised). */
function barMatrix(center: V3, axis: V3, up: V3 = [0, 1, 0]): THREE.Matrix4 {
  const x = normalize(axis)
  let z = normalize(rejectFrom(up, x), [0, 0, 1])
  if (Math.abs(z[0]) + Math.abs(z[1]) + Math.abs(z[2]) < 1e-6) z = [0, 0, 1]
  const y = cross(z, x)
  return new THREE.Matrix4().set(x[0], y[0], z[0], center[0], x[1], y[1], z[1], center[1], x[2], y[2], z[2], center[2], 0, 0, 0, 1)
}

function view<S>(root: THREE.Group, mats: ReturnType<typeof createMaterials>, update: (s: S) => void): PropView<S> {
  return {
    object3d: root,
    update,
    dispose: () => {
      disposeTree(root)
      for (const m of Object.values(mats)) m.dispose()
    },
  }
}

/* ───────────────────────── Barbell ───────────────────────── */

export interface BarState {
  /** World centre of the bar. */
  center: V3
  /** Unit direction of the bar toward the figure's LEFT hand. Default +X. */
  axis?: V3
}

export interface BarbellConfig {
  /** Plates per side, innermost first, in kg (20, 15, 10, 5, 2.5, 25). Default [20]. */
  plates?: number[]
  /** Hand position from the centre (grip centre), metres. Default 0.40 (≈ 1.5× shoulder width). */
  gripHalfWidth?: number
}

/** Olympic barbell: 2.20 m, 28 mm shaft, 50 mm sleeves, 1.31 m between collars. */
export class Barbell implements PropModel<BarState> {
  readonly kind = 'barbell'
  readonly initial: BarState = { center: [0, 1, 0], axis: [1, 0, 0] }
  readonly plates: number[]
  readonly gripHalfWidth: number
  static readonly LENGTH = 2.2
  static readonly SHAFT_RADIUS = 0.014
  static readonly INNER_COLLAR = 0.655
  constructor(cfg: BarbellConfig = {}) {
    this.plates = cfg.plates ?? [20]
    this.gripHalfWidth = cfg.gripHalfWidth ?? 0.4
  }
  /** Largest plate radius (for floor clearance / rack height maths). */
  get plateRadius() {
    return Math.max(0.05, ...this.plates.map((k) => plateSpec(k).r))
  }
  /** World grip point at a distance from the centre (+ = left hand side). */
  gripAt(s: BarState, offset: number): V3 {
    return add(s.center, scale(normalize(s.axis ?? [1, 0, 0]), offset))
  }
  anchors(s: BarState): Record<string, Anchor> {
    const axis = normalize(s.axis ?? [1, 0, 0])
    return {
      center: { p: s.center, axis },
      gripL: { p: this.gripAt(s, this.gripHalfWidth), axis },
      gripR: { p: this.gripAt(s, -this.gripHalfWidth), axis },
    }
  }
  bounds(s: BarState): Bounds {
    const a = normalize(s.axis ?? [1, 0, 0])
    const e = scale(a, 1.1)
    const r = this.plateRadius
    const p1 = add(s.center, e)
    const p2 = sub(s.center, e)
    return {
      min: [Math.min(p1[0], p2[0]) - r, Math.min(p1[1], p2[1]) - r, Math.min(p1[2], p2[2]) - r],
      max: [Math.max(p1[0], p2[0]) + r, Math.max(p1[1], p2[1]) + r, Math.max(p1[2], p2[2]) + r],
    }
  }
  build(): PropView<BarState> {
    const mats = createMaterials()
    const b = new PartBuilder()
    const X: V3 = [1, 0, 0]
    b.add('chrome', geo.rod([-0.655, 0, 0], [0.655, 0, 0], Barbell.SHAFT_RADIUS, 20))
    // knurl marks (subtle darker bands)
    const ends: THREE.Group[] = []
    for (const s of [-1, 1]) {
      b.add('steel', geo.disc([s * 0.41, 0, 0], X, 0.0142, 0.004, 20))
      b.add('steel', geo.disc([s * 0.665, 0, 0], X, 0.028, 0.022, 28))
      b.add('chrome', geo.rod([s * 0.676, 0, 0], [s * 1.095, 0, 0], 0.025, 28))
      b.add('steel', geo.disc([s * 1.097, 0, 0], X, 0.0255, 0.006, 28))
      // plates + collar on their own group so they can fade when blocking the view
      const pb = new PartBuilder()
      let x = 0.684
      for (const kg of this.plates) {
        const p = plateSpec(kg)
        addPlate(pb, [s * (x + p.t / 2), 0, 0], X, kg)
        x += p.t + 0.002
      }
      pb.add('frameLight', geo.disc([s * (x + 0.012), 0, 0], X, 0.034, 0.024, 28))
      const g = pb.build(createMaterials(), s < 0 ? 'plates-r' : 'plates-l')
      g.userData.occluder = true
      ends.push(g)
    }
    const root = b.build(mats, 'barbell')
    for (const g of ends) root.add(g)
    root.matrixAutoUpdate = false
    return view<BarState>(root, mats, (s) => {
      root.matrix.copy(barMatrix(s.center, s.axis ?? [1, 0, 0]))
      root.matrixWorldNeedsUpdate = true
    })
  }
}

/* ───────────────────────── Dumbbell ───────────────────────── */

export interface DumbbellState {
  /** World centre of the handle. */
  center: V3
  /** Handle axis (the thumb points along +axis). */
  axis: V3
}

/** Round-head dumbbell (≈ 20 kg look): 13 cm knurled handle. */
export class Dumbbell implements PropModel<DumbbellState> {
  readonly kind = 'dumbbell'
  readonly initial: DumbbellState = { center: [0.3, 0.8, 0], axis: [0, 0, 1] }
  readonly headRadius: number
  constructor(cfg: { headRadius?: number } = {}) {
    this.headRadius = cfg.headRadius ?? 0.075
  }
  anchors(s: DumbbellState): Record<string, Anchor> {
    return { grip: { p: s.center, axis: normalize(s.axis) } }
  }
  bounds(s: DumbbellState): Bounds {
    const r = 0.2
    return { min: sub(s.center, [r, r, r]), max: add(s.center, [r, r, r]) }
  }
  build(): PropView<DumbbellState> {
    const mats = createMaterials()
    const b = new PartBuilder()
    const X: V3 = [1, 0, 0]
    const R = this.headRadius
    b.add('chrome', geo.rod([-0.075, 0, 0], [0.075, 0, 0], 0.0165, 20))
    for (const s of [-1, 1]) {
      b.add('steel', geo.disc([s * 0.074, 0, 0], X, 0.03, 0.008, 24))
      b.add('rubber', geo.disc([s * 0.105, 0, 0], X, R, 0.058, 40))
      b.add('rubber', geo.ring([s * 0.105, 0, 0], X, R - 0.005, 0.03, 40))
      b.add('steel', geo.disc([s * 0.135, 0, 0], X, 0.028, 0.004, 24))
    }
    const root = b.build(mats, 'dumbbell')
    root.matrixAutoUpdate = false
    return view<DumbbellState>(root, mats, (s) => {
      root.matrix.copy(barMatrix(s.center, s.axis))
      root.matrixWorldNeedsUpdate = true
    })
  }
}

/* ───────────────────────── EZ bar ───────────────────────── */

export interface EzBarState {
  center: V3
  /** Bar axis toward the figure's left. */
  axis?: V3
  /** Direction the camber bends toward (the bar's local +Z). Default world up. */
  up?: V3
}

/** Bar half-profile in the bar's XZ plane (x along the bar, z = camber offset). */
const EZ_PROFILE: [number, number][] = [
  [0.0, 0.0],
  [0.085, 0.0],
  [0.135, 0.03],
  [0.205, 0.03],
  [0.255, 0.0],
  [0.36, 0.0],
]

/** EZ curl bar: 1.20 m with a W camber. Grips: 'gripWide' (outer bends) / 'gripClose' (inner bends). */
export class EzBar implements PropModel<EzBarState> {
  readonly kind = 'ez-bar'
  readonly initial: EzBarState = { center: [0, 0.9, 0.2], axis: [1, 0, 0], up: [0, 1, 0] }
  readonly plates: number[]
  constructor(cfg: { plates?: number[] } = {}) {
    this.plates = cfg.plates ?? [10]
  }
  private local(s: EzBarState, p: V3): V3 {
    const m = barMatrix(s.center, s.axis ?? [1, 0, 0], s.up ?? [0, 1, 0])
    const v = new THREE.Vector3(...p).applyMatrix4(m)
    return [v.x, v.y, v.z]
  }
  private dir(s: EzBarState, d: V3): V3 {
    const m = barMatrix([0, 0, 0], s.axis ?? [1, 0, 0], s.up ?? [0, 1, 0])
    const v = new THREE.Vector3(...d).applyMatrix4(m)
    return normalize([v.x, v.y, v.z])
  }
  anchors(s: EzBarState): Record<string, Anchor> {
    const out: Record<string, Anchor> = {}
    const seg = (i: number, sign: 1 | -1): Anchor => {
      const [x0, z0] = EZ_PROFILE[i]
      const [x1, z1] = EZ_PROFILE[i + 1]
      const p: V3 = [(sign * (x0 + x1)) / 2, 0, (z0 + z1) / 2]
      return { p: this.local(s, p), axis: this.dir(s, [sign * (x1 - x0), 0, z1 - z0]) }
    }
    out.gripCloseL = seg(1, 1)
    out.gripCloseR = seg(1, -1)
    out.gripWideL = seg(3, 1)
    out.gripWideR = seg(3, -1)
    out.center = { p: s.center, axis: this.dir(s, [1, 0, 0]) }
    return out
  }
  bounds(s: EzBarState): Bounds {
    const r = 0.62
    return { min: sub(s.center, [r, r, r]), max: add(s.center, [r, r, r]) }
  }
  build(): PropView<EzBarState> {
    const mats = createMaterials()
    const b = new PartBuilder()
    const X: V3 = [1, 0, 0]
    for (const sign of [-1, 1]) {
      for (let i = 0; i < EZ_PROFILE.length - 1; i++) {
        const [x0, z0] = EZ_PROFILE[i]
        const [x1, z1] = EZ_PROFILE[i + 1]
        b.add('chrome', geo.rod([sign * x0, 0, z0], [sign * x1, 0, z1], 0.014, 18))
        b.add('chrome', ellipsoidJoint([sign * x1, 0, z1]))
      }
      b.add('steel', geo.disc([sign * 0.37, 0, 0], X, 0.026, 0.02, 24))
      b.add('chrome', geo.rod([sign * 0.38, 0, 0], [sign * 0.6, 0, 0], 0.025, 24))
      let x = 0.385
      for (const kg of this.plates) {
        const p = plateSpec(kg)
        addPlate(b, [sign * (x + p.t / 2), 0, 0], X, kg)
        x += p.t + 0.002
      }
      b.add('frameLight', geo.disc([sign * (x + 0.012), 0, 0], X, 0.034, 0.024, 24))
    }
    const root = b.build(mats, 'ez-bar')
    root.matrixAutoUpdate = false
    return view<EzBarState>(root, mats, (s) => {
      root.matrix.copy(barMatrix(s.center, s.axis ?? [1, 0, 0], s.up ?? [0, 1, 0]))
      root.matrixWorldNeedsUpdate = true
    })
  }
}

function ellipsoidJoint(c: V3): THREE.BufferGeometry {
  const g = new THREE.SphereGeometry(0.014, 14, 10)
  g.translate(c[0], c[1], c[2])
  return g
}
