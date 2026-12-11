/**
 * Equipment authoring kit: materials, a PartBuilder that merges static parts
 * per material (few draw calls), oriented primitives, and the `Assembly` base
 * class every prop extends.
 *
 * Assemblies are modelled in LOCAL coordinates: origin on the floor, +Y up,
 * +Z = the direction the USER faces when using the machine normally, +X = the
 * user's left. `position` + `yaw` place the assembly in the world.
 */
import * as THREE from 'three'
import { RoundedBoxGeometry } from 'three/examples/jsm/geometries/RoundedBoxGeometry.js'
import { mergeGeometries } from 'three/examples/jsm/utils/BufferGeometryUtils.js'
import { type Frame, type V3, DEG, add, cross, dirToWorld, dist, normalize, rotateLocal, scale, sub, toWorld } from '../rig/math'
import { stripToPN } from '../rig/geometry'
import type { Anchor, Bounds, PropModel, PropView } from './types'

/* ───────────────────────── Materials ───────────────────────── */

export type MatKey =
  | 'frame'
  | 'frameLight'
  | 'upholstery'
  | 'chrome'
  | 'steel'
  | 'rubber'
  | 'cable'
  | 'rope'
  | 'stack'
  | 'foam'
  | 'mat'
  | 'rimBlue'
  | 'rimYellow'
  | 'rimGreen'
  | 'rimRed'
  | 'rimWhite'

export type Materials = Record<MatKey, THREE.MeshStandardMaterial>

export function createMaterials(): Materials {
  const m = (color: string, roughness: number, metalness = 0) => new THREE.MeshStandardMaterial({ color, roughness, metalness })
  return {
    frame: m('#50555d', 0.55, 0.08),
    frameLight: m('#6a7079', 0.5, 0.1),
    upholstery: m('#6c7077', 0.8, 0),
    chrome: m('#d2d5da', 0.28, 0.85),
    steel: m('#9ea3aa', 0.34, 0.75),
    rubber: m('#303135', 0.82, 0),
    cable: m('#26272a', 0.55, 0.2),
    rope: m('#3a3c41', 0.95, 0),
    stack: m('#5a5e66', 0.48, 0.12),
    foam: m('#62666d', 0.9, 0),
    mat: m('#3b3d41', 0.98, 0),
    rimBlue: m('#41618f', 0.6, 0.1),
    rimYellow: m('#b39a3e', 0.6, 0.1),
    rimGreen: m('#4f7a55', 0.6, 0.1),
    rimRed: m('#9a4237', 0.6, 0.1),
    rimWhite: m('#b9b9b6', 0.6, 0.1),
  }
}

/* ───────────────────────── Geometry primitives ───────────────────────── */

const tmpM = new THREE.Matrix4()

/** Matrix whose local Y maps to (b − a), local X toward `xHint` (orthogonalised), centred between a and b. */
function alongMatrix(a: V3, b: V3, xHint?: V3): THREE.Matrix4 {
  const y = normalize(sub(b, a))
  let hint: V3 = xHint ?? (Math.abs(y[0]) < 0.9 ? [1, 0, 0] : [0, 0, 1])
  let x = sub(hint, scale(y, hint[0] * y[0] + hint[1] * y[1] + hint[2] * y[2]))
  if (Math.hypot(...x) < 1e-4) {
    hint = Math.abs(y[1]) < 0.9 ? [0, 1, 0] : [0, 0, 1]
    x = sub(hint, scale(y, hint[0] * y[0] + hint[1] * y[1] + hint[2] * y[2]))
  }
  x = normalize(x)
  const z = cross(x, y)
  const c = scale(add(a, b), 0.5)
  return new THREE.Matrix4().set(x[0], y[0], z[0], c[0], x[1], y[1], z[1], c[1], x[2], y[2], z[2], c[2], 0, 0, 0, 1)
}

export const geo = {
  /** Rounded box centred at c with full size s, rotated by Euler degrees. */
  box(c: V3, s: V3, radius = 0.006, rotDeg: V3 = [0, 0, 0]): THREE.BufferGeometry {
    const r = Math.min(radius, s[0] / 2 - 1e-4, s[1] / 2 - 1e-4, s[2] / 2 - 1e-4)
    const g = new RoundedBoxGeometry(s[0], s[1], s[2], 2, Math.max(r, 1e-4))
    tmpM.makeRotationFromEuler(new THREE.Euler(rotDeg[0] * DEG, rotDeg[1] * DEG, rotDeg[2] * DEG)).setPosition(c[0], c[1], c[2])
    g.applyMatrix4(tmpM)
    return g
  },
  /** Rectangular tube from a to b with cross-section w × d (w measured along `widthDir`). */
  tube(a: V3, b: V3, w = 0.06, d = 0.06, widthDir?: V3, radius = 0.008): THREE.BufferGeometry {
    const L = dist(a, b)
    const g = new RoundedBoxGeometry(w, L, d, 2, Math.min(radius, w / 2 - 1e-4, d / 2 - 1e-4))
    g.applyMatrix4(alongMatrix(a, b, widthDir))
    return g
  },
  /** Square tube shorthand (graphite frame member). */
  beam(a: V3, b: V3, size = 0.07, widthDir?: V3): THREE.BufferGeometry {
    return geo.tube(a, b, size, size, widthDir, 0.009)
  },
  /** Round bar / cylinder from a to b. */
  rod(a: V3, b: V3, r: number, segs = 20, rb = r): THREE.BufferGeometry {
    const g = new THREE.CylinderGeometry(rb, r, dist(a, b), segs, 1, false)
    g.applyMatrix4(alongMatrix(a, b))
    return g
  },
  /** Disc (short cylinder) centred at c with axis direction. */
  disc(c: V3, axis: V3, r: number, thickness: number, segs = 40): THREE.BufferGeometry {
    const h = scale(normalize(axis), thickness / 2)
    return geo.rod(sub(c, h), add(c, h), r, segs)
  },
  /** Torus ring centred at c around axis. */
  ring(c: V3, axis: V3, r: number, tube: number, segs = 40): THREE.BufferGeometry {
    const g = new THREE.TorusGeometry(r, tube, 10, segs)
    // torus lies in XY with axis Z → rotate Z to axis
    const q = new THREE.Quaternion().setFromUnitVectors(new THREE.Vector3(0, 0, 1), new THREE.Vector3(...normalize(axis)))
    g.applyMatrix4(new THREE.Matrix4().makeRotationFromQuaternion(q).setPosition(c[0], c[1], c[2]))
    return g
  },
  /** Foam roller pad: capsule-ish cylinder from a to b. */
  roller(a: V3, b: V3, r: number): THREE.BufferGeometry {
    const L = dist(a, b)
    const pts: THREE.Vector2[] = []
    const e = r * 0.35
    const n = 6
    pts.push(new THREE.Vector2(0.0001, -L / 2))
    for (let i = 0; i <= n; i++) {
      const t = (i / n) * (Math.PI / 2)
      pts.push(new THREE.Vector2(r - e + e * Math.sin(t), -L / 2 + e - e * Math.cos(t)))
    }
    for (let i = 0; i <= n; i++) {
      const t = (i / n) * (Math.PI / 2)
      pts.push(new THREE.Vector2(r - e + e * Math.cos(t), L / 2 - e + e * Math.sin(t)))
    }
    pts.push(new THREE.Vector2(0.0001, L / 2))
    const g = new THREE.LatheGeometry(pts, 32)
    g.applyMatrix4(alongMatrix(a, b))
    return g
  },
  /** Upholstered pad: a soft rounded slab (top surface at `top`, normal `n`, long axis `along`). */
  pad(top: V3, n: V3, along: V3, length: number, width: number, thickness = 0.065): THREE.BufferGeometry {
    const Y = normalize(n)
    const Z = normalize(along)
    const X = normalize(cross(Y, Z))
    const c = sub(top, scale(Y, thickness / 2))
    const g = new RoundedBoxGeometry(width, thickness, length, 3, Math.min(0.022, thickness / 2 - 1e-3))
    const m = new THREE.Matrix4().set(X[0], Y[0], Z[0], c[0], X[1], Y[1], Z[1], c[1], X[2], Y[2], Z[2], c[2], 0, 0, 0, 1)
    g.applyMatrix4(m)
    return g
  },
}

/* ───────────────────────── Weight plates ───────────────────────── */

export interface PlateSpec {
  kg: number
  r: number
  t: number
  rim: MatKey
}
export const PLATES: Record<number, PlateSpec> = {
  25: { kg: 25, r: 0.225, t: 0.042, rim: 'rimRed' },
  20: { kg: 20, r: 0.225, t: 0.036, rim: 'rimBlue' },
  15: { kg: 15, r: 0.2, t: 0.033, rim: 'rimYellow' },
  10: { kg: 10, r: 0.165, t: 0.03, rim: 'rimGreen' },
  5: { kg: 5, r: 0.115, t: 0.026, rim: 'rimWhite' },
  2.5: { kg: 2.5, r: 0.095, t: 0.021, rim: 'rimRed' },
}
export function plateSpec(kg: number): PlateSpec {
  return PLATES[kg] ?? PLATES[20]
}

/** Add a weight plate (rubber disc, recessed face, hub, thin coloured rim) to a builder. */
export function addPlate(b: PartBuilder, c: V3, axis: V3, kg: number) {
  const p = plateSpec(kg)
  const ax = normalize(axis)
  b.add('rubber', geo.disc(c, ax, p.r, p.t, 56))
  b.add('rubber', geo.ring(c, ax, p.r - 0.006, p.t / 2 + 0.0005, 56))
  b.add('steel', geo.disc(c, ax, 0.04, p.t + 0.004, 28))
  b.add(p.rim, geo.ring(add(c, scale(ax, p.t / 2 - 0.0025)), ax, p.r - 0.018, 0.0028, 56))
  b.add(p.rim, geo.ring(add(c, scale(ax, -p.t / 2 + 0.0025)), ax, p.r - 0.018, 0.0028, 56))
}

/* ───────────────────────── PartBuilder ───────────────────────── */

/** Collects geometries per material and merges them into one mesh per material. */
export class PartBuilder {
  private parts = new Map<MatKey, THREE.BufferGeometry[]>()
  add(mat: MatKey, g: THREE.BufferGeometry) {
    const list = this.parts.get(mat) ?? []
    list.push(stripToPN(g))
    this.parts.set(mat, list)
    return this
  }
  /** Merge into a group (one mesh per material). */
  build(mats: Materials, name = 'part'): THREE.Group {
    const group = new THREE.Group()
    group.name = name
    for (const [key, list] of this.parts) {
      const merged = list.length === 1 ? list[0] : mergeGeometries(list, false)
      if (!merged) continue
      const mesh = new THREE.Mesh(merged, mats[key])
      mesh.castShadow = true
      mesh.receiveShadow = true
      mesh.name = `${name}:${key}`
      group.add(mesh)
    }
    return group
  }
}

/** Dispose all geometries and materials under an object (views own their materials). */
export function disposeTree(o: THREE.Object3D) {
  o.traverse((c) => {
    const m = c as THREE.Mesh
    if (m.geometry && m.geometry !== UNIT_GEOMETRIES.cylinder) m.geometry.dispose()
    const mat = m.material
    if (mat) for (const x of Array.isArray(mat) ? mat : [mat]) x.dispose()
  })
}

/** Shared unit geometries (never disposed). */
export const UNIT_GEOMETRIES = { cylinder: new THREE.CylinderGeometry(1, 1, 1, 12, 1) }

/** Place a unit cylinder (height 1 along Y, radius 1) between a and b with radius r. */
export function stretchBetween(mesh: THREE.Object3D, a: V3, b: V3, r: number) {
  const d = sub(b, a)
  const L = Math.hypot(d[0], d[1], d[2])
  mesh.position.set((a[0] + b[0]) / 2, (a[1] + b[1]) / 2, (a[2] + b[2]) / 2)
  const dir = L > 1e-9 ? new THREE.Vector3(d[0] / L, d[1] / L, d[2] / L) : new THREE.Vector3(0, 1, 0)
  mesh.quaternion.setFromUnitVectors(new THREE.Vector3(0, 1, 0), dir)
  mesh.scale.set(r, Math.max(L, 1e-5), r)
}

/* ───────────────────────── Assembly base ───────────────────────── */

export interface Placement {
  /** Floor position of the assembly origin. */
  position?: V3
  /** Rotation about world Y, degrees (0 = the user faces +Z). */
  yaw?: number
}

/**
 * Base for equipment. Subclasses implement local-space anchors and geometry;
 * the base class handles placement, world anchors and bounds.
 */
export abstract class Assembly<S> implements PropModel<S> {
  abstract readonly kind: string
  abstract readonly initial: S
  readonly occluder: boolean = false
  /** World frame of the assembly (origin on the floor). */
  readonly frame: Frame

  constructor(place: Placement = {}) {
    const p = place.position ?? [0, 0, 0]
    this.frame = rotateLocal({ o: p, x: [1, 0, 0], y: [0, 1, 0], z: [0, 0, 1] }, 'y', (place.yaw ?? 0) * DEG)
  }

  /** Local → world point. */
  w(p: V3): V3 {
    return toWorld(this.frame, p)
  }
  /** Local → world direction. */
  wd(d: V3): V3 {
    return dirToWorld(this.frame, d)
  }
  protected wa(a: Anchor): Anchor {
    return { p: this.w(a.p), axis: a.axis && this.wd(a.axis), normal: a.normal && this.wd(a.normal) }
  }

  protected abstract localAnchors(state: S): Record<string, Anchor>
  /** Local-space bounding box. */
  protected abstract localBounds(state: S): Bounds

  anchors(state: S): Record<string, Anchor> {
    const out: Record<string, Anchor> = {}
    for (const [k, a] of Object.entries(this.localAnchors(state))) out[k] = this.wa(a)
    return out
  }

  bounds(state: S): Bounds {
    const b = this.localBounds(state)
    const min: [number, number, number] = [Infinity, Infinity, Infinity]
    const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
    for (let i = 0; i < 8; i++) {
      const q = this.w([i & 1 ? b.max[0] : b.min[0], i & 2 ? b.max[1] : b.min[1], i & 4 ? b.max[2] : b.min[2]])
      for (let k = 0; k < 3; k++) {
        min[k] = Math.min(min[k], q[k])
        max[k] = Math.max(max[k], q[k])
      }
    }
    return { min, max }
  }

  /** Build the view: a group placed at the assembly frame + subclass content. */
  build(): PropView<S> {
    const mats = createMaterials()
    const root = new THREE.Group()
    root.name = this.kind
    const f = this.frame
    root.matrixAutoUpdate = false
    root.matrix.set(f.x[0], f.y[0], f.z[0], f.o[0], f.x[1], f.y[1], f.z[1], f.o[1], f.x[2], f.y[2], f.z[2], f.o[2], 0, 0, 0, 1)
    const update = this.buildView(root, mats)
    update(this.initial)
    return {
      object3d: root,
      update,
      dispose: () => {
        disposeTree(root)
        for (const m of Object.values(mats)) m.dispose()
      },
    }
  }

  /** Populate `root` (local coordinates) and return the per-frame updater. */
  protected abstract buildView(root: THREE.Group, mats: Materials): (state: S) => void
}

/** Convert a world point into an assembly's local space. */
export function worldToLocal(a: { frame: Frame }, p: V3): V3 {
  const d = sub(p, a.frame.o)
  return [d[0] * a.frame.x[0] + d[1] * a.frame.x[1] + d[2] * a.frame.x[2], d[0] * a.frame.y[0] + d[1] * a.frame.y[1] + d[2] * a.frame.y[2], d[0] * a.frame.z[0] + d[1] * a.frame.z[1] + d[2] * a.frame.z[2]]
}
export function worldDirToLocal(a: { frame: Frame }, d: V3): V3 {
  return [d[0] * a.frame.x[0] + d[1] * a.frame.x[1] + d[2] * a.frame.x[2], d[0] * a.frame.y[0] + d[1] * a.frame.y[1] + d[2] * a.frame.y[2], d[0] * a.frame.z[0] + d[1] * a.frame.z[1] + d[2] * a.frame.z[2]]
}
