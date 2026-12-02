/**
 * Low-level procedural geometry helpers shared by the mannequin and the props.
 * Everything returns indexed BufferGeometries with position + normal only.
 */
import * as THREE from 'three'
import type { V3 } from './math'

/**
 * Loft a list of closed rings (each ring = N points, same N) into a surface.
 * Ring vertices are shared around the loop so normals are smooth across the
 * seam. Winding is fixed automatically so normals point away from the ring
 * centres. Degenerate first/last rings act as pointed/rounded caps.
 */
export function loftRings(rings: V3[][], caps = false): THREE.BufferGeometry {
  const nR = rings.length
  const n = rings[0].length
  const pos = new Float32Array(nR * n * 3)
  for (let i = 0; i < nR; i++) {
    for (let j = 0; j < n; j++) {
      const p = rings[i][j]
      const o = (i * n + j) * 3
      pos[o] = p[0]
      pos[o + 1] = p[1]
      pos[o + 2] = p[2]
    }
  }
  // orientation test on the widest ring
  let best = 0
  let bestR = -1
  for (let i = 0; i < nR - 1; i++) {
    const c = ringCenter(rings[i])
    const r = Math.hypot(rings[i][0][0] - c[0], rings[i][0][1] - c[1], rings[i][0][2] - c[2])
    if (r > bestR) {
      bestR = r
      best = i
    }
  }
  const a = rings[best][0]
  const b = rings[best + 1][0]
  const c = rings[best][1]
  const nx = (b[1] - a[1]) * (c[2] - a[2]) - (b[2] - a[2]) * (c[1] - a[1])
  const ny = (b[2] - a[2]) * (c[0] - a[0]) - (b[0] - a[0]) * (c[2] - a[2])
  const nz = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
  const cen = ringCenter(rings[best])
  const flip = nx * (a[0] - cen[0]) + ny * (a[1] - cen[1]) + nz * (a[2] - cen[2]) < 0
  const idx: number[] = []
  for (let i = 0; i < nR - 1; i++) {
    for (let j = 0; j < n; j++) {
      const j2 = (j + 1) % n
      const v00 = i * n + j
      const v10 = (i + 1) * n + j
      const v01 = i * n + j2
      const v11 = (i + 1) * n + j2
      if (!flip) {
        idx.push(v00, v10, v01, v01, v10, v11)
      } else {
        idx.push(v00, v01, v10, v01, v11, v10)
      }
    }
  }
  let posOut: Float32Array = pos
  if (caps) {
    const c0 = ringCenter(rings[0])
    const c1 = ringCenter(rings[nR - 1])
    posOut = new Float32Array(pos.length + 6)
    posOut.set(pos)
    const a0 = nR * n
    const a1 = a0 + 1
    posOut.set(c0, a0 * 3)
    posOut.set(c1, a1 * 3)
    const last = (nR - 1) * n
    for (let j = 0; j < n; j++) {
      const j2 = (j + 1) % n
      if (!flip) {
        idx.push(a0, j, j2) // start cap faces backward
        idx.push(a1, last + j2, last + j)
      } else {
        idx.push(a0, j2, j)
        idx.push(a1, last + j, last + j2)
      }
    }
  }
  const g = new THREE.BufferGeometry()
  g.setAttribute('position', new THREE.BufferAttribute(posOut, 3))
  g.setIndex(idx)
  g.computeVertexNormals()
  return g
}

function ringCenter(r: V3[]): V3 {
  let x = 0
  let y = 0
  let z = 0
  for (const p of r) {
    x += p[0]
    y += p[1]
    z += p[2]
  }
  return [x / r.length, y / r.length, z / r.length]
}

/** Superellipse point on a unit cross-section: exponent n (2 = ellipse, higher = boxier). */
export function superXY(theta: number, n: number): [number, number] {
  const c = Math.cos(theta)
  const s = Math.sin(theta)
  const e = 2 / n
  return [Math.sign(c) * Math.pow(Math.abs(c), e), Math.sign(s) * Math.pow(Math.abs(s), e)]
}

/** Ellipsoid (optionally tapered / superellipsoid) centred at c with radii r and Euler rotation (deg, XYZ). */
export function ellipsoid(
  c: V3,
  r: V3,
  rotDeg: V3 = [0, 0, 0],
  opts: { w?: number; h?: number; taper?: number; n?: number } = {},
): THREE.BufferGeometry {
  const w = opts.w ?? 24
  const h = opts.h ?? 16
  const g = new THREE.SphereGeometry(1, w, h)
  g.deleteAttribute('uv')
  const p = g.attributes.position as THREE.BufferAttribute
  const taper = opts.taper ?? 0
  const n = opts.n ?? 2
  for (let i = 0; i < p.count; i++) {
    let x = p.getX(i)
    let y = p.getY(i)
    let z = p.getZ(i)
    if (n !== 2) {
      const e = 2 / n
      x = Math.sign(x) * Math.pow(Math.abs(x), e)
      y = Math.sign(y) * Math.pow(Math.abs(y), e)
      z = Math.sign(z) * Math.pow(Math.abs(z), e)
    }
    const k = 1 - taper * y // taper: + narrows toward +y
    p.setXYZ(i, x * r[0] * k, y * r[1], z * r[2] * k)
  }
  g.computeVertexNormals()
  const m = new THREE.Matrix4().makeRotationFromEuler(new THREE.Euler(rotDeg[0] * DEG, rotDeg[1] * DEG, rotDeg[2] * DEG))
  m.setPosition(c[0], c[1], c[2])
  g.applyMatrix4(m)
  return g
}
const DEG = Math.PI / 180

/**
 * Sweep a cross-section along a Catmull-Rom centreline.
 * section(s) returns [halfWidth, halfThickness, exponent]; the width axis is
 * `widthAxis` (projected ⟂ tangent) when given, else parallel-transported.
 * Ends are closed with rounded caps.
 */
export function sweep(
  points: V3[],
  section: (s: number) => [number, number, number],
  opts: { segments?: number; radial?: number; widthAxis?: V3; capRings?: number } = {},
): THREE.BufferGeometry {
  const segs = opts.segments ?? 16
  const radial = opts.radial ?? 16
  const capRings = opts.capRings ?? 4
  const curve = new THREE.CatmullRomCurve3(points.map((p) => new THREE.Vector3(p[0], p[1], p[2])), false, 'centripetal')
  const frames = curve.computeFrenetFrames(segs, false)
  const rings: V3[][] = []
  const tmpU = new THREE.Vector3()
  const tmpV = new THREE.Vector3()
  const ringAt = (s: number, i: number, scaleK: number, shift: number): V3[] => {
    const c = curve.getPointAt(s)
    const t = curve.getTangentAt(s)
    if (shift !== 0) c.addScaledVector(t, shift)
    if (opts.widthAxis) {
      tmpU.set(opts.widthAxis[0], opts.widthAxis[1], opts.widthAxis[2])
      tmpU.addScaledVector(t, -tmpU.dot(t)).normalize()
      tmpV.crossVectors(t, tmpU).normalize()
    } else {
      tmpU.copy(frames.binormals[i])
      tmpV.copy(frames.normals[i])
    }
    const [a, b, n] = section(s)
    const ring: V3[] = []
    for (let j = 0; j < radial; j++) {
      const th = (j / radial) * Math.PI * 2
      const [x, y] = superXY(th, n)
      ring.push([
        c.x + tmpU.x * x * a * scaleK + tmpV.x * y * b * scaleK,
        c.y + tmpU.y * x * a * scaleK + tmpV.y * y * b * scaleK,
        c.z + tmpU.z * x * a * scaleK + tmpV.z * y * b * scaleK,
      ])
    }
    return ring
  }
  // start cap
  const [a0, b0] = section(0)
  const cap0 = Math.min(a0, b0)
  for (let k = capRings; k >= 1; k--) {
    const ang = (k / capRings) * (Math.PI / 2)
    rings.push(ringAt(0, 0, Math.max(Math.cos(ang), 0.02), -Math.sin(ang) * cap0))
  }
  for (let i = 0; i <= segs; i++) rings.push(ringAt(i / segs, i, 1, 0))
  const [a1, b1] = section(1)
  const cap1 = Math.min(a1, b1)
  for (let k = 1; k <= capRings; k++) {
    const ang = (k / capRings) * (Math.PI / 2)
    rings.push(ringAt(1, segs, Math.max(Math.cos(ang), 0.02), Math.sin(ang) * cap1))
  }
  return loftRings(rings)
}

/** Rounded box (superellipsoid) centred at c with half sizes r. */
export function roundedBox(c: V3, r: V3, n = 6, rotDeg: V3 = [0, 0, 0], segs = 20): THREE.BufferGeometry {
  return ellipsoid(c, r, rotDeg, { w: segs, h: Math.max(8, Math.round(segs * 0.6)), n })
}

/** Keep only position + normal (+ index) so geometries can be merged. */
export function stripToPN(g: THREE.BufferGeometry): THREE.BufferGeometry {
  for (const k of Object.keys(g.attributes)) {
    if (k !== 'position' && k !== 'normal') g.deleteAttribute(k)
  }
  if (!g.index) {
    const n = (g.attributes.position as THREE.BufferAttribute).count
    const idx = new Array(n)
    for (let i = 0; i < n; i++) idx[i] = i
    g.setIndex(idx)
  }
  if (!g.attributes.normal) g.computeVertexNormals()
  return g
}
