/**
 * Tiny, allocation-light vector / frame math on plain tuples.
 *
 * The rig and clip API work with `V3 = [x, y, z]` tuples so clip files stay
 * readable and serialisable. three.js types only appear in the renderer.
 *
 * World conventions (see CLIPS.md): Y up, metres, floor at y = 0, the figure's
 * default facing is +Z, the figure's LEFT is +X.
 */

export type V3 = readonly [number, number, number]
export type Quat = readonly [number, number, number, number] // x, y, z, w

export const DEG = Math.PI / 180
export const RAD = 180 / Math.PI

export const ORIGIN: V3 = [0, 0, 0]
export const UP: V3 = [0, 1, 0]
export const DOWN: V3 = [0, -1, 0]
export const X_AXIS: V3 = [1, 0, 0]
export const Y_AXIS: V3 = [0, 1, 0]
export const Z_AXIS: V3 = [0, 0, 1]

export const v3 = (x = 0, y = 0, z = 0): V3 => [x, y, z]
export const add = (a: V3, b: V3): V3 => [a[0] + b[0], a[1] + b[1], a[2] + b[2]]
export const sub = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
export const scale = (a: V3, s: number): V3 => [a[0] * s, a[1] * s, a[2] * s]
export const neg = (a: V3): V3 => [-a[0], -a[1], -a[2]]
/** a + b * s */
export const addScaled = (a: V3, b: V3, s: number): V3 => [a[0] + b[0] * s, a[1] + b[1] * s, a[2] + b[2] * s]
export const dot = (a: V3, b: V3): number => a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
export const cross = (a: V3, b: V3): V3 => [
  a[1] * b[2] - a[2] * b[1],
  a[2] * b[0] - a[0] * b[2],
  a[0] * b[1] - a[1] * b[0],
]
export const len = (a: V3): number => Math.hypot(a[0], a[1], a[2])
export const dist = (a: V3, b: V3): number => Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2])
export const lerp = (a: V3, b: V3, t: number): V3 => [
  a[0] + (b[0] - a[0]) * t,
  a[1] + (b[1] - a[1]) * t,
  a[2] + (b[2] - a[2]) * t,
]
export const mid = (a: V3, b: V3): V3 => lerp(a, b, 0.5)
export const mix = (a: number, b: number, t: number): number => a + (b - a) * t
export const clamp = (x: number, lo: number, hi: number): number => (x < lo ? lo : x > hi ? hi : x)
export const clamp01 = (x: number): number => clamp(x, 0, 1)
export const isFiniteV = (a: V3): boolean => Number.isFinite(a[0]) && Number.isFinite(a[1]) && Number.isFinite(a[2])

/** Sum of weighted vectors: Σ vᵢ·wᵢ */
export function combine(...terms: [V3, number][]): V3 {
  let x = 0
  let y = 0
  let z = 0
  for (const [v, w] of terms) {
    x += v[0] * w
    y += v[1] * w
    z += v[2] * w
  }
  return [x, y, z]
}

export function normalize(a: V3, fallback: V3 = Y_AXIS): V3 {
  const l = len(a)
  if (l < 1e-9 || !Number.isFinite(l)) return fallback
  return [a[0] / l, a[1] / l, a[2] / l]
}

/** Component of `v` perpendicular to unit vector `n`. */
export const rejectFrom = (v: V3, n: V3): V3 => addScaled(v, n, -dot(v, n))
/** Projection of `v` on unit vector `n`. */
export const projectOn = (v: V3, n: V3): V3 => scale(n, dot(v, n))

/** Unsigned angle between two vectors, radians. */
export function angleBetween(a: V3, b: V3): number {
  const la = len(a)
  const lb = len(b)
  if (la < 1e-9 || lb < 1e-9) return 0
  return Math.acos(clamp(dot(a, b) / (la * lb), -1, 1))
}

/** Signed angle (radians) rotating `from` onto `to` about `axis` (both projected ⟂ axis). */
export function signedAngle(from: V3, to: V3, axis: V3): number {
  const a = normalize(rejectFrom(from, axis))
  const b = normalize(rejectFrom(to, axis))
  return Math.atan2(dot(cross(a, b), axis), dot(a, b))
}

/** Rodrigues rotation of `v` about unit `axis` by `rad`. */
export function rotateAxis(v: V3, axis: V3, rad: number): V3 {
  const c = Math.cos(rad)
  const s = Math.sin(rad)
  const k = axis
  const kxv = cross(k, v)
  const kdv = dot(k, v)
  return [
    v[0] * c + kxv[0] * s + k[0] * kdv * (1 - c),
    v[1] * c + kxv[1] * s + k[1] * kdv * (1 - c),
    v[2] * c + kxv[2] * s + k[2] * kdv * (1 - c),
  ]
}

/** Any unit vector perpendicular to `n`. */
export function anyPerpendicular(n: V3): V3 {
  const a: V3 = Math.abs(n[1]) < 0.9 ? Y_AXIS : X_AXIS
  return normalize(cross(n, a))
}

/* ───────────────────────── Frames ───────────────────────── */

/**
 * An orthonormal right-handed frame (x × y = z) with an origin.
 * Every rig segment is described by one. `x`, `y`, `z` are world-space unit
 * vectors of the segment's local axes.
 */
export interface Frame {
  o: V3
  x: V3
  y: V3
  z: V3
}

export const IDENTITY_FRAME: Frame = { o: ORIGIN, x: X_AXIS, y: Y_AXIS, z: Z_AXIS }

/** Build a frame from its Y axis (exact) and a Z hint (orthogonalised). */
export function frameFromYZ(o: V3, yDir: V3, zHint: V3, xFallback: V3 = X_AXIS): Frame {
  const y = normalize(yDir)
  let x = cross(y, zHint)
  if (len(x) < 1e-6) x = cross(y, cross(xFallback, y))
  x = normalize(x)
  const z = cross(x, y)
  return { o, x, y, z }
}

/** Build a frame from its Z axis (exact) and a Y hint (orthogonalised). */
export function frameFromZY(o: V3, zDir: V3, yHint: V3): Frame {
  const z = normalize(zDir)
  let x = cross(yHint, z)
  if (len(x) < 1e-6) x = anyPerpendicular(z)
  x = normalize(x)
  const y = cross(z, x)
  return { o, x, y, z }
}

export const toWorld = (f: Frame, p: V3): V3 => [
  f.o[0] + f.x[0] * p[0] + f.y[0] * p[1] + f.z[0] * p[2],
  f.o[1] + f.x[1] * p[0] + f.y[1] * p[1] + f.z[1] * p[2],
  f.o[2] + f.x[2] * p[0] + f.y[2] * p[1] + f.z[2] * p[2],
]
export const dirToWorld = (f: Frame, d: V3): V3 => [
  f.x[0] * d[0] + f.y[0] * d[1] + f.z[0] * d[2],
  f.x[1] * d[0] + f.y[1] * d[1] + f.z[1] * d[2],
  f.x[2] * d[0] + f.y[2] * d[1] + f.z[2] * d[2],
]
export function toLocal(f: Frame, p: V3): V3 {
  const d = sub(p, f.o)
  return [dot(d, f.x), dot(d, f.y), dot(d, f.z)]
}
export const dirToLocal = (f: Frame, d: V3): V3 => [dot(d, f.x), dot(d, f.y), dot(d, f.z)]

/** Rotate a frame about one of its own local axes (intrinsic rotation). */
export function rotateLocal(f: Frame, axis: 'x' | 'y' | 'z', rad: number): Frame {
  if (rad === 0) return f
  const a = f[axis]
  return {
    o: f.o,
    x: axis === 'x' ? f.x : rotateAxis(f.x, a, rad),
    y: axis === 'y' ? f.y : rotateAxis(f.y, a, rad),
    z: axis === 'z' ? f.z : rotateAxis(f.z, a, rad),
  }
}

/** Translate a frame by a local offset. */
export const offsetLocal = (f: Frame, p: V3): Frame => ({ ...f, o: toWorld(f, p) })

/** Column-major 4×4 matrix (three.js `Matrix4.elements` order). */
export function frameToMatrixArray(f: Frame, out: number[] | Float32Array = new Array(16)): number[] | Float32Array {
  out[0] = f.x[0]
  out[1] = f.x[1]
  out[2] = f.x[2]
  out[3] = 0
  out[4] = f.y[0]
  out[5] = f.y[1]
  out[6] = f.y[2]
  out[7] = 0
  out[8] = f.z[0]
  out[9] = f.z[1]
  out[10] = f.z[2]
  out[11] = 0
  out[12] = f.o[0]
  out[13] = f.o[1]
  out[14] = f.o[2]
  out[15] = 1
  return out
}

/* ───────────────────────── Quaternions ───────────────────────── */

export function quatFromFrame(f: Frame): Quat {
  const m00 = f.x[0]
  const m01 = f.y[0]
  const m02 = f.z[0]
  const m10 = f.x[1]
  const m11 = f.y[1]
  const m12 = f.z[1]
  const m20 = f.x[2]
  const m21 = f.y[2]
  const m22 = f.z[2]
  const tr = m00 + m11 + m22
  if (tr > 0) {
    const s = 0.5 / Math.sqrt(tr + 1)
    return [(m21 - m12) * s, (m02 - m20) * s, (m10 - m01) * s, 0.25 / s]
  } else if (m00 > m11 && m00 > m22) {
    const s = 2 * Math.sqrt(1 + m00 - m11 - m22)
    return [0.25 * s, (m01 + m10) / s, (m02 + m20) / s, (m21 - m12) / s]
  } else if (m11 > m22) {
    const s = 2 * Math.sqrt(1 + m11 - m00 - m22)
    return [(m01 + m10) / s, 0.25 * s, (m12 + m21) / s, (m02 - m20) / s]
  }
  const s = 2 * Math.sqrt(1 + m22 - m00 - m11)
  return [(m02 + m20) / s, (m12 + m21) / s, 0.25 * s, (m10 - m01) / s]
}

export function quatRotate(q: Quat, v: V3): V3 {
  const [x, y, z, w] = q
  const ix = w * v[0] + y * v[2] - z * v[1]
  const iy = w * v[1] + z * v[0] - x * v[2]
  const iz = w * v[2] + x * v[1] - y * v[0]
  const iw = -x * v[0] - y * v[1] - z * v[2]
  return [
    ix * w + iw * -x + iy * -z - iz * -y,
    iy * w + iw * -y + iz * -x - ix * -z,
    iz * w + iw * -z + ix * -y - iy * -x,
  ]
}

export function frameFromQuat(o: V3, q: Quat): Frame {
  return { o, x: quatRotate(q, X_AXIS), y: quatRotate(q, Y_AXIS), z: quatRotate(q, Z_AXIS) }
}

export function quatSlerp(a: Quat, b: Quat, t: number): Quat {
  let [bx, by, bz, bw] = b
  let cos = a[0] * bx + a[1] * by + a[2] * bz + a[3] * bw
  if (cos < 0) {
    cos = -cos
    bx = -bx
    by = -by
    bz = -bz
    bw = -bw
  }
  let k0: number
  let k1: number
  if (cos > 0.9995) {
    k0 = 1 - t
    k1 = t
  } else {
    const th = Math.acos(cos)
    const s = Math.sin(th)
    k0 = Math.sin((1 - t) * th) / s
    k1 = Math.sin(t * th) / s
  }
  const r: [number, number, number, number] = [
    a[0] * k0 + bx * k1,
    a[1] * k0 + by * k1,
    a[2] * k0 + bz * k1,
    a[3] * k0 + bw * k1,
  ]
  const l = Math.hypot(r[0], r[1], r[2], r[3]) || 1
  return [r[0] / l, r[1] / l, r[2] / l, r[3] / l]
}

/** Interpolate two frames (origin lerp + rotation slerp). */
export function lerpFrame(a: Frame, b: Frame, t: number): Frame {
  return frameFromQuat(lerp(a.o, b.o, t), quatSlerp(quatFromFrame(a), quatFromFrame(b), t))
}

/* ───────────────────────── Scalars & easing ───────────────────────── */

export const smoothstep = (x: number): number => {
  const t = clamp01(x)
  return t * t * (3 - 2 * t)
}
export const smootherstep = (x: number): number => {
  const t = clamp01(x)
  return t * t * t * (t * (t * 6 - 15) + 10)
}
export const easeInOutSine = (x: number): number => -(Math.cos(Math.PI * clamp01(x)) - 1) / 2

/** Map x from [a, b] to [0, 1] (clamped). */
export const remap01 = (x: number, a: number, b: number): number => (b === a ? 0 : clamp01((x - a) / (b - a)))
