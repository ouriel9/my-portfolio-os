/**
 * What a pose still draws on top of the image, projected with the still's own camera (pure:
 * no three.js). All 2D output is in image units: x, y in [0, 1] across the square image, y down.
 *
 *  - ring   a highlighted joint / landmark (`hidden` when the body is between it and the camera:
 *           drawn dashed);
 *  - angle  the interior angle at an ANGLE_JOINT, measured in 3D (rig/landmarks ANGLE_JOINTS:
 *           shoulder = trunk axis ↔ upper arm, elbow = upper arm ↔ forearm, wrist = forearm ↔
 *           hand, hip = trunk ↔ thigh, knee = thigh ↔ shank, ankle = shank ↔ sole line), drawn as
 *           the projected 3D arc with its two rays and a "165°" label (nearest 5°);
 *  - level  a horizontal line at the pulley (the clip's cable anchor), shoulder or hip height,
 *           at the depth of the figure (the camera has no roll, so it is level on screen);
 *  - arrow  a motion arrow in the lifter's own frame: forward / back = the way the lifter
 *           faces (the chest direction when lying), in / out = toward / away from the midline,
 *           up / down = the world vertical; when the direction points (almost) at or away from
 *           the camera it becomes a `depth` marker (⊙ toward, ⊗ away) instead. An arrow that
 *           heads for the body's midline (`in`) only takes part of the free space before the
 *           midline, so a left / right pair never meets or overlaps; with too little room it is
 *           drawn outside the joint, pointing at it (→ ●  ● ←). `out` from a joint that has
 *           crossed the midline (crossed hands) crosses it too; when it would run into another
 *           arrow it starts past that arrow's joint, so a pair leaves the hands outward (← ●● →);
 *  - body   the figure's projected bones (not drawn: label placement keeps clear of them).
 *
 * Muscle ids in `highlight` are tinted in the image and get no ring, even where a landmark has
 * the same name (`chest`: use the `sternum` landmark for a ring at the nipple line).
 */
import { type ArrowDir, type LevelAt, MUSCLES, type PoseOverlay } from '@/core/types'
import { ANGLE_JOINTS, POSE_JOINTS, POSE_LANDMARKS, type Landmark, landmark } from '../rig/landmarks'
import { type Frame, RAD, type V3, add, cross, dot, len, normalize, rejectFrom, rotateAxis, scale, sub } from '../rig/math'
import type { JointId, Side, SolvedPose } from '../rig/pose'
import { type StillCamera, focal, metresFor, project } from './camera'

export type P2 = readonly [number, number]

export type StillShape =
  | { kind: 'level'; at: LevelAt; y: number }
  | { kind: 'angle'; joint: string; vertex: P2; arc: P2[]; rays: [P2, P2]; label: P2; degrees: number }
  | { kind: 'arrow'; joint: string; dir: ArrowDir; from: P2; to: P2 }
  | { kind: 'depth'; joint: string; dir: ArrowDir; at: P2; toward: boolean }
  | { kind: 'ring'; name: string; at: P2; hidden: boolean }
  /** Bones as segments with a half-thickness (image units), for label placement only. */
  | { kind: 'body'; bones: Array<readonly [P2, P2, number]> }

export interface OverlayInput {
  solved: SolvedPose
  camera: StillCamera
  /** Joint / landmark names get a ring; anything else (muscle ids, even `chest`; unknown names) is skipped here. */
  highlight?: readonly string[]
  overlays?: readonly PoseOverlay[]
  /** World positions of the clip's cable pulleys in this frame (`pulley`, `pulleyL`, `pulleyR` anchors). */
  pulleys?: readonly V3[]
}

const JOINTS = new Set<string>(POSE_JOINTS)
const LANDMARKS = new Set<string>(POSE_LANDMARKS)
const ANGLES = new Set<string>(ANGLE_JOINTS)
const MUSCLE_IDS = new Set<string>(MUSCLES)

/** World position of a joint or landmark name, or undefined for any other string. */
export function pointOf(s: SolvedPose, name: string): V3 | undefined {
  if (JOINTS.has(name)) return s.joints[name as JointId]
  if (LANDMARKS.has(name)) return landmark(s, name as Landmark)
  return undefined
}

/** The lifter's side a name belongs to ('lElbow' → 'l'), or null on the midline. */
export const sideOf = (name: string): Side | null => (/^[lr][A-Z]/.test(name) ? (name[0] as Side) : null)

/* ───────────────────────── angles ───────────────────────── */

export interface AngleRays {
  vertex: V3
  /** Unit directions of the two segments that meet at the vertex. */
  a: V3
  b: V3
  /** Lengths that bound the arc radius. */
  reach: number
}

/** The two segments of an ANGLE_JOINT (see the file comment), or undefined for other names. */
export function angleRays(s: SolvedPose, joint: string): AngleRays | undefined {
  if (!ANGLES.has(joint)) return undefined
  const side = joint[0] as Side
  const J = s.joints
  const at = (n: string) => J[`${side}${n}` as JointId]
  const dir = (from: V3, to: V3) => normalize(sub(to, from))
  const seg = (a: V3, b: V3) => len(sub(b, a))
  switch (joint.slice(1)) {
    case 'Shoulder': {
      const v = at('Shoulder')
      return { vertex: v, a: scale(s.frames.thorax.y, -1), b: dir(v, at('Elbow')), reach: seg(v, at('Elbow')) }
    }
    case 'Elbow': {
      const v = at('Elbow')
      return { vertex: v, a: dir(v, at('Shoulder')), b: dir(v, at('Wrist')), reach: Math.min(seg(v, at('Shoulder')), seg(v, at('Wrist'))) }
    }
    case 'Wrist': {
      const v = at('Wrist')
      const hand = s.frames[`${side}Hand`]
      return { vertex: v, a: dir(v, at('Elbow')), b: normalize(hand.y), reach: 0.09 }
    }
    case 'Hip': {
      const v = at('Hip')
      return { vertex: v, a: dir(J.pelvis, J.neckBase), b: dir(v, at('Knee')), reach: seg(v, at('Knee')) }
    }
    case 'Knee': {
      const v = at('Knee')
      return { vertex: v, a: dir(v, at('Hip')), b: dir(v, at('Ankle')), reach: Math.min(seg(v, at('Hip')), seg(v, at('Ankle'))) }
    }
    case 'Ankle': {
      const v = at('Ankle')
      return { vertex: v, a: dir(v, at('Knee')), b: dir(at('Heel'), at('Toe')), reach: 0.16 }
    }
  }
  return undefined
}

/** Interior angle between two unit directions, degrees (0–180). */
export function interiorAngle(a: V3, b: V3): number {
  const c = Math.max(-1, Math.min(1, dot(normalize(a), normalize(b))))
  return Math.acos(c) * RAD
}

/** The label value: nearest 5°, so a still never claims more precision than a cue does. */
export const angleLabel = (deg: number) => Math.round(deg / 5) * 5

/** Points of the arc from `a` to `b` (unit vectors) at radius r about `vertex`, in their own plane
 *  (straight or folded segments: the plane that faces the camera best). */
export function arcPoints(vertex: V3, a: V3, b: V3, r: number, viewBack: V3, n = 24): V3[] {
  const theta = interiorAngle(a, b) / RAD
  let axis = cross(a, b)
  if (len(axis) < 1e-4) axis = rejectFrom(viewBack, a)
  if (len(axis) < 1e-6) axis = rejectFrom([0, 1, 0], a)
  axis = normalize(axis)
  const out: V3[] = []
  for (let i = 0; i <= n; i++) out.push(add(vertex, scale(rotateAxis(a, axis, (theta * i) / n), r)))
  return out
}

/* ───────────────────────── the lifter's frame ───────────────────────── */

const UPPER = /^(thorax|neckBase|headPivot|headBack|chest|sternum|upperBack|[lr](Shoulder|Elbow|Wrist|Grip|Palm|UpperArmBack|ElbowBack|ForearmBack))$/

/** The body frame whose axes give a name's "forward" and "out": thorax for the upper body, pelvis below. */
export const frameFor = (s: SolvedPose, name: string): Frame => (UPPER.test(name) ? s.frames.thorax : s.frames.pelvis)

/** The point on the body's midline (sagittal plane of `frameFor`) level with `p`: its mirror axis. */
export function midlineOf(s: SolvedPose, name: string, p: V3): V3 {
  const f = frameFor(s, name)
  const x = normalize(f.x)
  return sub(p, scale(x, dot(sub(p, f.o), x)))
}

const horiz = (v: V3): V3 => [v[0], 0, v[2]]

/**
 * Lying, so "forward" is where the chest faces: the trunk closer to horizontal than vertical and
 * either supine (chest up: a bench) or prone with the legs along the floor too (push-up, plank).
 * A deep standing hinge (RDL) also has the trunk horizontal and the chest down, but its legs are
 * vertical: there forward stays the horizontal heading.
 */
export function isLying(s: SolvedPose): boolean {
  const trunk = normalize(sub(s.joints.neckBase, s.joints.pelvis))
  if (Math.abs(trunk[1]) >= 0.5) return false
  const chestY = s.frames.thorax.z[1]
  if (chestY > 0.5) return true
  const legs = normalize(sub(add(s.joints.lAnkle, s.joints.rAnkle), add(s.joints.lHip, s.joints.rHip)))
  return chestY < -0.5 && Math.abs(legs[1]) < 0.5
}

/**
 * Unit world direction of an arrow at `name`. forward = the lifter's heading (horizontal, square
 * to the shoulders / hips; the chest direction when lying), in / out = along the body's left-right
 * axis toward / away from the midline, up / down = world vertical.
 */
export function lifterDir(s: SolvedPose, name: string, dir: ArrowDir): V3 {
  if (dir === 'up') return [0, 1, 0]
  if (dir === 'down') return [0, -1, 0]
  const f = frameFor(s, name)
  if (dir === 'forward' || dir === 'back') {
    let fwd: V3
    const lat = horiz(f.x)
    if (isLying(s)) fwd = s.frames.thorax.z
    else if (len(lat) > 0.3) fwd = cross(normalize(lat), [0, 1, 0])
    // on the side the left-right axis is vertical: the chest direction is the heading
    else fwd = len(horiz(f.z)) > 0.3 ? horiz(f.z) : f.z
    fwd = normalize(fwd)
    return dir === 'forward' ? fwd : scale(fwd, -1)
  }
  // in / out: the side from the name, else from where the point sits
  const p = pointOf(s, name) ?? f.o
  const side = sideOf(name)
  const sign = side ? (side === 'l' ? 1 : -1) : dot(sub(p, f.o), f.x) >= 0 ? 1 : -1
  const outward = scale(normalize(f.x), sign)
  return dir === 'out' ? outward : scale(outward, -1)
}

/* ───────────────────────── is the point behind the body? ───────────────────────── */

interface Capsule {
  a: V3
  b: V3
  r: number
}

function bodyCapsules(s: SolvedPose): Capsule[] {
  const J = s.joints
  const head = s.frames.head
  const headC = add(head.o, scale(head.y, 0.09))
  const out: Capsule[] = [
    { a: J.pelvis, b: J.neckBase, r: 0.13 },
    { a: headC, b: headC, r: 0.1 },
  ]
  for (const x of ['l', 'r'] as const) {
    const j = (n: string) => J[`${x}${n}` as JointId]
    out.push(
      { a: j('Shoulder'), b: j('Elbow'), r: 0.045 },
      { a: j('Elbow'), b: j('Wrist'), r: 0.04 },
      { a: j('Hip'), b: j('Knee'), r: 0.07 },
      { a: j('Knee'), b: j('Ankle'), r: 0.05 },
    )
  }
  return out
}

/** Closest points of segments p0p1 and q0q1: parameters s, t in [0, 1] and the distance. */
export function segmentDistance(p0: V3, p1: V3, q0: V3, q1: V3): { s: number; t: number; d: number } {
  const d1 = sub(p1, p0)
  const d2 = sub(q1, q0)
  const r = sub(p0, q0)
  const a = dot(d1, d1)
  const e = dot(d2, d2)
  const f = dot(d2, r)
  let s: number
  let t: number
  const clamp01 = (x: number) => (x < 0 ? 0 : x > 1 ? 1 : x)
  if (a < 1e-12 && e < 1e-12) {
    s = t = 0
  } else if (a < 1e-12) {
    s = 0
    t = clamp01(f / e)
  } else {
    const c = dot(d1, r)
    if (e < 1e-12) {
      t = 0
      s = clamp01(-c / a)
    } else {
      const b = dot(d1, d2)
      const den = a * e - b * b
      s = den > 1e-12 ? clamp01((b * f - c * e) / den) : 0
      t = (b * s + f) / e
      if (t < 0) {
        t = 0
        s = clamp01(-c / a)
      } else if (t > 1) {
        t = 1
        s = clamp01((b - c) / a)
      }
    }
  }
  const cp = add(p0, scale(d1, s))
  const cq = add(q0, scale(d2, t))
  return { s, t, d: len(sub(cp, cq)) }
}

/**
 * Whether a body part lies between the eye and `p` (a rough capsule model of the trunk, head and
 * limbs; parts that contain the point itself are ignored, so a joint never hides itself).
 */
export function hiddenBehindBody(s: SolvedPose, eye: V3, p: V3): boolean {
  const L = len(sub(p, eye))
  for (const c of bodyCapsules(s)) {
    if (segmentDistance(p, p, c.a, c.b).d < c.r + 0.02) continue
    const hit = segmentDistance(eye, p, c.a, c.b)
    if (hit.d < c.r && hit.s * L < L - 0.04) return true
  }
  return false
}

/* ───────────────────────── build ───────────────────────── */

const P = (c: StillCamera, p: V3): P2 => {
  const q = project(c, p)
  return [q.x, q.y]
}

/** Arc radius on screen (image heights) and arrow geometry (image units). */
export const ARC_SCREEN = 0.06
/** Arrows start this far from the joint (about the ring's edge)... */
export const ARROW_GAP = 0.035
/** ...and end this far from it, unless the midline is closer. */
export const ARROW_LEN = 0.15
/** An arrow toward the midline ends at this share of the joint's on-screen distance to it. */
export const MIDLINE_SHARE = 0.4
/** Shortest arrow drawn from the joint; with less room it goes outside the joint, pointing in. */
export const MIN_ARROW = 0.05
/** Length of an arrow drawn outside its joint. */
export const OUTSIDE_LEN = 0.085
/** Below this share of its full on-screen length an arrow points (almost) along the view: depth marker. */
export const FORESHORTENED = 0.3

/** The figure as bones with their half-thickness in metres, for label placement. */
const BONES: Array<readonly [JointId, JointId, number]> = [
  ['pelvis', 'neckBase', 0.13],
  ['neckBase', 'headPivot', 0.06],
  ['lShoulder', 'rShoulder', 0.05],
  ['lHip', 'rHip', 0.08],
  // the sides of the trunk
  ['lShoulder', 'lHip', 0.05],
  ['rShoulder', 'rHip', 0.05],
  ...(['l', 'r'] as const).flatMap((x) =>
    (
      [
        ['Shoulder', 'Elbow', 0.05],
        ['Elbow', 'Wrist', 0.04],
        ['Wrist', 'Grip', 0.04],
        ['Hip', 'Knee', 0.075],
        ['Knee', 'Ankle', 0.055],
        ['Heel', 'Toe', 0.04],
        // the hand with whatever it holds (a dumbbell head, a handle)
        ['Grip', 'Grip', 0.09],
      ] as const
    ).map(([a, b, r]) => [`${x}${a}` as JointId, `${x}${b}` as JointId, r] as const),
  ),
]

type Kind<K extends StillShape['kind']> = Extract<StillShape, { kind: K }>

/** Distance between the 2D segments ab and cd. */
export const segmentDistance2 = (a: P2, b: P2, c: P2, d: P2) => segmentDistance([a[0], a[1], 0], [b[0], b[1], 0], [c[0], c[1], 0], [d[0], d[1], 0]).d

export function buildOverlays(input: OverlayInput): StillShape[] {
  const { solved: s, camera: c } = input
  const shapes: StillShape[] = []
  const levels: StillShape[] = []
  const angles: StillShape[] = []
  const arrows: StillShape[] = []
  /** Per drawn arrow: its joint on screen, its unit direction, whether its joint has crossed the midline. */
  const drawn: Array<{ shape: Kind<'arrow'>; at: P2; u: P2; crossed: boolean }> = []
  const rings: StillShape[] = []
  const mid = (a: V3, b: V3): V3 => scale(add(a, b), 0.5)

  for (const o of input.overlays ?? []) {
    if (o.type === 'level') {
      const sh = mid(s.joints.lShoulder, s.joints.rShoulder)
      let q: V3 | undefined
      if (o.at === 'shoulder') q = sh
      else if (o.at === 'hip') q = mid(s.joints.lHip, s.joints.rHip)
      else if (input.pulleys?.length) {
        // the pulley's height at the depth of the figure (the line runs past the body)
        const h = input.pulleys.reduce((m, p) => m + p[1], 0) / input.pulleys.length
        q = [sh[0], h, sh[2]]
      }
      if (q) levels.push({ kind: 'level', at: o.at, y: project(c, q).y })
    } else if (o.type === 'angle') {
      const r = angleRays(s, o.joint)
      if (!r) continue
      const depth = project(c, r.vertex).depth
      const radius = Math.max(0.035, Math.min(metresFor(c, ARC_SCREEN, depth), 0.6 * r.reach))
      const arc3 = arcPoints(r.vertex, r.a, r.b, radius, c.back)
      const midArc = sub(arc3[Math.floor(arc3.length / 2)], r.vertex)
      angles.push({
        kind: 'angle',
        joint: o.joint,
        vertex: P(c, r.vertex),
        arc: arc3.map((p) => P(c, p)),
        rays: [P(c, add(r.vertex, scale(r.a, radius * 1.5))), P(c, add(r.vertex, scale(r.b, radius * 1.5)))],
        label: P(c, add(r.vertex, scale(midArc, 2))),
        degrees: angleLabel(interiorAngle(r.a, r.b)),
      })
    } else if (o.type === 'arrow') {
      const p = pointOf(s, o.joint)
      if (!p) continue
      const d = lifterDir(s, o.joint, o.dir)
      const L3 = 0.15
      const a = project(c, p)
      const b = project(c, add(p, scale(d, L3)))
      const dx = b.x - a.x
      const dy = b.y - a.y
      const shown = Math.hypot(dx, dy)
      const full = (L3 * focal(c)) / Math.max(a.depth, 1e-6)
      if (shown < FORESHORTENED * full) {
        arrows.push({ kind: 'depth', joint: o.joint, dir: o.dir, at: [a.x, a.y], toward: dot(d, c.back) > 0 })
      } else {
        const ux = dx / shown
        const uy = dy / shown
        // `in` heads for the midline, where the other side's arrow is: use part of the room before
        // it. (`out` from a crossed joint must cross the midline, as the hand does: limiting it
        // would point it back at the hand from outside, which reads as `in`; see the pass below.)
        let tip = ARROW_LEN
        let crossed = false
        if ((o.dir === 'in' || o.dir === 'out') && sideOf(o.joint)) {
          const m = project(c, midlineOf(s, o.joint, p))
          const ahead = (m.x - a.x) * ux + (m.y - a.y) * uy
          if (o.dir === 'in' && ahead > 0) tip = Math.min(ARROW_LEN, MIDLINE_SHARE * ahead)
          crossed = o.dir === 'out' && ahead > 0
        }
        const at = (k: number): P2 => [a.x + ux * k, a.y + uy * k]
        const shape: Kind<'arrow'> =
          tip - ARROW_GAP >= MIN_ARROW
            ? { kind: 'arrow', joint: o.joint, dir: o.dir, from: at(ARROW_GAP), to: at(tip) }
            : // outside the joint, pointing at it: the tip stops at the ring's edge
              { kind: 'arrow', joint: o.joint, dir: o.dir, from: at(-(ARROW_GAP + OUTSIDE_LEN)), to: at(-ARROW_GAP) }
        arrows.push(shape)
        drawn.push({ shape, at: [a.x, a.y], u: [ux, uy], crossed })
      }
    }
  }

  // `out` from a crossed joint (the hands crossed in front of the body) runs through the other
  // hand. When it would run into another arrow (the other hand's `out`: ←●●→ squeezed into one
  // ↔), it starts past the farthest such joint instead, so the pair leaves the hands outward.
  const moved = drawn.map((d) => {
    if (!d.crossed) return null
    let k = 0
    for (const o of drawn) {
      if (o === d || segmentDistance2(d.shape.from, d.shape.to, o.shape.from, o.shape.to) >= 2 * ARROW_GAP) continue
      k = Math.max(k, (o.at[0] - d.at[0]) * d.u[0] + (o.at[1] - d.at[1]) * d.u[1])
    }
    if (k <= 0) return null
    const from: P2 = [d.at[0] + d.u[0] * (k + ARROW_GAP), d.at[1] + d.u[1] * (k + ARROW_GAP)]
    const len = ARROW_LEN - ARROW_GAP
    return { from, to: [from[0] + d.u[0] * len, from[1] + d.u[1] * len] as P2 }
  })
  moved.forEach((m, i) => {
    if (m) Object.assign(drawn[i].shape, m)
  })

  const seen = new Set<string>()
  for (const name of input.highlight ?? []) {
    // a muscle id is a tint, never a ring (`chest` is both: the muscle wins)
    if (seen.has(name) || MUSCLE_IDS.has(name)) continue
    seen.add(name)
    const p = pointOf(s, name)
    if (!p) continue
    rings.push({ kind: 'ring', name, at: P(c, p), hidden: hiddenBehindBody(s, c.eye, p) })
  }

  const J = s.joints
  const bones = BONES.map(([a, b, r]) => {
    const pa = project(c, J[a])
    const pb = project(c, J[b])
    return [[pa.x, pa.y], [pb.x, pb.y], (r * focal(c)) / Math.max((pa.depth + pb.depth) / 2, 1e-6)] as const
  })

  shapes.push(...levels, ...angles, ...arrows, ...rings, { kind: 'body', bones })
  return shapes
}
