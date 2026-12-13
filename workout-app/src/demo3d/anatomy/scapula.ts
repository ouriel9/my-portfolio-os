/**
 * The scapula frames of the muscle layer (P2b, [ana §6.4]): where each shoulder blade is for a solved
 * pose, so the muscles that pull on it (trapezius, rhomboids, serratus anterior, the rotator cuff, teres
 * major) are placed and measured on the bone that moves, not on the thorax.
 *
 * They are used ONLY by the muscle layer (attachments, lines of action, lengths). The skin is not skinned
 * to them (decision 28 (ג)): the shoulder-girdle bones of `rig/body.ts` keep the thorax's orientation.
 *
 * The model, for the left side (the right is its mirror image):
 * - Upward rotation and posterior tilt follow the humerothoracic elevation θ (the angle of the upper arm
 *   from hanging straight down, in the thorax frame) with the scapulohumeral rhythm: from the bind pose
 *   (θ = 10°) to θ = 160° the scapula turns 50° upward and tilts 30° back, linearly (McClure et al.
 *   2001, bone pins, scapular-plane elevation [recalled]; about 2:1 glenohumeral to scapulothoracic,
 *   Inman 1944, and 2.34:1 over the arc [reported]; `sources.ts` mcclure2001, inman1944). When the arm
 *   is behind the frontal plane only its
 *   frontal component counts (extension alone does not rotate the scapula upward), and extension past
 *   the frontal plane turns it downward a little: a quarter of the extension angle, at most 10°
 *   (a modelling estimate, no source: the order of magnitude of the downward rotation seen at the end of
 *   a row).
 * - The blade turns about a pivot halfway from the glenoid to the root of the spine (`PIVOT`), which
 *   travels with the shoulder girdle (the clip's elevation / depression and protraction / retraction,
 *   and the rig's lift of the joint overhead). The axis of upward rotation lies near the root of the
 *   spine early in elevation and near the acromioclavicular joint late (Inman 1944 [recalled]); a fixed
 *   pivot between them shares the travel out: over the full rhythm the glenoid rises about 6 cm and the
 *   middle of the medial border moves about 6 cm laterally. This mannequin's blade is large (its
 *   glenoid sits 16 cm from the root of the spine, the shoulder joints 40 cm apart), so either end
 *   moves about a third more than on a typical adult's [recalled].
 * - Internal / external rotation keeps the medial border on the chest wall: after the moves above, the
 *   blade turns about the vertical through its glenoid until the mean distance of three medial-border
 *   points (superior angle, root of the spine, inferior angle) from the bind-pose rib cage is what it was
 *   at the bind pose. Protraction (the girdle forward) therefore turns the scapula around the chest
 *   (internal rotation) and retraction back flat against it.
 *
 * Two frames share that orientation:
 * - `frame` ('Scapula'): the blade on the chest wall, as above. The muscles between the thorax and the
 *   scapula (trapezius, rhomboids, serratus anterior) attach to it.
 * - `jointFrame` ('Glenoid'): the same blade with its glenoid on the rig's shoulder joint, which does not
 *   travel as far as the real glenoid (the rig lifts it 2.8 cm overhead, the real one rises about 5 cm,
 *   and the skin cannot follow the difference). The muscles between the scapula and the humerus (rotator
 *   cuff, teres major) attach to it, so their lengths see the true angle between the two bones and never
 *   the few centimetres the joint is off.
 * Both coincide at the bind pose, where the coordinates of `data/anatomy/scapula.ts` are written.
 *
 * The rhythm is a population average and varies widely between people and increments [reported]: the
 * lengths it gives are approximate (V3-SPEC §8.5), which is all the muscle layer claims.
 */
import { GLIDE_POINTS, SCAPULA } from '@/data/anatomy/scapula'
import { torsoRadial } from '@/data/anatomy/surface'
import { SHOULDER_SOCKET } from '../rig/proportions'
import { type Frame, type V3, DEG, RAD, add, clamp, cross, dirToLocal, dirToWorld, dot, normalize, rotateAxis, sub, toLocal, toWorld } from '../rig/math'
import type { SegmentId, Side } from '../rig/pose'

/** A segment the muscle layer can attach to: a rig segment, or a scapula frame. */
export type AnatSegmentId = SegmentId | `${Side}Scapula` | `${Side}Glenoid`

export type Frames = Readonly<Record<SegmentId, Frame>>

/** The scapulohumeral rhythm (see the header). */
export const RHYTHM = {
  /** Humerothoracic elevation of the bind pose (the arms hang 10° out): no scapular rotation. */
  fromDeg: 10,
  /** Elevation at which the rotations reach their full values. */
  toDeg: 160,
  upwardDeg: 50,
  posteriorTiltDeg: 30,
  /** Downward rotation per degree of humeral extension behind the frontal plane, and its cap. */
  downPerExtension: 0.25,
  downMaxDeg: 10,
} as const

/** Range searched for the rotation that keeps the medial border on the chest wall (degrees). */
const GLIDE_RANGE = 45

/* ───────────────────────── bind-pose geometry ───────────────────────── */

const sup = SCAPULA.superiorAngle as V3
const inf = SCAPULA.inferiorAngle as V3
const root = SCAPULA.rootOfSpine as V3
/** Normal of the scapular plane (glenoid, superior and inferior angles), oriented so that a positive
 * rotation about it is UPWARD rotation (the inferior angle swings laterally). */
const N_PLANE: V3 = (() => {
  const n = normalize(cross(sup, inf))
  return cross(n, inf)[0] > 0 ? n : [-n[0], -n[1], -n[2]]
})()
/** The scapula's medio-lateral axis in its plane, oriented so that a positive rotation about it is
 * POSTERIOR tilt (the inferior angle moves forward against the ribs). */
const E_ML: V3 = (() => {
  const g = sub([0, 0, 0], root)
  const e = normalize(sub(g, [N_PLANE[0] * dot(g, N_PLANE), N_PLANE[1] * dot(g, N_PLANE), N_PLANE[2] * dot(g, N_PLANE)]))
  return cross(e, inf)[2] > 0 ? e : [-e[0], -e[1], -e[2]]
})()

/** The pivot of the blade's rotations: halfway from the glenoid to the root of the spine (scapula frame). */
export const PIVOT: V3 = [SCAPULA.rootOfSpine[0] / 2, SCAPULA.rootOfSpine[1] / 2, SCAPULA.rootOfSpine[2] / 2]
const meanRadial = (pts: readonly V3[]) => pts.reduce((s, p) => s + torsoRadial(p as [number, number, number]), 0) / pts.length
/** The medial border's mean distance from the chest wall at the bind pose. */
const GLIDE_TARGET = meanRadial(GLIDE_POINTS.map((p) => add(SHOULDER_SOCKET as V3, p)))

/* ───────────────────────── rotation ───────────────────────── */

/** A rotation as its three rotated unit axes (columns), applied as R·p. */
type Rot = readonly [V3, V3, V3]
const IDENTITY: Rot = [
  [1, 0, 0],
  [0, 1, 0],
  [0, 0, 1],
]
const apply = (r: Rot, p: V3): V3 => [
  r[0][0] * p[0] + r[1][0] * p[1] + r[2][0] * p[2],
  r[0][1] * p[0] + r[1][1] * p[1] + r[2][1] * p[2],
  r[0][2] * p[0] + r[1][2] * p[1] + r[2][2] * p[2],
]
/** Rotate every column of r about a thorax-frame axis (the rotation applied after r). */
const rotAbout = (r: Rot, axis: V3, rad: number): Rot => (rad === 0 ? r : [rotateAxis(r[0], axis, rad), rotateAxis(r[1], axis, rad), rotateAxis(r[2], axis, rad)])

export interface ScapulaPose {
  /** The blade on the chest wall (world; origin at its glenoid, which may be off the rig's joint). */
  frame: Frame
  /** The same blade with its glenoid on the rig's shoulder joint (world). */
  jointFrame: Frame
  /** Humerothoracic elevation used by the rhythm (degrees). */
  elevationDeg: number
  /** Upward rotation (+) or downward rotation (−) from the bind pose (degrees). */
  upwardDeg: number
  /** Posterior tilt from the bind pose (degrees). */
  tiltDeg: number
  /** Rotation about the vertical that keeps the medial border on the chest wall: + = internal (degrees). */
  internalDeg: number
  /** The girdle's travel from the bind pose (the pivot's), thorax frame, left-side coordinates (metres). */
  travel: V3
  /** The blade's glenoid minus the rig's shoulder joint, thorax frame, left-side coordinates (metres). */
  glenoidOffset: V3
  /** Mean distance of the medial border from the chest wall, minus the bind pose's (≈ 0, metres). */
  glideError: number
}

/** The left-side version of a thorax-frame vector of side `side` (the mirror image for the right). */
const toLeft = (v: V3, side: Side): V3 => (side === 'l' ? v : [-v[0], v[1], v[2]])

/** Solve the scapula of one side for a set of frames (see the header). */
export function solveScapula(frames: Frames, side: Side): ScapulaPose {
  const thorax = frames.thorax
  const girdle = frames[`${side}Girdle`]
  const arm = frames[`${side}UpperArm`]
  // the glenoid, thorax frame, left-side coordinates
  const socket = toLeft(toLocal(thorax, girdle.o), side)
  // humerothoracic elevation: the upper arm's y runs down the bone
  const d = toLeft(normalize(dirToLocal(thorax, arm.y)), side)
  let elevationDeg: number
  let extensionDeg = 0
  if (d[2] >= 0) elevationDeg = Math.acos(clamp(-d[1], -1, 1)) * RAD
  else {
    // behind the frontal plane: the frontal component elevates, the rest is extension
    const fl = Math.hypot(d[0], d[1])
    elevationDeg = fl < 1e-9 ? 90 : Math.acos(clamp(-d[1] / fl, -1, 1)) * RAD
    extensionDeg = Math.atan2(-d[2], fl) * RAD
  }
  const t = clamp((elevationDeg - RHYTHM.fromDeg) / (RHYTHM.toDeg - RHYTHM.fromDeg), 0, 1)
  const down = Math.min(RHYTHM.downMaxDeg, RHYTHM.downPerExtension * extensionDeg)
  const upwardDeg = RHYTHM.upwardDeg * t - down
  const tiltDeg = RHYTHM.posteriorTiltDeg * t
  let r = rotAbout(IDENTITY, E_ML, tiltDeg * DEG)
  r = rotAbout(r, N_PLANE, upwardDeg * DEG)
  // the blade on the chest wall: upward rotation and tilt about the pivot, then the rotation about the
  // vertical through its glenoid that keeps the medial border on the chest wall; thorax-frame position
  // of a scapula-frame point
  const pivot = add(socket, PIVOT)
  const turned = (p: V3): V3 => add(pivot, apply(r, sub(p, PIVOT)))
  const g0 = turned([0, 0, 0])
  const place = (deg: number, p: V3): V3 => add(g0, rotateAxis(sub(turned(p), g0), [0, -1, 0], deg * DEG))
  const pts: readonly V3[] = GLIDE_POINTS
  const errAt = (deg: number) => meanRadial(pts.map((p) => place(deg, p))) - GLIDE_TARGET
  let internalDeg = 0
  let e0 = errAt(0)
  if (Math.abs(e0) > 1e-9) {
    // + internal rotation (about −y for the left side) lifts the medial border off the chest
    let lo = -GLIDE_RANGE
    let hi = GLIDE_RANGE
    const elo = errAt(lo)
    const ehi = errAt(hi)
    if (elo <= 0 && ehi >= 0) {
      for (let k = 0; k < 40; k++) {
        const m = (lo + hi) / 2
        if (errAt(m) < 0) lo = m
        else hi = m
      }
      internalDeg = (lo + hi) / 2
    } else internalDeg = Math.abs(elo) < Math.abs(ehi) ? lo : hi
    e0 = errAt(internalDeg)
  }
  const glenoid = place(internalDeg, [0, 0, 0])
  r = rotAbout(r, [0, -1, 0], internalDeg * DEG)
  // the frames' axes: the thorax axes turned by r (mirrored back for the right side)
  const axis = (k: 0 | 1 | 2): V3 => dirToWorld(thorax, side === 'l' ? r[k] : mirrorCol(r, k))
  const still = upwardDeg === 0 && tiltDeg === 0 && internalDeg === 0
  const glenoidOffset = sub(glenoid, socket)
  const jointFrame: Frame = still ? girdle : { o: girdle.o, x: axis(0), y: axis(1), z: axis(2) }
  const frame: Frame = still ? girdle : { ...jointFrame, o: toWorld(thorax, side === 'l' ? glenoid : [-glenoid[0], glenoid[1], glenoid[2]]) }
  return { frame, jointFrame, elevationDeg, upwardDeg, tiltDeg, internalDeg, travel: sub(socket, SHOULDER_SOCKET as V3), glenoidOffset, glideError: e0 }
}

/** Column k of M·R·M (M = the mirror x → −x): the right side's rotation from the left side's. */
function mirrorCol(r: Rot, k: 0 | 1 | 2): V3 {
  const c = r[k]
  const s = k === 0 ? -1 : 1
  return [-c[0] * s, c[1] * s, c[2] * s]
}

/* ───────────────────────── frames of the muscle layer ───────────────────────── */

interface Cached {
  thorax: Frame
  girdle: [Frame, Frame]
  arm: [Frame, Frame]
  pose: [ScapulaPose | null, ScapulaPose | null]
}
const cache = new WeakMap<Frames, Cached>()

/** The scapula pose of one side for these frames (cached per frames object). */
export function scapulaPose(frames: Frames, side: Side): ScapulaPose {
  let c = cache.get(frames)
  const k = side === 'l' ? 0 : 1
  if (!c || c.thorax !== frames.thorax || c.girdle[k] !== frames[`${side}Girdle`] || c.arm[k] !== frames[`${side}UpperArm`]) {
    c = { thorax: frames.thorax, girdle: [frames.lGirdle, frames.rGirdle], arm: [frames.lUpperArm, frames.rUpperArm], pose: [null, null] }
    cache.set(frames, c)
  }
  return (c.pose[k] ??= solveScapula(frames, side))
}

/** The frame of a segment of the muscle layer: a rig segment's own, or a scapula's. */
export function segFrame(frames: Frames, seg: AnatSegmentId): Frame {
  switch (seg) {
    case 'lScapula':
      return scapulaPose(frames, 'l').frame
    case 'rScapula':
      return scapulaPose(frames, 'r').frame
    case 'lGlenoid':
      return scapulaPose(frames, 'l').jointFrame
    case 'rGlenoid':
      return scapulaPose(frames, 'r').jointFrame
    default:
      return frames[seg]
  }
}
