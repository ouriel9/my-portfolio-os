/**
 * Shared pieces of the stretch stills: the standing base, points on a limb's skin (where a hand
 * holds or presses), hand frames, arrow arcs and the wall placements of both sides.
 */
import { DEG, type V3, add, addScaled, normalize, rejectFrom, rotateAxis, scale, sub } from '../../rig/math'
import { type Frame } from '../../rig/math'
import { type PoseSpec, type Side, type SolvedPose, standingPose } from '../../rig/pose'
import { ARM_PROFILE, LEG_PROFILE, sampleLimb } from '../../rig/proportions'
import { Wall, type WallConfig } from '../../props/wall'
import { palmOnNatural } from '../../rig/ground-poses'

/** Standing tall, feet hip-width, knees soft, arms at rest (the base of every standing still). */
export function stand(opts: { spine?: PoseSpec['spine']; neck?: PoseSpec['neck'] } = {}): PoseSpec {
  const base = standingPose()
  return {
    ...base,
    spine: opts.spine ?? { flex: -1, thorax: { flex: -1 } },
    neck: opts.neck ?? { flex: 3 },
    arms: {
      l: { fk: { flex: 2, abduct: 9, elbow: 14 }, hand: 'relaxed' },
      r: { fk: { flex: 2, abduct: 9, elbow: 14 }, hand: 'relaxed' },
    },
  }
}

/** A point on a limb's skin `along` metres from the proximal joint, on the side facing `toward`, and the direction into the limb. */
function limbSurface(profile: typeof ARM_PROFILE, from: V3, to: V3, along: number, toward: V3): { at: V3; into: V3 } {
  const axis = normalize(sub(to, from))
  const c = addScaled(from, axis, along)
  const n = normalize(rejectFrom(toward, axis))
  const st = sampleLimb(profile, along)
  return { at: addScaled(c, n, (st.rl + st.rap) / 2), into: scale(n, -1) }
}

/** A point on the upper arm's skin `fromShoulder` metres down the bone, on the side facing `toward`. */
export const upperArmSurface = (shoulder: V3, elbow: V3, fromShoulder: number, toward: V3) => limbSurface(ARM_PROFILE, shoulder, elbow, fromShoulder, toward)

/** A point on the thigh's skin `fromHip` metres down the bone, on the side facing `toward`. */
export const thighSurface = (hip: V3, knee: V3, fromHip: number, toward: V3) => limbSurface(LEG_PROFILE, hip, knee, fromHip, toward)

/** A hand's frame: origin at the wrist, y = toward the fingers, z = out of the palm. */
export const handFrame = (s: SolvedPose, side: Side): Frame => s.frames[`${side}Hand`]

/** `v` or its opposite, whichever points along `ref`. */
export const facing = (v: V3, ref: V3): V3 => (v[0] * ref[0] + v[1] * ref[1] + v[2] * ref[2] >= 0 ? v : scale(v, -1))

/**
 * Points of an arc for a motion arrow: `start` swept about the axis through `center` along `axis`
 * by `fromDeg` … `toDeg` (right-hand rule), `n` points.
 */
export function arc(center: V3, axis: V3, start: V3, fromDeg: number, toDeg: number, n = 18): V3[] {
  const k = normalize(axis)
  const r = sub(start, center)
  const out: V3[] = []
  for (let i = 0; i < n; i++) {
    const a = (fromDeg + ((toDeg - fromDeg) * i) / (n - 1)) * DEG
    out.push(add(center, rotateAxis(r, k, a)))
  }
  return out
}

/** A wall for the left-side set-up and its mirror image for the right side. */
export function wallPair(cfg: WallConfig): { left: () => Wall; right: () => Wall } {
  const p = cfg.position ?? [0, 0, 0]
  return {
    left: () => new Wall(cfg),
    right: () => new Wall({ ...cfg, position: [-p[0], p[1], p[2]], yaw: -(cfg.yaw ?? 0) }),
  }
}

/**
 * A palm flat on the floor at (x, z), the fingers where the forearm points, turned toward ahead.
 * The palm's skin 4 mm up: the flat hand's fingers reach the floor (its joints stay clear of it).
 */
export const floorPalm = (base: PoseSpec, side: Side, x: number, z: number, pole: V3 = [0.4, 0, -0.6], poleSpace: 'body' | 'world' = 'body') =>
  palmOnNatural(base, side, [x, 0.004, z], [0, -1, 0], { pole, poleSpace }, [0, 0, 1], 0.8)
