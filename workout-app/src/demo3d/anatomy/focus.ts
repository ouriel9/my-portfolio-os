/**
 * Camera framing on the worked muscles (Muscles and Work map modes): the box the worked muscle sheets
 * sweep through a clip, padded and never smaller than a chest-and-arms close-up, so a fibre line or a
 * level reads on a 360 px phone. Clay mode keeps the clip's own framing, and so does a clip whose
 * worked muscles have no sheet yet (null).
 *
 * Pure: the clip is evaluated on the CPU (the same solver the renderer runs), the sheets' lines of
 * action at five u (shape guides included: they lie on the skin) give the points.
 *
 * A close camera can end up behind another part of the body (a lying figure seen from its feet: the
 * knees fill the view). `framingFor` keeps the clip's framing when a limb or the trunk crosses the
 * line from the close camera to the worked muscles, at any of a few times of the clip.
 */
import type { MuscleId } from '@/core/types'
import { MUSCLE_DEFS, type MuscleDef } from '@/data/anatomy/muscles'
import type { RegionalWorkMap } from '@/data/anatomy/workMap'
import { evaluateClip } from '../clips/evaluate'
import { boundsCenter, fitDistance, viewDir, type ViewAngles } from '../scene/fit'
import type { V3 } from '../rig/math'
import type { JointId } from '../rig/pose'
import type { AnyClip } from '../clips/types'
import type { Bounds } from '../props/types'
import { REST_POSE } from '../rig/body'
import { sideMuscles } from './ids'
import { type SideMuscle, fibreControls } from './sheet'

/** Room around the worked muscles (metres). */
export const FOCUS_PAD = 0.08
/** The smallest box the camera frames, per axis (metres): about the chest and both arms. */
export const FOCUS_MIN = 0.5

let sides: SideMuscle[] | null = null
const allSides = () => (sides ??= sideMuscles(REST_POSE.frames))

/**
 * The sheets of the worked muscles. Work map with a map: the regions at the map's top level (3, else
 * 2). Otherwise (Muscles mode, or the v2 highlight on the atlas) the exercise's primary muscles.
 */
export function workedDefs(workMap: RegionalWorkMap | null | undefined, primary: readonly MuscleId[], defs: readonly MuscleDef[] = MUSCLE_DEFS): MuscleDef[] {
  if (workMap) {
    const top = Math.max(0, ...workMap.regions.map((r) => r.work))
    if (top >= 2) {
      const ids = new Set(workMap.regions.filter((r) => r.work === top).map((r) => r.region))
      return defs.filter((d) => d.regions.some((r) => ids.has(r.id)))
    }
  }
  return defs.filter((d) => d.appMuscle.some((m) => primary.includes(m)))
}

/** The padded box the worked muscles sweep through the clip, or null when none has a sheet. */
export function focusBounds(clip: AnyClip, worked: readonly MuscleDef[], samples = 12): Bounds | null {
  const ms = allSides().filter((m) => worked.includes(m.def))
  if (!ms.length) return null
  const min: [number, number, number] = [Infinity, Infinity, Infinity]
  const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
  for (let i = 0; i < samples; i++) {
    const frames = evaluateClip(clip, i / samples).solved.frames
    for (const m of ms) {
      for (const u of [0, 0.25, 0.5, 0.75, 1]) {
        for (const p of fibreControls(m, frames, u)) {
          for (let k = 0; k < 3; k++) {
            if (!Number.isFinite(p[k])) continue
            min[k] = Math.min(min[k], p[k])
            max[k] = Math.max(max[k], p[k])
          }
        }
      }
    }
  }
  for (let k = 0; k < 3; k++) {
    if (!Number.isFinite(min[k]) || !Number.isFinite(max[k])) return null
    const c = (min[k] + max[k]) / 2
    const half = Math.max(FOCUS_MIN / 2, (max[k] - min[k]) / 2 + FOCUS_PAD)
    min[k] = c - half
    max[k] = c + half
  }
  return { min, max }
}

/** The body as segments between joints, for the line-of-sight test. */
const BODY: readonly (readonly [JointId, JointId])[] = [
  ['pelvis', 'thorax'],
  ['thorax', 'neckBase'],
  ['neckBase', 'headPivot'],
  ...(['l', 'r'] as const).flatMap((s) => [
    [`${s}Shoulder`, `${s}Elbow`] as const,
    [`${s}Elbow`, `${s}Wrist`] as const,
    [`${s}Hip`, `${s}Knee`] as const,
    [`${s}Knee`, `${s}Ankle`] as const,
  ]),
]
/** How close to the line of sight a body segment may pass (a limb's radius and some room). */
export const SIGHT_CLEARANCE = 0.09

const inBox = (b: Bounds, p: V3) => p.every((x, k) => x >= b.min[k] && x <= b.max[k])

function segDist(p: V3, a: V3, b: V3): number {
  const ab = [b[0] - a[0], b[1] - a[1], b[2] - a[2]]
  const l2 = ab[0] ** 2 + ab[1] ** 2 + ab[2] ** 2 || 1e-12
  const t = Math.min(1, Math.max(0, ((p[0] - a[0]) * ab[0] + (p[1] - a[1]) * ab[1] + (p[2] - a[2]) * ab[2]) / l2))
  return Math.hypot(a[0] + ab[0] * t - p[0], a[1] + ab[1] * t - p[1], a[2] + ab[2] * t - p[2])
}

/**
 * Whether the body hides the worked muscles from a camera framing `focus` at these angles: a body
 * segment outside the box passes within `SIGHT_CLEARANCE` of the line from the camera to the box's
 * centre, between the two.
 */
export function sightBlocked(clip: AnyClip, focus: Bounds, view: ViewAngles, samples = 6): boolean {
  const dir = viewDir(view.azimuthDeg, view.elevationDeg)
  const c = boundsCenter(focus)
  // the nearest the camera comes (a wide viewer fits the box closest)
  const d = fitDistance(focus, dir, 30, 1.6, 1)
  const cam: V3 = [c[0] + dir[0] * d, c[1] + dir[1] * d, c[2] + dir[2] * d]
  for (let i = 0; i < samples; i++) {
    const j = evaluateClip(clip, i / samples).solved.joints
    for (const [a, b] of BODY) {
      for (let k = 0; k <= 4; k++) {
        const t = k / 4
        const p: V3 = [j[a][0] + (j[b][0] - j[a][0]) * t, j[a][1] + (j[b][1] - j[a][1]) * t, j[a][2] + (j[b][2] - j[a][2]) * t]
        if (inBox(focus, p)) continue
        if (segDist(p, cam, c) < SIGHT_CLEARANCE) return true
      }
    }
  }
  return false
}

/**
 * The box the viewer frames in Muscles / Work map mode for a preset's angles (null: the clip's own
 * framing): the worked muscles, unless the body would hide them from that close camera.
 */
export function framingFor(clip: AnyClip, worked: readonly MuscleDef[], view: ViewAngles | null): Bounds | null {
  const f = focusBounds(clip, worked)
  if (!f) return null
  return view && sightBlocked(clip, f, view) ? null : f
}
