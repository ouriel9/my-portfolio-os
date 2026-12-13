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
 *
 * The 45° preset in these modes may turn to the hero view's mirror from behind (`threeQuarterFor`):
 * a deadlift's erectors and glutes, a row's back, a face pull's rear deltoid face away from the
 * hero camera, which shows the front of the figure.
 */
import type { MuscleId } from '@/core/types'
import { MUSCLE_DEFS, type MuscleDef } from '@/data/anatomy/muscles'
import type { RegionId } from '@/data/anatomy/regions'
import type { RegionalWorkMap } from '@/data/anatomy/workMap'
import { evaluateClip } from '../clips/evaluate'
import { boundsCenter, fitDistance, viewDir, type PresetCamera, type ViewAngles } from '../scene/fit'
import type { V3 } from '../rig/math'
import type { JointId } from '../rig/pose'
import type { AnyClip } from '../clips/types'
import type { Bounds } from '../props/types'
import { REST_POSE } from '../rig/body'
import { sideMuscles } from './ids'
import { type SideLine, type SideMuscle, fibreControls } from './sheet'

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
  const ids = topRegions(workMap)
  if (ids) return defs.filter((d) => d.regions.some((r) => ids.has(r.id)))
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

/** Nearest point to `p` on the segment a–b. */
function nearestOn(p: V3, a: V3, b: V3): V3 {
  const ab = [b[0] - a[0], b[1] - a[1], b[2] - a[2]]
  const l2 = ab[0] ** 2 + ab[1] ** 2 + ab[2] ** 2 || 1e-12
  const t = Math.min(1, Math.max(0, ((p[0] - a[0]) * ab[0] + (p[1] - a[1]) * ab[1] + (p[2] - a[2]) * ab[2]) / l2))
  return [a[0] + ab[0] * t, a[1] + ab[1] * t, a[2] + ab[2] * t]
}

/** The regions at a work map's top level (3, else 2), or null (no map, or nothing above level 1). */
export function topRegions(workMap: RegionalWorkMap | null | undefined): Set<RegionId> | null {
  if (!workMap) return null
  const top = Math.max(0, ...workMap.regions.map((r) => r.work))
  return top >= 2 ? new Set(workMap.regions.filter((r) => r.work === top).map((r) => r.region)) : null
}

/** Fibres through the worked parts: a region's own line, or the sheet's across the region's u. */
function workedFibres(m: SideMuscle, regions: ReadonlySet<RegionId> | null): { line: SideLine; u: number }[] {
  const at = (line: SideLine, u0: number, u1: number) => [0.25, 0.5, 0.75].map((k) => ({ line, u: u0 + (u1 - u0) * k }))
  const parts = regions ? m.def.regions.filter((r) => regions.has(r.id)) : []
  if (!parts.length) return at(m, 0, 1)
  return parts.flatMap((r) => {
    const own = m.lines.get(r.id)
    return own ? at(own, 0, 1) : at(m, r.u[0], r.u[1])
  })
}

/**
 * How much of the worked muscles faces a camera at each of these angles, 0..1: the mean, over the
 * worked parts' fibres through the clip, of the cosine between the skin's outward direction (away
 * from the nearest bone of the body's skeleton) and the direction to the camera (back-facing: 0).
 * `rise`: the mean y of the unit pelvis-to-thorax direction over the same times (1 standing, 0 lying).
 */
export function facingScore(clip: AnyClip, worked: readonly MuscleDef[], views: readonly ViewAngles[], regions: ReadonlySet<RegionId> | null = null, samples = 6): { scores: number[]; rise: number } {
  const ms = allSides().filter((m) => worked.includes(m.def))
  const dirs = views.map((v) => viewDir(v.azimuthDeg, v.elevationDeg))
  const sum = dirs.map(() => 0)
  let n = 0
  let rise = 0
  for (let i = 0; i < samples; i++) {
    const { frames, joints: j } = evaluateClip(clip, i / samples).solved
    const t = [j.thorax[0] - j.pelvis[0], j.thorax[1] - j.pelvis[1], j.thorax[2] - j.pelvis[2]]
    rise += t[1] / (Math.hypot(t[0], t[1], t[2]) || 1) / samples
    for (const m of ms) {
      for (const { line, u } of workedFibres(m, regions)) {
        for (const p of fibreControls(line, frames, u)) {
          let best: V3 | null = null
          let bd = Infinity
          for (const [a, b] of BODY) {
            const q = nearestOn(p, j[a], j[b])
            const d = Math.hypot(p[0] - q[0], p[1] - q[1], p[2] - q[2])
            if (d < bd) {
              bd = d
              best = q
            }
          }
          if (!best || bd < 1e-4) continue
          const o = [(p[0] - best[0]) / bd, (p[1] - best[1]) / bd, (p[2] - best[2]) / bd]
          dirs.forEach((d, k) => (sum[k] += Math.max(0, o[0] * d[0] + o[1] * d[1] + o[2] * d[2])))
          n++
        }
      }
    }
  }
  return { scores: sum.map((s) => (n ? s / n : 0)), rise }
}

/** How much more of the worked muscles the mirrored three-quarter view must show to be taken. */
export const MIRROR_GAIN = 0.2
/** The trunk's mean rise through the clip (pelvis to thorax, y of the unit vector) for a mirror. */
export const UPRIGHT_MIN = 0.4

/** The hero view mirrored through the figure's frontal plane: the same side and height, front and back swapped. */
export function mirroredView(hero: PresetCamera): ViewAngles {
  const facing = hero.facingDeg ?? 0
  return { azimuthDeg: (((2 * facing + 180 - hero.azimuthDeg) % 360) + 360) % 360, elevationDeg: hero.elevationDeg }
}

/**
 * The three-quarter view for Muscles / Work map mode: the clip's hero view, or its mirror through the
 * figure's frontal plane (same side, same height, from behind instead of in front, or the reverse)
 * when that shows clearly more of the worked muscles (`MIRROR_GAIN`): a deadlift's erectors and
 * glutes, a face pull's rear deltoid. Only for a trunk that is more up than lying (`UPRIGHT_MIN`):
 * the mirror of a lying figure's view looks from its head instead, past the rack. Not where the
 * clip says equipment stands in the way (`ClipCamera.workMirror`). Clay keeps the hero view.
 */
export function threeQuarterFor(clip: AnyClip, worked: readonly MuscleDef[], hero: PresetCamera & { workMirror?: false }, regions: ReadonlySet<RegionId> | null = null): ViewAngles {
  const own: ViewAngles = { azimuthDeg: hero.azimuthDeg, elevationDeg: hero.elevationDeg }
  if (!worked.length || hero.workMirror === false) return own
  const mirror = mirroredView(hero)
  const { scores, rise } = facingScore(clip, worked, [own, mirror], regions)
  return rise >= UPRIGHT_MIN && scores[1] > scores[0] + MIRROR_GAIN ? mirror : own
}
