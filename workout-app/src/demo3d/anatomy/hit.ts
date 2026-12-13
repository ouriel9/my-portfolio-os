/**
 * What a tap on the figure landed on (V3-SPEC §8.1 "region sheet on tap").
 *
 * The tap raycasts the posed skinned mesh once (three skins each tested vertex on the CPU, a few tens
 * of milliseconds on a phone: fine for a tap, never per frame). The baked attributes of the hit
 * triangle are interpolated with the hit's barycentric coordinates: the anatomy slots give the muscle,
 * side and (u, v), and so the region (`regionAt`); the v2 group weights give the fallback group for
 * skin outside every muscle sheet.
 */
import type { MuscleId } from '@/core/types'
import { MUSCLE_DEFS, coversAnother, regionAt, type MuscleDef } from '@/data/anatomy/muscles'
import type { RegionId } from '@/data/anatomy/regions'
import type { Side } from '../rig/pose'
import { SLOTS, UV_MAX, UV_MIN } from './bake'
import { defOfId, sideOfId } from './ids'

export interface AnatomyHit {
  /** Baked muscle id (side included), or null outside every muscle sheet. */
  anatId: number | null
  muscle: MuscleDef | null
  side: Side | null
  /** Across / along the fibres, 0 … 1 (null outside every sheet). */
  u: number | null
  v: number | null
  /** The named sub-region under the tap, when the muscle defines one there. */
  region: RegionId | null
  /** The strongest v2 group under the tap (the fallback for skin outside every sheet). */
  group: MuscleId | null
}

/** Minimal attribute view (three's BufferAttribute satisfies it). */
export interface AttrLike {
  getX(i: number): number
  getY(i: number): number
  getZ?(i: number): number
  getW?(i: number): number
  itemSize: number
}

/**
 * The packed anatomy attributes (`bake.ts` `SlotAttributes`) as three reads them: the weights and the
 * (u, v) normalised to 0 … 1 (`getX` denormalises), the (u, v) over [UV_MIN, UV_MAX].
 */
export interface HitAttributes {
  aAnatId: AttrLike
  aAnatW: AttrLike
  aAnatUV0: AttrLike
  aAnatUV1: AttrLike
  aMusIdx: AttrLike
  aMusW: AttrLike
}

const comp = (a: AttrLike, i: number, k: number): number =>
  k === 0 ? a.getX(i) : k === 1 ? a.getY(i) : k === 2 ? (a.getZ?.(i) ?? 0) : (a.getW?.(i) ?? 0)
/** (u, v) component k of a slot at a vertex. */
const uvComp = (attrs: HitAttributes, i: number, slot: number, k: 0 | 1): number =>
  UV_MIN + comp(slot < 2 ? attrs.aAnatUV0 : attrs.aAnatUV1, i, (slot & 1) * 2 + k) * (UV_MAX - UV_MIN)

/** Minimum interpolated weight for the tap to count as inside a muscle's outline. */
export const HIT_MIN_WEIGHT = 0.35

/**
 * Interpolate the baked attributes of triangle (a, b, c) at barycentric `bary` and name what is there.
 * `groups` maps the v2 group index to its id (`MUSCLES`).
 */
export function anatomyHitAt(
  attrs: HitAttributes,
  face: readonly [number, number, number],
  bary: readonly [number, number, number],
  groups: readonly MuscleId[],
  defs: readonly MuscleDef[] = MUSCLE_DEFS,
): AnatomyHit {
  // per slot: the id of the vertex with the most weight in that slot (ids are per vertex, the weight
  // falls to 0 at the dilated border), the interpolated weight and (u, v)
  let best: { id: number; w: number; u: number; v: number; score: number } | null = null
  for (let slot = 0; slot < SLOTS; slot++) {
    let w = 0
    let topW = -1
    let id = -1
    for (let k = 0; k < 3; k++) {
      const vw = comp(attrs.aAnatW, face[k], slot)
      w += vw * bary[k]
      if (vw > topW) {
        topW = vw
        id = comp(attrs.aAnatId, face[k], slot)
      }
    }
    if (id < 0 || topW <= 0) continue
    // (u, v) only from the vertices that carry this muscle in this slot
    let u = 0
    let v = 0
    let sw = 0
    for (let k = 0; k < 3; k++) {
      if (comp(attrs.aAnatId, face[k], slot) !== id) continue
      u += uvComp(attrs, face[k], slot, 0) * bary[k]
      v += uvComp(attrs, face[k], slot, 1) * bary[k]
      sw += bary[k]
    }
    if (sw <= 0) continue
    u /= sw
    v /= sw
    // as in the shader, a tap names what is drawn on top: a deep muscle (the vastus intermedius under
    // the rectus femoris) loses to the superficial one, and a covering muscle (the deltoid over the
    // triceps' origin) wins inside its own outline
    const inside = u >= -0.01 && u <= 1.01 && v >= -0.01 && v <= 1.01 ? 1 : 0
    const def = defOfId(Math.round(id), defs)
    const top = def && def.layer !== 'deep' && coversAnother(def, defs) ? 2 : 1
    const score = w * inside * top - (def?.layer === 'deep' ? 0.5 : 0)
    if (!best || score > best.score) best = { id: Math.round(id), w, u, v, score }
  }

  // the strongest v2 group (top-4 weights per vertex)
  const acc = new Map<number, number>()
  for (let k = 0; k < 3; k++) {
    for (let j = 0; j < 4; j++) {
      const wj = comp(attrs.aMusW, face[k], j)
      if (wj <= 0) continue
      const gi = Math.round(comp(attrs.aMusIdx, face[k], j))
      acc.set(gi, (acc.get(gi) ?? 0) + wj * bary[k])
    }
  }
  let group: MuscleId | null = null
  let gw = 0.05
  for (const [gi, w] of acc) {
    if (w > gw && groups[gi]) {
      gw = w
      group = groups[gi]
    }
  }

  if (!best || best.w < HIT_MIN_WEIGHT) return { anatId: null, muscle: null, side: null, u: null, v: null, region: null, group }
  const def = defOfId(best.id, defs) ?? null
  const u = Math.min(1, Math.max(0, best.u))
  const v = Math.min(1, Math.max(0, best.v))
  return {
    anatId: best.id,
    muscle: def,
    side: sideOfId(best.id),
    u,
    v,
    region: def ? regionAt(def, u, v) : null,
    group,
  }
}
