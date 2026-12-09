/**
 * Numeric ids of the baked muscles. A muscle's id is its index in `MUSCLE_DEFS` times two, plus its
 * side (left 0, right 1), so ids never move when muscles are appended. The id is the vertex attribute
 * value and the work-map tile (`workTexture.ts`).
 */
import { MUSCLE_DEFS, type MuscleDef } from '@/data/anatomy/muscles'
import type { Side } from '../rig/pose'
import { SIDES } from '../rig/pose'
import { type Frames, type SideMuscle, resolveMuscle } from './sheet'

/** Tile capacity of the work-map texture: 80 tiles (V3-SPEC §8.1), i.e. 40 muscles × 2 sides. */
export const MAX_MUSCLE_IDS = 80

export const anatId = (defIndex: number, side: Side) => defIndex * 2 + (side === 'l' ? 0 : 1)
export const sideOfId = (id: number): Side => (id % 2 === 0 ? 'l' : 'r')
export const defOfId = (id: number, defs: readonly MuscleDef[] = MUSCLE_DEFS): MuscleDef | undefined => defs[id >> 1]

if (MUSCLE_DEFS.length * 2 > MAX_MUSCLE_IDS) throw new Error('anatomy: more muscles than work-map tiles')

/** Every defined muscle on both sides, in id order. */
export function sideMuscles(rest: Frames, defs: readonly MuscleDef[] = MUSCLE_DEFS): SideMuscle[] {
  return defs.flatMap((d, i) => SIDES.map((s) => resolveMuscle(d, s, anatId(i, s), rest)))
}
