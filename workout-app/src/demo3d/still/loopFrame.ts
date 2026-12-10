/**
 * The points a tight loop camera frames (pure: no three.js): the figure's joints over the whole
 * rep, the top of the head, and the hands' reach. Cached per clip (the clips are fixed).
 */
import { evaluateClip } from '../clips/evaluate'
import type { AnyClip } from '../clips/types'
import type { V3 } from '../rig/math'

/** Phases sampled over the rep. */
export const LOOP_SAMPLES = 24

const cache = new Map<string, V3[]>()

export function loopPoints(clip: AnyClip): V3[] {
  const hit = cache.get(clip.id)
  if (hit) return hit
  const pts: V3[] = []
  for (let i = 0; i < LOOP_SAMPLES; i++) {
    const e = evaluateClip(clip, i / LOOP_SAMPLES)
    for (const j of Object.values(e.solved.joints)) pts.push([j[0], j[1], j[2]])
    const h = e.solved.frames.head
    pts.push([h.o[0] + h.y[0] * 0.2, h.o[1] + h.y[1] * 0.2, h.o[2] + h.y[2] * 0.2])
  }
  cache.set(clip.id, pts)
  return pts
}
