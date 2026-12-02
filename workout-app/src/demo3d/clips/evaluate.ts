/**
 * Pure clip evaluation shared by the renderer and the validator.
 */
import { type V3 } from '../rig/math'
import { type SolvedPose, solvePose } from '../rig/pose'
import type { Bounds, PropSet } from '../props/types'
import type { AnyClip, ClipFrame } from './types'

export interface EvaluatedFrame {
  t: number
  frame: ClipFrame<PropSet>
  solved: SolvedPose
  /** Resolved state for every prop (frame state or the model's initial). */
  propStates: Record<string, unknown>
}

/** Wrap t into [0, 1). */
export const wrap01 = (t: number) => ((t % 1) + 1) % 1

export function evaluateClip(clip: AnyClip, t: number): EvaluatedFrame {
  const u = wrap01(t)
  const frame = clip.frame(u) as ClipFrame<PropSet>
  const solved = solvePose(frame.pose)
  const propStates: Record<string, unknown> = {}
  for (const [k, model] of Object.entries(clip.props as PropSet)) {
    const s = (frame.props as Record<string, unknown> | undefined)?.[k]
    propStates[k] = s ?? model.initial
  }
  return { t: u, frame, solved, propStates }
}

/** Union bounds of the figure (and optionally props) over the loop. */
export function clipBounds(clip: AnyClip, samples = 12, includeProps = true): Bounds {
  if (includeProps) {
    // frame the figure plus nearby equipment (props are clipped to the figure box ± 0.7 m)
    const fig = rawBounds(clip, samples, false)
    const all = rawBounds(clip, samples, true)
    const m = 0.7
    return {
      min: [0, 1, 2].map((i) => Math.min(fig.min[i], Math.max(all.min[i], fig.min[i] - m))) as unknown as V3,
      max: [0, 1, 2].map((i) => Math.max(fig.max[i], Math.min(all.max[i], fig.max[i] + m))) as unknown as V3,
    }
  }
  return rawBounds(clip, samples, false)
}

function rawBounds(clip: AnyClip, samples: number, includeProps: boolean): Bounds {
  const min: [number, number, number] = [Infinity, Infinity, Infinity]
  const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
  const grow = (p: V3, pad = 0) => {
    for (let i = 0; i < 3; i++) {
      min[i] = Math.min(min[i], p[i] - pad)
      max[i] = Math.max(max[i], p[i] + pad)
    }
  }
  for (let i = 0; i < samples; i++) {
    const e = evaluateClip(clip, i / samples)
    for (const j of Object.values(e.solved.joints)) grow(j, 0.09)
    // head top
    const h = e.solved.frames.head
    grow([h.o[0] + h.y[0] * 0.2, h.o[1] + h.y[1] * 0.2, h.o[2] + h.y[2] * 0.2], 0.08)
    if (includeProps) {
      for (const [k, m] of Object.entries(clip.props as PropSet)) {
        const b = m.bounds(e.propStates[k])
        grow(b.min)
        grow(b.max)
      }
    }
  }
  min[1] = Math.max(min[1], 0)
  return { min, max }
}
