/**
 * The neutral stance shown when a clip fails (and the bounds used to frame
 * it): the registered `idle-stand` clip if present, else the solver's
 * standing pose. Never throws.
 */
import { getClip } from '../clips/registry'
import { clipBounds, evaluateClip, type EvaluatedFrame } from '../clips/evaluate'
import type { Bounds } from '../props/types'
import { solvePose, standingPose } from '../rig/pose'

const STAND = standingPose()
const STAND_SOLVED = solvePose(STAND)

export function fallbackFrame(t = 0): EvaluatedFrame {
  const idle = getClip('idle-stand')
  if (idle) {
    try {
      return evaluateClip(idle, t)
    } catch {
      /* fall through */
    }
  }
  return { t, frame: { pose: STAND, effort: 0 }, solved: STAND_SOLVED, propStates: {} }
}

/** Framing bounds of the fallback stance. */
export function fallbackBounds(): Bounds {
  const idle = getClip('idle-stand')
  if (idle) {
    try {
      return clipBounds(idle, 4, false)
    } catch {
      /* fall through */
    }
  }
  return { min: [-0.45, 0, -0.35], max: [0.45, 1.85, 0.35] }
}
