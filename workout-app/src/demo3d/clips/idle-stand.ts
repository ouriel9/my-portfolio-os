/**
 * Neutral standing pose with a slow breathing sway. Used as a fallback and for
 * checking the mannequin itself.
 */
import { standingPose } from '../rig/pose'
import { pingPong } from './timing'
import { defineClip } from './types'

export const idleStand = defineClip({
  id: 'idle-stand',
  title: 'Idle (standing)',
  durationSec: 4,
  camera: { azimuthDeg: 30, elevationDeg: 8, fit: 'figure' },
  phases: [{ at: 0, key: 'hold', kind: 'pause' }],
  props: {},
  frame(t) {
    const b = pingPong(t)
    const pose = standingPose()
    return {
      pose: {
        ...pose,
        spine: { flex: -1 + b * 1.5, thorax: { flex: -1 } },
        neck: { flex: 3 },
        scapula: { l: { elevation: b * 0.12 }, r: { elevation: b * 0.12 } },
        arms: {
          l: { fk: { flex: 2, abduct: 9 + b, elbow: 14 }, hand: 'relaxed' },
          r: { fk: { flex: 2, abduct: 9 + b, elbow: 14 }, hand: 'relaxed' },
        },
      },
      effort: 0,
    }
  },
})
