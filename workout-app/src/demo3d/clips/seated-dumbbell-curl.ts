/**
 * Seated dumbbell curl (supinated) — and the shared builder for the seated
 * hammer curl.
 *
 * Setup: sitting tall at the foot end of a flat bench (sit bones ~18 cm from
 * the front edge), thighs about horizontal, feet flat about hip-width, shoulders
 * down and back. A dumbbell hangs in each hand beside the bench, upper arms
 * vertical at the sides. A little abduction (≈ 10–13°) plus ~10° of external
 * rotation (the elbow's natural carrying angle) keeps the curl plane sagittal
 * so the inner dumbbell heads clear the seat edge and pass just outside the
 * thighs (checked numerically while authoring: ≥ 0 cm against the thigh
 * capsule over the whole rep).
 *
 * Movement: only the elbows flex (FK arms relative to the thorax). The
 * dumbbells trace a forward-and-up arc around the elbows, the upper arms
 * drift forward ≤ 12°, the torso / scapulae / legs never move. Full extension
 * at the bottom (elbow ≈ 6°), forearms just past vertical at the top
 * (elbow ≈ 136°), 1 s squeeze, slow ~2.6 s lowering. Both arms together.
 *
 * The body drives the props: the FK fists give each dumbbell's centre and the
 * thumb direction gives its handle axis (supinated: handle left-right; hammer:
 * handle front-to-back).
 */
import { Bench, Dumbbell } from '../props'
import { type ArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { HIP_HALF_WIDTH, SIT_DEPTH } from '../rig/proportions'
import { type V3, mix } from './helpers'
import { rep } from './timing'
import { type Clip, defineClip } from './types'
import type { MuscleId } from '@/core/types'

/** The bench is shifted back so the hip sits this far ahead of its seat/back hinge (seat front edge ~14 cm ahead of the hip). */
const HIP_ON_SEAT = 0.2

export interface SeatedCurlOptions {
  id: string
  title: string
  /** Forearm rotation at the bottom / top (− = supination; 0 = neutral, thumbs forward). */
  pronation: [number, number]
  /** Shoulder abduction at the bottom / top (dumbbell clearance). */
  abduct: [number, number]
  /** Humeral rotation at the bottom / top (− = external: keeps the curl plane from swinging inward). */
  rotate?: [number, number]
  /** Feet: lateral offset of each foot from the midline. */
  feetX?: number
  /** Elbow flexion at the top. */
  elbowTop: number
  muscles: { primary: MuscleId[]; secondary: MuscleId[] }
  camera: { azimuthDeg: number; elevationDeg: number; zoom?: number }
}

export function makeSeatedCurl(o: SeatedCurlOptions) {
  // bench along Z behind the lifter; the figure sits on the seat end, facing +Z
  const bench = new Bench({ position: [0, 0, -HIP_ON_SEAT] })
  const dbL = new Dumbbell()
  const dbR = new Dumbbell()
  const seatTop = bench.padPoint(-0.2)[1]
  const feetX = o.feetX ?? HIP_HALF_WIDTH + 0.02
  const rot = o.rotate ?? [0, 0]

  const timing = rep({
    first: 'concentric',
    concentric: 1.1,
    bottomPause: 0.85,
    eccentric: 2.6,
    labels: { concentric: 'curl', eccentric: 'down', bottom: 'squeeze' },
  })

  /** Torso, legs and head: fixed for the whole set. */
  const BODY: PoseSpec = {
    root: { pos: [0, seatTop + SIT_DEPTH, 0], pitch: 0 },
    spine: { flex: -2 },
    neck: { flex: 4 },
    scapula: { l: { elevation: -0.3, protraction: -0.35 }, r: { elevation: -0.3, protraction: -0.35 } },
    legs: {
      l: { plant: [feetX, 0, 0.47], toe: [0.15, 0, 1] },
      r: { plant: [-feetX, 0, 0.47], toe: [-0.15, 0, 1] },
    },
  }

  /** FK arm at rep progress p (0 = arms straight, 1 = top of the curl). */
  function arm(p: number): ArmSpec {
    // upper arm stays pinned until the forearm passes horizontal, then drifts a few degrees forward
    const drift = Math.max(0, (p - 0.45) / 0.55)
    return {
      fk: { flex: mix(1, 12, drift * drift), abduct: mix(o.abduct[0], o.abduct[1], p), rotate: mix(rot[0], rot[1], p), elbow: mix(6, o.elbowTop, p) },
      pronation: mix(o.pronation[0], o.pronation[1], p),
      wristFlex: mix(0, 6, p),
      hand: 'grip',
    }
  }

  const clip: Clip<{ bench: Bench; dbL: Dumbbell; dbR: Dumbbell }> = defineClip({
    id: o.id,
    title: o.title,
    durationSec: timing.durationSec,
    camera: { ...o.camera, fit: 'figure' as const },
    phases: timing.phases,
    muscles: o.muscles,
    props: { bench, dbL, dbR },
    contacts: [
      { landmark: 'sitBones', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
      { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
      { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
    ],
    frame(t) {
      const p = timing.progress(t)
      const a = arm(p)
      const pose: PoseSpec = { ...BODY, arms: { l: a, r: a } }
      const s = solvePose(pose)
      const db = (side: Side) => ({
        center: side === 'l' ? s.joints.lGrip : s.joints.rGrip,
        axis: thumbDir(side === 'l' ? s.frames.lHand : s.frames.rHand, side) as V3,
      })
      return {
        pose,
        props: { dbL: db('l'), dbR: db('r') },
        effort: timing.effort(t),
      }
    },
  })
  return clip
}

export const seatedDumbbellCurl = makeSeatedCurl({
  id: 'seated-dumbbell-curl',
  title: 'Seated dumbbell curl',
  // palms forward at the bottom, a touch more supination (little finger up) at the top
  pronation: [-78, -84],
  abduct: [13, 9],
  rotate: [-12, -8],
  elbowTop: 136,
  muscles: { primary: ['biceps'], secondary: ['brachialis', 'forearms'] },
  camera: { azimuthDeg: 38, elevationDeg: 8, zoom: 1.05 },
})
