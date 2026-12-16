/**
 * Seated incline dumbbell curl, 65° backrest (supinated) — and the shared
 * builder for the seated incline hammer curl.
 *
 * Setup (owner's set-up, spec §0 / §1.3): an adjustable bench with the SEAT at
 * its lowest (flat) setting and the BACKREST reclined to 65° from the floor,
 * i.e. ~25° back from vertical — a mild recline, NOT the deep 45° incline
 * curl. Hips all the way back in the seat crease; the back, the shoulder
 * blades and the back of the head rest on the pad for the whole set (settled
 * on the pad like the seated presses: sit bones on the seat, upper back and
 * head on the back pad). Knees ≈ 90°, feet flat about hip-width.
 *
 * Arms: the upper arms hang VERTICALLY (world), so with the reclined trunk
 * they sit ~25° behind the torso line (shoulder extension relative to the
 * thorax, solved numerically). A little abduction (≈ 10°) and external
 * rotation keep the curl plane sagittal so the dumbbells hang beside the
 * bench frame, below the back pad, a hand's width behind the hips.
 *
 * Movement: only the elbows flex (FK arms relative to the thorax). The upper
 * arms stay still until the forearms pass horizontal, then drift forward
 * ≤ 8° (world) at the top. Full extension at the bottom (elbow ≈ 6°); the top
 * stops with the forearms ~35–45° short of vertical (elbow ≈ 132–136°) —
 * with a vertical upper arm that is the end of the biceps' range, not a
 * shortened rep. 1 s squeeze, slow ~2.6 s lowering. Both arms together.
 *
 * The body drives the props: the FK fists give each dumbbell's centre and the
 * thumb direction gives its handle axis (supinated: handle left-right; hammer:
 * handle front-to-back).
 */
import { Bench, Dumbbell } from '../props'
import { type ArmSpec, type PoseSpec, type Side, solvePose, thumbDir } from '../rig/pose'
import { HIP_HALF_WIDTH } from '../rig/proportions'
import { type V3, mix, solve1d } from './helpers'
import { settleSupine } from './b1-bench-body'
import { rep } from './timing'
import { type Clip, defineClip } from './types'
import type { ClipExpect } from './rom'
import type { MuscleId } from '@/core/types'

/** Backrest angle from the floor (owner: ≈ 65°, about 25° back from vertical). */
export const CURL_BENCH_ANGLE = 65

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
  /** Documented ranges (V3-SPEC §8.8), passed through to the clip. */
  expect?: readonly ClipExpect[]
}

/** World forward drift of the upper arm at the top of the curl (deg). */
const TOP_DRIFT = 7

export function makeSeatedCurl(o: SeatedCurlOptions) {
  // seat toward +Z (the lifter faces +Z), back pad reclined toward −Z
  const bench = new Bench({ position: [0, 0, 0], angle: CURL_BENCH_ANGLE, seatAngle: 0 })
  const dbL = new Dumbbell()
  const dbR = new Dumbbell()
  const feetX = o.feetX ?? HIP_HALF_WIDTH + 0.03
  const rot = o.rotate ?? [0, 0]

  const timing = rep({
    first: 'concentric',
    concentric: 1.1,
    bottomPause: 0.85,
    eccentric: 2.6,
    labels: { concentric: 'curl', eccentric: 'down', bottom: 'squeeze' },
  })

  // ── trunk on the pad: sit bones on the seat, upper back + head on the back pad, no arch
  const scap = { elevation: -0.25, protraction: -0.4 }
  const setup = settleSupine(bench, { tilt: 0, seat: true, scap, headGap: 0.003 })
  const hip = setup.solved.joints.pelvis
  // knees ≈ 90°, shins about vertical, feet flat
  const footZ = hip[2] + 0.44
  const BODY: PoseSpec = {
    ...setup.BASE,
    legs: {
      l: { plant: [feetX, 0, footZ], toe: [0.15, 0, 1] },
      r: { plant: [-feetX, 0, footZ], toe: [-0.15, 0, 1] },
    },
  }

  const fkArm = (flex: number, p: number): ArmSpec => ({
    fk: { flex, abduct: mix(o.abduct[0], o.abduct[1], p), rotate: mix(rot[0], rot[1], p), elbow: mix(6, o.elbowTop, p) },
    pronation: mix(o.pronation[0], o.pronation[1], p),
    wristFlex: mix(0, 4, p), // wrists neutral: at most ~5° of flexion at the top
    hand: 'grip',
  })
  /** World angle of the left upper arm from vertical in the sagittal plane (+ = elbow ahead of the shoulder). */
  const sagittalTilt = (flex: number, p: number) => {
    const s = solvePose({ ...BODY, arms: { l: fkArm(flex, p) } })
    const d = [s.joints.lElbow[0] - s.joints.lShoulder[0], s.joints.lElbow[1] - s.joints.lShoulder[1], s.joints.lElbow[2] - s.joints.lShoulder[2]]
    return (Math.atan2(d[2], -d[1]) * 180) / Math.PI
  }
  // thorax-relative flexion that hangs the upper arm vertically (≈ −25°: the arm sits behind the reclined trunk)
  const FLEX_HANG = solve1d((f) => sagittalTilt(f, 0), -60, 20)
  const FLEX_TOP = solve1d((f) => sagittalTilt(f, 1) - TOP_DRIFT, -60, 30)

  /** FK arm at rep progress p (0 = arms straight, 1 = top of the curl). */
  function arm(p: number): ArmSpec {
    // the upper arm stays pinned until the forearm passes horizontal, then drifts a few degrees forward
    const drift = Math.max(0, (p - 0.45) / 0.55)
    return fkArm(mix(FLEX_HANG, FLEX_TOP, drift * drift), p)
  }

  const clip: Clip<{ bench: Bench; dbL: Dumbbell; dbR: Dumbbell }> = defineClip({
    id: o.id,
    title: o.title,
    expect: o.expect,
    durationSec: timing.durationSec,
    camera: { ...o.camera, fit: 'figure' as const },
    phases: timing.phases,
    muscles: o.muscles,
    props: { bench, dbL, dbR },
    contacts: [
      { landmark: 'sitBones', prop: 'bench', anchor: 'seatPad', mode: 'surface' },
      { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
      { landmark: 'headBack', prop: 'bench', anchor: 'backPad', mode: 'surface', tolerance: 0.025 },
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
  expect: [
    { joint: 'trunkIncline', at: 'all', min: 20, max: 30, source: ['cues'], note: 'backrest about 25° back from vertical (65° from the floor)' },
    { joint: 'upperArmIncline', at: 'all', min: 0, max: 10, source: ['cues'], note: 'upper arms point straight at the floor and stay there' },
    { joint: 'elbowFlex', at: 'start', min: 0, max: 10, source: ['cues'], note: 'bottom: arms straight, light stretch' },
    { joint: 'elbowFlex', at: 'end', min: 120, max: 150, source: ['aaos1965'], note: 'a full curl ends near the 145–150° elbow-flexion limit' },
  ],
  title: 'Seated incline dumbbell curl (65°)',
  // palms forward at the bottom, a touch more supination (little finger up) at the top
  pronation: [-78, -84],
  abduct: [12, 9],
  rotate: [-15, -9],
  elbowTop: 136,
  muscles: { primary: ['biceps'], secondary: ['brachialis', 'forearms'] },
  camera: { azimuthDeg: 58, elevationDeg: 8, zoom: 1.02 },
})
