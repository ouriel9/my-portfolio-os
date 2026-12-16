/**
 * How the wrist moves in each built-in exercise, for the watch's rep counter (requests §7,
 * DECISIONS D71). The watch tunes its counting by this class (garmin/source/RepCount.mc, the
 * same codes); 0 is "not counted": the hands stay still (leg machines, pull-up, hanging leg
 * raise), a hold, or an exercise the lifter made (no class known).
 */
export const REP_MOTION = {
  none: 0,
  /** The wrist goes up and down in a line: bench, overhead press, dip, push-up. */
  press: 1,
  /** Pulldown and rows. */
  pull: 2,
  /** The body carries the wrist: squat, deadlift, hip thrust, split squat. */
  squat: 3,
  /** The forearm turns: curls and triceps extensions. */
  curl: 4,
  /** The arm or the trunk turns: lateral raise, face pull, back extension, crunch. */
  raise: 5,
  /** A level arc: pec deck, crossover, reverse fly. */
  fly: 6,
} as const

export type RepMotion = (typeof REP_MOTION)[keyof typeof REP_MOTION]

const M = REP_MOTION

const BY_EXERCISE: Readonly<Record<string, RepMotion>> = {
  'barbell-bench-press': M.press,
  'decline-barbell-bench-press': M.press,
  'incline-barbell-bench-press': M.press,
  'incline-dumbbell-press': M.press,
  'dumbbell-bench-press': M.press,
  'standing-overhead-press': M.press,
  'seated-dumbbell-shoulder-press': M.press,
  'parallel-bar-dip': M.press,
  'push-up': M.press,
  'lat-pulldown': M.pull,
  'seated-cable-row': M.pull,
  'barbell-bent-over-row': M.pull,
  'one-arm-dumbbell-row': M.pull,
  'barbell-back-squat': M.squat,
  'conventional-deadlift': M.squat,
  'romanian-deadlift': M.squat,
  'bulgarian-split-squat': M.squat,
  'barbell-hip-thrust': M.squat,
  'seated-dumbbell-curl': M.curl,
  'seated-hammer-curl': M.curl,
  'preacher-curl-machine': M.curl,
  'barbell-curl': M.curl,
  'rope-triceps-pushdown': M.curl,
  'overhead-cable-triceps-extension': M.curl,
  'lying-ez-bar-skull-crusher': M.curl,
  'dumbbell-lateral-raise': M.raise,
  'cable-lateral-raise-bilateral': M.raise,
  'face-pull': M.raise,
  'back-extension-45': M.raise,
  'side-back-extension': M.raise,
  'ab-crunch-machine': M.raise,
  'pec-deck': M.fly,
  'cable-crossover': M.fly,
  'cable-reverse-fly': M.fly,
}

/** The movement class of `exerciseId` (0: not counted). */
export function repMotion(exerciseId: string): RepMotion {
  return BY_EXERCISE[exerciseId] ?? M.none
}
