/** Clip batch 1 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { declineBarbellBenchPress } from './decline-barbell-bench-press'
import { inclineBarbellBenchPress } from './incline-barbell-bench-press'
import { dumbbellBenchPress } from './dumbbell-bench-press'
import { inclineDumbbellPress } from './incline-dumbbell-press'
import { seatedDumbbellShoulderPress } from './seated-dumbbell-shoulder-press'
import { standingOverheadPress } from './standing-overhead-press'
import { lyingEzBarSkullCrusher } from './lying-ez-bar-skull-crusher'
import { barbellHipThrust } from './barbell-hip-thrust'

export const BATCH_1: AnyClip[] = [
  declineBarbellBenchPress,
  inclineBarbellBenchPress,
  dumbbellBenchPress,
  inclineDumbbellPress,
  seatedDumbbellShoulderPress,
  standingOverheadPress,
  lyingEzBarSkullCrusher,
  barbellHipThrust,
]
