/** Clip batch 1 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { declineBarbellBenchPress } from './decline-barbell-bench-press'
import { inclineBarbellBenchPress } from './incline-barbell-bench-press'
import { dumbbellBenchPress } from './dumbbell-bench-press'

export const BATCH_1: AnyClip[] = [declineBarbellBenchPress, inclineBarbellBenchPress, dumbbellBenchPress]
