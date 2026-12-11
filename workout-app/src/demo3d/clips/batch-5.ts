/** Clip batch 5 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { barbellBackSquat } from './barbell-back-squat'
import { conventionalDeadlift } from './conventional-deadlift'
import { romanianDeadlift } from './romanian-deadlift'
import { barbellBentOverRow } from './barbell-bent-over-row'
import { bulgarianSplitSquat } from './bulgarian-split-squat'

export const BATCH_5: AnyClip[] = [barbellBackSquat, conventionalDeadlift, romanianDeadlift, barbellBentOverRow, bulgarianSplitSquat]
