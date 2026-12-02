/** Clip batch 2 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { overheadCableTricepsExtension } from './overhead-cable-triceps-extension'
import { cableLateralRaiseBilateral } from './cable-lateral-raise-bilateral'
import { facePull } from './face-pull'

export const BATCH_2: AnyClip[] = [overheadCableTricepsExtension, cableLateralRaiseBilateral, facePull]
