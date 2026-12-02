/** Clip batch 2 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { overheadCableTricepsExtension } from './overhead-cable-triceps-extension'
import { cableLateralRaiseBilateral } from './cable-lateral-raise-bilateral'
import { facePull } from './face-pull'
import { cableReverseFly } from './cable-reverse-fly'
import { cableCrossover } from './cable-crossover'
import { seatedCableRow } from './seated-cable-row'
import { latPulldown } from './lat-pulldown'

export const BATCH_2: AnyClip[] = [overheadCableTricepsExtension, cableLateralRaiseBilateral, facePull, cableReverseFly, cableCrossover, seatedCableRow, latPulldown]
