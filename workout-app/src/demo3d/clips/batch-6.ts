/** Clip batch 6 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { seatedDumbbellCurl } from './seated-dumbbell-curl'
import { seatedHammerCurl } from './seated-hammer-curl'
import { barbellCurl } from './barbell-curl'
import { dumbbellLateralRaise } from './dumbbell-lateral-raise'
import { oneArmDumbbellRow } from './one-arm-dumbbell-row'

export const BATCH_6: AnyClip[] = [seatedDumbbellCurl, seatedHammerCurl, barbellCurl, dumbbellLateralRaise, oneArmDumbbellRow]
