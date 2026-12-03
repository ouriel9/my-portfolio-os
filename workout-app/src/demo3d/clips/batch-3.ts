/** Clip batch 3 — owned by one clip-authoring agent. Add this batch's clips here (one file per clip). */
import type { AnyClip } from './types'
import { pecDeck } from './pec-deck'
import { abCrunchMachine } from './ab-crunch-machine'
import { preacherCurlMachine } from './preacher-curl-machine'
import { legPress } from './leg-press'
import { legPressCalfRaise } from './leg-press-calf-raise'
import { seatedLegCurl } from './seated-leg-curl'
import { hipAbductionMachine } from './hip-abduction-machine'
import { hipAdductionMachine } from './hip-adduction-machine'
import { lyingLegCurl } from './lying-leg-curl'

export const BATCH_3: AnyClip[] = [
  pecDeck,
  abCrunchMachine,
  preacherCurlMachine,
  legPress,
  legPressCalfRaise,
  seatedLegCurl,
  hipAbductionMachine,
  hipAdductionMachine,
  lyingLegCurl,
]
