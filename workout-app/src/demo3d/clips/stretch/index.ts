/**
 * Every stretch still, in the order of docs/v3-research/stretching.md §6.1 (items 16, 17 and
 * 27–30 are on-court drills shown as text only: no still).
 */
import { calfWallBent, calfWallStraight, couchStretch, legSwingFrontal, legSwingSagittal, wallExternalRotation, wallPecLow } from './at-wall'
import type { AnyStillDef } from './build'
import { figure4, hip9090, sleeperModified, supineHamstring } from './floor'
import { halfKneelingHipFlexor, kneelingLatFloor, threadTheNeedle } from './kneeling'
import { cossackSquat, inchworm, lungeRotation, worldsGreatest } from './moving'
import { armCircles, crossBodyShoulder, pullApart, singleLegBalance, wristExtensor, wristFlexor } from './standing'

export const STRETCH_STILLS: readonly AnyStillDef[] = [
  crossBodyShoulder,
  sleeperModified,
  wallPecLow,
  kneelingLatFloor,
  halfKneelingHipFlexor,
  couchStretch,
  supineHamstring,
  figure4,
  calfWallStraight,
  calfWallBent,
  wristFlexor,
  wristExtensor,
  threadTheNeedle,
  hip9090,
  cossackSquat,
  legSwingSagittal,
  legSwingFrontal,
  lungeRotation,
  armCircles,
  worldsGreatest,
  inchworm,
  wallExternalRotation,
  pullApart,
  singleLegBalance,
]

export * from './build'
export type * from './types'
