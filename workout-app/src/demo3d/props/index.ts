/**
 * Equipment catalogue. Every class is a PropModel: construct it with its
 * config inside a clip's `props`, read anchors/helpers while authoring frames.
 */
export type { Anchor, Bounds, PropModel, PropView, StateOf } from './types'
export { Assembly, PartBuilder, createMaterials, geo, addPlate, plateSpec, PLATES, type Placement, type Materials, type MatKey } from './kit'
export { Barbell, Dumbbell, EzBar, type BarState, type DumbbellState, type EzBarState, type BarbellConfig } from './free-weights'
export {
  Bench,
  BenchRack,
  FloorMat,
  PlateStack,
  PullUpBar,
  DipStation,
  PreacherBench,
  Hyperextension,
  type BenchConfig,
  type RackConfig,
  type PullUpConfig,
  type DipConfig,
  type PreacherConfig,
  type HyperConfig,
} from './benches'
export { SquatRack, type SquatRackConfig } from './racks'
export {
  CableTower,
  CableCrossover,
  SeatedCableRow,
  type CableState,
  type CrossoverState,
  type AttachmentKind,
  type CableTowerConfig,
  type CrossoverConfig,
  type SeatedRowConfig,
} from './cable'
export {
  LegExtension,
  SeatedLegCurl,
  LyingLegCurl,
  LegPress,
  PecDeck,
  HipMachine,
  AbCrunch,
  type LeverState,
  type LegPressState,
  type PecDeckState,
  type HipMachineState,
  type AbCrunchState,
} from './machines'
