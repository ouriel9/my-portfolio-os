/**
 * Spotter 3D exercise-demonstration engine — public API.
 *
 * In the app, load the viewer lazily so three.js stays out of the main chunk:
 *   const DemoCanvas = lazy(() => import('@/demo3d/DemoCanvas'))
 * and use `@/demo3d/clip-ids` (no three.js) for "does this exercise have a demo?".
 * Everything below is for engine work / clip authoring (see CLIPS.md).
 */
export { DemoCanvas, default } from './DemoCanvas'
export type { DemoCanvasProps, CameraPreset, MuscleHighlight, AnatomyMode, AnatomyDebug, AnatomyHit } from './DemoCanvas'
export { CLIP_IDS, hasClip, type ClipId } from './clip-ids'

// clips
export { getClip, listClipIds, listClips, registerClip } from './clips/registry'
export { defineClip, type Clip, type AnyClip, type ClipFrame, type ClipPhase, type ClipCamera, type Contact, type PhaseKey, type PropStates } from './clips/types'
export { rep, repCycle, pingPong, type Rep, type RepTiming } from './clips/timing'
export { evaluateClip, clipBounds, wrap01, type EvaluatedFrame } from './clips/evaluate'
export * as clipHelpers from './clips/helpers'

// rig
export {
  solvePose,
  lerpPose,
  rootFrame,
  rootFromAngles,
  rootFromVectors,
  standingPose,
  bodyToWorld,
  thumbDir,
  solveTwoBone,
  SIDES,
  type PoseSpec,
  type RootSpec,
  type SpineSpec,
  type JointAngles,
  type ScapulaSpec,
  type ArmSpec,
  type GripArmSpec,
  type ReachArmSpec,
  type FkArmSpec,
  type LegSpec,
  type PlantedLegSpec,
  type FreeLegSpec,
  type FkLegSpec,
  type HandShape,
  type Side,
  type SolvedPose,
  type SegmentId,
  type JointId,
  type PoseDiagnostics,
} from './rig/pose'
export { landmark, LANDMARK_DOC, type Landmark } from './rig/landmarks'
export { validateClip, formatReport, type ValidationReport, type ValidationIssue, type ValidateOptions } from './rig/validate'
export { Mannequin, type MannequinProps } from './rig/Mannequin'
export { MannequinView, DEFAULT_ACCENT, DEFAULT_BODY_COLOR } from './rig/mannequin-view'
export * as proportions from './rig/proportions'
export * as vec from './rig/math'

// equipment
export * from './props'
