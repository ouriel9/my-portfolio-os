// Types for scripts/cue-rules.mjs (imported by src/data/exercises.cues.test.ts).
export interface CueRuleContext {
  exerciseIds: string[]
  /** The id implied by the file name (<id>.json). */
  fileId?: string
  /** Joint + landmark names (src/demo3d/rig/landmarks.ts POSE_TARGETS). */
  poseTargets: readonly string[]
  /** Joints an angle overlay can measure (ANGLE_JOINTS). */
  angleJoints: readonly string[]
  /** Muscle ids (core/types MUSCLES): valid pose highlights too. */
  muscles: readonly string[]
}
export const RULES: {
  minCues: number
  maxCues: number
  maxTextChars: number
  minDetailSentences: number
  maxTempoPhases: number
  maxTempoSec: number
}
export const PULLEY_HEIGHTS: string[]
export const POSE_VIEWS: string[]
export const POSE_MODES: string[]
export const ARROW_DIRS: string[]
export const LEVEL_AT: string[]
export const ANGLE_SUBJECTS: string[]
export const PATH_SHAPES: string[]
export const DIAGRAM_KINDS: string[]
export const ANGLE_RANGES: Record<string, [number, number]>
export function countSentences(text: string): number
export function validateDiagram(d: unknown, ctx: CueRuleContext, where?: string, nested?: boolean): string[]
export function validateSetupCard(card: unknown, where?: string): string[]
export function validateCue(cue: unknown, ctx: CueRuleContext, where?: string): string[]
export function validateCueFile(file: unknown, ctx: CueRuleContext): string[]
