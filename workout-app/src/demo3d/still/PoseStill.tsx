// V2-STUB owner: CLIPS
/**
 * A still frame of an exercise's 3D clip, for cue diagrams (docs/V2-CONTRACTS.md §3–4).
 *
 *   <PoseStill exerciseId="cable-reverse-fly" phase={0.33} view="front"
 *              highlight={['lGrip', 'rear-delts']} overlays={[{ type: 'level', at: 'shoulder' }]} size={280} />
 *
 *  - phase: normalised clip time t ∈ [0, 1] (`clip.frame(t)`), one loop = one rep.
 *  - view: the 3D viewer's camera presets ('three-quarter' = the clip's hero camera).
 *  - highlight: joint / landmark names (rig/landmarks POSE_TARGETS → a ring marker) or muscle ids
 *    (MUSCLES → that muscle tinted with the accent).
 *  - overlays: angle arcs at ANGLE_JOINTS with "165°", level lines (pulley / shoulder / hip),
 *    motion arrows in the lifter's frame. Drawn on top in theme tokens, readable in RTL and LTR.
 *  - size: CSS px of the square box (default 240; the component may render a smaller canvas).
 * Renders nothing interactive (no orbit), respects reduced motion (it is a still), lazy-loads
 * three.js, and has an accessible name (`label`, else "<exercise> — still").
 * Placeholder until CLIPS lands the real renderer.
 */
import type { PoseOverlay, PoseView } from '@/core/types'

export interface PoseStillProps {
  exerciseId: string
  phase: number
  view: PoseView
  highlight?: string[]
  overlays?: PoseOverlay[]
  /** Square box size in CSS px. Default 240. */
  size?: number
  /** Accessible description (e.g. the cue text). */
  label?: string
  className?: string
}

export function PoseStill({ exerciseId, phase, view, size = 240, label, className }: PoseStillProps) {
  return (
    <div
      role="img"
      aria-label={label ?? `${exerciseId} · ${view} · ${Math.round(phase * 100)}%`}
      data-v2-stub="PoseStill"
      className={['grid place-items-center rounded-lg border border-dashed border-line bg-tonal text-caption text-ink-3', className].filter(Boolean).join(' ')}
      style={{ width: size, height: size, maxWidth: '100%' }}
    >
      {view} · {phase.toFixed(2)}
    </div>
  )
}

export default PoseStill
