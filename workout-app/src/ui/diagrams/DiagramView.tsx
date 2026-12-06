// V2-STUB owner: CUE-UI
/**
 * Renders one cue diagram (core/types DiagramSpec; semantics in docs/V2-CONTRACTS.md §3).
 *
 *   <DiagramView spec={cue.diagram} exerciseId="cable-reverse-fly" />
 *
 * pose → <PoseStill> of the exercise's clip (demo3d/still/PoseStill, lazy); angle / path /
 * pulley / tempo → theme-token SVG (no gradients, RTL-aware labels); compare → good / bad pair.
 * Placeholder until CUE-UI lands the real diagrams.
 */
import type { DiagramSpec } from '@/core/types'

export interface DiagramViewProps {
  spec: DiagramSpec
  /** Whose clip a pose diagram shows. */
  exerciseId: string
  /** Box width in CSS px (height follows the diagram). Default: fill the container. */
  size?: number
  className?: string
}

export function DiagramView({ spec, className }: DiagramViewProps) {
  return (
    <div data-v2-stub="DiagramView" className={['rounded-lg border border-dashed border-line p-4 text-caption text-ink-3', className].filter(Boolean).join(' ')}>
      {spec.kind}
    </div>
  )
}

export default DiagramView
