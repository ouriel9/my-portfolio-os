/**
 * Renders one cue diagram (core/types DiagramSpec; semantics in docs/V2-CONTRACTS.md §3).
 *
 *   <DiagramView spec={cue.diagram} exerciseId="cable-reverse-fly" />
 *   <DiagramView spec={spec} exerciseId={id} size={160} label={cueText} />   // narrower, named
 *
 *  - pose    → <PoseStill> of the exercise's own clip (demo3d/still/PoseStill, lazy-loaded so
 *              three.js stays out of the page chunk), square, up to `size` px.
 *  - angle   → SVG protractor (bench / torso / joint / cable), a range as a band.
 *  - path    → SVG bar / hand path with start marker and direction arrow.
 *  - pulley  → SVG figure between one or two towers, the wheel at the body landmark.
 *  - tempo   → the rep as a timeline of phases with seconds (runs in the reading direction).
 *  - compare → good / bad side by side (stacked when narrow), check / cross marks + labels; two
 *              angles are drawn at one scale (each side's box holds both drawings' extents).
 * Theme tokens only (CSS variables), no gradients; physical angles are never mirrored in RTL,
 * text and timelines are. Every drawing has role="img" and an accessible name.
 */
import { Component, Suspense, useState, type ReactNode } from 'react'
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { useElementWidth } from '@/ui/chart/useElementWidth'
import { CheckIcon, XIcon } from '@/ui/icons'
import { AngleDiagram } from './AngleDiagram'
import { PathDiagram } from './PathDiagram'
import { PulleyDiagram } from './PulleyDiagram'
import { poseStill } from './lazyStill'
import { diagramStrings } from './strings'
import { TempoDiagram } from './TempoDiagram'

export interface DiagramViewProps {
  spec: DiagramSpec
  /** Whose clip a pose diagram shows. */
  exerciseId: string
  /** Box width in CSS px (height follows the diagram). Default: fill the container. */
  size?: number
  className?: string
  /** Accessible description for a pose still (e.g. the cue text). Optional. */
  label?: string
}

/** Below this width a diagram drops to its compact type sizes (compare columns, small sheets). */
const COMPACT_BELOW = 220

export function DiagramView(props: DiagramViewProps) {
  return <DiagramBox {...props} />
}

/** DiagramView plus `peer`: the other side of a compare, so both angles share one scale. */
function DiagramBox({ spec, exerciseId, size, className, label, peer }: DiagramViewProps & { peer?: DiagramSpec }) {
  const [ref, width] = useElementWidth<HTMLDivElement>()
  const compact = (size ?? Infinity) < COMPACT_BELOW || (width > 0 && width < COMPACT_BELOW)
  return (
    <div
      ref={ref}
      data-diagram={spec.kind}
      className={cn('mx-auto w-full min-w-0', className)}
      style={size ? { maxWidth: size } : undefined}
    >
      <Diagram spec={spec} exerciseId={exerciseId} compact={compact} width={width} size={size} label={label} peer={peer} />
    </div>
  )
}

function Diagram({
  spec,
  exerciseId,
  compact,
  width,
  size,
  label,
  peer,
}: {
  spec: DiagramSpec
  exerciseId: string
  compact: boolean
  width: number
  size?: number
  label?: string
  peer?: DiagramSpec
}) {
  switch (spec.kind) {
    case 'pose':
      return <PoseDiagram spec={spec} exerciseId={exerciseId} width={width} size={size} label={label} />
    case 'angle':
      return (
        <AngleDiagram
          spec={spec}
          exerciseId={exerciseId}
          compact={compact}
          containerWidth={Math.min(width, size ?? Infinity)}
          peer={peer?.kind === 'angle' ? peer : undefined}
        />
      )
    case 'path':
      return <PathDiagram spec={spec} compact={compact} />
    case 'pulley':
      return <PulleyDiagram height={spec.height} towers={spec.towers} compact={compact} />
    case 'tempo':
      return <TempoDiagram spec={spec} compact={compact} />
    case 'compare':
      return <CompareDiagram spec={spec} exerciseId={exerciseId} />
  }
}

/* ───────────────────────── compare ───────────────────────── */

type CompareSpec = Extract<DiagramSpec, { kind: 'compare' }>

function CompareDiagram({ spec, exerciseId }: { spec: CompareSpec; exerciseId: string }) {
  const t = useStrings(diagramStrings)
  const L = useL()
  const sides = [
    { good: true, spec: spec.good, label: L.text(spec.goodLabel) || t.good },
    { good: false, spec: spec.bad, label: L.text(spec.badLabel) || t.bad },
  ]
  return (
    <div role="group" aria-label={t.compareAria} className="@container w-full">
      {/* Side by side from ~two narrow phone columns up; stacked below that. */}
      <ul role="list" className="grid grid-cols-1 gap-x-4 gap-y-6 @[19rem]:grid-cols-2">
        {sides.map((s, i) => (
          <li key={String(s.good)} className="flex min-w-0 flex-col gap-3">
            <p className="flex items-start gap-2 self-stretch">
              <Mark good={s.good} />
              <span className={cn('min-w-0 pt-0.5 text-label', s.good ? 'text-ink' : 'text-ink-2')}>
                <span className="sr-only">{s.good ? t.good : t.bad}: </span>
                {s.label}
              </span>
            </p>
            {/* A nested compare is invalid content; draw nothing rather than recurse. */}
            {s.spec.kind !== 'compare' && (
              <DiagramBox
                spec={s.spec}
                exerciseId={exerciseId}
                size={260}
                peer={sides[1 - i].spec}
                className="flex flex-1 flex-col justify-end"
              />
            )}
          </li>
        ))}
      </ul>
    </div>
  )
}

/** Check (filled, ink) or cross (outlined, quieter): shape + fill carry the meaning, not hue. */
function Mark({ good }: { good: boolean }) {
  return good ? (
    <span aria-hidden className="grid size-6 shrink-0 place-items-center rounded-full bg-primary text-on-primary">
      <CheckIcon weight="bold" size={14} />
    </span>
  ) : (
    <span aria-hidden className="grid size-6 shrink-0 place-items-center rounded-full border-2 border-control text-ink-2">
      <XIcon weight="bold" size={12} />
    </span>
  )
}

/* ───────────────────────── pose ───────────────────────── */

type PoseSpec = Extract<DiagramSpec, { kind: 'pose' }>

function PoseDiagram({
  spec,
  exerciseId,
  width,
  size,
  label,
}: {
  spec: PoseSpec
  exerciseId: string
  width: number
  size?: number
  label?: string
}) {
  const [attempt, setAttempt] = useState(0)
  // Square, as wide as the box allows, capped so it never dominates a tall sheet.
  const px = Math.round(Math.min(width || size || 280, size ?? 300, 300))
  const box = (
    <div aria-hidden className="mx-auto rounded-lg bg-tonal" style={{ width: px, height: px, maxWidth: '100%' }} />
  )
  if (!width) return box
  const Still = poseStill()
  return (
    <StillBoundary key={attempt} onRetry={() => setAttempt((a) => a + 1)} size={px}>
      <Suspense fallback={box}>
        <Still
          exerciseId={exerciseId}
          phase={spec.phase}
          view={spec.view}
          highlight={spec.highlight}
          overlays={spec.overlays}
          anatomy={spec.mode}
          size={px}
          label={label}
          className="mx-auto"
        />
      </Suspense>
    </StillBoundary>
  )
}

class StillBoundary extends Component<{ children: ReactNode; onRetry: () => void; size: number }, { failed: boolean }> {
  state = { failed: false }
  static getDerivedStateFromError() {
    return { failed: true }
  }
  render() {
    if (!this.state.failed) return this.props.children
    return <StillError size={this.props.size} onRetry={this.props.onRetry} />
  }
}

function StillError({ size, onRetry }: { size: number; onRetry: () => void }) {
  const t = useStrings(diagramStrings)
  return (
    <div
      className="mx-auto flex flex-col items-center justify-center gap-2 rounded-lg bg-tonal p-4 text-center"
      style={{ width: size, height: size, maxWidth: '100%' }}
    >
      <p className="text-caption text-ink-2">{t.stillUnavailable}</p>
      <Button variant="ghost" onClick={onRetry}>
        {t.retry}
      </Button>
    </div>
  )
}

export default DiagramView
