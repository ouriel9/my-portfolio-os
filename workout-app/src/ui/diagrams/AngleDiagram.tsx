/**
 * Angle diagram: a protractor drawing for one angle or a range (docs/V2-CONTRACTS.md §3).
 *  - bench: side view of an adjustable bench, the backrest at the angle from horizontal.
 *  - torso: a side-view figure (facing right) leaning from vertical; seated or standing by exercise.
 *  - joint: two limb segments and the interior angle between them.
 *  - cable:  the cable from the hands to the pulley vs horizontal.
 * A range is a translucent band with the element drawn at its middle; numbers in tabular numerals
 * (placement: geometry.ts `angleLayout`). The two sides of a compare pass each other as `peer`
 * and share one viewBox, so "right" and "wrong" are drawn at the same scale.
 * Geometry is identical in RTL and LTR (physical angles).
 */
import type { ReactNode } from 'react'
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { angleBox, angleLayout, arcPath, crossesZero, formatDegrees, labelAnchor, polar, postureFor, type Posture, type Pt, wedgePath } from './geometry'
import { C, DiagramFigure, IsolatedText } from './parts'
import { diagramStrings } from './strings'

type AngleSpec = Extract<DiagramSpec, { kind: 'angle' }>

export { postureFor, type Posture }

interface Scene {
  /** Drawn first (behind). */
  back: ReactNode
  /** The measured element (front). */
  front: ReactNode
}

const LIMB = 11

export function AngleDiagram({
  spec,
  exerciseId,
  compact,
  containerWidth = 0,
  peer,
}: {
  spec: AngleSpec
  exerciseId: string
  compact?: boolean
  /** CSS px the diagram may use (measured by DiagramView); 0 = not measured yet. */
  containerWidth?: number
  /** The other side of a compare: both sides share one viewBox, so they are drawn at one scale. */
  peer?: AngleSpec
}) {
  const t = useStrings(diagramStrings)
  const L = useL()
  const posture = postureFor(exerciseId)
  const layout = angleLayout(spec, posture)
  const { subject, lo, hi, single, signed, dir, ref, measure, labels } = layout
  const { r: arcR, band: bandR } = layout.frame.arc
  const mid = (lo + hi) / 2
  const crosses = signed && crossesZero(lo, hi)

  const scene = buildScene(subject, dir(mid), posture, single ? null : [dir(lo), dir(hi)])
  const peerLayout = peer && peer.subject === subject ? angleLayout(peer, posture) : null
  const vb = angleBox(peerLayout ? [layout, peerLayout] : [layout], { containerPx: containerWidth, compact })

  const degText = crosses ? `${formatDegrees(lo, lo)} ${t.back} – ${formatDegrees(hi, hi)} ${t.forward}` : formatDegrees(lo, hi)
  const aria = `${t.subject[subject]}: ${degText}`

  return (
    <DiagramFigure caption={<IsolatedText text={L.text(spec.label)} />}>
      <svg
        role="img"
        aria-label={aria}
        viewBox={`${vb.x} ${vb.y} ${vb.w} ${vb.h}`}
        direction="ltr"
        className="block h-auto max-w-full"
        style={{ width: vb.widthPx }}
        fill="none"
        strokeLinecap="round"
        strokeLinejoin="round"
      >
        {scene.back}
        {!single && (
          <>
            {/* What the angle is measured from: a thin arc from the reference to the range. */}
            {measure !== null && <path d={arcPath(0, 0, arcR, ref, measure)} stroke={C.accent} strokeWidth={2} strokeOpacity={0.75} />}
            <path d={wedgePath(0, 0, bandR, dir(lo), dir(hi))} fill={C.accent} fillOpacity={0.2} stroke="none" />
            <path d={`M 0 0 L ${pt(polar(0, 0, bandR, dir(lo)))}`} stroke={C.accent} strokeWidth={1.5} strokeOpacity={0.7} />
            <path d={`M 0 0 L ${pt(polar(0, 0, bandR, dir(hi)))}`} stroke={C.accent} strokeWidth={1.5} strokeOpacity={0.7} />
            <path d={arcPath(0, 0, bandR, dir(lo), dir(hi))} stroke={C.accent} strokeWidth={3} />
          </>
        )}
        {single && dir(lo) !== ref && <path d={arcPath(0, 0, arcR, ref, dir(lo))} stroke={C.accent} strokeWidth={3} />}
        {scene.front}
        {labels.map((l, i) => {
          const a = labelAnchor(l.deg)
          return (
            <text
              key={i}
              x={l.at.x}
              y={l.at.y}
              dy={`${a.dy}em`}
              textAnchor={a.anchor}
              fontSize={vb.fontSize}
              fontWeight={650}
              fill={C.ink}
              stroke="none"
              style={{ fontVariantNumeric: 'tabular-nums' }}
            >
              {l.text}
            </text>
          )
        })}
      </svg>
    </DiagramFigure>
  )
}

const pt = (p: Pt) => `${p.x} ${p.y}`

function buildScene(subject: AngleSpec['subject'], d: number, posture: Posture, range: [number, number] | null): Scene {
  const ghost = (a: number, len: number, w: number) => (
    <path d={`M 0 0 L ${pt(polar(0, 0, len, a))}`} stroke={C.ink3} strokeWidth={Math.min(w, 4)} strokeOpacity={0.7} />
  )
  switch (subject) {
    case 'bench': {
      const back = polar(0, 0, 104, d)
      return {
        back: (
          <>
            {/* Floor, legs and the horizontal the angle is measured from. */}
            <path d="M -112 52 L 92 52" stroke={C.ink3} strokeWidth={2} />
            <path d="M 10 8 L 10 52 M 62 8 L 62 52" stroke={C.ink3} strokeWidth={5} />
            <path d="M 0 0 L -112 0" stroke={C.ink3} strokeWidth={2} strokeDasharray="5 5" />
            {range && range.map((a, i) => <g key={i}>{ghost(a, 104, LIMB)}</g>)}
          </>
        ),
        front: (
          <>
            <path d="M 0 0 L 74 0" stroke={C.ink2} strokeWidth={LIMB} />
            <path d={`M 0 0 L ${pt(back)}`} stroke={C.ink} strokeWidth={LIMB} />
            <circle cx={0} cy={0} r={4} fill={C.hole} />
          </>
        ),
      }
    }
    case 'torso': {
      const neck = polar(0, 0, 78, d)
      const head = polar(0, 0, 96, d)
      // The face looks "forward" (screen right): perpendicular to the torso, toward the front.
      const noseA = polar(head.x, head.y, 13, d - 90)
      const noseB = polar(head.x, head.y, 19, d - 90)
      const legs =
        posture === 'sit' ? (
          <>
            <path d="M -26 13 L 30 13" stroke={C.ink3} strokeWidth={7} />
            <path d="M 0 0 L 56 0 L 56 50 L 70 50" stroke={C.ink2} strokeWidth={LIMB - 1} />
            <path d="M -40 56 L 96 56" stroke={C.ink3} strokeWidth={2} />
          </>
        ) : posture === 'hang' ? (
          <path d="M 0 0 L 4 52 L 0 92" stroke={C.ink2} strokeWidth={LIMB - 1} />
        ) : (
          <>
            <path d="M 0 0 L 0 90 L 20 90" stroke={C.ink2} strokeWidth={LIMB - 1} />
            <path d="M -44 96 L 70 96" stroke={C.ink3} strokeWidth={2} />
          </>
        )
      return {
        back: (
          <>
            {legs}
            <path d="M 0 0 L 0 -116" stroke={C.ink3} strokeWidth={2} strokeDasharray="5 5" />
            {range && range.map((a, i) => <g key={i}>{ghost(a, 80, LIMB + 1)}</g>)}
          </>
        ),
        front: (
          <>
            <path d={`M 0 0 L ${pt(neck)}`} stroke={C.ink} strokeWidth={LIMB + 2} />
            <circle cx={head.x} cy={head.y} r={13} fill={C.ink} />
            <path d={`M ${pt(noseA)} L ${pt(noseB)}`} stroke={C.ink} strokeWidth={5} />
            <circle cx={0} cy={0} r={4} fill={C.hole} />
          </>
        ),
      }
    }
    case 'joint': {
      const b = polar(0, 0, 96, d)
      return {
        back: <>{range && range.map((a, i) => <g key={i}>{ghost(a, 96, LIMB)}</g>)}</>,
        front: (
          <>
            <path d="M 0 0 L -96 0" stroke={C.ink2} strokeWidth={LIMB} />
            <path d={`M 0 0 L ${pt(b)}`} stroke={C.ink} strokeWidth={LIMB} />
            <circle cx={0} cy={0} r={9} fill={C.ink} />
            <circle cx={0} cy={0} r={3.5} fill={C.hole} />
          </>
        ),
      }
    }
    case 'cable': {
      const wheel = polar(0, 0, 150, d)
      return {
        back: (
          <>
            <path d="M 0 0 L 160 0" stroke={C.ink3} strokeWidth={2} strokeDasharray="5 5" />
            {range && range.map((a, i) => <g key={i}>{ghost(a, 150, 2.5)}</g>)}
          </>
        ),
        front: (
          <>
            <path d={`M 0 0 L ${pt(wheel)}`} stroke={C.ink} strokeWidth={3} />
            <circle cx={wheel.x} cy={wheel.y} r={12} stroke={C.ink} strokeWidth={3} fill={C.hole} />
            <circle cx={wheel.x} cy={wheel.y} r={3} fill={C.ink} />
            <circle cx={0} cy={0} r={10} fill={C.ink2} />
          </>
        ),
      }
    }
  }
}
