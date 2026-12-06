/**
 * Angle diagram: a protractor drawing for one angle or a range (docs/V2-CONTRACTS.md §3).
 *  - bench: side view of an adjustable bench, the backrest at the angle from horizontal.
 *  - torso: a side-view figure (facing right) leaning from vertical; seated or standing by exercise.
 *  - joint: two limb segments and the interior angle between them.
 *  - cable:  the cable from the hands to the pulley vs horizontal.
 * A range is a translucent band with the element drawn at its middle; numbers sit outside
 * the arc in tabular numerals. Geometry is identical in RTL and LTR (physical angles).
 */
import type { ReactNode } from 'react'
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { angleDirection, arcPath, crossesZero, fitViewBox, formatDegrees, labelAnchor, polar, type Pt, type TextBox, wedgePath } from './geometry'
import { C, DiagramFigure, IsolatedText } from './parts'
import { diagramStrings } from './strings'

type AngleSpec = Extract<DiagramSpec, { kind: 'angle' }>

export type Posture = 'stand' | 'sit' | 'hang'

/** How the torso figure's legs are drawn, from the exercise (no seat for a standing press). */
export function postureFor(exerciseId: string): Posture {
  if (/(^|-)seated(-|$)|lat-pulldown|leg-extension|machine|preacher/.test(exerciseId)) return 'sit'
  if (/dip|hanging|pull-up|chin-up/.test(exerciseId)) return 'hang'
  return 'stand'
}

interface Scene {
  /** Drawn first (behind). */
  back: ReactNode
  /** The measured element (front). */
  front: ReactNode
  points: Pt[]
  arc: { r: number; band: number }
  /** Distance from the vertex to the end of the measured element (labels of a range go past it). */
  tip: number
}

const LIMB = 11

export function AngleDiagram({
  spec,
  exerciseId,
  compact,
  containerWidth = 0,
}: {
  spec: AngleSpec
  exerciseId: string
  compact?: boolean
  /** CSS px the diagram may use (measured by DiagramView); 0 = not measured yet. */
  containerWidth?: number
}) {
  const t = useStrings(diagramStrings)
  const L = useL()
  const { subject } = spec
  const lo = Math.min(spec.from, spec.to)
  const hi = Math.max(spec.from, spec.to)
  const single = lo === hi
  const mid = (lo + hi) / 2
  const signed = subject === 'torso' || subject === 'cable'
  const dir = (v: number) => angleDirection(subject, v).element
  const ref = angleDirection(subject, mid).reference

  const scene = buildScene(subject, dir(mid), postureFor(exerciseId), single ? null : [dir(lo), dir(hi)])
  const { r: arcR, band: bandR } = scene.arc
  // A range's near edge, when the reference lies outside the range (not for 3° back to 12° forward).
  const near = Math.abs(dir(lo) - ref) <= Math.abs(dir(hi) - ref) ? dir(lo) : dir(hi)
  const measure = single || (signed && crossesZero(lo, hi)) || Math.abs(near - ref) < 6 ? null : near

  // Labels: a single angle inside its arc (beside the element when the angle is small); a range
  // past the element's tip, where nothing else is drawn; a range that crosses zero (a torso
  // rocking 3° back to 12° forward) gets a number at each end.
  const labels: TextBox[] = []
  if (single) {
    const d = dir(lo)
    const gap = d - ref
    const at = Math.abs(gap) < 30 ? d + (gap >= 0 ? 22 : -22) : (d + ref) / 2
    labels.push({ at: polar(0, 0, arcR + 12, at), deg: at, text: formatDegrees(lo, lo) })
  } else if (signed && crossesZero(lo, hi)) {
    labels.push({ at: polar(0, 0, scene.tip + 14, dir(lo)), deg: dir(lo), text: formatDegrees(lo, lo) })
    labels.push({ at: polar(0, 0, scene.tip + 14, dir(hi)), deg: dir(hi), text: formatDegrees(hi, hi) })
  } else {
    const at = (dir(lo) + dir(hi)) / 2
    labels.push({ at: polar(0, 0, scene.tip + 14, at), deg: at, text: formatDegrees(lo, hi) })
  }

  const points = single ? scene.points : [...scene.points, polar(0, 0, scene.tip, dir(lo)), polar(0, 0, scene.tip, dir(hi))]
  const vb = fitViewBox(points, labels, {
    containerPx: containerWidth,
    maxHeightPx: compact ? 160 : 220,
    fontPx: compact ? 14 : 16,
    pad: 10,
  })

  const degText = signed && !single && crossesZero(lo, hi) ? `${formatDegrees(lo, lo)} ${t.back} – ${formatDegrees(hi, hi)} ${t.forward}` : formatDegrees(lo, hi)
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
        arc: { r: 48, band: 88 },
        tip: 104,
        points: [back, { x: -112, y: 0 }, { x: 76, y: 0 }, { x: 0, y: 52 }, polar(0, 0, 100, 180), polar(0, 0, 100, 90)],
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
        // The band sits past the head, where the range stays visible beside a thick torso.
        arc: { r: 46, band: 122 },
        tip: 124,
        points: [head, neck, { x: 0, y: -116 }, { x: -46, y: posture === 'sit' ? 56 : 96 }, { x: posture === 'sit' ? 96 : 70, y: 0 }, polar(0, 0, 100, 90 + 35), polar(0, 0, 100, 90 - 35)],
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
        arc: { r: 40, band: 72 },
        tip: 96,
        // The whole upper half-circle, so two joint angles side by side share one scale.
        points: [{ x: -96, y: 0 }, { x: 96, y: 0 }, polar(0, 0, 96, 90), b, { x: 0, y: 12 }],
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
        arc: { r: 62, band: 108 },
        tip: 162,
        points: [{ x: -14, y: 0 }, { x: 160, y: 0 }, wheel, polar(0, 0, 60, d + 30), polar(0, 0, 60, d - 30)],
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
