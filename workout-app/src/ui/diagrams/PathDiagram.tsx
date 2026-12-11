/**
 * Path diagram: the shape of the bar / hand path (vertical, j-curve, arc, diagonal) with a hollow
 * start marker, an arrowhead at the end (both ends for a straight up-and-down path) and faint
 * guides (plumb line, the arc's pivot and radii). Geometry is not mirrored in RTL.
 */
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { arrowHead, pathGeometry } from './geometry'
import { C, DiagramFigure, IsolatedText } from './parts'
import { diagramStrings } from './strings'

type PathSpec = Extract<DiagramSpec, { kind: 'path' }>

export function PathDiagram({ spec, compact }: { spec: PathSpec; compact?: boolean }) {
  const t = useStrings(diagramStrings)
  const L = useL()
  const g = pathGeometry(spec.shape)
  return (
    <DiagramFigure caption={<IsolatedText text={L.text(spec.label)} />}>
      <svg
        role="img"
        aria-label={t.pathAria(t.shape[spec.shape])}
        viewBox="20 6 160 190"
        className="block h-auto w-full"
        style={{ maxHeight: compact ? 150 : 200 }}
        fill="none"
        strokeLinecap="round"
        strokeLinejoin="round"
      >
        {g.guides.map((d, i) => (
          <path key={i} d={d} stroke={C.ink3} strokeWidth={2} strokeDasharray="5 5" />
        ))}
        {g.pivot && <circle cx={g.pivot.x} cy={g.pivot.y} r={6} fill={C.ink2} />}
        <path d={g.d} stroke={C.accent} strokeWidth={5} />
        <polygon points={arrowHead(g.end, g.endDir.dx, g.endDir.dy, 18)} fill={C.accent} />
        {g.twoWay && g.startDir ? (
          <polygon points={arrowHead(g.start, g.startDir.dx, g.startDir.dy, 18)} fill={C.accent} />
        ) : (
          <circle cx={g.start.x} cy={g.start.y} r={8} fill={C.hole} stroke={C.ink} strokeWidth={3.5} />
        )}
      </svg>
    </DiagramFigure>
  )
}
