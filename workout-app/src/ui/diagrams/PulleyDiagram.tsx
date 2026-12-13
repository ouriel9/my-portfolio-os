/**
 * Pulley height relative to the body: a standing figure (front view) between one or two cable
 * towers, the pulley wheel on the tower's rail at the height, and a dashed level line across
 * the body so "slightly above the shoulder" reads at a glance. Every gym numbers its holes
 * differently, so the drawing shows the body landmark, never a hole number.
 *
 *   <PulleyDiagram height="above-shoulder" towers={2} />           // cue sheet (with caption)
 *   <PulleyFigure height="top" towers={1} className="w-20" />      // the bare drawing (setup card)
 */
import type { CSSProperties } from 'react'
import type { PulleyHeight } from '@/core/types'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { PULLEY_FRACTION, TOWER_FRACTION } from './geometry'
import { C, DiagramFigure } from './parts'
import { diagramStrings } from './strings'

/** Lifter height in viewbox units; the floor is y = 0, up is negative. */
const S = 150
const TOWER_X = 80
const TOWER_W = 16

export function PulleyFigure({
  height,
  towers,
  label,
  className,
  style,
}: {
  height: PulleyHeight
  towers: 1 | 2
  /** Accessible name; omit when the figure sits next to text that says the same (aria-hidden). */
  label?: string
  className?: string
  style?: CSSProperties
}) {
  const y = -Math.round(PULLEY_FRACTION[height] * S)
  const top = -Math.round(TOWER_FRACTION * S)
  const sides = towers === 2 ? [-1, 1] : [-1]
  const holes: number[] = []
  for (let h = -10; h > top + 6; h -= 9) holes.push(h)
  const wheelX = (side: number) => side * (TOWER_X - TOWER_W / 2 - 6)
  const levelFrom = wheelX(sides[0])
  const levelTo = towers === 2 ? wheelX(1) : 26
  return (
    <svg
      // One tower: crop the empty side so the pair (tower + lifter) sits centred.
      viewBox={towers === 2 ? '-100 -194 200 202' : '-100 -194 150 202'}
      className={cn('block h-auto', className)}
      style={style}
      fill="none"
      strokeLinecap="round"
      strokeLinejoin="round"
      {...(label ? { role: 'img', 'aria-label': label } : { 'aria-hidden': true })}
    >
      {/* Floor */}
      <path d="M -98 0 L 98 0" stroke={C.ink3} strokeWidth={2} />
      {/* Towers with their numbered holes (unnumbered here: they differ per gym). */}
      {sides.map((side) => {
        const x0 = side * TOWER_X - TOWER_W / 2
        const rail = side * (TOWER_X - TOWER_W / 2 + 4)
        return (
          <g key={side}>
            <rect x={x0} y={top} width={TOWER_W} height={-top} rx={3} fill={C.tonal} stroke={C.control} strokeWidth={2} />
            <path d={`M ${x0 - 6} 0 L ${x0 + TOWER_W + 6} 0`} stroke={C.control} strokeWidth={5} />
            {holes.map((h) => (
              <circle key={h} cx={rail} cy={h} r={1.6} fill={C.ink3} />
            ))}
          </g>
        )
      })}
      {/* The lifter, front view. */}
      <g fill={C.ink2} stroke={C.ink2}>
        <circle cx={0} cy={-141} r={9} stroke="none" />
        <path d="M -18 -123 L 18 -123 L 12 -77 L -12 -77 Z" strokeWidth={6} />
        <path d="M -22 -119 L -27 -69 M 22 -119 L 27 -69" strokeWidth={7} fill="none" />
        <path d="M -7 -78 L -10 -3 M 7 -78 L 10 -3" strokeWidth={9} fill="none" />
      </g>
      {/* Level line across the body + the pulley wheel(s). */}
      <path d={`M ${levelFrom} ${y} L ${levelTo} ${y}`} stroke={C.accent} strokeWidth={2.5} strokeDasharray="6 5" />
      {sides.map((side) => (
        <g key={side}>
          <circle cx={wheelX(side)} cy={y} r={8} fill={C.accent} />
          <circle cx={wheelX(side)} cy={y} r={2.5} fill={C.hole} />
        </g>
      ))}
    </svg>
  )
}

export function PulleyDiagram({ height, towers, compact }: { height: PulleyHeight; towers: 1 | 2; compact?: boolean }) {
  const t = useStrings(diagramStrings)
  return (
    <DiagramFigure
      caption={
        <>
          <span className="block text-label text-ink">{t.pulley[height]}</span>
          <span className="block">{t.towers(towers)}</span>
        </>
      }
    >
      <PulleyFigure
        height={height}
        towers={towers}
        label={t.pulleyAria(t.pulley[height], t.towers(towers))}
        className="w-full"
        style={{ maxHeight: compact ? 160 : 230 }}
      />
    </DiagramFigure>
  )
}
