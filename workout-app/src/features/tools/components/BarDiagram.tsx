/**
 * One side of a loaded bar: shaft stub, collar, then the plates from the collar
 * outward (heaviest innermost). IWF colours, every plate printed with its number
 * (never colour-only), light plates outlined. Height ∝ diameter, width ∝ thickness
 * (geometry in ../plates.ts). A physical picture, so it is never mirrored in RTL.
 */
import { useLayoutEffect, useMemo, useRef, useState } from 'react'
import type { Units } from '@/core/types'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { LABEL_FONT, layoutBar, plateDims, plateLook, type PlateRect, type Rect } from '../plates'

/* Plate colours are fixed (IWF), so label ink must not follow the theme. These two
   tokens hold the same lightness in both themes: dark ink and light ink. */
const INK = { dark: 'var(--color-on-day-b)', light: 'var(--color-on-snackbar)' } as const

export interface BarDiagramProps {
  perSide: number[]
  units: Units
  /** Drawing height in px (the 450 mm plates fill it). */
  height?: number
  /** Accessible description, e.g. "One side of the bar: 25, 15". */
  label: string
  className?: string
}

export function BarDiagram({ perSide, units, height = 132, label, className }: BarDiagramProps) {
  const ref = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(328)

  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    const apply = () => setWidth(Math.max(160, Math.round(el.clientWidth)))
    apply()
    const ro = new ResizeObserver(apply)
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  const key = perSide.join(',')
  const layout = useMemo(() => layoutBar(perSide, units, { width, height }), [key, units, width, height]) // eslint-disable-line

  return (
    <div ref={ref} dir="ltr" className={cn('w-full', className)}>
      <svg
        role="img"
        aria-label={label}
        width={layout.width}
        height={layout.height}
        viewBox={`0 0 ${layout.width} ${layout.height}`}
        className="block overflow-visible"
      >
        <rect {...box(layout.sleeve)} rx={2} fill="var(--color-control)" />
        <rect {...box(layout.shaft)} rx={1} fill="var(--color-control)" />
        <rect {...box(layout.collar)} rx={2} fill="var(--color-ink-3)" />
        {layout.plates.map((p, i) => (
          <Plate key={`${i}-${p.weight}`} p={p} />
        ))}
      </svg>
    </div>
  )
}

const box = (r: Rect) => ({ x: r.x, y: r.y, width: r.w, height: r.h })

function Plate({ p }: { p: PlateRect }) {
  const cx = p.x + p.w / 2
  const cy = p.y + p.h / 2
  const radius = Math.min(3, p.w / 4)
  return (
    <g>
      <rect
        x={p.outline ? p.x + 0.5 : p.x}
        y={p.outline ? p.y + 0.5 : p.y}
        width={p.outline ? p.w - 1 : p.w}
        height={p.outline ? p.h - 1 : p.h}
        rx={radius}
        fill={p.color}
        stroke={p.outline ? 'var(--color-control)' : undefined}
        strokeWidth={p.outline ? 1 : undefined}
      />
      {p.labelMode && (
        <text
          x={cx}
          y={cy}
          textAnchor="middle"
          dominantBaseline="central"
          transform={p.labelMode === 'v' ? `rotate(-90 ${cx} ${cy})` : undefined}
          fill={INK[p.ink]}
          className="num-condensed select-none"
          style={{ fontSize: LABEL_FONT, fontWeight: 700 }}
          aria-hidden
        >
          {p.label}
        </text>
      )}
    </g>
  )
}

/** Small plate profile used in lists (same colour + outline rules as the diagram). */
export function PlateSwatch({ weight, units, className }: { weight: number; units: Units; className?: string }) {
  const look = plateLook(weight, units)
  const h = Math.max(8, (plateDims(weight, units)[0] / 450) * 23)
  return (
    <svg aria-hidden width={10} height={24} viewBox="0 0 10 24" className={cn('shrink-0', className)}>
      <rect
        x={0.5}
        y={12 - h / 2}
        width={9}
        height={h}
        rx={2}
        fill={look.color}
        stroke={look.outline ? 'var(--color-control)' : undefined}
      />
    </svg>
  )
}

/**
 * Inline per-side plate chips for compact rows (warm-up steps): coloured like the
 * plate, number printed on it. Follows the reading direction like any list.
 */
export function PlateChips({ plates, units, className }: { plates: number[]; units: Units; className?: string }) {
  return (
    <span className={cn('inline-flex flex-wrap items-center gap-1', className)}>
      {plates.map((w, i) => {
        const look = plateLook(w, units)
        return (
          <span
            key={`${i}-${w}`}
            className={cn(
              'num-condensed inline-grid h-6 min-w-7 place-items-center rounded-sm px-1 text-caption font-bold leading-none',
              look.outline && 'ring-1 ring-inset ring-control',
            )}
            style={{ backgroundColor: look.color, color: INK[look.ink] }}
          >
            <Num value={w} condensed />
          </span>
        )
      })}
    </span>
  )
}
