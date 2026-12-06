/**
 * The SVG drawn over a pose still (shapes from still/overlay, in image units). Theme tokens only,
 * every stroke on a halo of the surface colour so it reads on the clay figure, the equipment and
 * the background alike, in dark and light. The drawing is a physical picture: never mirrored in
 * RTL (`dir="ltr"`); only the level labels move to the reading side, and the "165°" labels are
 * bidi-isolated so the degree sign stays after the number.
 */
import type { LevelAt, Locale } from '@/core/types'
import type { P2, StillShape } from './overlay'

const C = {
  ink: 'var(--color-ink)',
  ink2: 'var(--color-ink-2)',
  accent: 'var(--color-muscle)',
  /** The surface the still sits on (sheets set --diagram-bg). */
  halo: 'var(--diagram-bg, var(--color-raised))',
} as const

type Shape<K extends StillShape['kind']> = Extract<StillShape, { kind: K }>

export interface StillOverlayProps {
  shapes: readonly StillShape[]
  /** CSS px of the square (the viewBox, so strokes and text are in px). */
  size: number
  locale: Locale
  levelLabel: (at: LevelAt) => string
}

const clamp = (x: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, x))

export function StillOverlay({ shapes, size: S, locale, levelLabel }: StillOverlayProps) {
  if (!shapes.length) return null
  const px = (p: P2): [number, number] => [p[0] * S, p[1] * S]
  const font = S >= 200 ? 12 : 11
  const ringR = clamp(S * 0.034, 6.5, 10)
  const rtl = locale === 'he'
  const of = <K extends StillShape['kind']>(k: K) => shapes.filter((s): s is Shape<K> => s.kind === k)

  const levels = of('level')
    .map((l) => ({ ...l, y: l.y * S }))
    .filter((l) => l.y > -2 && l.y < S + 2)
    .sort((a, b) => a.y - b.y)
  // labels above their line, unless that collides with the previous label or the top edge
  let lastLabel = -Infinity
  const levelLabels = levels.map((l) => {
    let y = l.y - 5
    if (y - font < 2 || y - lastLabel < font + 2) y = l.y + font + 3
    y = clamp(y, font + 2, S - 4)
    lastLabel = y
    return { at: l.at, y, text: levelLabel(l.at) }
  })

  const textProps = {
    fontSize: font,
    fontWeight: 600,
    fill: C.ink,
    stroke: C.halo,
    strokeWidth: 3.5,
    paintOrder: 'stroke',
    strokeLinejoin: 'round',
    style: { fontVariantNumeric: 'tabular-nums' },
  } as const

  return (
    <svg
      aria-hidden
      viewBox={`0 0 ${S} ${S}`}
      direction="ltr"
      className="pointer-events-none absolute inset-0 size-full select-none overflow-visible"
      fill="none"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      {levels.map((l, i) => (
        <g key={`level-${l.at}-${i}`} data-overlay="level" data-at={l.at}>
          <line x1={0} x2={S} y1={l.y} y2={l.y} stroke={C.halo} strokeWidth={4} strokeOpacity={0.6} />
          <line x1={0} x2={S} y1={l.y} y2={l.y} stroke={C.ink2} strokeWidth={1.5} strokeDasharray="6 5" />
        </g>
      ))}

      {of('angle').map((a, i) => {
        const v = px(a.vertex)
        const r0 = px(a.rays[0])
        const r1 = px(a.rays[1])
        const rays = `M${r0[0]},${r0[1]} L${v[0]},${v[1]} L${r1[0]},${r1[1]}`
        const arc = a.arc.map((p, k) => `${k ? 'L' : 'M'}${(p[0] * S).toFixed(1)},${(p[1] * S).toFixed(1)}`).join(' ')
        return (
          <g key={`angle-${a.joint}-${i}`} data-overlay="angle" data-joint={a.joint}>
            <path d={rays} stroke={C.halo} strokeWidth={4.5} />
            <path d={rays} stroke={C.ink2} strokeWidth={1.75} />
            <path d={arc} stroke={C.halo} strokeWidth={6} />
            <path d={arc} stroke={C.accent} strokeWidth={3} />
          </g>
        )
      })}

      {of('arrow').map((a, i) => {
        const [x1, y1] = px(a.from)
        const [x2, y2] = px(a.to)
        const L = Math.hypot(x2 - x1, y2 - y1) || 1
        const ux = (x2 - x1) / L
        const uy = (y2 - y1) / L
        const head = clamp(S * 0.04, 8, 11)
        const w = head * 0.62
        const bx = x2 - ux * head
        const by = y2 - uy * head
        const tri = `${x2},${y2} ${bx - uy * w},${by + ux * w} ${bx + uy * w},${by - ux * w}`
        const shaft = `M${x1},${y1} L${x2 - ux * head * 0.6},${y2 - uy * head * 0.6}`
        return (
          <g key={`arrow-${a.joint}-${a.dir}-${i}`} data-overlay="arrow" data-joint={a.joint} data-dir={a.dir}>
            <path d={shaft} stroke={C.halo} strokeWidth={6.5} />
            <polygon points={tri} fill={C.halo} stroke={C.halo} strokeWidth={3.5} />
            <path d={shaft} stroke={C.accent} strokeWidth={3} />
            <polygon points={tri} fill={C.accent} />
          </g>
        )
      })}

      {of('depth').map((d, i) => {
        const [x, y] = px(d.at)
        const r = clamp(S * 0.035, 7, 10)
        const k = r * 0.5
        return (
          <g key={`depth-${d.joint}-${d.dir}-${i}`} data-overlay="depth" data-joint={d.joint} data-dir={d.dir} data-toward={d.toward}>
            <circle cx={x} cy={y} r={r} fill={C.halo} stroke={C.halo} strokeWidth={4} />
            <circle cx={x} cy={y} r={r} stroke={C.accent} strokeWidth={2.25} />
            {d.toward ? (
              <circle cx={x} cy={y} r={r * 0.3} fill={C.accent} />
            ) : (
              <path d={`M${x - k},${y - k} L${x + k},${y + k} M${x + k},${y - k} L${x - k},${y + k}`} stroke={C.accent} strokeWidth={2.25} />
            )}
          </g>
        )
      })}

      {of('ring').map((r, i) => {
        const [x, y] = px(r.at)
        return (
          <g key={`ring-${r.name}-${i}`} data-overlay="ring" data-name={r.name} data-hidden={r.hidden}>
            <circle cx={x} cy={y} r={ringR} stroke={C.halo} strokeWidth={5} />
            <circle cx={x} cy={y} r={ringR} stroke={r.hidden ? C.ink2 : C.ink} strokeWidth={2.25} strokeDasharray={r.hidden ? '3 3' : undefined} />
          </g>
        )
      })}

      {levelLabels.map((l, i) => (
        <text key={`level-label-${l.at}-${i}`} x={rtl ? S - 6 : 6} y={l.y} textAnchor={rtl ? 'end' : 'start'} {...textProps} fill={C.ink2}>
          {l.text}
        </text>
      ))}

      {of('angle').map((a, i) => {
        const text = `${a.degrees}°`
        const half = (text.length * font * 0.6) / 2 + 3
        const [lx, ly] = px(a.label)
        return (
          <text
            key={`angle-label-${a.joint}-${i}`}
            x={clamp(lx, half, S - half)}
            y={clamp(ly, font, S - font / 2)}
            textAnchor="middle"
            dominantBaseline="central"
            direction="ltr"
            unicodeBidi="isolate"
            {...textProps}
          >
            {text}
          </text>
        )
      })}
    </svg>
  )
}
