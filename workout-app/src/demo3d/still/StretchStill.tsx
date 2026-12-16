/**
 * The picture of a stretch (V3-SPEC §9.7): the pre-rendered still(s) of an item for a side, from
 * the committed images (stretchStills), with no WebGL and no network.
 *
 *   <StretchStill item="half-kneeling-hip-flexor" side={set.side} label={name} size={280} />
 *
 *  - item: the catalogue id (the research slug), an alias, or the research item number.
 *  - side: the session's 'left' / 'right' (or 'l' / 'r'); ignored by an item without a side.
 *  - 'single': one square image. 'arrow': the image with its motion arrows, drawn here in theme
 *    tokens (ink on a halo of the surface colour) so a theme switch restyles them. 'strip': the
 *    2–3 frames in a row in reading order (step 1 first: on the right in Hebrew), each numbered.
 *  - size: CSS px of the whole box's width (default 240; never wider than its container).
 *  - thumb: a list thumbnail, the first frame alone (no arrows, no numbers).
 *
 * Text-only items (the on-court drills) and unknown ids render nothing, so a host can place it
 * unconditionally. The whole picture is one image for assistive tech, named by `label` and the
 * side, with the step count or the arrows said. Nothing moves, so reduced motion needs nothing.
 */
import { useStrings, defineStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { type StretchStillArrow, type StretchStillSide, stretchStill } from './stretchStills'

export const stretchStillStrings = defineStrings({
  en: {
    /** Default accessible name. */
    still: 'Stretch picture',
    side: { l: 'left side', r: 'right side' },
    steps: (n: number) => `${n} steps in order`,
    arrows: 'arrows show the movement',
  },
  he: {
    still: 'תמונת המתיחה',
    side: { l: 'צד שמאל', r: 'צד ימין' },
    steps: (n: number) => `${n} שלבים לפי הסדר`,
    arrows: 'החיצים מראים את התנועה',
  },
  fr: {
    still: 'Image de l’étirement',
    side: { l: 'côté gauche', r: 'côté droit' },
    steps: (n: number) => `${n} étape${n < 2 ? '' : 's'} dans l’ordre`,
    arrows: 'les flèches indiquent le mouvement',
  },
})

export interface StretchStillProps {
  /** Catalogue id (research slug), alias or research item number. */
  item: string | number
  /** The side being stretched (WorkoutSet.side) or 'l' / 'r'. */
  side?: 'left' | 'right' | 'l' | 'r' | null
  /** Accessible name (e.g. the stretch's name). */
  label?: string
  /** CSS px of the whole box's width. Default 240. */
  size?: number
  /** A list thumbnail: the first frame only, without arrows or step numbers (the name still says them). */
  thumb?: boolean
  className?: string
}

/** The SVG path of an arrow in a 0..100 box: the polyline and its head(s). */
export function stretchArrowPath(a: StretchStillArrow): string {
  const pts = a.points.map(([x, y]) => [x * 100, y * 100] as const)
  if (pts.length < 2) return ''
  const f = (n: number) => +n.toFixed(2)
  const line = pts.map((p, i) => `${i ? 'L' : 'M'}${f(p[0])},${f(p[1])}`).join('')
  const head = (p: readonly [number, number], q: readonly [number, number]) => {
    const l = Math.hypot(p[0] - q[0], p[1] - q[1]) || 1
    const ux = (p[0] - q[0]) / l
    const uy = (p[1] - q[1]) / l
    const s = 3.6
    return `M${f(p[0] - ux * s - uy * s * 0.6)},${f(p[1] - uy * s + ux * s * 0.6)}L${f(p[0])},${f(p[1])}L${f(p[0] - ux * s + uy * s * 0.6)},${f(p[1] - uy * s - ux * s * 0.6)}`
  }
  const n = pts.length
  return line + head(pts[n - 1], pts[n - 2]) + (a.both ? head(pts[0], pts[1]) : '')
}

function Arrows({ arrows }: { arrows: readonly StretchStillArrow[] }) {
  if (!arrows.length) return null
  return (
    <svg
      viewBox="0 0 100 100"
      aria-hidden="true"
      className="pointer-events-none absolute inset-0 size-full overflow-visible"
      fill="none"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      {arrows.map((a, i) => {
        const d = stretchArrowPath(a)
        return (
          <g key={i} data-arrow={a.both ? 'both' : 'one'}>
            <path d={d} stroke="var(--diagram-bg, var(--color-raised))" strokeWidth={6} vectorEffect="non-scaling-stroke" />
            <path d={d} stroke="var(--color-ink)" strokeWidth={2.5} vectorEffect="non-scaling-stroke" />
          </g>
        )
      })}
    </svg>
  )
}

export function StretchStill({ item, side, label, size = 240, thumb = false, className }: StretchStillProps) {
  const t = useStrings(stretchStillStrings)
  const still = stretchStill(item, side)
  if (!still) return null

  const n = still.frames.length
  const strip = still.visual === 'strip' && n > 1
  const shown = thumb ? still.frames.slice(0, 1) : still.frames
  const sided: StretchStillSide = still.side
  const name = [label?.trim() || t.still, sided === 'x' ? '' : t.side[sided], strip ? t.steps(n) : '', still.visual === 'arrow' ? t.arrows : '']
    .filter(Boolean)
    .join(', ')

  return (
    <div
      role="img"
      aria-label={name}
      data-stretch-still={still.slug}
      data-side={sided}
      data-visual={still.visual}
      className={cn('grid gap-1.5', className)}
      style={{ width: size, maxWidth: '100%', gridTemplateColumns: `repeat(${shown.length}, minmax(0, 1fr))` }}
    >
      {shown.map((f) => (
        <div key={f.file} data-frame={f.frame + 1} className="relative aspect-square overflow-hidden rounded-lg bg-tonal">
          <img
            src={f.url}
            alt=""
            width={f.px / 2}
            height={f.px / 2}
            loading="lazy"
            decoding="async"
            draggable={false}
            className="absolute inset-0 size-full select-none"
          />
          {!thumb && <Arrows arrows={f.arrows} />}
          {strip && !thumb && (
            <span
              aria-hidden="true"
              className="absolute start-1.5 top-1.5 flex size-6 items-center justify-center rounded-full bg-raised text-caption font-semibold tabular-nums text-ink"
            >
              {f.frame + 1}
            </span>
          )}
        </div>
      ))}
    </div>
  )
}
