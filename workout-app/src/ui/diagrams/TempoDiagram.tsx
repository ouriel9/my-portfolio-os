/**
 * Tempo diagram: one rep as a horizontal timeline, then a legend of its phases.
 *
 *  - The bar: one segment per phase, sized by its seconds (a very short phase keeps a sliver so
 *    it stays visible), alternating full and light accent so neighbours read apart. It runs in
 *    the reading direction (right → left in Hebrew), like the text under it.
 *  - The legend: a cell per phase in the same order, each with a swatch of its segment, the
 *    seconds in tabular numerals and the phase name. One row of up to four cells when the
 *    container is at least 18rem wide (a rem query, so large text falls back on its own), two
 *    columns below that. Phase names wrap at spaces only; a word is never split.
 *  - The rep's total under it.
 *
 * Unlike the other non-pose diagrams this one is HTML, not SVG: phase names must wrap and follow
 * the reading direction, which SVG text cannot do. It keeps the rest of the diagram rules: theme
 * tokens only, no gradients, one role="img" with the whole rep in its accessible name.
 */
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { formatNum, Num } from '@/ui/Num'
import { tempoShares, tempoTotal } from './geometry'
import { diagramStrings } from './strings'

type TempoSpec = Extract<DiagramSpec, { kind: 'tempo' }>

/** Segment fills: full accent and a lighter accent, alternating. */
const FILL = ['var(--color-muscle)', 'color-mix(in oklab, var(--color-muscle) 45%, transparent)'] as const
const fill = (i: number) => FILL[i % 2]

/** Columns of the legend from 18rem up (static class names for Tailwind). */
const WIDE_COLS = ['', '@[18rem]:grid-cols-1', '@[18rem]:grid-cols-2', '@[18rem]:grid-cols-3', '@[18rem]:grid-cols-4'] as const

export function TempoDiagram({ spec, compact }: { spec: TempoSpec; compact?: boolean }) {
  const t = useStrings(diagramStrings)
  const c = useStrings(common)
  const L = useL()
  const n = spec.phases.length
  // The bar carries no text, so it can stay close to proportional.
  const shares = tempoShares(spec.phases, 0.06)
  const total = tempoTotal(spec.phases)
  const parts = spec.phases.map((p) => `${L.text(p.label)} ${formatNum(p.sec, 1)} ${c.sec}`).join(', ')
  return (
    <div
      role="img"
      aria-label={t.tempoAria(parts, `${formatNum(total, 1)} ${c.sec}`)}
      className="@container flex w-full min-w-0 flex-col gap-3"
    >
      <div aria-hidden className="flex w-full gap-1">
        {spec.phases.map((_, i) => (
          <span
            key={i}
            data-tempo-segment
            className={cn('block h-3 min-w-1.5 rounded-sm', i === 0 && 'rounded-s-full', i === n - 1 && 'rounded-e-full')}
            style={{ flex: `${shares[i]} 1 0`, background: fill(i) }}
          />
        ))}
      </div>
      <ol aria-hidden className={cn('grid grid-cols-2 gap-x-3 gap-y-3', WIDE_COLS[Math.min(n, 4)])}>
        {spec.phases.map((p, i) => (
          // items-start: the number's LTR isolate and a Hebrew name share the reading-start edge.
          <li key={i} data-tempo-phase className="flex min-w-0 flex-col items-start gap-1">
            <span className="block h-1.5 w-6 rounded-full" style={{ background: fill(i) }} />
            <Num value={p.sec} maxDecimals={1} unit={c.sec} className={cn('font-semibold text-ink', compact ? 'text-label' : 'text-title')} />
            <span className="max-w-full text-caption text-ink-2 [overflow-wrap:break-word]">{L.text(p.label)}</span>
          </li>
        ))}
      </ol>
      <p aria-hidden className="text-caption text-ink-2">
        <Num value={total} maxDecimals={1} unit={c.sec} className="font-semibold text-ink" /> {t.perRep}
      </p>
    </div>
  )
}
