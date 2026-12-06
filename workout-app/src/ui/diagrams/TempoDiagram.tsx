/**
 * Tempo diagram: one rep as a horizontal timeline, a segment per phase sized by its seconds
 * (a short phase keeps room for its label), the seconds in tabular numerals and the phase name
 * under each segment, then the rep's total. Built from flex boxes so it runs in the reading
 * direction (right → left in Hebrew) and phase names wrap instead of colliding.
 */
import type { DiagramSpec } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { formatNum, Num } from '@/ui/Num'
import { tempoShares, tempoTotal } from './geometry'
import { diagramStrings } from './strings'

type TempoSpec = Extract<DiagramSpec, { kind: 'tempo' }>

export function TempoDiagram({ spec, compact }: { spec: TempoSpec; compact?: boolean }) {
  const t = useStrings(diagramStrings)
  const c = useStrings(common)
  const L = useL()
  const shares = tempoShares(spec.phases)
  const total = tempoTotal(spec.phases)
  const parts = spec.phases.map((p) => `${L.text(p.label)} ${formatNum(p.sec, 1)} ${c.sec}`).join(', ')
  return (
    <div role="img" aria-label={t.tempoAria(parts, `${formatNum(total, 1)} ${c.sec}`)} className="flex w-full min-w-0 flex-col gap-3">
      <ol className="flex w-full gap-1" aria-hidden>
        {spec.phases.map((p, i) => (
          <li key={i} className="flex min-w-0 flex-col gap-1.5" style={{ flex: `${shares[i]} 1 0` }}>
            <span
              className={cn('block h-3 rounded-sm', i === 0 && 'rounded-s-full', i === spec.phases.length - 1 && 'rounded-e-full')}
              style={{ background: i % 2 === 0 ? 'var(--color-muscle)' : 'color-mix(in oklab, var(--color-muscle) 45%, transparent)' }}
            />
            <Num value={p.sec} maxDecimals={1} unit={c.sec} className={cn('font-semibold text-ink', compact ? 'text-label' : 'text-title')} />
            <span className="break-words text-caption text-ink-2 [hyphens:auto]">{L.text(p.label)}</span>
          </li>
        ))}
      </ol>
      <p aria-hidden className="text-caption text-ink-2">
        <Num value={total} maxDecimals={1} unit={c.sec} className="font-semibold text-ink" /> {t.perRep}
      </p>
    </div>
  )
}
