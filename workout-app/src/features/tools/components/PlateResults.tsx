/**
 * The plate calculator's answer: bar diagram, plates per side, the total check,
 * and the nearest loadable weights when the target can't be hit exactly.
 * Shared by the /tools/plates page and PlateCalculatorSheet (workout).
 */
import { useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { CheckIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { useUnitLabel } from '@/ui/units'
import { formatNumber } from '@/core/units'
import type { Units } from '@/core/types'
import { barChoices, groupPlates, type PlateCalc } from '../plates'
import { toolStrings } from '../strings'
import { BarDiagram, PlateSwatch } from './BarDiagram'

export interface PlateResultsProps {
  calc: PlateCalc
  units: Units
  /** Jump to a nearest loadable weight. */
  onPickTarget: (value: number) => void
  className?: string
}

export function PlateResults({ calc, units, onPickTarget, className }: PlateResultsProps) {
  const t = useStrings(toolStrings)
  const unit = useUnitLabel()
  const perSide = calc.result?.perSide ?? []
  const groups = groupPlates(perSide)
  const achieved = calc.result?.achieved ?? calc.bar

  return (
    <div className={cn('flex flex-col', className)}>
      <BarDiagram
        perSide={perSide}
        units={units}
        label={perSide.length ? t.diagram(perSide.map((p) => formatNumber(p)).join(', ')) : t.diagramEmpty}
      />

      <div aria-live="polite" className="mt-4 flex flex-col">
        {calc.status === 'empty' && <p className="text-body text-ink-2">{t.typeWeight}</p>}
        {calc.status === 'below-bar' && <p className="text-body text-ink-2">{t.belowBar}</p>}
        {calc.status === 'bar-only' && <p className="text-body text-ink-2">{t.justBar}</p>}

        {calc.status === 'nearest' && calc.result && calc.target != null && (
          <div className="mb-4 flex flex-col gap-3">
            <p className="text-body text-ink">{t.notExact}</p>
            <div className="grid grid-cols-[repeat(auto-fit,minmax(9rem,1fr))] gap-2">
              {calc.result.under != null && calc.result.under >= calc.bar && (
                <NearestButton label={t.under} value={calc.result.under} delta={calc.result.under - calc.target} unit={unit} onPick={onPickTarget} />
              )}
              {calc.result.over != null && (
                <NearestButton label={t.over} value={calc.result.over} delta={calc.result.over - calc.target} unit={unit} onPick={onPickTarget} />
              )}
            </div>
          </div>
        )}

        {groups.length > 0 && (
          <section aria-label={t.perSide}>
            <div className="flex items-baseline justify-between gap-3 border-b border-line pb-2">
              <h3 className="text-label text-ink-2">{t.perSide}</h3>
              <Num value={calc.perSideTotal} unit={unit} className="text-label text-ink" />
            </div>
            <ul role="list">
              {groups.map((g) => (
                <li key={g.weight} className="flex h-11 items-center gap-3 border-b border-line">
                  <PlateSwatch weight={g.weight} units={units} />
                  <Num value={g.weight} unit={unit} className="text-body font-semibold text-ink" />
                  {/* The margin sits on a wrapper: on the LTR isolate itself, ms-auto would resolve
                      to margin-left and keep the count beside the weight in Hebrew. */}
                  <span className="ms-auto text-body text-ink-2">
                    <Num value={`× ${g.count}`} />
                  </span>
                </li>
              ))}
            </ul>
          </section>
        )}

        {(calc.status === 'exact' || calc.status === 'nearest' || calc.status === 'bar-only') && (
          // Labelled parts, each "label value unit", so the line reads right in Hebrew too
          // (one LTR equation put "מוט" next to the total and the unit next to the bar).
          <p className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 text-caption text-ink-2">
            <Part label={t.bar} value={calc.bar} unit={unit} />
            {perSide.length > 0 && (
              <>
                <Part label={t.perSide} value={calc.perSideTotal} unit={unit} />
                <Part label={t.total} value={achieved} unit={unit} strong />
              </>
            )}
            {calc.status !== 'nearest' && (
              <span className="ms-auto inline-flex items-center gap-1 text-ink">
                <CheckIcon aria-hidden weight="bold" className="size-4" />
                {t.exact}
              </span>
            )}
          </p>
        )}
      </div>
    </div>
  )
}

function Part({ label, value, unit, strong }: { label: string; value: number; unit: string; strong?: boolean }) {
  return (
    <span className="inline-flex items-baseline gap-1 whitespace-nowrap">
      {label}
      <Num value={value} unit={unit} className={strong ? 'font-semibold text-ink' : 'text-ink'} />
    </span>
  )
}

function NearestButton({
  label,
  value,
  delta,
  unit,
  onPick,
}: {
  label: string
  value: number
  delta: number
  unit: string
  onPick: (v: number) => void
}) {
  return (
    <Button variant="secondary" size="lg" className="h-auto min-h-14 flex-col gap-0 px-3 py-1.5" onClick={() => onPick(value)}>
      <span className="text-caption font-medium text-ink-2">{label}</span>
      <span className="flex flex-wrap items-baseline justify-center gap-x-1.5">
        <Num value={value} unit={unit} className="text-body font-semibold" />
        <Num value={Math.round(delta * 100) / 100} sign className="text-caption font-medium text-ink-2" />
      </span>
    </Button>
  )
}

/** Bar picker for one calculation (defaults to the Settings bar; not saved). */
export function BarSwitch({
  units,
  value,
  settingsBar,
  onChange,
  className,
}: {
  units: Units
  value: number
  settingsBar: number
  onChange: (bar: number) => void
  className?: string
}) {
  const t = useStrings(toolStrings)
  const unit = useUnitLabel()
  const options = [...new Set([...barChoices(units), settingsBar])].sort((a, b) => b - a)
  return (
    <div className={cn('flex flex-wrap items-center gap-x-3 gap-y-2', className)}>
      <span className="shrink-0 text-label text-ink-2">
        {t.bar} <span className="font-medium">({unit})</span>
      </span>
      <SegmentedControl
        className="min-w-0 flex-1 basis-48"
        label={t.bar}
        value={String(value)}
        onValueChange={(v) => onChange(Number(v))}
        options={options.map((b) => ({ value: String(b), label: <Num value={b} /> }))}
      />
    </div>
  )
}
