/**
 * Calorie estimate details for one workout: active kcal, the likely range, the total
 * including resting metabolism, the bodyweight used and the method in one line.
 */
import type { EnergyEstimate } from '@/core/energy'
import { DEFAULT_BODYWEIGHT_KG } from '@/core/energy'
import { useLocale, useStrings } from '@/i18n'
import { Kcal } from '@/features/progress/components/Kcal'
import { progressStrings } from '@/features/progress/strings'
import { ListGroup, ListRow } from '@/ui/List'
import { formatNum, Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { Weight } from '@/ui/Weight'
import { historyStrings } from '../strings'

export function EnergySheet({
  open,
  onOpenChange,
  energy,
  bodyweightKg,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  energy: EnergyEstimate
  /** The bodyweight the estimate used (null → default). */
  bodyweightKg: number | null
}) {
  const s = useStrings(historyStrings)
  const p = useStrings(progressStrings)
  const rtl = useLocale() === 'he'
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={s.energyTitle}>
      <p className="text-num font-bold num-condensed text-ink">
        <Kcal value={energy.kcal} />
      </p>
      <p className="mt-2 text-body text-ink-2">{s.energyActive}</p>
      <div className="-mx-4 mt-4">
        <ListGroup insetDividers={false}>
          <ListRow
            size="md"
            label={s.energyRange}
            detail={
              <bdi dir={rtl ? 'rtl' : 'ltr'} className="text-ink">
                <Num value={`${formatNum(Math.round(energy.low))}–${formatNum(Math.round(energy.high))}`} unit={p.kcal} />
              </bdi>
            }
          />
          <ListRow size="md" label={s.energyTotal} detail={<Kcal value={energy.totalKcal} className="text-ink" />} />
          <ListRow
            size="md"
            label={s.energyBodyweight}
            detail={
              energy.assumedBodyweight ? (
                <span className="text-ink">
                  <Weight kg={DEFAULT_BODYWEIGHT_KG} /> · {s.energyDefault}
                </span>
              ) : (
                <Weight kg={bodyweightKg} className="text-ink" />
              )
            }
          />
        </ListGroup>
      </div>
      <p className="mt-4 text-caption text-ink-3">{s.energyMethod}</p>
      {energy.assumedBodyweight && <p className="mt-2 text-caption text-ink-2">{s.energyAssumed}</p>}
    </Sheet>
  )
}
