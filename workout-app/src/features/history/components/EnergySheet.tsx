/**
 * Calorie estimate details for one workout: active kcal, the likely range, the total
 * including resting metabolism, the bodyweight used and the method in one line.
 * v3 (decision 17): when a device sent calories (Garmin), they come first, without the resting
 * share, with Garmin's own total beside them; the estimate follows under its own heading.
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
import type { DeviceEnergy } from '../lib/deviceEnergy'
import { hrStrings } from '../hrStrings'
import { historyStrings } from '../strings'

export function EnergySheet({
  open,
  onOpenChange,
  energy,
  bodyweightKg,
  device,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  energy: EnergyEstimate | null
  /** The bodyweight the estimate used (null → default). */
  bodyweightKg: number | null
  /** v3: the device's calories (Garmin), shown first. */
  device?: DeviceEnergy | null
}) {
  const s = useStrings(historyStrings)
  const p = useStrings(progressStrings)
  const h = useStrings(hrStrings)
  const rtl = useLocale() === 'he'
  const dev = device?.active != null ? device : null
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={dev ? h.energyDeviceTitle : s.energyTitle}>
      {dev && (
        <div data-energy-device="">
          <p className="text-num font-bold num-condensed text-ink">
            <Num value={dev.active!} unit={p.kcal} />
          </p>
          <p className="mt-2 text-body text-ink-2">{dev.stated ? h.kcalGarminActive : h.kcalGarmin}</p>
          {dev.raw != null && !dev.stated && (
            <ListGroup insetDividers={false} className="mt-4">
              <ListRow size="md" label={h.kcalRaw} detail={<Num value={dev.raw} unit={p.kcal} className="text-ink" />} />
            </ListGroup>
          )}
          {!dev.stated && (
            <p data-garmin-note="" className="mt-2 text-caption text-ink-3">
              {h.kcalGarminNote}
              {energy && ` ${h.kcalGarminCompare}`}
            </p>
          )}
          {energy && <h3 className="mt-6 text-label text-ink-2">{h.kcalEstimate}</h3>}
        </div>
      )}
      {energy && <EstimateBody energy={energy} bodyweightKg={bodyweightKg} rtl={rtl} compact={!!dev} />}
    </Sheet>
  )
}

function EstimateBody({ energy, bodyweightKg, rtl, compact }: { energy: EnergyEstimate; bodyweightKg: number | null; rtl: boolean; compact: boolean }) {
  const s = useStrings(historyStrings)
  const p = useStrings(progressStrings)
  return (
    <>
      <p className={compact ? 'mt-1 text-title font-bold text-ink' : 'text-num font-bold num-condensed text-ink'}>
        <Kcal value={energy.kcal} />
      </p>
      <p className="mt-2 text-body text-ink-2">{s.energyActive}</p>
      <ListGroup insetDividers={false} className="mt-4">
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
      <p className="mt-4 text-caption text-ink-3">{s.energyMethod}</p>
      {energy.assumedBodyweight && <p className="mt-2 text-caption text-ink-2">{s.energyAssumed}</p>}
    </>
  )
}
