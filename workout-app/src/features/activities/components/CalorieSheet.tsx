/**
 * "How this was estimated" (V3-SPEC §6.2, §10.1 row 4): the headline active kcal, its method and
 * likely range, the bodyweight used, and EVERY available estimate side by side (typed, Garmin,
 * pace, heart rate, activity type), so a 30 % gap from Garmin is visible rather than hidden.
 * Rows built on a Compendium row not checked at the official source say "approximate".
 */
import type { ActivityEnergy, KcalEstimate } from '@/core/activityEnergy'
import { formatNumber } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { ListGroup, ListRow } from '@/ui/List'
import { formatNum, Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { Weight } from '@/ui/Weight'
import { activityStrings } from '../strings'

/** "≈ 555 קק״ל" for an estimate, "555 קק״ל" for a typed or device number. */
export function KcalValue({ e, className }: { e: Pick<KcalEstimate, 'kcal' | 'method'>; className?: string }) {
  const t = useStrings(activityStrings)
  const rtl = useLocale() === 'he'
  const exact = e.method === 'typed' || e.method === 'device'
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className={['whitespace-nowrap', className].filter(Boolean).join(' ')}>
      {exact ? '' : '≈ '}
      <Num value={Math.round(e.kcal)} unit={t.kcal} />
    </bdi>
  )
}

/** "from pace" (+ " · approximate"). */
export function useMethodLabel() {
  const t = useStrings(activityStrings)
  return (e: Pick<KcalEstimate, 'method' | 'approximate'>) => (e.approximate ? `${t.method[e.method]} · ${t.approximate}` : t.method[e.method])
}

export function CalorieSheet({ open, onOpenChange, energy }: { open: boolean; onOpenChange: (open: boolean) => void; energy: ActivityEnergy | null }) {
  const t = useStrings(activityStrings)
  const rtl = useLocale() === 'he'
  const methodLabel = useMethodLabel()
  const head = energy?.headline ?? null
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.calorieTitle}>
      {!energy || !head ? (
        <p className="text-body text-ink-2">{t.kcalPending}</p>
      ) : (
        <>
          <p className="text-num font-bold num-condensed text-ink">
            <KcalValue e={head} />
          </p>
          <p className="mt-1 text-body text-ink-2">{methodLabel(head)}</p>
          <p className="mt-2 text-body text-ink-2">{t.activeNote}</p>
          <ListGroup insetDividers={false} className="mt-4">
            {head.low != null && head.high != null && (
              <ListRow
                size="md"
                label={t.likelyRange}
                detail={
                  <bdi dir={rtl ? 'rtl' : 'ltr'} className="text-ink">
                    <Num value={`${formatNum(head.low)}–${formatNum(head.high)}`} unit={t.kcal} />
                  </bdi>
                }
              />
            )}
            <ListRow
              size="md"
              label={t.bodyweightUsed}
              detail={
                energy.bodyweight.assumed ? (
                  <span className="text-ink">
                    <Weight kg={energy.bodyweight.kg} /> · {t.bodyweightDefault}
                  </span>
                ) : (
                  <Weight kg={energy.bodyweight.kg} className="text-ink" />
                )
              }
            />
          </ListGroup>

          {energy.estimates.length > 1 && (
            <ListGroup title={t.everyEstimate} insetDividers={false} className="mt-4">
              {energy.estimates.map((e, i) => (
                <ListRow
                  key={`${e.method}-${i}`}
                  size="md"
                  label={methodLabel(e)}
                  description={e.met != null ? <Num value={formatNumber(e.met, 1)} unit="MET" /> : undefined}
                  detail={<KcalValue e={e} className="text-ink" />}
                />
              ))}
              {energy.estimates
                .filter((e) => e.method === 'device' && e.rawTotal != null && e.deviceBasis === 'total')
                .map((e, i) => (
                  <ListRow
                    key={`raw-${i}`}
                    size="md"
                    label={t.garminTotal}
                    detail={
                      <bdi dir={rtl ? 'rtl' : 'ltr'} className="text-ink">
                        <Num value={Math.round(e.rawTotal!)} unit={t.kcal} />
                      </bdi>
                    }
                  />
                ))}
            </ListGroup>
          )}

          <div className="mt-4 flex flex-col gap-2 text-caption text-ink-3">
            <p>{t.methodLong[head.method]}</p>
            {head.met != null && energy.estimates.length <= 1 && (
              <p>
                <Num value={formatNumber(head.met, 1)} unit="MET" />
              </p>
            )}
            {energy.heartRate !== 'used' && head.method !== 'typed' && head.method !== 'device' && <p>{t.hrStatus[energy.heartRate]}</p>}
            {energy.ageNote && <p>{t.ageNote}</p>}
            {energy.bodyweight.assumed && <p className="text-ink-2">{t.bodyweightAssumed}</p>}
          </div>
        </>
      )}
    </Sheet>
  )
}
