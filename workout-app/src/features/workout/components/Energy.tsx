/**
 * Estimated calories for a workout (core/energy: MET × bodyweight × time, active
 * kcal with a ±25 % band). Shown as "≈ 380 קק״ל" on the summary (tap → this
 * info sheet) and in the finish preview. Bodyweight: the session's, else the
 * latest logged one, else the model's 75 kg default (then we ask to log it).
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { useMemo } from 'react'
import { useLatestBodyweight } from '@/app/hooks'
import { activitiesForSession } from '@/core/activities'
import { DEFAULT_BODYWEIGHT_KG, estimateSessionEnergy, linkedWarmupSec, type EnergyEstimate } from '@/core/energy'
import type { Session, WorkoutSet } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { ScalesIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { formatNum, Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { Weight } from '@/ui/Weight'
import { workoutStrings } from '../strings'
import { tpl } from '../tpl'

export interface SessionEnergy extends EnergyEstimate {
  /** Bodyweight the estimate used (kg). */
  bodyweightKg: number
}

/** Live estimate; null for sessions too short or empty to say anything (< 5 min, no working sets). */
export function useSessionEnergy(session: Session, sets: WorkoutSet[], now?: number): SessionEnergy | null {
  const lookup = useExerciseLookup()
  const latest = useLatestBodyweight()
  const bodyweightKg = session.bodyweightKg ?? latest ?? null
  // v3 §6.5: a linked warm-up's minutes count once, as the activity, not again here.
  const warmups = useLiveQuery(() => activitiesForSession(session.id), [session.id])
  const excludeSec = warmups?.length ? linkedWarmupSec(session, warmups, session.endedAt ?? now) : 0
  return useMemo(() => {
    const e = estimateSessionEnergy({
      startedAt: session.startedAt,
      endedAt: session.endedAt,
      sets,
      groupOf: (id) => lookup(id).group,
      bodyweightKg,
      now,
      excludeSec,
    })
    return e ? { ...e, bodyweightKg: e.assumedBodyweight ? DEFAULT_BODYWEIGHT_KG : bodyweightKg! } : null
  }, [session.startedAt, session.endedAt, sets, lookup, bodyweightKg, now, excludeSec])
}

/** "≈ 380 kcal" — the approximation sign is part of the value, never colour. */
export function EnergyValue({ kcal, className }: { kcal: number; className?: string }) {
  const t = useStrings(workoutStrings)
  return (
    <span className={cn('whitespace-nowrap', className)}>
      ≈{' '}
      <Num value={kcal} unit={t.kcal} />
    </span>
  )
}

export function EnergySheet({
  open,
  onOpenChange,
  energy,
  onLogBodyweight,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  energy: SessionEnergy | null
  /** Opens the summary's bodyweight entry (the estimate here updates live). */
  onLogBodyweight: () => void
}) {
  const t = useStrings(workoutStrings)
  const locale = useLocale()
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.energyTitle} contentClassName="px-0">
      {energy && (
        <>
          <p className="px-4 pb-4 text-ink" aria-live="polite">
            <span className="text-title text-ink-2">
              ≈{' '}
            </span>
            <Num value={energy.kcal} unit={t.kcal} size="num" condensed className="font-bold" />
          </p>
          <ListGroup insetDividers={false}>
            <ListRow
              label={t.energyRange}
              trailing={
                <Num
                  value={`${formatNum(energy.low)}–${formatNum(energy.high)}`}
                  unit={t.kcal}
                  className="text-body text-ink"
                />
              }
            />
            <ListRow label={t.energyTotal} trailing={<Num value={energy.totalKcal} unit={t.kcal} className="text-body text-ink" />} />
            <ListRow label={t.energyIntensity} trailing={<Num value={energy.met} unit="MET" className="text-body text-ink" />} />
            <ListRow
              label={t.energyBodyweight}
              trailing={
                <span className="inline-flex items-baseline gap-1.5 text-body text-ink">
                  <Weight kg={energy.bodyweightKg} />
                  {energy.assumedBodyweight && <span className="text-caption text-ink-2">({t.energyAssumed})</span>}
                </span>
              }
            />
          </ListGroup>
          {energy.assumedBodyweight && (
            <div className="flex flex-col items-start gap-3 px-4 pt-4">
              <p className="text-body text-ink">{tpl(t.energyAssumedNote, { kg: <Weight kg={DEFAULT_BODYWEIGHT_KG} /> })}</p>
              <Button variant="secondary" icon={<ScalesIcon />} onClick={onLogBodyweight}>
                {t.energyLogBw}
              </Button>
            </div>
          )}
          <p className="px-4 pt-6 text-caption text-ink-2">
            {tpl(t.energyMethod, {
              source: <bdi>{t.energySource}</bdi>,
              band: <Num value={locale === 'fr' ? '±25 %' : '±25%'} />,
            })}
          </p>
        </>
      )}
    </Sheet>
  )
}
