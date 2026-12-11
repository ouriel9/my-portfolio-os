/**
 * The lifting done view's cool-down offer (V3-SPEC §9.3, §10.4 row 39): "שחרור (7 דק׳)?" ·
 * [התחלה] · [לא עכשיו]. Start saves the workout and opens the cool-down at once (the summary of the
 * workout comes after it). Shown only when `offerCoolDown` picks a routine; "Not now" hides it.
 */
import { useMemo, useState } from 'react'
import { useSettings } from '@/app/settings'
import type { ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { dominantSide } from '@/features/stretching/lib/expand'
import { routineMeta } from '@/features/stretching/lib/model'
import { offerCoolDown } from '@/features/stretching/lib/offer'
import { routineName } from '@/features/stretching/lib/seed'
import { useRoutines } from '@/features/stretching/hooks'
import { stretchStrings } from '@/features/stretching/strings'
import { tpl } from '@/features/workout/tpl'
import { useLocale, useStrings } from '@/i18n'
import { PersonSimpleTaiChiIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { stretchRunStrings } from './strings'

export function CoolDownOffer({
  session,
  sets,
  lookup,
  onStart,
}: {
  session: Pick<Session, 'workoutId' | 'kind'>
  sets: readonly WorkoutSet[]
  lookup: (id: string) => ExerciseDef | undefined
  /** Save the workout, then start this routine as its cool-down. */
  onStart: (routineId: string) => void
}) {
  const t = useStrings(stretchStrings)
  const r = useStrings(stretchRunStrings)
  const locale = useLocale()
  const { dominantHand, stretchSleeper } = useSettings()
  const routines = useRoutines()
  const [hidden, setHidden] = useState(false)
  const [busy, setBusy] = useState(false)
  const offer = useMemo(() => (routines ? offerCoolDown(routines, session, sets, lookup) : null), [routines, session, sets, lookup])
  if (!offer || hidden) return null
  const meta = routineMeta(offer, dominantSide(dominantHand), !!stretchSleeper)
  const name = routineName(offer, locale)
  return (
    <div data-cool-down-offer={offer.id} className="flex flex-col gap-3 rounded-xl border border-line bg-raised p-4 light:bg-surface">
      <div className="flex items-start gap-3">
        <PersonSimpleTaiChiIcon aria-hidden size={28} className="mt-0.5 shrink-0 text-ink-2" />
        <div className="flex min-w-0 flex-col gap-0.5">
          <p className="text-[20px] leading-tight font-semibold text-ink">{tpl(t.offerTitle, { min: <Num value={meta.min} /> })}</p>
          <p className="text-[16px] leading-snug text-ink-2">
            {name && (
              <>
                <bdi>{name}</bdi>
                <span aria-hidden>{' · '}</span>
              </>
            )}
            {meta.items === 1 ? t.item1 : tpl(t.items, { n: <Num value={meta.items} /> })}
          </p>
        </div>
      </div>
      <div className="flex gap-3">
        <button
          type="button"
          data-cool-down="start"
          disabled={busy}
          onClick={() => {
            setBusy(true)
            onStart(offer.id)
          }}
          className="press flex h-14 min-w-0 flex-1 items-center justify-center rounded-lg border border-line bg-tonal px-3 text-[18px] font-bold text-ink active:opacity-85 disabled:opacity-60"
        >
          {busy ? r.coolDownStarting : t.offerStart}
        </button>
        <button
          type="button"
          data-cool-down="later"
          disabled={busy}
          onClick={() => setHidden(true)}
          className="press flex h-14 min-w-0 flex-1 items-center justify-center rounded-lg px-3 text-[18px] font-semibold text-ink active:bg-press"
        >
          {t.offerLater}
        </button>
      </div>
      <p className="text-[15px] leading-snug text-ink-2">{r.coolDownSaves}</p>
    </div>
  )
}
