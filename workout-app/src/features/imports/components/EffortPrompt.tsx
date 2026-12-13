/**
 * v3 (b, phase 2a): the one-tap effort question for an imported activity (V3-SPEC §7.5, §10.2 row 46):
 * "How hard was Tuesday's tennis?" with the 0–10 scale and its CR-10 words, and Skip. Never blocking;
 * offered for 7 days after the activity's start, then dropped (inbox.effortPrompts). A tennis import
 * with no singles / doubles yet asks that first, once: the answer becomes the default of later imports.
 *
 * `EffortQuestion` is one activity's question (History's import list shows each); `TrainEffortPrompt`
 * shows the newest one on Train.
 */
import { useId } from 'react'
import { updateActivity } from '@/core/activities'
import { calendarDaysBetween } from '@/core/dates'
import { activityTypeOf } from '@/core/kinds'
import type { Activity } from '@/core/types'
import { ACTIVITY_CATALOG } from '@/data/activities'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { Chip, ChipGroup } from '@/ui/Chip'
import { cn } from '@/ui/cn'
import { toast } from '@/ui/Toaster'
import { EffortScale } from '@/features/activities/components/fields'
import { activityTitle } from '@/features/activities/lib/stats'
import { rateImported, skipEffort } from '../apply'
import { useEffortPrompts } from '../hooks'
import { importStrings } from '../strings'

/** "How hard was Tuesday's tennis?" in the UI language. */
export function useEffortQuestion() {
  const t = useStrings(importStrings)
  const locale = useLocale()
  return (a: Pick<Activity, 'type' | 'label' | 'startedAt'>, now = Date.now()) => {
    const { name, generic } = activityTitle(a, locale)
    const shown = locale === 'en' && !generic ? name.toLowerCase() : name
    const days = calendarDaysBetween(a.startedAt, now)
    const day = days <= 0 ? t.effortToday : days === 1 ? t.effortYesterday : t.effortWeekday(fmtDate(a.startedAt, locale, { weekday: 'long' }))
    return t.effortQuestion(shown, day)
  }
}

/** True when a tennis activity still needs singles / doubles. */
export const needsTennisVariant = (a: Pick<Activity, 'type' | 'variant'>) => activityTypeOf(a) === 'tennis' && a.variant !== 'singles' && a.variant !== 'doubles'

export function EffortQuestion({ activity: a, className }: { activity: Activity; className?: string }) {
  const t = useStrings(importStrings)
  const locale = useLocale()
  const question = useEffortQuestion()
  const qid = useId()
  const vid = useId()
  const rate = (v: number) => {
    void rateImported(a.id, v).then(() => toast(t.effortSaved))
  }
  return (
    <div className={cn('flex flex-col gap-3', className)}>
      {needsTennisVariant(a) && (
        <div className="flex flex-col gap-2">
          <p id={vid} className="text-body text-ink">
            {t.singlesOrDoubles}
          </p>
          <ChipGroup label={t.singlesOrDoubles} single>
            {ACTIVITY_CATALOG.tennis.variants.map((v) => (
              <Chip key={v.id} role="radio" selected={a.variant === v.id} onToggle={() => void updateActivity(a.id, { variant: v.id })}>
                {v.name[locale]}
              </Chip>
            ))}
          </ChipGroup>
        </div>
      )}
      <p id={qid} className="text-body text-ink">
        {question(a)}
      </p>
      <EffortScale value={a.effort ?? null} onChange={rate} label={question(a)} labelId={qid} size="md" />
      <div className="flex justify-end">
        <Button variant="ghost" className="-me-3" onClick={() => void skipEffort(a.id)}>
          {t.skip}
        </Button>
      </div>
    </div>
  )
}

/** Train: the newest open effort question, under the header (§10.2 row 46). */
export function TrainEffortPrompt() {
  const prompts = useEffortPrompts()
  const a = prompts?.[0]
  if (!a) return null
  return (
    <section className="mx-4 mt-4 rounded-lg bg-surface px-4 pt-3 pb-1 light:border light:border-line">
      <EffortQuestion activity={a} />
    </section>
  )
}
