/**
 * Recent PRs across exercises (computed from history by lib/prFeed). The red diamond is
 * the same mark the charts use; the record's kind is always spelled out next to it.
 * Tap → the exercise's Records tab. A Section like its peers on the Progress tab. The date
 * trails the row when there is room; at large text sizes it moves under the name, which
 * always wraps in full rather than being cut.
 */
import { useState } from 'react'
import { routes } from '@/app/routes'
import { useExerciseLookup } from '@/data/library'
import { fmtDate, fmtRelativeDays, useL, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Section } from '@/ui/Section'
import type { TrainingIndex } from '../data'
import { useProgressFormat } from '../format'
import type { PREvent } from '../lib/prFeed'
import { progressStrings } from '../strings'
import { SetValue } from './SetValue'

const SHORT = 5
const LONG = 10

export function PRDiamond({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 16 16" aria-hidden className={className ?? 'size-4'}>
      <path d="M8 1.5 14.5 8 8 14.5 1.5 8Z" fill="var(--color-pr)" />
    </svg>
  )
}

export function RecentPRs({ index }: { index: TrainingIndex }) {
  const s = useStrings(progressStrings)
  const { locale, text } = useL()
  const lookup = useExerciseLookup()
  const [open, setOpen] = useState(false)
  const events = index.feed.events.slice(0, open ? LONG : SHORT)

  if (!events.length) {
    return (
      <Section title={s.prsTitle}>
        <p className="text-body text-ink-2">{s.noPRs}</p>
      </Section>
    )
  }

  const when = (t: number) => {
    const days = Math.round((Date.now() - t) / 864e5)
    return days <= 6 ? fmtRelativeDays(t, locale) : fmtDate(t, locale, { day: 'numeric', month: 'short' })
  }

  return (
    <Section title={s.prsTitle} gutter={false}>
      <div className="@container">
        <ListGroup
          footer={
            index.feed.events.length > SHORT ? (
              <Button variant="ghost" className="-ms-4" onClick={() => setOpen((o) => !o)}>
                {open ? s.showLess : s.showMore}
              </Button>
            ) : undefined
          }
        >
          {events.map((ev) => (
            <ListRow
              key={`${ev.exerciseId}-${ev.sessionId}`}
              icon={<PRDiamond className="size-4" />}
              label={
                <span className="block break-words [text-align:match-parent]" dir="auto">
                  {text(lookup(ev.exerciseId).name)}
                </span>
              }
              description={<PRLine ev={ev} bodyweight={index.traitsFor(ev.exerciseId).bodyweight} when={when(ev.at)} />}
              detail={<span className="hidden text-caption @min-[22rem]:inline">{when(ev.at)}</span>}
              href={routes.exercise(ev.exerciseId, 'records')}
            />
          ))}
        </ListGroup>
      </div>
    </Section>
  )
}

function PRLine({ ev, bodyweight, when }: { ev: PREvent; bodyweight?: boolean; when: string }) {
  const s = useStrings(progressStrings)
  const locale = useLocale()
  const fmt = useProgressFormat()
  const kind = s.prKind[ev.kind]
  let value
  if (ev.kind === 'e1rm') {
    value = (
      <>
        <bdi dir={locale === 'he' ? 'rtl' : 'ltr'}>
          ≈ <Num value={fmt.value('load', fmt.toUnit('load', ev.value), { estimate: true })} unit={fmt.unitLabel} className="text-ink" />
        </bdi>{' '}
        <span>
          {s.from} <SetValue kg={ev.set.weightKg} reps={ev.set.reps} showUnit={false} />
        </span>
      </>
    )
  } else {
    value = <SetValue kg={ev.set.weightKg} reps={ev.set.reps} bodyweight={bodyweight} className="text-ink" />
  }
  return (
    <span className="flex flex-wrap items-baseline gap-x-2">
      <span className="font-semibold text-ink-2">{kind}</span>
      <span>{value}</span>
      <span className="@min-[22rem]:hidden">{when}</span>
    </span>
  )
}
