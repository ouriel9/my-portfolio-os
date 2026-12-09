/**
 * The Train tab's stretching card (V3-SPEC §6.3, §10.4 row 41): under the lifting hero, the
 * routines planned for today with a "Start" each (a day with a stretch session done reads "Done
 * today"; nothing here ever says missed) and the row into the Stretching screen. A lifting session
 * in progress hides the Start buttons (one live session at a time); the entry row stays.
 */
import { routes } from '@/app/routes'
import { dayKey } from '@/core/dates'
import { isStretch } from '@/core/kinds'
import type { Session, StretchRoutine } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { routinesOnWeekday, weekdayOf } from '@/features/schedule/schedule'
import { Button, ListGroup, ListRow, Num } from '@/ui'
import { PersonSimpleTaiChiIcon } from '@/ui/icons'
import { useSettings } from '@/app/settings'
import { dominantSide } from '../lib/expand'
import { routineMeta } from '../lib/model'
import { routineName } from '../lib/seed'
import { stretchStrings } from '../strings'
import { useStartStretch } from '../useStartStretch'

type SessionLike = Pick<Session, 'kind' | 'startedAt' | 'endedAt'>

export function StretchTrainSection({
  routines,
  sessions,
  busy,
}: {
  routines: readonly StretchRoutine[]
  sessions: readonly SessionLike[]
  /** A session is in progress: no Start buttons. */
  busy?: boolean
}) {
  const t = useStrings(stretchStrings)
  const { locale } = useL()
  const settings = useSettings()
  const { start, starting, sheet } = useStartStretch()
  const now = Date.now()
  const today = dayKey(now)
  const ids = routinesOnWeekday(routines, weekdayOf(now))
  const planned = routines.filter((r) => ids.includes(r.id))
  const done = sessions.some((s) => isStretch(s) && s.endedAt != null && dayKey(s.startedAt) === today)
  const dominant = dominantSide(settings.dominantHand)
  return (
    <section className="mt-8" data-testid="train-stretch">
      <ListGroup title={planned.length ? t.trainPlanned : t.title}>
        {planned.map((r) => {
          const meta = routineMeta(r, dominant, settings.stretchSleeper)
          return (
            <ListRow
              key={r.id}
              icon={<PersonSimpleTaiChiIcon />}
              label={routineName(r, locale)}
              description={
                <>
                  <Interp text={t.min} values={{ n: <Num value={meta.min} /> }} />
                  {' · '}
                  {done ? t.done : t.planned}
                </>
              }
              trailing={
                busy ? undefined : (
                  <Button size="md" variant="secondary" loading={starting} onClick={() => start(r.id)}>
                    {t.trainStart}
                  </Button>
                )
              }
            />
          )
        })}
        <ListRow icon={planned.length ? undefined : <PersonSimpleTaiChiIcon />} label={t.entry} description={t.entryHint} href={routes.stretching} />
      </ListGroup>
      {sheet}
    </section>
  )
}
