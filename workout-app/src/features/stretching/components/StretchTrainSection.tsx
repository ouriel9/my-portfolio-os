/**
 * Stretching on the Train tab (V3-SPEC §6.3, §10.4 row 41; V3-WORKOUT-UX §3.16):
 *  - `TodayStretch`: right under "Start workout", one compact row per routine planned for today and
 *    not done yet; the whole row starts it (one tap from the top of Train);
 *  - `StretchTrainSection`, lower down: the planned routines that are done today (or not startable
 *    while a lifting session runs) and the row into the Stretching screen. Nothing here ever says
 *    missed. A lifting session in progress hides every Start (one live session at a time).
 */
import { routes } from '@/app/routes'
import { dayKey } from '@/core/dates'
import { isStretch } from '@/core/kinds'
import type { Session, StretchRoutine } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { weekdayOf } from '@/features/schedule/schedule'
import { routinesOnDate, type PlanSource } from '@/features/schedule/plan'
import { ListGroup, ListRow, Num } from '@/ui'
import { cn } from '@/ui/cn'
import { CircleNotchIcon, PersonSimpleTaiChiIcon, PlayIcon } from '@/ui/icons'
import { useSettings } from '@/app/settings'
import { dominantSide } from '../lib/expand'
import { routineMeta } from '../lib/model'
import { routineName } from '../lib/seed'
import { stretchStrings } from '../strings'
import { useStartStretch } from '../useStartStretch'

type SessionLike = Pick<Session, 'kind' | 'startedAt' | 'endedAt'>

/** Today's planned routines and whether a stretch session was finished today. */
function useToday(routines: readonly StretchRoutine[], sessions: readonly SessionLike[], plan: PlanSource) {
  const now = Date.now()
  const today = dayKey(now)
  const ids = routinesOnDate(null, today, weekdayOf(now), plan)
  const planned = routines.filter((r) => ids.includes(r.id))
  const done = sessions.some((s) => isStretch(s) && s.endedAt != null && dayKey(s.startedAt) === today)
  return { planned, done }
}

/** The compact "▶ Whole-body stretch · 40 min" row under Start; nothing when none is left for today. */
export function TodayStretch({
  routines,
  sessions,
  plan,
  className,
}: {
  routines: readonly StretchRoutine[]
  sessions: readonly SessionLike[]
  plan: PlanSource
  className?: string
}) {
  const t = useStrings(stretchStrings)
  const { locale } = useL()
  const settings = useSettings()
  const { start, starting, sheet } = useStartStretch()
  const { planned, done } = useToday(routines, sessions, plan)
  if (done || !planned.length) return null
  const dominant = dominantSide(settings.dominantHand)
  return (
    <div className={cn('flex flex-col gap-2 px-4', className)} data-testid="train-stretch-today">
      {planned.map((r) => {
        const meta = routineMeta(r, dominant, settings.stretchSleeper)
        return (
          <button
            key={r.id}
            type="button"
            disabled={starting}
            onClick={() => start(r.id)}
            className="press flex min-h-14 w-full items-center gap-3 rounded-lg bg-surface px-4 py-2 text-start outline-offset-2 transition-colors duration-fast active:bg-press disabled:opacity-60 light:border light:border-line"
          >
            <PersonSimpleTaiChiIcon aria-hidden size={24} className="shrink-0 text-ink-2" />
            <span className="flex min-w-0 flex-1 flex-col">
              <span className="text-body font-semibold text-ink">
                <span className="sr-only">{t.trainStart}: </span>
                {routineName(r, locale)}
              </span>
              <span className="text-caption text-ink-2">
                <Interp text={t.min} values={{ n: <Num value={meta.min} /> }} />
                {' · '}
                {t.planned}
              </span>
            </span>
            <span aria-hidden className="grid size-10 shrink-0 place-items-center rounded-full bg-primary text-on-primary">
              {starting ? <CircleNotchIcon size={20} className="animate-spin" /> : <PlayIcon size={20} weight="fill" />}
            </span>
          </button>
        )
      })}
      {sheet}
    </div>
  )
}

export function StretchTrainSection({
  routines,
  sessions,
  plan,
  busy,
}: {
  routines: readonly StretchRoutine[]
  sessions: readonly SessionLike[]
  plan: PlanSource
  /** A session is in progress: today's routines show here, without Start. */
  busy?: boolean
}) {
  const t = useStrings(stretchStrings)
  const { locale } = useL()
  const settings = useSettings()
  const { planned, done } = useToday(routines, sessions, plan)
  // Startable ones sit under Start (TodayStretch); here only what has nothing to start.
  const listed = done || busy ? planned : []
  const dominant = dominantSide(settings.dominantHand)
  return (
    <section className="mt-6" data-testid="train-stretch">
      <ListGroup title={listed.length ? t.trainPlanned : t.title}>
        {listed.map((r) => {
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
            />
          )
        })}
        <ListRow icon={listed.length ? undefined : <PersonSimpleTaiChiIcon />} label={t.entry} description={t.entryHint} href={routes.stretching} />
      </ListGroup>
    </section>
  )
}
