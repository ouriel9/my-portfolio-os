/**
 * Stretch sessions in History (V3-SPEC §10.4 row 43, §9.3): a compact row for a stretch session of
 * its own (routine name, date, minutes, items, kcal, seconds per side of the areas it trained) and
 * a one-line fold under the lifting session a cool-down was started from. Both open the session.
 */
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { stretchEnergy } from '../lib/energy'
import type { Session, WorkoutSet } from '@/core/types'
import { STRETCH_TARGETS } from '@/data/stretches'
import { fmtDate, useL, useLocale, useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { Kcal } from '@/features/progress/components/Kcal'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Duration, Num } from '@/ui'
import { ForwardIcon, PersonSimpleTaiChiIcon } from '@/ui/icons'
import { dominantSide } from '../lib/expand'
import { trainedTargets, weeklyTotals } from '../lib/weekly'
import { stretchStrings } from '../strings'

type SessionLike = Pick<Session, 'id' | 'kind' | 'startedAt' | 'endedAt' | 'title' | 'exercises'> & Partial<Pick<Session, 'routineId'>>
type SetLike = Pick<WorkoutSet, 'sessionId' | 'sessionExerciseId' | 'exerciseId' | 'done' | 'side' | 'durationSec'>

/** What a finished stretch session shows: its length, its items and its energy. */
export function stretchSummary(session: SessionLike, sets: readonly SetLike[], bodyweightKg: number | null) {
  const done = sets.filter((x) => x.done)
  const items = new Set(done.map((x) => x.sessionExerciseId)).size
  const durationSec = session.endedAt != null ? Math.max(0, (session.endedAt - session.startedAt) / 1000) : 0
  const energy = stretchEnergy({ durationSec, bodyweightKg })
  return { items, durationSec, kcal: energy?.kcal ?? null }
}

/**
 * Seconds per side of the trained areas, the sides as words and the dominant side first:
 * "Posterior shoulder: right 60 s · left 30 s". At most three, then "+n more".
 */
function useTargetLines(session: SessionLike, sets: readonly SetLike[]) {
  const { dominantHand } = useSettings()
  const { text } = useL()
  const first = dominantSide(dominantHand)
  const second = first === 'right' ? 'left' : 'right'
  const totals = weeklyTotals([session], sets, { from: 0, to: Infinity }, first)
  return trainedTargets(totals).map((id) => {
    const tg = STRETCH_TARGETS.find((x) => x.id === id)!
    const row = totals[id]
    return { id, name: text(tg.name), sides: [first, second] as const, a: Math.round(row[first]), b: Math.round(row[second]) }
  })
}

export function StretchRow({ session, sets, bodyweightKg }: { session: SessionLike; sets: readonly SetLike[]; bodyweightKg: number | null }) {
  const t = useStrings(stretchStrings)
  const locale = useLocale()
  const sum = stretchSummary(session, sets, bodyweightKg)
  const lines = useTargetLines(session, sets)
  const sec = locale === 'he' ? 'שנ׳' : 's'
  const date = fmtDate(session.startedAt, locale, {
    weekday: 'short',
    day: 'numeric',
    month: 'short',
    ...(new Date(session.startedAt).getFullYear() !== new Date().getFullYear() ? { year: 'numeric' } : {}),
  })
  return (
    <Link
      href={routes.session(session.id)}
      data-testid="history-stretch"
      className="flex min-h-16 items-center gap-3 px-4 py-3 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
    >
      <span aria-hidden className="grid size-8 shrink-0 place-items-center self-start text-ink-2">
        <PersonSimpleTaiChiIcon size={24} />
      </span>
      <span className="flex min-w-0 flex-1 flex-col gap-0.5">
        <span className="flex flex-wrap items-baseline justify-between gap-x-3">
          <span className="min-w-[50%] flex-1 text-body text-ink [text-align:match-parent]" dir="auto">
            <span className="line-clamp-2 break-words">{session.title || t.sessionOfRoutine}</span>
          </span>
          <span className="shrink-0 text-caption text-ink-2">{date}</span>
        </span>
        <MetaLine className="text-caption text-ink-2">
          <Duration seconds={sum.durationSec} format="minutes" />
          {sum.items > 0 && (sum.items === 1 ? <span>{t.item1}</span> : <Interp text={t.items} values={{ n: <Num value={sum.items} /> }} />)}
          {sum.kcal != null && <Kcal value={sum.kcal} />}
        </MetaLine>
        {lines.length > 0 && (
          <span className="flex flex-col text-caption text-ink-3">
            {lines.slice(0, 3).map((l) => (
              <span key={l.id}>
                {l.name}:{' '}
                <Interp text={t.perSideSec} values={{ side: t.side[l.sides[0]].toLowerCase(), sec: <Num value={l.a} unit={sec} /> }} />
                {' · '}
                <Interp text={t.perSideSec} values={{ side: t.side[l.sides[1]].toLowerCase(), sec: <Num value={l.b} unit={sec} /> }} />
              </span>
            ))}
            {lines.length > 3 && (
              <span>
                <Interp text={t.historyMore} values={{ n: <Num value={lines.length - 3} /> }} />
              </span>
            )}
          </span>
        )}
      </span>
      <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
    </Link>
  )
}

/** The cool-down line under its lifting session: "After this workout: Cool-down A, 9 min". */
export function CoolDownFold({ sessions }: { sessions: readonly SessionLike[] }) {
  const t = useStrings(stretchStrings)
  if (!sessions.length) return null
  return (
    <ul role="list" className="flex flex-col pb-2" data-testid="history-cooldown">
      {sessions.map((s) => (
        <li key={s.id}>
          <Link
            href={routes.session(s.id)}
            className="flex min-h-11 items-center gap-2 ps-[calc(1rem+3.25rem)] pe-4 text-caption text-ink-2 active:bg-press"
          >
            <PersonSimpleTaiChiIcon aria-hidden size={14} className="shrink-0" />
            <span className="min-w-0 break-words">
              <span className="sr-only">{t.historyAfter}: </span>
              {s.title || t.sessionOfRoutine}
            </span>
            {s.endedAt != null && <Duration seconds={Math.max(0, (s.endedAt - s.startedAt) / 1000)} format="minutes" />}
          </Link>
        </li>
      ))}
    </ul>
  )
}
