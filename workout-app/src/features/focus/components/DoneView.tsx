/**
 * DONE (V3-WORKOUT-UX §3.2, §3.6): every set is logged or skipped.
 *
 *   ✓ אימון A הושלם                      28 px; with skips: the amber icon and "האימון נגמר"
 *   אימון שלישי השבוע · 2 שיאים חדשים     18 px
 *   32 סטים · 58 דק׳ · 4,140 ק״ג          22 px tabular
 *   3 % יותר מאימון A הקודם               16 px ink-2
 *   (2b) heart rate, recording status
 *   the last set's correction card
 *   [שמירה וסיום]                          green, 64 px
 *   חזרה לסטים שדולגו                      only with skips ("סטים שדולגו לא יישמרו")
 *
 * A green check never sits next to skipped sets: with skips the title says the workout is over, the
 * icon is amber, and the counts say what is saved.
 */
import type { ReactNode } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useLatestBodyweight } from '@/app/hooks'
import { db } from '@/core/db'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { useLocale, useStrings } from '@/i18n'
import { Num } from '@/ui/Num'
import { tpl } from '@/features/workout/tpl'
import { MinutesText, VolumeText } from '@/features/workout/components/LoadText'
import { useNow } from '@/features/workout/hooks'
import { liveTotals } from '@/features/workout/logic'
import { CheckCircleIcon, WarningCircleIcon } from '@/ui/icons'
import type { FocusPlan, FocusState } from '../machine'
import { focusStrings } from '../strings'
import { volumeDelta } from '../screen'
import { weekOrdinal } from '../view'

export function DoneView({
  session,
  plan,
  state,
  sets,
  lookup,
  weekNo,
  prCount,
  garmin,
  correction,
  coolDown,
  onSave,
  onBack,
}: {
  session: Session
  plan: FocusPlan
  state: FocusState
  sets: WorkoutSet[]
  lookup: (id: string) => ExerciseDef
  weekNo: number | null
  prCount: number
  /** Phase 2b rows (DoneGarmin), when there is data. */
  garmin?: ReactNode
  correction?: ReactNode
  /** v3 (d): the cool-down offer (V3-SPEC §10.4 row 39), above Save. */
  coolDown?: ReactNode
  onSave: () => void
  onBack: (() => void) | null
}) {
  const t = useStrings(focusStrings)
  const locale = useLocale()
  const now = useNow(15_000)
  const bw = useLatestBodyweight() ?? null
  const traits = (id: string) => traitsOf(lookup(id))
  const totals = liveTotals(sets, traits, session.bodyweightKg ?? bw)
  let skipped = 0
  let logged = 0
  for (const ex of plan.exercises)
    for (const s of ex.sets) {
      const st = state.status[s.setId]
      if (st === 'done') logged++
      else skipped++
    }
  const before = usePreviousVolume(session, traits, session.bodyweightKg ?? bw)
  const delta = volumeDelta(totals.volumeKg, before)

  const ord = weekNo != null ? weekOrdinal(weekNo, locale) : null
  const week = weekNo == null ? null : ord ? tpl(t.doneWeek, { ord }) : tpl(t.doneWeekN, { n: <Num value={weekNo} /> })
  const records = prCount <= 0 ? null : prCount === 1 ? t.doneRecordsOne : tpl(t.doneRecords, { n: <Num value={prCount} /> })
  const name = session.title || ''

  return (
    <section data-done="" data-skips={skipped || undefined} aria-labelledby="focus-done-title" className="flex min-h-0 flex-1 flex-col justify-center gap-3">
      <div className="flex items-center gap-2">
        {skipped ? (
          <WarningCircleIcon aria-hidden size={32} weight="fill" className="shrink-0 text-skip" />
        ) : (
          <CheckCircleIcon aria-hidden size={32} weight="fill" className="shrink-0 text-success" />
        )}
        <h1 id="focus-done-title" className="text-[28px] leading-tight font-bold text-ink">
          {skipped ? t.doneTitleSkips : name ? tpl(t.doneTitleV3, { name: <bdi>{name}</bdi> }) : t.doneTitlePlain}
        </h1>
      </div>
      {(week || records) && (
        <p className="text-[18px] leading-snug text-ink-2">
          {week}
          {week && records && <span aria-hidden>{' · '}</span>}
          {records && <span className="font-semibold text-pr">{records}</span>}
        </p>
      )}
      {skipped > 0 && (
        <p className="text-[18px] leading-snug font-semibold text-ink">
          {tpl(logged === 1 ? t.doneLoggedOneSkipped : t.doneLoggedSkipped, { logged: <Num value={logged} />, skipped: <span className="text-skip"><Num value={skipped} /></span> })}
        </p>
      )}
      <p className="num text-[22px] leading-tight font-semibold text-ink">
        {totals.done === 1 ? t.doneSetsOne : tpl(t.doneSetsCount, { n: <Num value={totals.done} /> })}
        <span aria-hidden className="text-ink-3">
          {'  ·  '}
        </span>
        <MinutesText seconds={(now - session.startedAt) / 1000} />
        {totals.volumeKg > 0 && (
          <>
            <span aria-hidden className="text-ink-3">
              {'  ·  '}
            </span>
            <VolumeText kg={totals.volumeKg} />
          </>
        )}
      </p>
      {delta != null && name && (
        <p className="text-[16px] leading-snug text-ink-2">
          {tpl(delta > 0 ? t.doneDeltaMore : t.doneDeltaLess, { pct: <Num value={Math.abs(delta)} />, name: <bdi>{name}</bdi> })}
        </p>
      )}
      {garmin}
      {correction}
      {coolDown}
      <button
        type="button"
        data-done-save=""
        onClick={onSave}
        className="press mt-1 flex h-16 w-full shrink-0 items-center justify-center rounded-lg border border-go-edge bg-go text-[24px] font-bold text-go-ink active:opacity-85"
      >
        {t.doneSave}
      </button>
      {skipped > 0 && <p className="text-center text-[16px] text-ink-2">{t.doneSkippedNote}</p>}
      {skipped > 0 && onBack && (
        <button type="button" onClick={onBack} className="press inline-flex min-h-12 items-center justify-center self-center rounded-md px-4 text-[18px] font-semibold text-ink underline decoration-ink-3 underline-offset-4 active:bg-press">
          {t.doneBack}
        </button>
      )}
    </section>
  )
}

/** The volume of the last finished workout with the same name in the same program (null: none). */
function usePreviousVolume(session: Session, traits: (id: string) => ReturnType<typeof traitsOf>, bw: number | null): number | null {
  const v = useLiveQuery(async () => {
    try {
      const prev = await db.sessions
        .orderBy('startedAt')
        .reverse()
        .filter((x) => x.id !== session.id && x.endedAt != null && x.startedAt < session.startedAt && x.title === session.title && (x.programId ?? null) === (session.programId ?? null))
        .first()
      if (!prev) return null
      const sets = await db.sets.where('sessionId').equals(prev.id).toArray()
      return liveTotals(sets, traits, bw).volumeKg
    } catch {
      return null
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [session.id, session.title, session.programId, session.startedAt, bw])
  return v ?? null
}
