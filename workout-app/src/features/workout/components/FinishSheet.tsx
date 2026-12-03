/**
 * Finish sheet: a calm preview (duration, sets, volume, PRs, sets that will be
 * dropped), "Finish workout" (primary) and "Discard workout" (ConfirmDialog
 * that names the workout; the page offers an undo toast afterwards).
 * With nothing ticked there is nothing to finish: no table of zeros, "Keep logging" is the
 * primary and "Discard workout" goes straight to the undo toast (nothing logged is lost).
 */
import { useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useLatestBodyweight } from '@/app/hooks'
import { finishTimeFor, getExerciseSets, STALE_FINISH_PAD_MS } from '@/core/repo'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef, Session, WorkoutSet } from '@/core/types'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { useNow } from '../hooks'
import { EnergyValue, useSessionEnergy } from './Energy'
import { MinutesText, VolumeText } from './LoadText'
import { liveTotals, sessionPRs } from '../logic'
import { workoutStrings } from '../strings'
import { tpl } from '../tpl'

export function FinishSheet({
  open,
  onOpenChange,
  session,
  sets,
  lookup,
  title,
  onFinish,
  onDiscard,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  session: Session
  sets: WorkoutSet[]
  lookup: (id: string) => ExerciseDef
  title: string
  onFinish: () => Promise<void>
  onDiscard: () => void
}) {
  const t = useStrings(workoutStrings)
  const locale = useLocale()
  const now = useNow(1000, open)
  const bw = useLatestBodyweight() ?? null
  const [confirm, setConfirm] = useState(false)
  const [busy, setBusy] = useState(false)
  // What finishing will store: now, or (left open > 30 min) shortly after the last set.
  const end = finishTimeFor(sets, session.startedAt, now)
  const energy = useSessionEnergy(session, sets, end.endedAt)
  const totals = liveTotals(sets, (id) => traitsOf(lookup(id)), session.bodyweightKg ?? bw)

  // PR count across the workout (only computed while the sheet is open).
  const exerciseIds = [...new Set(sets.filter((s) => s.done).map((s) => s.exerciseId))].sort()
  const prCount = useLiveQuery(
    async () => {
      if (!open) return 0
      let n = 0
      for (const id of exerciseIds) {
        const all = await getExerciseSets(id)
        const prior = all.filter((s) => s.sessionId !== session.id)
        n += sessionPRs(
          sets.filter((s) => s.exerciseId === id),
          prior,
          traitsOf(lookup(id)),
        ).size
      }
      return n
    },
    [open, exerciseIds.join('|'), sets, session.id],
  )

  const nothing = totals.done === 0 && !sets.some((s) => s.done)

  return (
    <>
      <Sheet
        open={open}
        onOpenChange={onOpenChange}
        title={t.finishTitle(title)}
        contentClassName="px-0"
        footer={
          nothing ? (
            <div className="flex flex-col gap-1">
              <Button size="lg" block onClick={() => onOpenChange(false)}>
                {t.keepLogging}
              </Button>
              <Button size="lg" block variant="destructive" onClick={onDiscard}>
                {t.discardWorkout}
              </Button>
            </div>
          ) : (
            <div className="flex flex-col gap-1">
              <Button
                size="lg"
                block
                loading={busy}
                onClick={async () => {
                  setBusy(true)
                  try {
                    await onFinish()
                  } finally {
                    setBusy(false)
                  }
                }}
              >
                {t.finishWorkout}
              </Button>
              <Button size="lg" block variant="destructive" onClick={() => setConfirm(true)}>
                {t.discardWorkout}
              </Button>
            </div>
          )
        }
      >
        <ListGroup insetDividers={false}>
          {/* Minutes, like the summary right after it. */}
          <ListRow
            label={t.duration}
            trailing={<MinutesText seconds={(end.endedAt - session.startedAt) / 1000} className="text-body text-ink" />}
          />
          {!nothing && (
            <>
              <ListRow label={t.sets} trailing={<Num value={totals.done} className="text-body text-ink" />} />
              <ListRow label={t.volume} trailing={<VolumeText kg={totals.volumeKg} className="text-body text-ink" />} />
              {energy && (
                <ListRow label={t.calories} trailing={<EnergyValue kcal={energy.kcal} className="text-body text-ink" />} />
              )}
              <ListRow
                label={t.prs}
                trailing={<Num value={prCount ?? 0} className={`text-body ${prCount ? 'text-ink' : 'text-ink-2'}`} />}
              />
            </>
          )}
        </ListGroup>
        {end.adjusted && (
          <p className="px-4 pt-3 text-body text-ink-2">
            {tpl(t.endsAtAdjusted, {
              time: <Num value={fmtDate(end.endedAt, locale, { hour: '2-digit', minute: '2-digit' })} />,
              min: <Num value={Math.round(STALE_FINISH_PAD_MS / 60_000)} />,
            })}
          </p>
        )}
        {(nothing || totals.undone > 0) && (
          <p className="px-4 pt-3 text-body text-ink-2">
            {nothing
              ? t.nothingLogged
              : totals.undone === 1
                ? t.undoneOne
                : tpl(t.undoneMany, { n: <Num value={totals.undone} /> })}
          </p>
        )}
      </Sheet>
      <ConfirmDialog
        open={confirm}
        onOpenChange={setConfirm}
        title={t.discardTitle(title)}
        description={t.discardBody}
        confirmLabel={t.discardConfirm(title)}
        onConfirm={onDiscard}
      />
    </>
  )
}
