/**
 * Session detail (/history/:sessionId): every set of a finished workout, all editable.
 *  - tap a set → weight / reps / type on the NumberPad (SetEditorSheet); add sets; delete
 *    a set with undo;
 *  - date + start time (sets move with it), duration, bodyweight, notes;
 *  - estimated calories (core/energy) with an info sheet;
 *  - delete the whole workout (ConfirmDialog naming it, then undo);
 *  - PR marks are recomputed live from each exercise's full history.
 * All writes go through core/repo or ./data.
 */
import { useMemo, useState } from 'react'
import { Link, useLocation, useParams } from 'wouter'
import { useLiveQuery } from 'dexie-react-hooks'
import { useBodyweights, useSession, useSessionSets } from '@/app/hooks'
import { routes } from '@/app/routes'
import { deleteSession, getExerciseSets, removeSet, updateSession, updateSet } from '@/core/repo'
import type { PRKind } from '@/core/stats'
import { traitsOf } from '@/core/stats'
import type { WorkoutSet } from '@/core/types'
import { formatNumber, fromDisplay, toDisplay } from '@/core/units'
import { useExerciseLookup } from '@/data/library'
import { fmtDate, useL, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { usePrograms, dayIndexOf, sessionEnergy, sessionSummary, useGroupOf } from '@/features/progress/data'
import { Kcal } from '@/features/progress/components/Kcal'
import { useProgressFormat } from '@/features/progress/format'
import { makeBodyweightAt } from '@/features/progress/lib/bodyweight'
import { exercisePRs } from '@/features/progress/lib/prFeed'
import { NumberSheet } from '@/features/progress/components/NumberSheet'
import { SetValue } from '@/features/progress/components/SetValue'
import { Button } from '@/ui/Button'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { EmptyState } from '@/ui/EmptyState'
import { CalendarBlankIcon, ForwardIcon, InfoIcon, NoteIcon, PencilSimpleIcon, PlusIcon, ScalesIcon, TimerIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { PageHeader } from '@/ui/PageHeader'
import { PRMark } from '@/ui/PRMark'
import { SetKindBadge } from '@/ui/SetKindBadge'
import { SkeletonGroup, SkeletonRow, SkeletonText } from '@/ui/Skeleton'
import { toastUndo } from '@/ui/Toaster'
import { useUnitLabel, useUnits } from '@/ui/units'
import { Weight } from '@/ui/Weight'
import { addPastSet, moveSession, restoreSession, restoreSet, setSessionDuration, snapshotSession } from './data'
import { EnergySheet } from './components/EnergySheet'
import { DateTimeSheet, NotesSheet } from './components/SessionSheets'
import { SetEditorSheet } from './components/SetEditorSheet'
import { historyStrings } from './strings'

type Editor = 'date' | 'duration' | 'bodyweight' | 'notes' | 'delete' | 'energy' | null

export default function SessionDetailPage() {
  const s = useStrings(historyStrings)
  const { locale, text } = useL()
  const { sessionId } = useParams<{ sessionId: string }>()
  const [, navigate] = useLocation()
  const session = useSession(sessionId)
  const sets = useSessionSets(sessionId)
  const lookup = useExerciseLookup()
  const programs = usePrograms()
  const bodyweights = useBodyweights()
  const units = useUnits()
  const unit = useUnitLabel()
  const fmt = useProgressFormat()
  const groupOf = useGroupOf()

  const [editing, setEditing] = useState<{ setId: string; number: number } | null>(null)
  const [editorOpen, setEditorOpen] = useState(false)
  const [sheet, setSheet] = useState<Editor>(null)

  // Full history of the exercises in this session → PR marks, recomputed on every edit.
  const exIds = useMemo(() => [...new Set(session?.exercises.map((e) => e.exerciseId) ?? [])].join(','), [session])
  const histories = useLiveQuery(async () => {
    const ids = exIds ? exIds.split(',') : []
    const all = await Promise.all(ids.map((id) => getExerciseSets(id)))
    return new Map(ids.map((id, i) => [id, all[i]]))
  }, [exIds])

  const prKinds = useMemo(() => {
    const out = new Map<string, PRKind[]>()
    if (!histories) return out
    for (const [id, hist] of histories) {
      for (const [setId, k] of exercisePRs(id, hist, traitsOf(lookup(id))).kindsBySet) out.set(setId, k)
    }
    return out
  }, [histories, lookup])

  const bwAt = useMemo(() => makeBodyweightAt(bodyweights ?? []), [bodyweights])

  if (session === undefined || sets === undefined || !programs) {
    return (
      <>
        <PageHeader title="" back={routes.history} />
        <SkeletonGroup className="px-4">
          <SkeletonText lines={2} />
        </SkeletonGroup>
        <SkeletonGroup className="mt-6">
          <SkeletonRow />
          <SkeletonRow />
          <SkeletonRow />
        </SkeletonGroup>
      </>
    )
  }

  if (!session) {
    return (
      <>
        <PageHeader title={s.title} back={routes.history} compact />
        <EmptyState fill title={s.notFoundTitle} description={s.notFoundBody} action={{ label: s.backToHistory, onClick: () => navigate(routes.history, { replace: true }), variant: 'secondary' }} />
      </>
    )
  }

  if (session.endedAt == null) {
    return (
      <>
        <PageHeader title={s.workout(session.title)} back={routes.history} compact />
        <EmptyState fill title={s.inProgressTitle} description={s.inProgressBody} action={{ label: s.openWorkout, onClick: () => navigate(routes.workout) }} />
      </>
    )
  }

  const traitsFor = (id: string) => traitsOf(lookup(id))
  const summary = sessionSummary(session, sets, traitsFor, bwAt)
  const prCount = session.exercises.filter((e) => sets.some((x) => x.sessionExerciseId === e.id && prKinds.has(x.id))).length
  const name = session.title || '–'
  const dateLong = fmtDate(session.startedAt, locale, { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' })
  const time = fmtDate(session.startedAt, locale, { hour: '2-digit', minute: '2-digit' })
  const dateShort = fmtDate(session.startedAt, locale, { day: 'numeric', month: 'short' })
  const editingSet = editing ? sets.find((x) => x.id === editing.setId) ?? null : null
  const editingEx = editingSet ? lookup(editingSet.exerciseId) : null
  const bwGhost = bwAt(session.startedAt)
  const energy = sessionEnergy(session, sets, groupOf, bwAt)

  const openSet = (set: WorkoutSet, number: number) => {
    tap()
    setEditing({ setId: set.id, number })
    setEditorOpen(true)
  }

  const deleteSet = (set: WorkoutSet) => {
    setEditorOpen(false)
    void removeSet(set.id)
    toastUndo(s.setDeleted, () => void restoreSet(set))
  }

  const deleteWorkout = async () => {
    const snap = await snapshotSession(session.id)
    await deleteSession(session.id)
    navigate(routes.history, { replace: true })
    if (snap) toastUndo(s.workoutDeleted, () => void restoreSession(snap.session, snap.sets))
  }

  return (
    <>
      <PageHeader
        title={s.workout(name)}
        back={routes.history}
        leading={<DayTag index={dayIndexOf(session, programs)} label={name} size="lg" />}
        subtitle={
          <>
            {dateLong} · <bdi>{time}</bdi>
          </>
        }
      />

      <p className="flex flex-wrap items-center gap-x-2 px-4 text-body text-ink-2">
        <Duration seconds={summary.durationMs / 1000} format="minutes" className="text-ink" />
        <span aria-hidden>·</span>
        <span>{s.sets(summary.workingSets)}</span>
        {summary.volumeKg > 0 && (
          <>
            <span aria-hidden>·</span>
            <Num value={fmt.value('volume', fmt.toUnit('volume', summary.volumeKg))} unit={unit} />
          </>
        )}
        {energy && (
          <>
            <span aria-hidden>·</span>
            <button
              type="button"
              aria-label={s.energyOpen}
              onClick={() => setSheet('energy')}
              className="press hit-44 inline-flex items-center gap-1 rounded-sm text-ink-2 underline decoration-control decoration-dotted underline-offset-4"
            >
              <Kcal value={energy.kcal} />
              <InfoIcon aria-hidden size={16} className="text-ink-3" />
            </button>
          </>
        )}
        {prCount > 0 && (
          <>
            <span aria-hidden>·</span>
            <span className="font-semibold text-pr">{s.prs(prCount)}</span>
          </>
        )}
      </p>
      {session.notes && <p className="mt-3 whitespace-pre-line px-4 text-body text-ink" dir="auto">{session.notes}</p>}

      {session.exercises.map((se) => {
        const ex = lookup(se.exerciseId)
        const traits = traitsOf(ex)
        const exSets = sets.filter((x) => x.sessionExerciseId === se.id)
        let n = 0
        return (
          <section key={se.id} className="mt-8" aria-label={text(ex.name)}>
            <Link
              href={routes.exercise(se.exerciseId, 'history')}
              className="flex min-h-11 items-center gap-2 px-4 outline-offset-[-2px] active:opacity-70"
            >
              <h2 className="min-w-0 flex-1 text-title text-ink">{text(ex.name)}</h2>
              <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
            </Link>
            {traits.perHand && <p className="px-4 text-caption text-ink-3">{s.perHand}</p>}
            <ul role="list" className="mt-1 border-y border-line">
              {exSets.map((x) => {
                const number = x.kind === 'warmup' ? 0 : ++n
                const pr = prKinds.has(x.id)
                const value = <SetValue kg={x.weightKg} reps={x.reps} bodyweight={traits.bodyweight} />
                return (
                  <li key={x.id} className="relative not-last:after:absolute not-last:after:inset-x-0 not-last:after:bottom-0 not-last:after:ms-14 not-last:after:h-px not-last:after:bg-line">
                    <button
                      type="button"
                      onClick={() => openSet(x, number || x.index + 1)}
                      className="flex min-h-14 w-full items-center gap-3 px-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
                    >
                      <span className="sr-only">{s.editSetLabel(number || x.index + 1)}: </span>
                      <SetKindBadge kind={x.kind} number={number} done />
                      <span className={x.kind === 'warmup' ? 'text-body text-ink-2' : 'text-body text-ink'}>
                        {pr ? <PRMark>{value}</PRMark> : value}
                      </span>
                      <PencilSimpleIcon aria-hidden size={18} className="ms-auto shrink-0 text-ink-3" />
                    </button>
                  </li>
                )
              })}
            </ul>
            {!exSets.length && <p className="px-4 pt-3 text-body text-ink-2">{s.noSets}</p>}
            <div className="px-4 pt-2">
              <Button
                variant="ghost"
                className="-ms-4"
                icon={<PlusIcon weight="bold" />}
                onClick={async () => {
                  const added = await addPastSet(session.id, se.id)
                  if (added) openSet(added, exSets.filter((y) => y.kind !== 'warmup').length + 1)
                }}
              >
                {s.addSet}
              </Button>
            </div>
          </section>
        )
      })}

      <div className="mt-8">
        <ListGroup title={s.details}>
          <ListRow
            icon={<CalendarBlankIcon />}
            label={s.dateTime}
            detail={
              <>
                {dateShort} · <bdi>{time}</bdi>
              </>
            }
            onClick={() => setSheet('date')}
          />
          <ListRow
            icon={<TimerIcon />}
            label={s.duration}
            detail={<Duration seconds={summary.durationMs / 1000} format="minutes" />}
            onClick={() => setSheet('duration')}
          />
          <ListRow
            icon={<ScalesIcon />}
            label={s.bodyweight}
            detail={session.bodyweightKg != null ? <Weight kg={session.bodyweightKg} /> : s.notSet}
            onClick={() => setSheet('bodyweight')}
          />
          <ListRow
            icon={<NoteIcon />}
            label={s.notes}
            description={session.notes ? <span className="line-clamp-1">{session.notes}</span> : undefined}
            detail={session.notes ? undefined : s.addNote}
            onClick={() => setSheet('notes')}
          />
          <ListRow icon={<TrashIcon />} label={s.deleteWorkout(name)} destructive onClick={() => setSheet('delete')} />
        </ListGroup>
      </div>

      <SetEditorSheet
        open={editorOpen}
        onOpenChange={setEditorOpen}
        set={editingSet}
        number={editing?.number ?? 1}
        exerciseName={editingEx ? text(editingEx.name) : ''}
        traits={editingEx ? traitsOf(editingEx) : {}}
        incrementKg={editingEx?.incrementKg ?? 2.5}
        onSave={(patch) => editingSet && void updateSet(editingSet.id, patch)}
        onDelete={() => editingSet && deleteSet(editingSet)}
      />

      <DateTimeSheet
        open={sheet === 'date'}
        onOpenChange={(o) => setSheet(o ? 'date' : null)}
        startedAt={session.startedAt}
        onSave={(t) => void moveSession(session.id, t)}
      />

      <NumberSheet
        open={sheet === 'duration'}
        onOpenChange={(o) => setSheet(o ? 'duration' : null)}
        title={s.duration}
        label={s.duration}
        unit={s.minutes}
        initial={String(Math.round(summary.durationMs / 60_000))}
        step={5}
        allowDecimal={false}
        maxIntegerDigits={3}
        validate={(v) => (Number.isFinite(v) && v >= 1 && v <= 600 ? null : s.invalidDuration)}
        onSave={(v) => void setSessionDuration(session.id, v)}
        saveLabel={s.saveDuration}
      />

      <NumberSheet
        open={sheet === 'bodyweight'}
        onOpenChange={(o) => setSheet(o ? 'bodyweight' : null)}
        title={s.bodyweight}
        description={s.bwHint}
        label={s.bodyweight}
        unit={unit}
        initial={session.bodyweightKg != null ? formatNumber(toDisplay(session.bodyweightKg, units), 1) : ''}
        placeholder={bwGhost != null ? formatNumber(toDisplay(bwGhost, units), 1) : undefined}
        step={units === 'kg' ? 0.1 : 0.2}
        maxDecimals={1}
        maxIntegerDigits={3}
        validate={(v) => {
          const kg = fromDisplay(v, units)
          return Number.isFinite(kg) && kg >= 20 && kg <= 400 ? null : s.invalidBw
        }}
        onSave={(v) => void updateSession(session.id, { bodyweightKg: Math.round(fromDisplay(v, units) * 100) / 100 })}
        saveLabel={s.saveBodyweight}
      >
        {session.bodyweightKg != null && (
          <Button
            variant="ghost"
            block
            className="mt-2"
            onClick={() => {
              void updateSession(session.id, { bodyweightKg: null })
              setSheet(null)
            }}
          >
            {s.clearBodyweight}
          </Button>
        )}
      </NumberSheet>

      <NotesSheet
        open={sheet === 'notes'}
        onOpenChange={(o) => setSheet(o ? 'notes' : null)}
        notes={session.notes ?? ''}
        onSave={(v) => void updateSession(session.id, { notes: v || undefined })}
      />

      {energy && (
        <EnergySheet
          open={sheet === 'energy'}
          onOpenChange={(o) => setSheet(o ? 'energy' : null)}
          energy={energy}
          bodyweightKg={session.bodyweightKg ?? bwAt(session.startedAt)}
        />
      )}

      <ConfirmDialog
        open={sheet === 'delete'}
        onOpenChange={(o) => setSheet(o ? 'delete' : null)}
        title={s.deleteTitle(name, dateShort)}
        description={s.deleteBody}
        confirmLabel={s.deleteWorkout(name)}
        onConfirm={deleteWorkout}
      />
    </>
  )
}
