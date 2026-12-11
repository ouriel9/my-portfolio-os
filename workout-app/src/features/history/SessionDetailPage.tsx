/**
 * Session detail (/history/:sessionId): every set of a finished workout, all editable.
 *  - tap a set → weight / reps (seconds for timed exercises) / type on the NumberPad
 *    (SetEditorSheet); add a set (written only when saved); delete a set with undo;
 *  - add a forgotten exercise (ExercisePickerSheet → its first set), remove an exercise
 *    with undo (per-exercise menu sheet); removing the last one deletes the workout, so it
 *    asks first, like "Delete workout" (an empty workout would still drive the rotation);
 *  - set rows are the edit target (no per-row icons);
 *  - date + start time (sets move with it), duration, bodyweight, notes;
 *  - estimated calories (core/energy) with an info sheet;
 *  - delete the whole workout (ConfirmDialog naming it, then undo);
 *  - PR marks are recomputed live from each exercise's full history.
 * All writes go through core/repo or ./data.
 */
import { useMemo, useRef, useState } from 'react'
import { Link, useLocation, useParams } from 'wouter'
import { useLiveQuery } from 'dexie-react-hooks'
import { useBodyweights, useSession, useSessionSets } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useLiveWorkoutRoute } from '@/app/liveRoute'
import { getExerciseSets, removeSet, updateSession, updateSet } from '@/core/repo'
import { activitiesForSession } from '@/core/activities'
import { activityEnergy } from '@/core/activityEnergy'
import { ActivityRow } from '@/features/activities/components/ActivityRow'
import { useEnergyContext } from '@/features/activities/hooks'
import { activityTitle } from '@/features/activities/lib/stats'
import { isWorkingSet } from '@/core/stats'
import type { PRKind } from '@/core/stats'
import { traitsOf } from '@/core/stats'
import type { SessionExercise, WorkoutSet } from '@/core/types'
import { formatNumber, fromDisplay, toDisplay } from '@/core/units'
import { useExerciseLookup } from '@/data/library'
import { fmtDate, useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { tap } from '@/native/haptics'
import { ExercisePickerSheet } from '@/features/exercises/components/ExercisePickerSheet'
import { usePrograms, dayIndexOf, sessionEnergy, sessionSummary, useGroupOf } from '@/features/progress/data'
import { EmptyScreen } from '@/features/progress/components/EmptyScreen'
import { Kcal } from '@/features/progress/components/Kcal'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { useProgressFormat } from '@/features/progress/format'
import { makeBodyweightAt } from '@/features/progress/lib/bodyweight'
import { exercisePRs } from '@/features/progress/lib/prFeed'
import { NumberSheet } from '@/features/progress/components/NumberSheet'
import { SetValue } from '@/features/progress/components/SetValue'
import { Button } from '@/ui/Button'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { IconButton } from '@/ui/IconButton'
import { CalendarBlankIcon, ChartLineIcon, DotsThreeIcon, InfoIcon, NoteIcon, PlusIcon, ScalesIcon, TimerIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { PageHeader } from '@/ui/PageHeader'
import { PRMark } from '@/ui/PRMark'
import { SetKindBadge } from '@/ui/SetKindBadge'
import { Sheet } from '@/ui/Sheet'
import { SkeletonGroup, SkeletonRow, SkeletonText } from '@/ui/Skeleton'
import { toast, toastUndo } from '@/ui/Toaster'
import { useStickyActionInset } from '@/ui/useStickyActionInset'
import { useUnitLabel, useUnits } from '@/ui/units'
import { Weight } from '@/ui/Weight'
import {
  addPastExercise,
  addPastSet,
  moveSession,
  removePastExercise,
  restorePastExercise,
  deleteSessionWithActivities,
  restoreDeletedSession,
  restoreSet,
  setSessionDuration,
  type PastSetValues,
} from './data'
import { EnergySheet } from './components/EnergySheet'
import { SessionHeartRate } from './components/SessionHeartRate'
import { hrStrings } from './hrStrings'
import { deviceEnergy } from './lib/deviceEnergy'
import { DateTimeSheet, NotesSheet } from './components/SessionSheets'
import { SetEditorSheet, type SetEditorTarget } from './components/SetEditorSheet'
import { historyStrings } from './strings'

type Editor = 'date' | 'duration' | 'bodyweight' | 'notes' | 'delete' | 'energy' | 'picker' | null

/** The set editor's subject: a set of an exercise already in the session, or of one being added. */
interface SetEditing {
  target: SetEditorTarget
  exerciseId: string
  /** null: the exercise is added together with this first set. */
  sessionExerciseId: string | null
}

const valuesOf = (x: Pick<WorkoutSet, 'kind' | 'weightKg' | 'reps' | 'durationSec'>): PastSetValues => ({
  kind: x.kind === 'warmup' ? 'normal' : x.kind,
  weightKg: x.weightKg,
  reps: x.reps,
  durationSec: x.durationSec ?? null,
})

export default function SessionDetailPage() {
  const s = useStrings(historyStrings)
  const h = useStrings(hrStrings)
  const c = useStrings(common)
  const { locale, text } = useL()
  const { sessionId } = useParams<{ sessionId: string }>()
  const [, navigate] = useLocation()
  const liveRoute = useLiveWorkoutRoute()
  const session = useSession(sessionId)
  const sets = useSessionSets(sessionId)
  const lookup = useExerciseLookup()
  const programs = usePrograms()
  const bodyweights = useBodyweights()
  const units = useUnits()
  const unit = useUnitLabel()
  const fmt = useProgressFormat()
  const groupOf = useGroupOf()

  const [editing, setEditing] = useState<SetEditing | null>(null)
  const [editorOpen, setEditorOpen] = useState(false)
  const [sheet, setSheet] = useState<Editor>(null)
  // The delete dialog was opened by removing the workout's last exercise (its own wording).
  const [lastExercise, setLastExercise] = useState(false)
  // The exercise menu keeps its subject while it animates closed.
  const [menu, setMenu] = useState<{ se: SessionExercise; open: boolean } | null>(null)
  // Undo toasts of this workout's exercise/set removals: dismissed when the workout itself is deleted,
  // since they can no longer restore anything once it is gone.
  const undoIds = useRef<Array<string | number>>([])
  // "Add exercise" is in the page flow: near the bottom it keeps Undo toasts above it, not on it.
  const addRef = useRef<HTMLDivElement>(null)
  useStickyActionInset(addRef, !!session)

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
  // v3: warm-ups linked to this workout ("Add cardio", §6.5).
  const warmups = useLiveQuery(() => (sessionId ? activitiesForSession(sessionId) : []), [sessionId])
  const energyCtx = useEnergyContext()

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
        <EmptyScreen title={s.notFoundTitle} description={s.notFoundBody} action={{ label: s.backToHistory, onClick: () => navigate(routes.history, { replace: true }) }} />
      </>
    )
  }

  if (session.endedAt == null) {
    return (
      <>
        <PageHeader title={s.workout(session.title)} back={routes.history} compact />
        <EmptyScreen title={s.inProgressTitle} description={s.inProgressBody} action={{ label: s.openWorkout, onClick: () => navigate(liveRoute) }} />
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
  const editTarget = liveTarget(editing?.target ?? null, sets)
  const editingEx = editing ? lookup(editing.exerciseId) : null
  const bwGhost = bwAt(session.startedAt)
  const linked = (warmups ?? []).filter((a) => a.endedAt != null)
  const energy = sessionEnergy(session, sets, groupOf, bwAt, linked)
  // v3 (decision 17): a device's calories (Garmin, resting removed) are the headline when there are any.
  const device = deviceEnergy(session, session.bodyweightKg ?? bwAt(session.startedAt))

  const openSet = (set: WorkoutSet, number: number) => {
    tap()
    setEditing({ target: { mode: 'edit', set, number }, exerciseId: set.exerciseId, sessionExerciseId: set.sessionExerciseId })
    setEditorOpen(true)
  }

  /** "Add set": a draft with the last set's numbers as ghosts. Nothing is written until Save. */
  const openNewSet = (se: SessionExercise, exSets: WorkoutSet[]) => {
    tap()
    const last = exSets[exSets.length - 1]
    const number = exSets.filter((y) => y.kind !== 'warmup').length + 1
    setEditing({
      target: { mode: 'new', key: `${se.id}:${exSets.length}:${Date.now()}`, number, ghost: last ? valuesOf(last) : null },
      exerciseId: se.exerciseId,
      sessionExerciseId: se.id,
    })
    setEditorOpen(true)
  }

  /** Picked a forgotten exercise: its first set opens as a draft, ghosted from its last session before this one. */
  const openNewExercise = (exerciseId: string) => {
    const key = `ex:${exerciseId}:${Date.now()}`
    setEditing({ target: { mode: 'new', key, number: 1, ghost: null }, exerciseId, sessionExerciseId: null })
    setEditorOpen(true)
    void getExerciseSets(exerciseId).then((hist) => {
      const working = hist.filter(isWorkingSet)
      const before = working.filter((x) => x.completedAt < session.startedAt)
      const last = (before.length ? before : working).at(-1)
      if (!last) return
      setEditing((cur) => (cur?.target.mode === 'new' && cur.target.key === key ? { ...cur, target: { ...cur.target, ghost: valuesOf(last) } } : cur))
    })
  }

  const saveSet = (values: PastSetValues) => {
    if (!editing) return
    if (editing.target.mode === 'edit') void updateSet(editing.target.set.id, values)
    else if (editing.sessionExerciseId) void addPastSet(session.id, editing.sessionExerciseId, values)
    else void addPastExercise(session.id, lookup(editing.exerciseId), values)
  }

  const removeExercise = async (se: SessionExercise) => {
    setMenu({ se, open: false })
    // The last exercise takes the workout with it: confirm it as a workout delete.
    if (session.exercises.length <= 1) {
      setLastExercise(true)
      setSheet('delete')
      return
    }
    const removed = await removePastExercise(session.id, se.id)
    if (removed)
      undoIds.current.push(toastUndo(s.exerciseRemoved(text(lookup(se.exerciseId).name)), () => void restorePastExercise(removed)))
  }

  const deleteSet = (set: WorkoutSet) => {
    setEditorOpen(false)
    void removeSet(set.id)
    undoIds.current.push(toastUndo(s.setDeleted, () => void restoreSet(set)))
  }

  // Linked warm-ups are kept (unlinked) unless the lifter deletes them too; undo restores both (§6.5).
  const deleteWorkout = async (withWarmups: 'keep' | 'delete' = 'keep') => {
    const snap = await deleteSessionWithActivities(session.id, withWarmups)
    for (const id of undoIds.current.splice(0)) toast.dismiss(id)
    navigate(routes.history, { replace: true })
    if (snap) toastUndo(s.workoutDeleted, () => void restoreDeletedSession(snap))
  }

  return (
    <>
      <PageHeader
        title={s.workout(name)}
        back={routes.history}
        leading={<DayTag index={dayIndexOf(session, programs)} label={name} size="lg" />}
        subtitle={
          <MetaLine>
            <span>{dateLong}</span>
            <bdi>{time}</bdi>
          </MetaLine>
        }
      />

      <MetaLine className="px-4 text-body text-ink-2">
        <Duration seconds={summary.durationMs / 1000} format="minutes" className="text-ink" />
        <span>{s.sets(summary.workingSets)}</span>
        {summary.volumeKg > 0 && <Num value={fmt.value('volume', fmt.toUnit('volume', summary.volumeKg))} unit={unit} />}
        {(energy || device?.active != null) && (
          <button
            type="button"
            aria-label={device?.active != null ? h.energyOpenDevice : s.energyOpen}
            onClick={() => setSheet('energy')}
            className="press hit-44 inline-flex items-center gap-1 rounded-sm text-ink-2 underline decoration-control decoration-dotted underline-offset-4"
          >
            {device?.active != null ? <Num value={device.active} unit={h.kcal} /> : energy && <Kcal value={energy.kcal} />}
            <InfoIcon aria-hidden size={16} className="text-ink-3" />
          </button>
        )}
        {prCount > 0 && <span className="font-semibold text-pr">{s.prs(prCount)}</span>}
      </MetaLine>
      {session.notes && <p className="mt-3 whitespace-pre-line px-4 text-body text-ink" dir="auto">{session.notes}</p>}

      {session.exercises.map((se) => {
        const ex = lookup(se.exerciseId)
        const traits = traitsOf(ex)
        const exSets = sets.filter((x) => x.sessionExerciseId === se.id)
        let n = 0
        const timed = ex.logType === 'duration'
        return (
          <section key={se.id} className="mt-8" aria-label={text(ex.name)}>
            <div className="flex items-center gap-1 pe-2">
              <Link
                href={routes.exercise(se.exerciseId, 'history')}
                aria-label={s.openExercise(text(ex.name))}
                className="flex min-h-11 min-w-0 flex-1 items-center ps-4 outline-offset-[-2px] active:opacity-70"
              >
                <h2 className="min-w-0 break-words text-title text-ink [text-align:match-parent]" dir="auto">
                  {text(ex.name)}
                </h2>
              </Link>
              <IconButton label={s.more(text(ex.name))} icon={<DotsThreeIcon weight="bold" />} onClick={() => setMenu({ se, open: true })} />
            </div>
            {traits.perHand && <p className="px-4 text-caption text-ink-3">{s.perHand}</p>}
            <ul role="list" className="mt-1 border-y border-line">
              {exSets.map((x) => {
                const number = x.kind === 'warmup' ? 0 : ++n
                const pr = prKinds.has(x.id)
                const value = <SetValue kg={x.weightKg} reps={x.reps} bodyweight={traits.bodyweight} timed={timed} durationSec={x.durationSec} />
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
                onClick={() => openNewSet(se, exSets)}
              >
                {s.addSet}
              </Button>
            </div>
          </section>
        )
      })}

      {!session.exercises.length && <p className="mt-8 px-4 text-body text-ink-2">{s.noExercises}</p>}
      <div ref={addRef} className="mt-8 px-4">
        <Button variant="secondary" block icon={<PlusIcon weight="bold" />} onClick={() => setSheet('picker')}>
          {s.addExercise}
        </Button>
      </div>

      {linked.length > 0 && (
        <ListGroup title={s.warmups} className="mt-8">
          {linked.map((a) => (
            <ActivityRow key={a.id} activity={a} showDate={false} kcal={energyCtx ? activityEnergy(a, energyCtx(a)).headline : null} />
          ))}
        </ListGroup>
      )}

      <SessionHeartRate session={session} sets={sets} exerciseName={(id) => text(lookup(id).name)} />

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
          <ListRow
            icon={<TrashIcon />}
            label={s.deleteWorkout(name)}
            destructive
            onClick={() => {
              setLastExercise(false)
              setSheet('delete')
            }}
          />
        </ListGroup>
      </div>

      <SetEditorSheet
        open={editorOpen}
        onOpenChange={setEditorOpen}
        target={editTarget}
        exerciseName={editingEx ? text(editingEx.name) : ''}
        logType={editingEx?.logType ?? 'weight_reps'}
        traits={editingEx ? traitsOf(editingEx) : {}}
        incrementKg={editingEx?.incrementKg ?? 2.5}
        onSave={saveSet}
        onDelete={editTarget?.mode === 'edit' ? () => deleteSet(editTarget.set) : undefined}
      />

      <ExercisePickerSheet
        open={sheet === 'picker'}
        onOpenChange={(o) => setSheet(o ? 'picker' : null)}
        title={s.addExercise}
        excludeIds={session.exercises.map((e) => e.exerciseId)}
        onPick={openNewExercise}
      />

      <Sheet open={!!menu?.open} onOpenChange={(o) => setMenu((m) => (m ? { ...m, open: o } : m))} title={menu ? text(lookup(menu.se.exerciseId).name) : ''}>
        {menu && (
          <ListGroup insetDividers={false}>
            <ListRow icon={<ChartLineIcon />} label={s.exerciseHistory} href={routes.exercise(menu.se.exerciseId, 'history')} />
            <ListRow icon={<TrashIcon />} label={s.removeExercise} destructive onClick={() => void removeExercise(menu.se)} />
          </ListGroup>
        )}
      </Sheet>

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

      {(energy || device?.active != null) && (
        <EnergySheet
          open={sheet === 'energy'}
          onOpenChange={(o) => setSheet(o ? 'energy' : null)}
          energy={energy}
          bodyweightKg={session.bodyweightKg ?? bwAt(session.startedAt)}
          device={device}
        />
      )}

      <ConfirmDialog
        open={sheet === 'delete' && !linked.length}
        onOpenChange={(o) => setSheet(o ? 'delete' : null)}
        title={s.deleteTitle(name, dateShort)}
        description={lastExercise ? s.deleteLastBody : s.deleteBody}
        confirmLabel={s.deleteWorkout(name)}
        onConfirm={() => deleteWorkout('keep')}
      />
      {/* With linked warm-ups: keep them (the default, first) or delete them too. */}
      <Sheet
        open={sheet === 'delete' && linked.length > 0}
        onOpenChange={(o) => setSheet(o ? 'delete' : null)}
        title={s.deleteTitle(name, dateShort)}
        description={`${lastExercise ? s.deleteLastBody : s.deleteBody} ${s.deleteWarmupsBody(linked.map((a) => activityTitle(a, locale).name).join(', '))}`}
        footer={
          <div className="flex flex-col gap-1">
            <Button size="lg" block variant="destructive" onClick={() => void deleteWorkout('keep')}>
              {s.deleteKeepWarmups}
            </Button>
            <Button size="lg" block variant="destructive" onClick={() => void deleteWorkout('delete')}>
              {s.deleteWithWarmups}
            </Button>
            <Button size="lg" block variant="ghost" onClick={() => setSheet(null)}>
              {c.cancel}
            </Button>
          </div>
        }
      />
    </>
  )
}

/** Edit mode follows the live set (an undo or another tab may have changed it). */
function liveTarget(t: SetEditorTarget | null, sets: WorkoutSet[]): SetEditorTarget | null {
  if (t?.mode !== 'edit') return t
  const id = t.set.id
  return { ...t, set: sets.find((x) => x.id === id) ?? t.set }
}
