/**
 * Focus details (#/focus/details): everything about the current exercise that does not fit the
 * main screen — the 3D demo, technique cues ("?" explains each), the setup card with the lifter's own numbers,
 * this exercise's sets (any of them editable), the last sessions, notes, and replacing the
 * exercise (the classic swap: logged sets stay with the old exercise). Back returns to the set.
 */
import { useState } from 'react'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { replaceSessionExercise } from '@/core/repo'
import type { Session } from '@/core/types'
import { useExerciseLookup } from '@/data/library'
import { ExercisePickerSheet } from '@/features/exercises/components/ExercisePickerSheet'
import { hasClip } from '@/demo3d/clip-ids'
import { hasCues, RichCues } from '@/features/exercises/components/RichCues'
import { SetupCardView } from '@/features/exercises/components/SetupCardView'
import { TechniqueViewer } from '@/features/exercises/components/TechniqueViewer'
import { SetupSheet } from '@/features/workout/components/Sheets'
import { fmtDate, useL, useLocale, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { Section } from '@/ui/Section'
import { NotePencilIcon, SwapIcon } from '@/ui/icons'
import { AdjustSheet, type AdjustField } from './components/AdjustSheet'
import { Load } from './components/Load'
import type { FocusValues, PlanSet } from './machine'
import { focusStrings } from './strings'
import type { FocusController } from './useFocusController'
import { mainView } from './view'

export function FocusDetails({ session, c }: { session: Session; c: FocusController }) {
  const t = useStrings(focusStrings)
  const L = useL()
  const locale = useLocale()
  const settings = useSettings()
  const lookup = useExerciseLookup()
  const plan = c.plan!
  const state = c.state!
  const view = mainView(plan, state, Date.now())
  const index = view.exerciseIndex
  const exercise = plan.exercises[index]
  const info = c.info[index]
  const [editing, setEditing] = useState<PlanSet | null>(null)
  const [noteOpen, setNoteOpen] = useState(false)
  const [swapOpen, setSwapOpen] = useState(false)
  const back = () => goBack(routes.focus)

  if (!exercise || !info) {
    return (
      <div className="flex flex-col">
        <PageHeader title={t.detailsTitle} back={back} backLabel={t.back} compact />
      </div>
    )
  }

  const name = L.text(exercise.name)
  const byId = new Map(c.sets.map((s) => [s.id, s]))
  const fields: AdjustField[] =
    exercise.logType === 'weight_reps' ? ['weight', 'reps'] : exercise.logType === 'bodyweight_reps' ? ['reps', 'weight'] : ['duration']
  const valuesOf = (s: PlanSet): FocusValues => {
    const row = byId.get(s.setId)
    return row ? { weightKg: row.weightKg, reps: row.reps, durationSec: row.durationSec ?? null } : s.target
  }
  // The set being prepared / performed edits what the tap will log; any other set its own row.
  const initialOf = (s: PlanSet): FocusValues => {
    const cur = state.cursor
    if (state.status[s.setId] === 'done') return valuesOf(s)
    if ((cur.phase === 'ready' || cur.phase === 'working') && cur.setId === s.setId)
      return { weightKg: cur.pendingWeight, reps: cur.pendingReps, durationSec: s.target.durationSec }
    return s.target
  }
  const setLabel = (s: PlanSet) => (s.kind === 'warmup' ? t.warmupShort(s.number) : t.setShort(s.number))
  const note = info.prefs?.note?.trim()
  const slotNote = info.se.notes?.trim()

  return (
    <div className="flex flex-col pb-[calc(var(--safe-bottom)+2rem)]" data-focus-details="">
      <PageHeader title={name} subtitle={t.detailsTitle} back={back} backLabel={t.back} />

      {/* The 3D movement first (3.0.1): the main screen's "Demo" button shows the same viewer in a sheet. */}
      {hasClip(info.ex.animation) && (
        <Section title={t.demo} gutter>
          <div data-focus-details-demo="">
            <TechniqueViewer exercise={info.ex} openMode="clay" />
          </div>
        </Section>
      )}

      {/* A custom exercise has no cues: no bare "Technique" heading over nothing. */}
      {hasCues(exercise.exerciseId) && (
        <Section title={t.technique} gutter={false}>
          <RichCues exerciseId={exercise.exerciseId} compact limit={5} />
        </Section>
      )}

      {/* The section names the card; the card's own heading would stack a second one under it. */}
      <Section title={t.setup} gutter={false}>
        <SetupCardView exerciseId={exercise.exerciseId} heading={false} />
      </Section>

      <Section title={t.sets} gutter={false}>
        <ListGroup>
          {exercise.sets.map((s) => {
            const st = state.status[s.setId]
            const done = st === 'done'
            const current = view.set?.setId === s.setId && state.cursor.phase !== 'done'
            const v = done ? valuesOf(s) : s.target
            return (
              <ListRow
                key={s.setId}
                label={setLabel(s)}
                description={done ? t.setStatusDone : st === 'skipped' ? t.setStatusSkipped : current ? t.setStatusNext : undefined}
                detail={<Load values={v} logType={exercise.logType} perHand={exercise.perHand} className={done ? 'text-ink' : 'text-ink-3'} />}
                onClick={() => setEditing(s)}
                chevron
              />
            )
          })}
        </ListGroup>
      </Section>

      <Section title={t.previous} gutter={false}>
        {info.recent.length ? (
          <ListGroup>
            {info.recent.map((r) => {
              const sets = r.sets.filter((s) => s.done).sort((a, b) => a.index - b.index)
              return (
                <ListRow
                  key={r.sessionId}
                  label={fmtDate(r.completedAt, locale, { day: 'numeric', month: 'short' })}
                  description={
                    <span className="flex flex-wrap gap-x-3 gap-y-0.5">
                      {sets.map((s) => (
                        <Load
                          key={s.id}
                          values={{ weightKg: s.weightKg, reps: s.reps, durationSec: s.durationSec ?? null }}
                          logType={exercise.logType}
                          perHand={exercise.perHand}
                          className={s.kind === 'warmup' ? 'text-ink-3' : undefined}
                        />
                      ))}
                    </span>
                  }
                />
              )
            })}
          </ListGroup>
        ) : (
          <p className="px-4 text-body text-ink-2">{t.noPrevious}</p>
        )}
      </Section>

      <Section
        title={t.notes}
        action={
          <Button variant="ghost" size="md" icon={<NotePencilIcon weight="bold" />} onClick={() => setNoteOpen(true)}>
            {t.editNote}
          </Button>
        }
      >
        <div className="flex flex-col gap-3">
          {note ? <p className="text-body whitespace-pre-line text-ink">{note}</p> : <p className="text-body text-ink-2">{t.noteEmpty}</p>}
          {slotNote && (
            <p className="text-body text-ink-2">
              <span className="font-semibold">{t.slotNote}: </span>
              {slotNote}
            </p>
          )}
        </div>
      </Section>

      <Section gutter>
        <Button variant="secondary" size="lg" block icon={<SwapIcon weight="bold" />} onClick={() => setSwapOpen(true)}>
          {t.swap}
        </Button>
        <p className="pt-2 text-caption text-ink-3">{t.swapHint}</p>
      </Section>

      <AdjustSheet
        open={editing != null}
        onOpenChange={(o) => !o && setEditing(null)}
        title={editing ? t.editSet(setLabel(editing)) : ''}
        description={name}
        logType={exercise.logType}
        perHand={exercise.perHand}
        stepKg={info.stepKg}
        initial={editing ? initialOf(editing) : { weightKg: null, reps: null, durationSec: null }}
        placeholder={editing?.target}
        fields={fields}
        saveLabel={t.saveSet}
        onSave={(v) => editing && Object.keys(v).length > 0 && c.editSet(editing.setId, v)}
      />
      <SetupSheet
        open={noteOpen}
        onOpenChange={setNoteOpen}
        exerciseId={exercise.exerciseId}
        name={name}
        prefs={info.prefs}
        defaultIncrementKg={info.prefs?.incrementKg ?? info.stepKg}
        units={settings.units}
      />
      <ExercisePickerSheet
        open={swapOpen}
        onOpenChange={setSwapOpen}
        title={t.replaceTitle(name)}
        excludeIds={[exercise.exerciseId]}
        suggestedIds={info.ex.alternatives}
        onPick={async (exerciseId) => {
          setSwapOpen(false)
          const se = await replaceSessionExercise(session.id, exercise.sessionExerciseId, lookup(exerciseId))
          if (se) back()
        }}
      />
    </div>
  )
}
