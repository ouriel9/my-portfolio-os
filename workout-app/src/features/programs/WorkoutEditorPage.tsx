/**
 * /programs/:pid/:wid — the exercises of one workout in order. Tap a row for
 * the slot editor (sets, reps, rest, target, notes, superset); drag the handle
 * (or arrow keys) to reorder; swipe a row toward the start edge to remove it
 * (undo toast), or remove it from the slot editor. "Add exercise" opens the
 * library picker; new slots take the library defaults.
 */
import { useRef, useState } from 'react'
import { useParams } from 'wouter'
import type { Program, ProgramExercise, ProgramWorkout } from '@/core/types'
import { useProgram } from '@/app/hooks'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useExerciseLookup } from '@/data/library'
import { BidiText } from '@/features/exercises/components/BidiText'
import { ExercisePickerSheet } from '@/features/exercises/components/ExercisePickerSheet'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import {
  Button,
  DayTag,
  Duration,
  EmptyState,
  IconButton,
  Num,
  PageHeader,
  Skeleton,
  SkeletonGroup,
  SkeletonRow,
  toastUndo,
  useStickyActionInset,
  Weight,
} from '@/ui'
import { LinkIcon, PencilSimpleIcon, PlusIcon } from '@/ui/icons'
import { isolateNumberRuns } from './bidi'
import { updateProgram } from './data'
import { Interp } from './components/Interp'
import { ListGroupShell, rowDivider, WorkoutCounts } from './components/ListShell'
import { WorkoutNameSheet } from './components/NameSheets'
import { SlotSheet } from './components/SlotSheet'
import { SortableList } from './components/SortableList'
import { SwipeToRemove } from './components/SwipeToRemove'
import { insertSlot, newSlot, plateLabel, removeSlot, reorderSlots, updateWorkout } from './model'
import { programStrings } from './strings'

export default function WorkoutEditorPage() {
  const t = useStrings(programStrings)
  const { pid, wid } = useParams<{ pid: string; wid: string }>()
  const program = useProgram(pid)

  if (program === undefined) {
    return (
      <>
        <PageHeader title={<Skeleton className="h-8 w-40" />} compactTitle="" back={routes.program(pid)} />
        <SkeletonGroup className="border-y border-line">
          <SkeletonRow leading={false} />
          <SkeletonRow leading={false} />
          <SkeletonRow leading={false} />
        </SkeletonGroup>
      </>
    )
  }
  // An archived (deleted, undo pending) program reads as not found.
  const index = program && !program.archived ? program.workouts.findIndex((w) => w.id === wid) : -1
  if (!program || program.archived || index < 0) {
    const fallback = program && !program.archived ? routes.program(program.id) : routes.programs
    return (
      <>
        <PageHeader title={program && !program.archived ? t.workoutNotFound : t.notFound} back={fallback} compact />
        <EmptyState
          fill
          title={program && !program.archived ? t.workoutNotFound : t.notFound}
          description={t.notFoundBody}
          action={{ label: t.backToPrograms, onClick: () => goBack(fallback), variant: 'secondary' }}
        />
      </>
    )
  }
  return <WorkoutEditor program={program} workout={program.workouts[index]} index={index} />
}

function WorkoutEditor({ program, workout, index }: { program: Program; workout: ProgramWorkout; index: number }) {
  const t = useStrings(programStrings)
  const c = useStrings(common)
  const lookup = useExerciseLookup()
  const { text } = useL()
  const [pickerOpen, setPickerOpen] = useState(false)
  const [nameOpen, setNameOpen] = useState(false)
  const [slotId, setSlotId] = useState<string | null>(null)
  const [slotOpen, setSlotOpen] = useState(false)
  // "Add exercise" sits in the page flow; near the bottom edge it publishes an inset so the
  // Undo toast of a removal (often followed by adding a replacement) lands above it, not on it.
  const emptyAddRef = useRef<HTMLDivElement>(null)
  const addRef = useRef<HTMLDivElement>(null)
  const empty = workout.exercises.length === 0
  useStickyActionInset(emptyAddRef, empty)
  useStickyActionInset(addRef, !empty)

  const heading = t.workout(workout.name)
  const nameOf = (s: ProgramExercise) => text(lookup(s.exerciseId).name)
  const edit = (fn: (w: ProgramWorkout) => ProgramWorkout) =>
    updateProgram(program.id, (p) => updateWorkout(p, workout.id, fn))

  const add = (exerciseId: string) => {
    void edit((w) => insertSlot(w, newSlot(lookup(exerciseId))))
  }

  const remove = async (slot: ProgramExercise) => {
    if (slotId === slot.id) setSlotOpen(false)
    const box: { before?: ProgramExercise[]; after?: string; at: number } = { at: 0 }
    const saved = await edit((w) => {
      box.before = w.exercises
      box.at = w.exercises.findIndex((e) => e.id === slot.id)
      const next = removeSlot(w, slot.id)
      box.after = JSON.stringify(next.exercises)
      return next
    })
    if (!saved || !box.before) return
    toastUndo(t.removed(isolateNumberRuns(nameOf(slot))), () => {
      void edit((w) =>
        // Nothing else changed since: restore exactly (keeps a superset partner linked).
        JSON.stringify(w.exercises) === box.after ? { ...w, exercises: box.before! } : insertSlot(w, slot, box.at),
      )
    })
  }

  // Superset numbering in order of appearance ("Superset 1", "Superset 2").
  const groupNo = new Map<string, number>()
  for (const s of workout.exercises) if (s.supersetGroup && !groupNo.has(s.supersetGroup)) groupNo.set(s.supersetGroup, groupNo.size + 1)

  return (
    <>
      <PageHeader
        title={heading}
        leading={<DayTag index={index} label={plateLabel(workout.name, index)} size="lg" />}
        subtitle={workout.focus || undefined}
        back={routes.program(program.id)}
        actions={<IconButton label={t.editWorkout} icon={<PencilSimpleIcon />} onClick={() => setNameOpen(true)} />}
      />

      {empty ? (
        <>
          <EmptyState fill title={t.workoutEmptyTitle} description={t.workoutEmptyBody} />
          {/* The one primary action sits in the thumb zone, under the centred message. */}
          <div ref={emptyAddRef} className="mt-auto px-4 pb-4 pt-6">
            <Button size="lg" block icon={<PlusIcon weight="bold" />} onClick={() => setPickerOpen(true)}>
              {t.addExercise}
            </Button>
          </div>
        </>
      ) : (
        <>
          <ListGroupShell title={<WorkoutCounts workout={workout} />} footer={t.editorFooter}>
            <SortableList
              items={workout.exercises}
              itemName={nameOf}
              onCommit={(ids) => edit((w) => reorderSlots(w, ids))}
              className="flex flex-col border-y border-line"
              itemClassName={rowDivider}
              renderItem={(slot, { handle }) => {
                const ex = lookup(slot.exerciseId)
                return (
                  <div className="flex items-stretch">
                    <div className="flex items-center ps-1">{handle}</div>
                    <SwipeToRemove className="flex-1" label={t.swipeRemove} onRemove={() => void remove(slot)}>
                      <button
                        type="button"
                        aria-label={t.editExercise(text(ex.name))}
                        onClick={() => {
                          setSlotId(slot.id)
                          setSlotOpen(true)
                        }}
                        className="flex min-h-14 w-full select-none flex-wrap items-center gap-x-3 gap-y-1 py-2 ps-1 pe-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
                      >
                        {/* The full name (it is what tells similar exercises apart) keeps at least 10rem: at large text the
                            target weight wraps under it instead of squeezing it. */}
                        <span className="flex min-w-[min(10rem,100%)] flex-1 basis-0 flex-col">
                          <span className="text-pretty text-body text-ink [overflow-wrap:anywhere]">
                            <BidiText text={text(ex.name)} />
                          </span>
                          <span className="flex min-w-0 flex-wrap items-center gap-x-2 text-caption text-ink-2">
                            <SlotMeta slot={slot} duration={ex.logType === 'duration'} />
                            {slot.supersetGroup && (
                              <span className="inline-flex items-center gap-1 text-ink">
                                <LinkIcon size={14} weight="bold" aria-hidden />
                                {t.superset} <Num value={groupNo.get(slot.supersetGroup) ?? 1} />
                              </span>
                            )}
                          </span>
                        </span>
                        {slot.targetKg != null && (
                          <span className="ms-auto flex shrink-0 flex-col items-end text-end">
                            <Weight kg={slot.targetKg} className="text-label text-ink-2" />
                            {ex.perHand && <span className="text-caption text-ink-3">{c.perHand}</span>}
                          </span>
                        )}
                      </button>
                    </SwipeToRemove>
                  </div>
                )
              }}
            />
          </ListGroupShell>
          <div ref={addRef} className="mt-6 px-4">
            <Button variant="secondary" block icon={<PlusIcon weight="bold" />} onClick={() => setPickerOpen(true)}>
              {t.addExercise}
            </Button>
          </div>
        </>
      )}

      <ExercisePickerSheet
        open={pickerOpen}
        onOpenChange={setPickerOpen}
        title={t.addExercise}
        excludeIds={workout.exercises.map((e) => e.exerciseId)}
        onPick={(id) => {
          setPickerOpen(false)
          add(id)
        }}
      />
      <SlotSheet
        programId={program.id}
        workout={workout}
        slotId={slotId}
        open={slotOpen}
        onOpenChange={setSlotOpen}
        lookup={lookup}
        onRemove={(s) => void remove(s)}
      />
      <WorkoutNameSheet programId={program.id} workout={workout} open={nameOpen} onOpenChange={setNameOpen} />
    </>
  )
}

/** "4 × 6–10 · 2:00 rest" (seconds range for timed exercises). */
function SlotMeta({ slot, duration }: { slot: ProgramExercise; duration?: boolean }) {
  const t = useStrings(programStrings)
  const c = useStrings(common)
  const reps = slot.repMin === slot.repMax ? `${slot.repMin}` : `${slot.repMin}–${slot.repMax}`
  return (
    <span>
      <Interp
        text={slot.restSec > 0 ? t.slotMeta : t.slotMetaNoRest}
        values={{
          scheme: <Num value={`${slot.sets} × ${reps}`} unit={duration ? c.sec : undefined} />,
          rest: <Duration seconds={slot.restSec} />,
        }}
      />
    </span>
  )
}
