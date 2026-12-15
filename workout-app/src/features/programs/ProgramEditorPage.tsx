/**
 * /programs/:pid — program name, its workouts in rotation order (drag the handle
 * or use arrow keys to reorder), add / rename / duplicate / delete workouts,
 * and the program-level actions (rename, set active, duplicate, delete).
 * 3.2 (requests §0): the active program's days live in the weekly plan (one row into it), with a
 * row to all the programs; another program keeps its own schedule section here.
 */
import { useState } from 'react'
import { Link, useLocation, useParams } from 'wouter'
import type { Program, ProgramWorkout } from '@/core/types'
import { useProgram } from '@/app/hooks'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import {
  Button,
  ConfirmDialog,
  DayTag,
  EmptyState,
  IconButton,
  ListGroup,
  ListRow,
  Num,
  PageHeader,
  Sheet,
  Skeleton,
  SkeletonGroup,
  SkeletonRow,
  toast,
  toastUndo,
} from '@/ui'
import { CalendarBlankIcon, CheckCircleIcon, CopyIcon, DotsThreeIcon, NoteIcon, PencilSimpleIcon, PlusIcon, TrashIcon } from '@/ui/icons'
import { archiveProgram, duplicateProgramKeepingDays, restoreProgram, setActiveProgram, updateProgram } from './data'
import { ListGroupShell, rowDivider, WorkoutCounts } from './components/ListShell'
import { metaParts } from '@/features/exercises/text'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { ProgramNameSheet, WorkoutNameSheet } from './components/NameSheets'
import { SortableList } from './components/SortableList'
import { addWorkout, duplicateWorkout, plateLabel, removeWorkout, reorderWorkouts, splitLabel } from './model'
import { programStrings } from './strings'
import { ScheduleSection } from '@/features/schedule/components/ScheduleSection'
import { usePlanSummary } from '@/features/schedule/components/PlanSummary'
import { planStrings } from '@/features/schedule/planStrings'
import { resolveDays, scheduleOf } from '@/features/schedule/schedule'
import { scheduleStrings } from '@/features/schedule/strings'

export default function ProgramEditorPage() {
  const t = useStrings(programStrings)
  const { pid } = useParams<{ pid: string }>()
  const program = useProgram(pid)

  if (program === undefined) {
    return (
      <>
        <PageHeader title={<Skeleton className="h-8 w-48" />} compactTitle="" back={routes.programs} />
        <SkeletonGroup className="border-y border-line">
          <SkeletonRow />
          <SkeletonRow />
        </SkeletonGroup>
      </>
    )
  }
  if (program === null || program.archived) {
    return (
      <>
        <PageHeader title={t.notFound} back={routes.programs} compact />
        <EmptyState
          fill
          title={t.notFound}
          description={t.notFoundBody}
          action={{ label: t.backToPrograms, onClick: () => goBack(routes.programs), variant: 'secondary' }}
        />
      </>
    )
  }
  return <Editor program={program} />
}

function Editor({ program }: { program: Program }) {
  const t = useStrings(programStrings)
  const st = useStrings(scheduleStrings)
  const fixedDays = scheduleOf(program).mode === 'weekdays'
  /** Fixed days planned for this workout: deleting it turns them into rest days (flagged in the schedule). */
  const scheduled = (wid: string) => fixedDays && resolveDays(program).some((d) => d.workoutId === wid)
  const [, navigate] = useLocation()
  const { activeProgramId } = useSettings()
  const active = program.id === activeProgramId
  const pt = useStrings(planStrings)
  const planLine = usePlanSummary(active ? program : null)

  const [renameOpen, setRenameOpen] = useState(false)
  const [menuOpen, setMenuOpen] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)

  const [workoutMenu, setWorkoutMenu] = useState<{ workout: ProgramWorkout; index: number } | null>(null)
  const [workoutMenuOpen, setWorkoutMenuOpen] = useState(false)
  const [workoutEditOpen, setWorkoutEditOpen] = useState(false)
  const [workoutDeleteOpen, setWorkoutDeleteOpen] = useState(false)

  const heading = (w: ProgramWorkout) => t.workout(w.name)

  const onAddWorkout = async () => {
    const box: { workout?: ProgramWorkout } = {}
    const saved = await updateProgram(program.id, (p) => {
      const r = addWorkout(p)
      box.workout = r.workout
      return r.program
    })
    if (saved && box.workout) navigate(routes.programWorkout(program.id, box.workout.id))
  }

  return (
    <>
      <PageHeader
        title={program.name}
        back={routes.programs}
        subtitle={
          // Wraps between items; a line never starts or ends with "·" (MetaLine).
          <MetaLine>
            {[
              active && (
                <span key="active" className="inline-flex items-center gap-1.5">
                  <CheckCircleIcon size={18} weight="fill" className="shrink-0 text-ink" aria-hidden />
                  <span className="font-semibold text-ink">{t.activeProgram}</span>
                </span>
              ),
              <Num key="split" value={splitLabel(program.workouts)} />,
            ].filter(Boolean)}
          </MetaLine>
        }
        actions={
          <>
            <IconButton label={t.rename} icon={<PencilSimpleIcon />} onClick={() => setRenameOpen(true)} />
            <IconButton label={t.programActions(program.name)} icon={<DotsThreeIcon weight="bold" />} onClick={() => setMenuOpen(true)} />
          </>
        }
      />

      <ListGroupShell title={t.workouts} footer={fixedDays ? t.orderFooter : t.rotationFooter}>
        <SortableList
          items={program.workouts}
          itemName={heading}
          onCommit={(ids) => updateProgram(program.id, (p) => reorderWorkouts(p, ids))}
          className="flex flex-col border-y border-line"
          itemClassName={rowDivider}
          renderItem={(w, { handle, index }) => (
            <div className="flex items-center gap-1 ps-1 pe-2">
              {handle}
              {/* Name on the first line, "8 exercises · focus" under it. The text column keeps at
                  least 6rem: at large text sizes it wraps below the plate instead of collapsing. */}
              <Link
                href={routes.programWorkout(program.id, w.id)}
                className="flex min-h-14 min-w-0 flex-1 select-none flex-wrap items-center gap-x-3 gap-y-1 rounded-md py-2 pe-1 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
              >
                <DayTag index={index} label={plateLabel(w.name, index)} />
                <span className="flex min-w-[min(6rem,100%)] flex-1 basis-0 flex-col">
                  <span className="line-clamp-2 text-body font-medium text-ink [overflow-wrap:anywhere]">{heading(w)}</span>
                  <MetaLine className="text-caption text-ink-2 [overflow-wrap:anywhere]">
                    {[<WorkoutCounts key="n" workout={w} compact />, ...metaParts(w.focus)]}
                  </MetaLine>
                </span>
              </Link>
              <IconButton
                label={t.workoutActions(heading(w))}
                icon={<DotsThreeIcon weight="bold" />}
                onClick={() => {
                  setWorkoutMenu({ workout: w, index })
                  setWorkoutMenuOpen(true)
                }}
              />
            </div>
          )}
        />
      </ListGroupShell>

      <div className="mt-6 flex flex-col gap-3 px-4">
        <Button variant="secondary" block icon={<PlusIcon weight="bold" />} onClick={() => void onAddWorkout()}>
          {t.addWorkout}
        </Button>
      </div>

      {active ? (
        <ListGroup className="mt-8">
          <ListRow icon={<CalendarBlankIcon />} label={pt.weekPlan} description={planLine} href={routes.schedule} />
          <ListRow icon={<NoteIcon />} label={pt.allPrograms} href={routes.programs} />
        </ListGroup>
      ) : (
        <ScheduleSection program={program} className="mt-8" />
      )}

      {!active && (
        <div className="mt-auto px-4 pt-8">
          <Button size="lg" block onClick={() => void setActiveProgram(program.id)}>
            {t.setActiveProgram}
          </Button>
        </div>
      )}

      <ProgramNameSheet program={program} open={renameOpen} onOpenChange={setRenameOpen} />

      <Sheet open={menuOpen} onOpenChange={setMenuOpen} title={program.name}>
        <ListGroup insetDividers={false}>
          {!active && (
            <ListRow
              icon={<CheckCircleIcon />}
              label={t.setActiveProgram}
              onClick={() => {
                setMenuOpen(false)
                void setActiveProgram(program.id)
              }}
            />
          )}
          <ListRow
            icon={<CopyIcon />}
            label={t.duplicate}
            onClick={async () => {
              setMenuOpen(false)
              const copy = await duplicateProgramKeepingDays(program.id, t.copySuffix)
              if (copy) {
                toast(t.duplicated)
                navigate(routes.program(copy.id), { replace: true })
              }
            }}
          />
          <ListRow
            icon={<TrashIcon />}
            label={t.delete}
            destructive
            onClick={() => {
              setMenuOpen(false)
              setConfirmOpen(true)
            }}
          />
        </ListGroup>
      </Sheet>

      <ConfirmDialog
        open={confirmOpen}
        onOpenChange={setConfirmOpen}
        title={t.deleteTitle(program.name)}
        description={t.deleteBody}
        confirmLabel={t.delete}
        onConfirm={async () => {
          const done = await archiveProgram(program.id)
          goBack(routes.programs)
          if (done) toastUndo(t.deleted(program.name), () => void restoreProgram(program.id, done.wasActive, done.activeRecord))
        }}
      />

      {workoutMenu && (
        <>
          <Sheet open={workoutMenuOpen} onOpenChange={setWorkoutMenuOpen} title={heading(workoutMenu.workout)}>
            <ListGroup insetDividers={false}>
              <ListRow
                icon={<PencilSimpleIcon />}
                label={t.editWorkout}
                onClick={() => {
                  setWorkoutMenuOpen(false)
                  setWorkoutEditOpen(true)
                }}
              />
              <ListRow
                icon={<CopyIcon />}
                label={t.duplicateWorkout(heading(workoutMenu.workout))}
                onClick={() => {
                  setWorkoutMenuOpen(false)
                  void updateProgram(program.id, (p) => duplicateWorkout(p, workoutMenu.workout.id).program)
                }}
              />
              <ListRow
                icon={<TrashIcon />}
                label={t.deleteWorkout(heading(workoutMenu.workout))}
                description={program.workouts.length <= 1 ? t.lastWorkoutReason : undefined}
                destructive
                disabled={program.workouts.length <= 1}
                onClick={() => {
                  setWorkoutMenuOpen(false)
                  setWorkoutDeleteOpen(true)
                }}
              />
            </ListGroup>
          </Sheet>
          <WorkoutNameSheet
            programId={program.id}
            workout={program.workouts.find((w) => w.id === workoutMenu.workout.id) ?? workoutMenu.workout}
            open={workoutEditOpen}
            onOpenChange={setWorkoutEditOpen}
          />
          <ConfirmDialog
            open={workoutDeleteOpen}
            onOpenChange={setWorkoutDeleteOpen}
            title={t.deleteWorkoutTitle(heading(workoutMenu.workout))}
            description={scheduled(workoutMenu.workout.id) ? `${t.deleteBody} ${st.deleteWorkoutNote}` : t.deleteBody}
            confirmLabel={t.deleteWorkout(heading(workoutMenu.workout))}
            onConfirm={() => void updateProgram(program.id, (p) => removeWorkout(p, workoutMenu.workout.id))}
          />
        </>
      )}
    </>
  )
}
