/**
 * /exercises/:id and the old tab URLs /exercises/:id/:tab (tab ∈ technique | progress | history | records).
 *
 * One scrolling page: the header (name, caption, English name), the summary card (last session,
 * best set and estimated 1RM, the setup line), then collapsible sections, all closed on every visit
 * (components/ExerciseSections). An old tab URL opens its one section and scrolls it into view, so
 * links from a session, the PR list and the trained-exercises list land on what they name.
 */
import { useMemo, useState } from 'react'
import { useLocation, useParams } from 'wouter'
import type { ExerciseDef } from '@/core/types'
import { routes, type ExerciseTab } from '@/app/routes'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { restoreCustomExercise } from '@/core/repo'
import { Button } from '@/ui/Button'
import { EmptyState } from '@/ui/EmptyState'
import { IconButton } from '@/ui/IconButton'
import { PencilSimpleIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { toast, toastError } from '@/ui/Toaster'
import { useExerciseSets } from '@/app/hooks'
import { traitsOf } from '@/core/stats'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { BidiText } from './components/BidiText'
import { CustomExerciseSheet } from './components/CustomExerciseSheet'
import { ExerciseSections, type ExerciseSectionId } from './components/ExerciseSections'
import { ExerciseSummaryCard } from './components/ExerciseSummaryCard'
import { useExerciseById } from './hooks'
import { exStrings } from './strings'
import { exerciseSnapshot } from './summary'
import { exerciseCaptionParts } from './text'

/** The old tab segments that name a section; 'technique' (and anything else) opens the page closed. */
const SECTION_OF: Partial<Record<ExerciseTab, ExerciseSectionId>> = { progress: 'progress', history: 'history', records: 'records' }
const sectionOf = (v: string | undefined) => (v ? SECTION_OF[v as ExerciseTab] : undefined)

export default function ExercisePage() {
  const params = useParams<{ id: string; tab?: string }>()
  const id = safeDecode(params.id ?? '')
  const initial = sectionOf(params.tab)
  const [, navigate] = useLocation()
  const t = useStrings(exStrings)
  const exercise = useExerciseById(id)

  if (exercise === undefined) {
    return (
      <>
        <PageHeader title={<Skeleton className="h-8 w-56" />} compactTitle="" back={routes.exercises} />
        <SkeletonGroup className="flex flex-col gap-4 px-4">
          <Skeleton className="h-28 w-full rounded-lg" />
          <SkeletonText lines={6} />
        </SkeletonGroup>
      </>
    )
  }

  if (exercise === null) {
    return (
      <>
        <PageHeader title={t.notFoundTitle} back={routes.exercises} compact />
        <EmptyState
          fill
          title={t.notFoundTitle}
          description={t.notFoundBody}
          action={{ label: t.backToLibrary, onClick: () => navigate(routes.exercises, { replace: true }) }}
        />
      </>
    )
  }

  // Keyed: another exercise (an alternative's link) or another old tab URL starts closed again.
  return <ExerciseView key={`${exercise.id}:${initial ?? ''}`} exercise={exercise} initial={initial} />
}

function ExerciseView({ exercise, initial }: { exercise: ExerciseDef; initial?: ExerciseSectionId }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const L = useL()
  const locale = useLocale()
  const [, navigate] = useLocation()
  const [editOpen, setEditOpen] = useState(false)
  const sets = useExerciseSets(exercise.id)
  const timed = exercise.logType === 'duration'
  const snapshot = useMemo(() => (sets ? exerciseSnapshot(sets, traitsOf(exercise), timed) : undefined), [sets, exercise, timed])

  const name = L.text(exercise.name)
  // "Chest · Barbell" (muscles · equipment) in both languages, as in the library and the picker.
  // In Hebrew the English name follows as a quieter line: it is what most gyms and videos call it.
  // English and French show no second name: French gyms use the French name (D75).
  const otherName = locale === 'he' ? exercise.name.en : ''
  // Wraps between items, never leaving a "·" at a line's start or end (200 % text).
  const caption = <MetaLine>{exerciseCaptionParts(exercise, c)}</MetaLine>
  const subtitle =
    otherName && otherName !== name ? (
      <>
        {caption}
        {/* The block line keeps the page direction (start-aligned); only the name inside is LTR. */}
        <span className="block text-caption text-ink-3">
          <bdi dir="ltr" lang="en">
            {otherName}
          </bdi>
        </span>
      </>
    ) : (
      caption
    )

  return (
    <>
      <PageHeader
        title={<BidiText text={name} />}
        subtitle={subtitle}
        back={routes.exercises}
        actions={
          exercise.custom ? (
            <IconButton label={t.editExercise} icon={<PencilSimpleIcon />} onClick={() => setEditOpen(true)} />
          ) : undefined
        }
      />

      {exercise.archived && <ArchivedNote exercise={exercise} />}

      <ExerciseSummaryCard exercise={exercise} snapshot={snapshot} className="mx-4" />
      <ExerciseSections exercise={exercise} snapshot={snapshot} initial={initial} className="mt-6" />

      {exercise.custom && (
        <CustomExerciseSheet
          open={editOpen}
          onOpenChange={setEditOpen}
          exercise={exercise}
          onDeleted={() => navigate(routes.exercises, { replace: true })}
        />
      )}
    </>
  )
}

/** A deleted (archived) custom exercise still opens from history; it can be restored here. */
function ArchivedNote({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  const L = useL()
  const [busy, setBusy] = useState(false)
  const restore = async () => {
    setBusy(true)
    try {
      await restoreCustomExercise(exercise.id)
      toast(t.restored(L.text(exercise.name)))
    } catch {
      toastError(t.saveFailed)
    } finally {
      setBusy(false)
    }
  }
  return (
    <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1 px-4 pb-3">
      <p className="min-w-0 flex-1 basis-56 text-caption text-ink-2">{t.archivedNote}</p>
      <Button variant="secondary" loading={busy} onClick={() => void restore()} className="h-auto! min-h-11 whitespace-normal! py-2">
        {t.restoreExercise}
      </Button>
    </div>
  )
}

function safeDecode(s: string) {
  try {
    return decodeURIComponent(s)
  } catch {
    return s
  }
}
