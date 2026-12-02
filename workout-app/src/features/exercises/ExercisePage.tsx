/**
 * /exercises/:id and /exercises/:id/:tab (tab ∈ technique | progress | history | records).
 *
 * Header with the localized name, a sticky segmented control synced to the
 * route's tab segment (replace navigation, so Android back leaves the page),
 * then the tab body: Technique (ours) or the progress module's panels.
 */
import { useState } from 'react'
import { useLocation, useParams } from 'wouter'
import type { ExerciseDef } from '@/core/types'
import { routes, type ExerciseTab } from '@/app/routes'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { EmptyState } from '@/ui/EmptyState'
import { IconButton } from '@/ui/IconButton'
import { PencilSimpleIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Skeleton, SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { ExerciseHistory } from '@/features/progress/components/ExerciseHistory'
import { ExerciseProgress } from '@/features/progress/components/ExerciseProgress'
import { ExerciseRecords } from '@/features/progress/components/ExerciseRecords'
import { BidiText } from './components/BidiText'
import { CustomExerciseSheet } from './components/CustomExerciseSheet'
import { ExerciseTechnique } from './components/ExerciseTechnique'
import { StickyBar } from './components/StickyBar'
import { useExerciseById } from './hooks'
import { exStrings } from './strings'
import { exerciseCaption } from './text'

const TABS: ExerciseTab[] = ['technique', 'progress', 'history', 'records']
const isTab = (v: string | undefined): v is ExerciseTab => !!v && (TABS as string[]).includes(v)

export default function ExercisePage() {
  const params = useParams<{ id: string; tab?: string }>()
  const id = safeDecode(params.id ?? '')
  const tab: ExerciseTab = isTab(params.tab) ? params.tab : 'technique'
  const [, navigate] = useLocation()
  const t = useStrings(exStrings)
  const exercise = useExerciseById(id)

  if (exercise === undefined) {
    return (
      <>
        <PageHeader title={<Skeleton className="h-8 w-56" />} compactTitle="" back={routes.exercises} />
        <SkeletonGroup className="flex flex-col gap-4 px-4">
          <Skeleton className="h-11 w-full rounded-lg" />
          <Skeleton className="aspect-[4/3] w-full rounded-lg" />
          <SkeletonText lines={4} />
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

  return <ExerciseView exercise={exercise} tab={tab} />
}

function ExerciseView({ exercise, tab }: { exercise: ExerciseDef; tab: ExerciseTab }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const L = useL()
  const locale = useLocale()
  const [, navigate] = useLocation()
  const [editOpen, setEditOpen] = useState(false)

  const name = L.text(exercise.name)
  const otherName = locale === 'he' ? exercise.name.en : ''
  const subtitle =
    otherName && otherName !== name ? (
      <bdi dir="ltr" lang="en">
        {otherName}
      </bdi>
    ) : (
      exerciseCaption(exercise, c)
    )

  const go = (next: ExerciseTab) =>
    navigate(routes.exercise(exercise.id, next === 'technique' ? undefined : next), { replace: true })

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

      <StickyBar>
        <SegmentedControl<ExerciseTab>
          label={t.tabsLabel}
          value={tab}
          onValueChange={go}
          options={TABS.map((v) => ({ value: v, label: t.tabs[v] }))}
        />
      </StickyBar>

      <div className="flex flex-col pt-3">
        {tab === 'technique' && <ExerciseTechnique exerciseId={exercise.id} />}
        {tab === 'progress' && <ExerciseProgress exerciseId={exercise.id} />}
        {tab === 'history' && <ExerciseHistory exerciseId={exercise.id} />}
        {tab === 'records' && <ExerciseRecords exerciseId={exercise.id} />}
      </div>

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

function safeDecode(s: string) {
  try {
    return decodeURIComponent(s)
  } catch {
    return s
  }
}
