/**
 * /exercises/:id and /exercises/:id/:tab (tab ∈ technique | progress | history | records).
 *
 * Header with the localized name, a sticky segmented control synced to the
 * route's tab segment (replace navigation, so Android back leaves the page),
 * then the tab body: Technique (ours) or the progress module's panels.
 */
import { useState, type ReactNode } from 'react'
import { useLocation, useParams } from 'wouter'
import type { ExerciseDef } from '@/core/types'
import { routes, type ExerciseTab } from '@/app/routes'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { restoreCustomExercise } from '@/core/repo'
import { Button } from '@/ui/Button'
import { EmptyState } from '@/ui/EmptyState'
import { IconButton } from '@/ui/IconButton'
import { BookOpenTextIcon, ChartLineUpIcon, ClockCounterClockwiseIcon, PencilSimpleIcon, TrophyIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { Skeleton, SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { toast, toastError } from '@/ui/Toaster'
import { ExerciseHistory } from '@/features/progress/components/ExerciseHistory'
import { ExerciseProgress } from '@/features/progress/components/ExerciseProgress'
import { ExerciseRecords } from '@/features/progress/components/ExerciseRecords'
import { AdaptiveSegmentedControl } from './components/AdaptiveSegmentedControl'
import { BidiText } from './components/BidiText'
import { CustomExerciseSheet } from './components/CustomExerciseSheet'
import { ExerciseTechnique } from './components/ExerciseTechnique'
import { StickyBar } from './components/StickyBar'
import { useExerciseById } from './hooks'
import { exStrings } from './strings'
import { exerciseCaptionParts } from './text'
import { MetaLine } from '@/features/progress/components/MetaLine'

const TABS: ExerciseTab[] = ['technique', 'progress', 'history', 'records']
/** Shown alone (named by the tab label) when the labels do not fit, e.g. at 200 % text. */
const TAB_ICONS: Record<ExerciseTab, ReactNode> = {
  technique: <BookOpenTextIcon />,
  progress: <ChartLineUpIcon />,
  history: <ClockCounterClockwiseIcon />,
  records: <TrophyIcon />,
}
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
  const [largeTabs, setLargeTabs] = useState(false)

  const name = L.text(exercise.name)
  // "Chest · Barbell" (muscles · equipment) in both languages, as in the library and the picker.
  // In Hebrew the English name follows as a quieter line: it is what most gyms and videos call it.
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

      {exercise.archived && <ArchivedNote exercise={exercise} />}

      {/* At large text the tabs turn into icons and stop pinning under the header:
          a pinned bar would take a big share of a small screen (360 × 780 at 200 %). */}
      <StickyBar sticky={!largeTabs}>
        <AdaptiveSegmentedControl<ExerciseTab>
          onModeChange={(m) => setLargeTabs(m !== 'labels')}
          label={t.tabsLabel}
          value={tab}
          onValueChange={go}
          options={TABS.map((v) => ({ value: v, label: t.tabs[v], icon: TAB_ICONS[v] }))}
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
