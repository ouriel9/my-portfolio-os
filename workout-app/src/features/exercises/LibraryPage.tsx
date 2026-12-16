/**
 * /exercises — the Library tab (3.2, requests §0: "what do I have?"). On top, while browsing, the
 * lifter's own things: the program, the weekly plan, stretching and the tools (`LibraryHome`);
 * then the exercise library.
 *
 * Sticky search (he/en names + aliases, ranked) with filters in a sheet.
 * Browsing order: the active program's exercises by workout, then everything
 * else by muscle group. Each row shows the best set of the last session.
 * Search text and filters survive a round trip to an exercise page.
 */
import { useMemo, useState } from 'react'
import { useLocation } from 'wouter'
import type { ExerciseDef, MuscleGroup } from '@/core/types'
import { useActiveProgram } from '@/app/hooks'
import { routes } from '@/app/routes'
import { STRETCH_LIBRARY, useSelectableExercises } from '@/data/library'
import { slotDose, newSlot } from '@/features/stretching/lib/model'
import { DoseText, Thumb } from '@/features/stretching/components/shared'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { DayTag } from '@/ui/DayTag'
import { EmptyState } from '@/ui/EmptyState'
import { IconButton } from '@/ui/IconButton'
import { MagnifyingGlassIcon, PlusIcon } from '@/ui/icons'
import { ListGroup } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { PersonSimpleTaiChiIcon } from '@/ui/icons'
import { SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { CustomExerciseSheet } from './components/CustomExerciseSheet'
import { LibraryHome } from './components/LibraryHome'
import { ExerciseRow } from './components/ExerciseRow'
import { FilterSheet } from './components/FilterSheet'
import { SearchBar } from './components/SearchBar'
import { StickyBar } from './components/StickyBar'
import { useLastBests } from './hooks'
import { groupByMuscle, NO_FILTERS, useExerciseListModel, type Filters } from './model'
import { availableStretchGroups, groupStretchByKind, stretchResults } from './StretchModel'
import { exStrings } from './strings'
import { Chip, ChipGroup } from './components/Chip'

/** Kept across navigations (back from an exercise page restores the search). */
const memory: { query: string; filters: Filters; stretch: boolean; stretchGroups: MuscleGroup[] } = {
  query: '',
  filters: NO_FILTERS,
  stretch: false,
  stretchGroups: [],
}

const STRETCH_GROUPS = availableStretchGroups(STRETCH_LIBRARY)

export default function LibraryPage() {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const [, navigate] = useLocation()
  const all = useSelectableExercises()
  const program = useActiveProgram()
  const [query, setQueryState] = useState(memory.query)
  const [filters, setFiltersState] = useState<Filters>(memory.filters)
  const [stretchOn, setStretchOnState] = useState(memory.stretch)
  const [stretchGroups, setStretchGroupsState] = useState<MuscleGroup[]>(memory.stretchGroups)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [createOpen, setCreateOpen] = useState(false)

  const setQuery = (q: string) => {
    memory.query = q
    setQueryState(q)
  }
  const setFilters = (f: Filters) => {
    memory.filters = f
    setFiltersState(f)
  }

  const setStretchOn = (on: boolean) => {
    memory.stretch = on
    setStretchOnState(on)
  }
  const setStretchGroups = (groups: MuscleGroup[]) => {
    memory.stretchGroups = groups
    setStretchGroupsState(groups)
  }
  // The Stretching chip swaps the list for the stretch items; the strength filters stay as they were.
  const stretchList = useMemo(() => stretchResults(STRETCH_LIBRARY, locale, query, stretchGroups), [locale, query, stretchGroups])
  const barFilters: Filters = stretchOn ? { groups: stretchGroups, equipment: [] } : filters
  const setBarFilters = (f: Filters) => (stretchOn ? setStretchGroups(f.groups) : setFilters(f))

  const model = useExerciseListModel({ all, locale, query, filters, program })
  const bests = useLastBests(all)
  const byId = useMemo(() => new Map(all.map((e) => [e.id, e])), [all])
  const equipmentAvailable = useMemo(() => [...new Set(all.map((e) => e.equipment))], [all])
  const browsing = !model.searching

  // Browsing sections (filters narrow them; a query switches to one ranked list).
  const sections = useMemo(() => {
    if (!browsing) return null
    const visible = new Set(model.results.map((e) => e.id))
    const workouts = (program?.workouts ?? [])
      .map((w, i) => ({
        key: w.id,
        index: i,
        name: w.name,
        focus: w.focus,
        items: model.programEntries
          .filter((p) => p.workoutIndex === i && visible.has(p.exerciseId))
          .map((p) => byId.get(p.exerciseId))
          .filter((e): e is ExerciseDef => !!e),
      }))
      .filter((w) => w.items.length)
    const others = model.results.filter((e) => !model.programIds.has(e.id))
    return { workouts, groups: groupByMuscle(others) }
  }, [browsing, model, program, byId])

  const row = (e: ExerciseDef) => <ExerciseRow key={e.id} exercise={e} best={bests?.[e.id]} href={routes.exercise(e.id)} chevron />

  return (
    <>
      <PageHeader
        title={c.nav.exercises}
        actions={stretchOn ? undefined : <IconButton label={t.createExercise} icon={<PlusIcon />} onClick={() => setCreateOpen(true)} />}
      />

      <StickyBar>
        <SearchBar
          query={query}
          onQueryChange={setQuery}
          filters={barFilters}
          onFiltersChange={setBarFilters}
          onOpenFilters={() => setFiltersOpen(true)}
        />
      </StickyBar>

      <div className="px-4 pb-1 pt-1">
        <ChipGroup label={t.stretchChipHint}>
          <Chip
            selected={stretchOn}
            onToggle={() => setStretchOn(!stretchOn)}
            leading={<PersonSimpleTaiChiIcon aria-hidden className="size-5 shrink-0" />}
          >
            {t.stretchChip}
          </Chip>
        </ChipGroup>
      </div>

      {browsing && !stretchOn && program !== undefined && filters.groups.length === 0 && filters.equipment.length === 0 && (
        <LibraryHome program={program} />
      )}

      {stretchOn ? (
        <StretchList items={stretchList} searching={model.searching} onClear={() => setStretchGroups([])} />
      ) : program === undefined ? (
        <SkeletonGroup className="mt-4 flex flex-col">
          {Array.from({ length: 8 }, (_, i) => (
            <SkeletonRow key={i} leading={false} />
          ))}
        </SkeletonGroup>
      ) : model.results.length === 0 ? (
        <EmptyState
          icon={<MagnifyingGlassIcon />}
          title={t.noResultsTitle}
          description={model.searching ? t.noResultsBody : t.noFilterResultsBody}
          action={{
            label: query.trim() ? t.createNamed(query.trim()) : t.createExercise,
            onClick: () => setCreateOpen(true),
            variant: 'secondary',
            icon: <PlusIcon weight="bold" />,
          }}
        />
      ) : sections ? (
        <div className="flex flex-col">
          {sections.workouts.length > 0 && (
            <section aria-label={t.inProgram} className="mt-8 flex flex-col gap-2">
              <h2 className="px-4 text-title text-ink">{t.inProgram}</h2>
              {sections.workouts.map((w) => (
                <ListGroup
                  key={w.key}
                  title={
                    <span className="flex items-center gap-2">
                      <DayTag index={w.index} label={w.name} size="sm" />
                      {w.focus && <span>{w.focus}</span>}
                    </span>
                  }
                >
                  {w.items.map(row)}
                </ListGroup>
              ))}
            </section>
          )}
          {sections.groups.length > 0 && (
            <section aria-label={sections.workouts.length > 0 ? t.allExercises : t.title} className="mt-10 flex flex-col gap-2 first:mt-8">
              {sections.workouts.length > 0 && <h2 className="px-4 text-title text-ink">{t.allExercises}</h2>}
              {sections.groups.map(({ group, items }) => (
                <ListGroup key={group} title={c.groups[group]}>
                  {items.map(row)}
                </ListGroup>
              ))}
            </section>
          )}
          <CreateEntry label={t.createExercise} onClick={() => setCreateOpen(true)} />
        </div>
      ) : (
        <div className="mt-3 flex flex-col">
          <ListGroup title={t.results(model.results.length)}>{model.results.map(row)}</ListGroup>
          <CreateEntry label={t.createNamed(query.trim())} onClick={() => setCreateOpen(true)} />
        </div>
      )}

      <FilterSheet
        open={filtersOpen}
        onOpenChange={setFiltersOpen}
        filters={barFilters}
        onFiltersChange={setBarFilters}
        count={stretchOn ? stretchList.length : model.results.length}
        equipmentAvailable={equipmentAvailable}
        stretch={stretchOn ? { groups: STRETCH_GROUPS } : undefined}
      />
      <CustomExerciseSheet
        open={createOpen}
        onOpenChange={setCreateOpen}
        initialName={query.trim()}
        initialGroup={filters.groups.length === 1 ? filters.groups[0] : undefined}
        onSaved={(id) => navigate(routes.exercise(id))}
      />
    </>
  )
}

function CreateEntry({ label, onClick }: { label: string; onClick: () => void }) {
  return (
    <ul role="list" className="mt-10 border-y border-line">
      <li>
        <button
          type="button"
          onClick={onClick}
          className="flex min-h-14 w-full items-center gap-3 px-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
        >
          <PlusIcon aria-hidden weight="bold" className="size-5 shrink-0 text-ink-2" />
          <span className="min-w-0 flex-1 truncate text-body text-ink">{label}</span>
        </button>
      </li>
    </ul>
  )
}

/** The stretch items under the Stretching chip: by kind, or one ranked list while searching. */
function StretchList({ items, searching, onClear }: { items: ExerciseDef[]; searching: boolean; onClear: () => void }) {
  const t = useStrings(exStrings)
  const { text } = useL()
  const row = (e: ExerciseDef) => {
    const slot = newSlot(e.id)
    return (
      <ExerciseRow
        key={e.id}
        exercise={e}
        href={routes.stretchItem(e.id)}
        chevron
        leading={<Thumb item={e.id} label={text(e.name)} size={44} />}
        caption={slot ? <DoseText dose={slotDose(slot, e)} /> : undefined}
      />
    )
  }
  if (items.length === 0) {
    return (
      <EmptyState
        icon={<MagnifyingGlassIcon />}
        title={t.noResultsTitle}
        description={t.stretchNoResultsBody}
        action={{ label: t.clearFilters, onClick: onClear, variant: 'secondary' }}
      />
    )
  }
  return (
    <div className="mt-2 flex flex-col gap-8" data-testid="stretch-list">
      {searching ? (
        <ListGroup title={t.stretchResults(items.length)}>{items.map(row)}</ListGroup>
      ) : (
        groupStretchByKind(items).map(({ kind, items: list }) => (
          <ListGroup key={kind} title={t.stretchKinds[kind]}>
            {list.map(row)}
          </ListGroup>
        ))
      )}
    </div>
  )
}
