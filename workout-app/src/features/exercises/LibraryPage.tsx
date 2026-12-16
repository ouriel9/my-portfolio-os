/**
 * /exercises — the Library tab (3.2, requests §0: "what do I have?"). On top, while browsing, the
 * lifter's own things: the program, the weekly plan, stretching and the tools (`LibraryHome`);
 * then the exercise library.
 *
 * Sticky search (he/en names + aliases, ranked) with filters in a sheet.
 * Browsing order: the active program's exercises by workout, then everything
 * else by muscle group. Each row shows the best set of the last session.
 * A search also lists the stretch items that match, after the exercises (their catalog's home is
 * Stretching › All stretches, so the Library has no stretching chip of its own).
 * Search text and filters survive a round trip to an exercise page.
 */
import { useMemo, useState } from 'react'
import { useLocation } from 'wouter'
import type { ExerciseDef } from '@/core/types'
import { useActiveProgram } from '@/app/hooks'
import { routes } from '@/app/routes'
import { STRETCH_LIBRARY, useSelectableExercises } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { DayTag } from '@/ui/DayTag'
import { EmptyState } from '@/ui/EmptyState'
import { IconButton } from '@/ui/IconButton'
import { MagnifyingGlassIcon, PlusIcon } from '@/ui/icons'
import { ListGroup } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { cn } from '@/ui/cn'
import { SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { CustomExerciseSheet } from './components/CustomExerciseSheet'
import { LibraryHome } from './components/LibraryHome'
import { ExerciseRow } from './components/ExerciseRow'
import { FilterSheet } from './components/FilterSheet'
import { SearchBar } from './components/SearchBar'
import { StickyBar } from './components/StickyBar'
import { useLastBests } from './hooks'
import { groupByMuscle, NO_FILTERS, useExerciseListModel, type Filters } from './model'
import { stretchResults } from './StretchModel'
import { exStrings } from './strings'
import { StretchList } from './components/StretchList'

/** Kept across navigations (back from an exercise page restores the search). */
const memory: { query: string; filters: Filters } = { query: '', filters: NO_FILTERS }

export default function LibraryPage() {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const [, navigate] = useLocation()
  const all = useSelectableExercises()
  const program = useActiveProgram()
  const [query, setQueryState] = useState(memory.query)
  const [filters, setFiltersState] = useState<Filters>(memory.filters)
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

  const model = useExerciseListModel({ all, locale, query, filters, program })
  // A search also finds the stretch items (by the areas they stretch when a muscle filter is on;
  // none with an equipment filter: they need none).
  const stretches = useMemo(
    () => (model.searching && filters.equipment.length === 0 ? stretchResults(STRETCH_LIBRARY, locale, query, filters.groups) : []),
    [model.searching, filters, locale, query],
  )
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
        actions={<IconButton label={t.createExercise} icon={<PlusIcon />} onClick={() => setCreateOpen(true)} />}
      />

      <StickyBar>
        <SearchBar
          query={query}
          onQueryChange={setQuery}
          filters={filters}
          onFiltersChange={setFilters}
          onOpenFilters={() => setFiltersOpen(true)}
        />
      </StickyBar>

      {browsing && program !== undefined && filters.groups.length === 0 && filters.equipment.length === 0 && (
        <LibraryHome program={program} />
      )}

      {program === undefined ? (
        <SkeletonGroup className="mt-4 flex flex-col">
          {Array.from({ length: 8 }, (_, i) => (
            <SkeletonRow key={i} leading={false} />
          ))}
        </SkeletonGroup>
      ) : model.results.length === 0 && stretches.length === 0 ? (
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
        <div className="mt-3 flex flex-col gap-8">
          {model.results.length > 0 && <ListGroup title={t.results(model.results.length)}>{model.results.map(row)}</ListGroup>}
          {stretches.length > 0 && <StretchList items={stretches} title={`${t.stretchInSearch} · ${t.stretchResults(stretches.length)}`} />}
          <CreateEntry label={t.createNamed(query.trim())} onClick={() => setCreateOpen(true)} className="mt-2" />
        </div>
      )}

      <FilterSheet
        open={filtersOpen}
        onOpenChange={setFiltersOpen}
        filters={filters}
        onFiltersChange={setFilters}
        count={model.results.length}
        equipmentAvailable={equipmentAvailable}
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

function CreateEntry({ label, onClick, className }: { label: string; onClick: () => void; className?: string }) {
  return (
    <ul role="list" className={cn('border-y border-line', className ?? 'mt-10')}>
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
