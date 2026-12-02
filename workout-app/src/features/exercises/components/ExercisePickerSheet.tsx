/**
 * CONTRACT (owned by the exercises module): bottom-sheet exercise picker with
 * search (he/en + aliases), group/equipment filters, recent exercises first,
 * "create custom exercise" entry. Used by the workout screen (add / replace)
 * and the program editor (add).
 *
 *   <ExercisePickerSheet open={o} onOpenChange={setO} onPick={(id) => add(id)} excludeIds={inWorkout} />
 *   <ExercisePickerSheet … title="החלפת תרגיל" suggestedIds={ex.alternatives} />   // replace
 *
 * Order without a query: suggested ids → recently trained → everything else by
 * muscle group. Tapping a row calls onPick(id) and closes the sheet. Deleted
 * (archived) custom exercises are never offered.
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import type { ExerciseDef } from '@/core/types'
import { useActiveProgram } from '@/app/hooks'
import { useSelectableExercises } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { EmptyState } from '@/ui/EmptyState'
import { MagnifyingGlassIcon, PlusIcon } from '@/ui/icons'
import { ListGroup } from '@/ui/List'
import { Sheet } from '@/ui/Sheet'
import { tap } from '@/native/haptics'
import { useLastBests, useRecentExerciseIds } from '../hooks'
import { filterCount, groupByMuscle, NO_FILTERS, useExerciseListModel, type Filters } from '../model'
import { exStrings } from '../strings'
import { CustomExerciseSheet } from './CustomExerciseSheet'
import { ExerciseRow } from './ExerciseRow'
import { FilterSheet } from './FilterSheet'
import { SearchBar } from './SearchBar'

export interface ExercisePickerSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  onPick: (exerciseId: string) => void
  title?: string
  /** Ids to hide (already in the workout). */
  excludeIds?: string[]
  /** Show these first under "Alternatives" (e.g. when replacing). */
  suggestedIds?: string[]
  /** Only offer these ids (e.g. built-ins for "moves like"). */
  onlyIds?: ReadonlySet<string>
  /** Offer "Create exercise" (default true). */
  allowCreate?: boolean
}

export function ExercisePickerSheet({
  open,
  onOpenChange,
  onPick,
  title,
  excludeIds,
  suggestedIds,
  onlyIds,
  allowCreate = true,
}: ExercisePickerSheetProps) {
  const t = useStrings(exStrings)
  const inputRef = useRef<HTMLInputElement>(null)
  const [query, setQuery] = useState('')
  const [filters, setFilters] = useState<Filters>(NO_FILTERS)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [createOpen, setCreateOpen] = useState(false)

  // Every opening starts from a clean search.
  useEffect(() => {
    if (!open) return
    setQuery('')
    setFilters(NO_FILTERS)
  }, [open])

  const pick = (id: string) => {
    tap()
    onPick(id)
    onOpenChange(false)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      onOpenChangeComplete={(o) => {
        if (o) return
        setQuery('')
        setFilters(NO_FILTERS)
      }}
      title={title ?? t.pickerTitle}
      fullHeight
      keyboardAware
      initialFocus={inputRef}
      contentClassName="pt-0"
    >
      <PickerBody
        inputRef={inputRef}
        query={query}
        setQuery={setQuery}
        filters={filters}
        setFilters={setFilters}
        openFilters={() => setFiltersOpen(true)}
        excludeIds={excludeIds}
        suggestedIds={suggestedIds}
        onlyIds={onlyIds}
        allowCreate={allowCreate}
        onPick={pick}
        onCreate={() => setCreateOpen(true)}
        filtersOpen={filtersOpen}
        setFiltersOpen={setFiltersOpen}
      />
      {allowCreate && (
        <CustomExerciseSheet
          open={createOpen}
          onOpenChange={setCreateOpen}
          initialName={query.trim()}
          initialGroup={filters.groups.length === 1 ? filters.groups[0] : undefined}
          onSaved={(id) => pick(id)}
        />
      )}
    </Sheet>
  )
}

function PickerBody({
  inputRef,
  query,
  setQuery,
  filters,
  setFilters,
  openFilters,
  excludeIds,
  suggestedIds,
  onlyIds,
  allowCreate,
  onPick,
  onCreate,
  filtersOpen,
  setFiltersOpen,
}: {
  inputRef: React.RefObject<HTMLInputElement | null>
  query: string
  setQuery: (q: string) => void
  filters: Filters
  setFilters: (f: Filters) => void
  openFilters: () => void
  excludeIds?: string[]
  suggestedIds?: string[]
  onlyIds?: ReadonlySet<string>
  allowCreate: boolean
  onPick: (id: string) => void
  onCreate: () => void
  filtersOpen: boolean
  setFiltersOpen: (o: boolean) => void
}) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const locale = useLocale()
  const all = useSelectableExercises()
  const program = useActiveProgram()
  const recentIds = useRecentExerciseIds(true, 8)

  const pool = useMemo(() => {
    const ex = new Set(excludeIds ?? [])
    return all.filter((e) => !ex.has(e.id) && (!onlyIds || onlyIds.has(e.id)))
  }, [all, excludeIds, onlyIds])

  const model = useExerciseListModel({ all: pool, locale, query, filters, program, recentIds })
  const browsing = !model.searching && !filterCount(filters)

  const byId = useMemo(() => new Map(pool.map((e) => [e.id, e])), [pool])
  const suggested = useMemo(
    () => (suggestedIds ?? []).map((id) => byId.get(id)).filter((e): e is ExerciseDef => !!e),
    [suggestedIds, byId],
  )
  const recent = useMemo(() => {
    const s = new Set(suggested.map((e) => e.id))
    return recentIds.filter((id) => !s.has(id)).map((id) => byId.get(id)).filter((e): e is ExerciseDef => !!e)
  }, [recentIds, suggested, byId])
  const pinned = useMemo(() => [...suggested, ...recent], [suggested, recent])
  const bests = useLastBests(pinned)

  const rest = useMemo(() => {
    const p = new Set(pinned.map((e) => e.id))
    return model.results.filter((e) => !p.has(e.id))
  }, [model.results, pinned])

  const equipmentAvailable = useMemo(() => [...new Set(pool.map((e) => e.equipment))], [pool])

  return (
    <>
      <div className="sticky top-0 z-sticky -mx-4 bg-raised px-4 pb-3">
        <SearchBar
          ref={inputRef}
          query={query}
          onQueryChange={setQuery}
          filters={filters}
          onFiltersChange={setFilters}
          onOpenFilters={openFilters}
        />
      </div>

      {browsing ? (
        <div className="flex flex-col gap-2">
          {suggested.length > 0 && (
            <ListGroup title={t.suggested} className="-mx-4">
              {suggested.map((e) => (
                <ExerciseRow key={e.id} exercise={e} best={bests?.[e.id]} onClick={() => onPick(e.id)} />
              ))}
            </ListGroup>
          )}
          {recent.length > 0 && (
            <ListGroup title={t.recent} className="-mx-4">
              {recent.map((e) => (
                <ExerciseRow key={e.id} exercise={e} best={bests?.[e.id]} onClick={() => onPick(e.id)} />
              ))}
            </ListGroup>
          )}
          {groupByMuscle(rest).map(({ group, items }) => (
            <ListGroup key={group} title={c.groups[group]} className="-mx-4">
              {items.map((e) => (
                <ExerciseRow key={e.id} exercise={e} onClick={() => onPick(e.id)} />
              ))}
            </ListGroup>
          ))}
          {allowCreate && <CreateRow label={t.createExercise} onClick={onCreate} />}
        </div>
      ) : model.results.length > 0 ? (
        <div className="flex flex-col gap-2">
          <ListGroup title={t.results(model.results.length)} className="-mx-4">
            {model.results.map((e) => (
              <ExerciseRow key={e.id} exercise={e} onClick={() => onPick(e.id)} />
            ))}
          </ListGroup>
          {allowCreate && (
            <CreateRow label={query.trim() ? t.createNamed(query.trim()) : t.createExercise} onClick={onCreate} />
          )}
        </div>
      ) : (
        <EmptyState
          icon={<MagnifyingGlassIcon />}
          title={t.noResultsTitle}
          description={model.searching ? t.noResultsBody : t.noFilterResultsBody}
          action={
            allowCreate
              ? {
                  label: query.trim() ? t.createNamed(query.trim()) : t.createExercise,
                  onClick: onCreate,
                  variant: 'secondary',
                  icon: <PlusIcon weight="bold" />,
                }
              : undefined
          }
        />
      )}

      <FilterSheet
        open={filtersOpen}
        onOpenChange={setFiltersOpen}
        filters={filters}
        onFiltersChange={setFilters}
        count={model.results.length}
        equipmentAvailable={equipmentAvailable}
      />
    </>
  )
}

function CreateRow({ label, onClick }: { label: string; onClick: () => void }) {
  return (
    <ul role="list" className="-mx-4 border-y border-line">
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
