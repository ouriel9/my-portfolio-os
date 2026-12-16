/**
 * /stretching/all — every stretch item, the catalog of the Stretching screen (3.2, requests §0:
 * stretching has one home, "מתיחות וניידות" in the Library). By kind while browsing, one ranked list
 * while searching; the filter sheet offers the areas the items stretch. An item opens its own page.
 * The Library's search lists matching items too, so a search there still finds everything.
 */
import { useMemo, useState } from 'react'
import type { MuscleGroup } from '@/core/types'
import { routes } from '@/app/routes'
import { STRETCH_LIBRARY } from '@/data/library'
import { useLocale, useStrings } from '@/i18n'
import { EmptyState } from '@/ui/EmptyState'
import { MagnifyingGlassIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { FilterSheet } from './components/FilterSheet'
import { SearchBar } from './components/SearchBar'
import { StickyBar } from './components/StickyBar'
import { StretchList } from './components/StretchList'
import type { Filters } from './model'
import { availableStretchGroups, stretchResults } from './StretchModel'
import { exStrings } from './strings'

/** Kept across navigations (back from an item restores the search and the areas). */
const memory: { query: string; groups: MuscleGroup[] } = { query: '', groups: [] }

const GROUPS = availableStretchGroups(STRETCH_LIBRARY)

export default function StretchCatalogPage() {
  const t = useStrings(exStrings)
  const locale = useLocale()
  const [query, setQueryState] = useState(memory.query)
  const [groups, setGroupsState] = useState<MuscleGroup[]>(memory.groups)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const setQuery = (q: string) => {
    memory.query = q
    setQueryState(q)
  }
  const setGroups = (g: MuscleGroup[]) => {
    memory.groups = g
    setGroupsState(g)
  }
  const items = useMemo(() => stretchResults(STRETCH_LIBRARY, locale, query, groups), [locale, query, groups])
  const filters: Filters = { groups, equipment: [] }
  const searching = query.trim().length > 0

  return (
    <>
      <PageHeader title={t.stretchCatalog} back={routes.stretching} />
      <StickyBar>
        <SearchBar
          query={query}
          onQueryChange={setQuery}
          filters={filters}
          onFiltersChange={(f) => setGroups(f.groups)}
          onOpenFilters={() => setFiltersOpen(true)}
          placeholder={t.stretchSearch}
          label={t.stretchSearch}
        />
      </StickyBar>
      {items.length === 0 ? (
        <EmptyState
          icon={<MagnifyingGlassIcon />}
          title={t.stretchNoResultsTitle}
          description={t.stretchNoResultsBody}
          action={
            groups.length
              ? { label: t.clearFilters, onClick: () => setGroups([]), variant: 'secondary' }
              : { label: t.clearSearch, onClick: () => setQuery(''), variant: 'secondary' }
          }
        />
      ) : (
        <div className="mt-3">
          <StretchList items={items} title={searching ? t.stretchResults(items.length) : undefined} />
        </div>
      )}
      <FilterSheet
        open={filtersOpen}
        onOpenChange={setFiltersOpen}
        filters={filters}
        onFiltersChange={(f) => setGroups(f.groups)}
        count={items.length}
        equipmentAvailable={[]}
        stretch={{ groups: GROUPS }}
      />
    </>
  )
}
