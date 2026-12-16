/**
 * Search field + filter button (+ active filter chips). Used sticky under the
 * page header in the library and at the top of the picker sheet.
 */
import { forwardRef } from 'react'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { FunnelIcon, MagnifyingGlassIcon, XIcon } from '@/ui/icons'
import { select } from '@/native/haptics'
import { filterCount, type Filters } from '../model'
import { exStrings } from '../strings'

export interface SearchBarProps {
  query: string
  onQueryChange: (q: string) => void
  filters: Filters
  onFiltersChange: (f: Filters) => void
  onOpenFilters: () => void
  autoFocus?: boolean
  /** The field's placeholder and accessible name (default: the exercise search's). */
  placeholder?: string
  label?: string
  className?: string
}

export const SearchBar = forwardRef<HTMLInputElement, SearchBarProps>(function SearchBar(
  { query, onQueryChange, filters, onFiltersChange, onOpenFilters, autoFocus, placeholder, label, className },
  ref,
) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const n = filterCount(filters)
  const active = [
    ...filters.groups.map((g) => ({ key: `g:${g}`, label: c.groups[g], remove: () => onFiltersChange({ ...filters, groups: filters.groups.filter((x) => x !== g) }) })),
    ...filters.equipment.map((e) => ({
      key: `e:${e}`,
      label: c.equipment[e],
      remove: () => onFiltersChange({ ...filters, equipment: filters.equipment.filter((x) => x !== e) }),
    })),
  ]

  return (
    <div className={cn('flex flex-col gap-2', className)}>
      <div className="flex items-center gap-2">
        <div className="relative min-w-0 flex-1">
          <MagnifyingGlassIcon
            aria-hidden
            className="pointer-events-none absolute start-[12px] top-1/2 size-[20px] -translate-y-1/2 text-ink-3"
          />
          <input
            ref={ref}
            type="search"
            inputMode="search"
            enterKeyHint="search"
            autoComplete="off"
            autoCorrect="off"
            spellCheck={false}
            autoFocus={autoFocus}
            aria-label={label ?? t.searchLabel}
            placeholder={placeholder ?? t.searchPlaceholder}
            value={query}
            onChange={(e) => onQueryChange(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Escape' && query) {
                e.stopPropagation()
                onQueryChange('')
              }
            }}
            className={cn(
              // Text is capped at 20 px and the insets are px: at 200 % text the placeholder and
              // query still fit next to the magnifier and the clear button (ellipsis, never under them).
              'min-h-11 w-full min-w-0 text-ellipsis rounded-md border border-transparent bg-tonal ps-[40px] pe-[44px] text-ink',
              'text-[length:min(var(--text-body),20px)]',
              'placeholder:text-ink-3 focus-visible:border-focus focus-visible:outline-none',
              '[&::-webkit-search-cancel-button]:hidden',
            )}
          />
          {query && (
            <button
              type="button"
              aria-label={t.clearSearch}
              onClick={() => onQueryChange('')}
              className="absolute inset-y-0 end-0 inline-grid w-[44px] place-items-center rounded-md text-ink-2 active:text-ink"
            >
              <XIcon className="size-[20px]" />
            </button>
          )}
        </div>
        <button
          type="button"
          aria-label={n ? `${t.filters}, ${t.filtersActive(n)}` : t.filters}
          onClick={() => {
            select()
            onOpenFilters()
          }}
          className={cn(
            'press relative inline-grid size-11 shrink-0 place-items-center rounded-md outline-offset-2',
            n ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
          )}
        >
          <FunnelIcon className="size-5" weight={n ? 'fill' : 'regular'} />
        </button>
      </div>
      {active.length > 0 && (
        <ul role="list" aria-label={t.filtersActive(n)} className="flex flex-wrap gap-2">
          {active.map((a) => (
            <li key={a.key}>
              <button
                type="button"
                aria-label={t.removeFilter(a.label)}
                onClick={() => {
                  select()
                  a.remove()
                }}
                className="press inline-flex h-8 items-center gap-1 rounded-full bg-tonal ps-3 pe-2 text-caption font-medium text-ink outline-offset-2 hit-44 active:bg-press"
              >
                {a.label}
                <XIcon aria-hidden className="size-3.5 text-ink-2" weight="bold" />
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
})
