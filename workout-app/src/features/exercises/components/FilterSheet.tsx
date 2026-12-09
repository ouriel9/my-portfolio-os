/**
 * Filters for the library and the picker: muscle group + equipment chips.
 * Changes apply live; the footer shows the resulting count and closes.
 */
import type { Equipment, MuscleGroup } from '@/core/types'
import { GROUP_ORDER } from '@/data/muscles'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { Sheet } from '@/ui/Sheet'
import { EQUIPMENT_ORDER, filterCount, NO_FILTERS, type Filters } from '../model'
import { exStrings } from '../strings'
import { Chip, ChipGroup } from './Chip'

export interface FilterSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  filters: Filters
  onFiltersChange: (f: Filters) => void
  /** Results with the current filters (for the footer button). */
  count: number
  /** Equipment that exists in the list (hide empty options). */
  equipmentAvailable?: Equipment[]
  /**
   * The library's Stretching chip is on: the sheet offers only the areas the stretch items stretch
   * (no equipment: every item is bodyweight), under its own title and count.
   */
  stretch?: { groups: MuscleGroup[] }
}

const toggle = <T,>(list: T[], v: T) => (list.includes(v) ? list.filter((x) => x !== v) : [...list, v])

export function FilterSheet({ open, onOpenChange, filters, onFiltersChange, count, equipmentAvailable, stretch }: FilterSheetProps) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const equipment = EQUIPMENT_ORDER.filter((e) => !equipmentAvailable || equipmentAvailable.includes(e))
  const n = filterCount(filters)
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={stretch ? t.stretchFilterTitle : t.filterTitle}
      headerEnd={
        n > 0 ? (
          <Button variant="ghost" className="-me-3" onClick={() => onFiltersChange(NO_FILTERS)}>
            {t.clearFilters}
          </Button>
        ) : undefined
      }
      footer={
        <Button size="lg" block onClick={() => onOpenChange(false)} disabled={count === 0}>
          {stretch ? t.stretchShow(count) : t.showResults(count)}
        </Button>
      }
    >
      <div className="flex flex-col gap-6 pb-2">
        <section className="flex flex-col gap-3">
          <h3 className="text-label text-ink-2">{stretch ? t.stretchArea : t.muscleGroup}</h3>
          <ChipGroup label={stretch ? t.stretchArea : t.muscleGroup}>
            {(stretch ? stretch.groups : GROUP_ORDER).map((g: MuscleGroup) => (
              <Chip
                key={g}
                selected={filters.groups.includes(g)}
                onToggle={() => onFiltersChange({ ...filters, groups: toggle(filters.groups, g) })}
              >
                {c.groups[g]}
              </Chip>
            ))}
          </ChipGroup>
        </section>
        {!stretch && (
          <section className="flex flex-col gap-3">
            <h3 className="text-label text-ink-2">{t.equipment}</h3>
            <ChipGroup label={t.equipment}>
              {equipment.map((e) => (
                <Chip
                  key={e}
                  selected={filters.equipment.includes(e)}
                  onToggle={() => onFiltersChange({ ...filters, equipment: toggle(filters.equipment, e) })}
                >
                  {c.equipment[e]}
                </Chip>
              ))}
            </ChipGroup>
          </section>
        )}
      </div>
    </Sheet>
  )
}
