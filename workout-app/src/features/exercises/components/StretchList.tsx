/**
 * Stretch items as rows (a still, the name, the dose): by kind while browsing the catalog, or one
 * ranked list while searching (the catalog's search and the Library's own search).
 */
import type { ExerciseDef } from '@/core/types'
import { routes } from '@/app/routes'
import { slotDose, newSlot } from '@/features/stretching/lib/model'
import { DoseText, Thumb } from '@/features/stretching/components/shared'
import { useL, useStrings } from '@/i18n'
import { ListGroup } from '@/ui/List'
import { groupStretchByKind } from '../StretchModel'
import { exStrings } from '../strings'
import { ExerciseRow } from './ExerciseRow'

export function StretchRow({ item }: { item: ExerciseDef }) {
  const { text } = useL()
  const slot = newSlot(item.id)
  return (
    <ExerciseRow
      exercise={item}
      href={routes.stretchItem(item.id)}
      chevron
      leading={<Thumb item={item.id} label={text(item.name)} size={44} />}
      caption={slot ? <DoseText dose={slotDose(slot, item)} /> : undefined}
    />
  )
}

/** By kind (stretches, mobility, warm-up drills), or one list titled `title` when given. */
export function StretchList({ items, title }: { items: readonly ExerciseDef[]; title?: string }) {
  const t = useStrings(exStrings)
  return (
    <div className="flex flex-col gap-8" data-testid="stretch-list">
      {title != null ? (
        <ListGroup title={title}>
          {items.map((e) => (
            <StretchRow key={e.id} item={e} />
          ))}
        </ListGroup>
      ) : (
        groupStretchByKind(items).map(({ kind, items: list }) => (
          <ListGroup key={kind} title={t.stretchKinds[kind]}>
            {list.map((e) => (
              <StretchRow key={e.id} item={e} />
            ))}
          </ListGroup>
        ))
      )}
    </div>
  )
}
