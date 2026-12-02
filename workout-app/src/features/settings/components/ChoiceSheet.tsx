import type { ReactNode } from 'react'
import { ListGroup, ListRow } from '@/ui/List'
import { Sheet } from '@/ui/Sheet'

export interface Choice<V extends string> {
  value: V
  label: ReactNode
  description?: ReactNode
}

/** Single-choice picker in a Sheet: picking applies at once and closes. */
export function ChoiceSheet<V extends string>({
  open,
  onOpenChange,
  title,
  description,
  value,
  options,
  onChoose,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: ReactNode
  description?: ReactNode
  value: V
  options: Choice<V>[]
  onChoose: (value: V) => void
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={title} description={description}>
      <ListGroup insetDividers={false} className="-mx-4">
        {options.map((o) => (
          <ListRow
            key={o.value}
            label={o.label}
            description={o.description}
            selected={o.value === value}
            onClick={() => {
              onOpenChange(false)
              if (o.value !== value) onChoose(o.value)
            }}
          />
        ))}
      </ListGroup>
    </Sheet>
  )
}
