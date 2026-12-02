/**
 * SortableList — rows reordered by dragging a handle (Motion Reorder) or with
 * the keyboard (focus the handle, ArrowUp / ArrowDown). The new order is kept
 * locally while dragging and committed ONCE on drop (or per key press), so the
 * database sees a single whole-document write per move.
 *
 *   <SortableList items={workouts} itemName={(w) => heading(w)} onCommit={(ids) => save(ids)}
 *     renderItem={(w, { handle }) => <div className="flex">{handle}…</div>} />
 */
import { useId, useRef, useState, type ReactNode } from 'react'
import { useDragControls } from 'motion/react'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { DotsSixVerticalIcon } from '@/ui/icons'
import { m } from '@/ui/motion'
import { moveItem } from '../model'
import { programStrings } from '../strings'

export interface SortableListProps<T extends { id: string }> {
  items: readonly T[]
  /** Called with the new id order after a drop or a keyboard move (only when it changed). */
  onCommit: (ids: string[]) => void
  /** Accessible name of an item, used for the handle label and announcements. */
  itemName: (item: T) => string
  renderItem: (item: T, ctx: { handle: ReactNode; index: number; dragging: boolean }) => ReactNode
  className?: string
  /** Class for each <li> (dividers etc.). */
  itemClassName?: string
}

export function SortableList<T extends { id: string }>({
  items,
  onCommit,
  itemName,
  renderItem,
  className,
  itemClassName,
}: SortableListProps<T>) {
  const t = useStrings(programStrings)
  const hintId = useId()
  const ids = items.map((i) => i.id)
  const key = ids.join('|')

  const [order, setOrder] = useState(ids)
  const [seenKey, setSeenKey] = useState(key)
  const [dragging, setDragging] = useState<string | null>(null)
  const [announce, setAnnounce] = useState('')

  // Adopt the stored order whenever it changes, except mid-drag.
  if (key !== seenKey && !dragging) {
    setSeenKey(key)
    setOrder(ids)
  }

  const orderRef = useRef(order)
  orderRef.current = order

  const byId = new Map(items.map((i) => [i.id, i]))
  const visible = order.filter((id) => byId.has(id))

  const commit = (next: string[]) => {
    if (next.join('|') !== key) onCommit(next)
  }

  const move = (id: string, delta: number) => {
    const from = visible.indexOf(id)
    const to = from + delta
    if (from < 0 || to < 0 || to >= visible.length) return
    const next = moveItem(visible, from, to)
    select()
    setOrder(next)
    commit(next)
    setAnnounce(t.movedTo(itemName(byId.get(id)!), to + 1, next.length))
  }

  return (
    <>
      <m.Reorder.Group as="ul" axis="y" values={visible} onReorder={setOrder} className={className}>
        {visible.map((id, index) => {
          const item = byId.get(id)!
          return (
            <SortableRow
              key={id}
              id={id}
              className={itemClassName}
              handleLabel={t.moveHandle(itemName(item))}
              hintId={hintId}
              onMove={(d) => move(id, d)}
              onDragStart={() => {
                select()
                setDragging(id)
              }}
              onDragEnd={() => {
                setDragging(null)
                commit(orderRef.current.filter((x) => byId.has(x)))
              }}
            >
              {(handle) => renderItem(item, { handle, index, dragging: dragging === id })}
            </SortableRow>
          )
        })}
      </m.Reorder.Group>
      <span id={hintId} className="sr-only">
        {t.moveHint}
      </span>
      <span aria-live="polite" className="sr-only-live">
        {announce}
      </span>
    </>
  )
}

function SortableRow({
  id,
  className,
  handleLabel,
  hintId,
  onMove,
  onDragStart,
  onDragEnd,
  children,
}: {
  id: string
  className?: string
  handleLabel: string
  hintId: string
  onMove: (delta: number) => void
  onDragStart: () => void
  onDragEnd: () => void
  children: (handle: ReactNode) => ReactNode
}) {
  const controls = useDragControls()
  const [lifted, setLifted] = useState(false)

  const handle = (
    <button
      type="button"
      aria-label={handleLabel}
      aria-describedby={hintId}
      data-drag-handle
      className={cn(
        'grid size-11 shrink-0 touch-none select-none place-items-center rounded-md text-ink-3',
        'cursor-grab active:cursor-grabbing active:bg-press active:text-ink-2',
      )}
      onPointerDown={(e) => {
        e.preventDefault()
        controls.start(e)
      }}
      onKeyDown={(e) => {
        if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
          e.preventDefault()
          onMove(e.key === 'ArrowUp' ? -1 : 1)
        }
      }}
    >
      <DotsSixVerticalIcon size={22} weight="bold" aria-hidden />
    </button>
  )

  return (
    <m.Reorder.Item
      value={id}
      as="li"
      dragListener={false}
      dragControls={controls}
      tabIndex={-1}
      onDragStart={() => {
        setLifted(true)
        onDragStart()
      }}
      onDragEnd={() => {
        setLifted(false)
        onDragEnd()
      }}
      data-lifted={lifted || undefined}
      className={cn('relative bg-bg data-lifted:bg-raised', className)}
    >
      {children(handle)}
    </m.Reorder.Item>
  )
}
