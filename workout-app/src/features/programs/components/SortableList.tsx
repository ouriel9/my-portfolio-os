/**
 * SortableList — rows reordered by dragging a handle (Motion Reorder) or with
 * the keyboard (focus the handle, ArrowUp / ArrowDown). The new order is kept
 * locally while dragging and committed ONCE on drop (or per key press), so the
 * database sees a single whole-document write per move. Stored orders that are
 * still catching up with earlier moves are ignored (orderSync.ts), so quick
 * key presses never lose a move.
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
import { commitOrder, failCommit, initOrderSync, orderKey, receiveStored, type OrderSync } from '../orderSync'
import { programStrings } from '../strings'

export interface SortableListProps<T extends { id: string }> {
  items: readonly T[]
  /**
   * Called with the new id order after a drop or a keyboard move (only when it changed).
   * May return a promise: resolving to a falsy value (or rejecting) means the write
   * failed, and the list goes back to the stored order.
   */
  onCommit: (ids: string[]) => unknown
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

  const [dragging, setDragging] = useState<string | null>(null)
  const [announce, setAnnounce] = useState('')
  const [stateSync, setSync] = useState(() => initOrderSync(ids))
  // Adopt the stored order when it changes (not mid-drag, not while it lags behind our own writes).
  const sync = receiveStored(stateSync, ids, dragging !== null)
  if (sync !== stateSync) setSync(sync)

  // Handlers read the latest state (two key presses can land before a re-render).
  const syncRef = useRef(sync)
  syncRef.current = sync
  const storedRef = useRef(ids)
  storedRef.current = ids
  const apply = (next: OrderSync) => {
    syncRef.current = next
    setSync(next)
  }

  const byId = new Map(items.map((i) => [i.id, i]))
  const visible = sync.order.filter((id) => byId.has(id))
  const visibleNow = () => syncRef.current.order.filter((id) => byId.has(id))

  const commit = (next: string[]) => {
    const { state, write } = commitOrder(syncRef.current, next)
    apply(state)
    if (!write) return
    const key = orderKey(next)
    const failed = () => apply(failCommit(syncRef.current, key, storedRef.current))
    const result = onCommit(next)
    if (result instanceof Promise) result.then((ok) => !ok && failed(), failed)
  }

  const move = (id: string, delta: number) => {
    const current = visibleNow()
    const from = current.indexOf(id)
    const to = from + delta
    if (from < 0 || to < 0 || to >= current.length) return
    const next = moveItem(current, from, to)
    select()
    commit(next)
    setAnnounce(t.movedTo(itemName(byId.get(id)!), to + 1, next.length))
  }

  return (
    <>
      <m.Reorder.Group
        as="ul"
        axis="y"
        values={visible}
        onReorder={(order: string[]) => apply({ ...syncRef.current, order })}
        className={className}
      >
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
                commit(visibleNow())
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
