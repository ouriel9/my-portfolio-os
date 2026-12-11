/**
 * SwipeToRemove — swipe a row toward the inline-start edge to remove it
 * (left in LTR, right in RTL). Past the threshold the hint turns red and a
 * haptic ticks; releasing slides the row out and calls `onRemove` (which
 * should offer an undo toast). Vertical scrolling is untouched (pan-y).
 * Always pair with a non-gesture way to remove (e.g. a button in the editor sheet).
 */
import { useRef, useState, type ReactNode } from 'react'
import { useLocale, isRTL } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { TrashIcon } from '@/ui/icons'
import { animate, exit, m, useMotionValue } from '@/ui/motion'

const THRESHOLD = 96

export function SwipeToRemove({
  onRemove,
  label,
  children,
  className,
}: {
  onRemove: () => void
  label: string
  children: ReactNode
  className?: string
}) {
  const rtl = isRTL(useLocale())
  const dir = rtl ? 1 : -1
  const x = useMotionValue(0)
  const ref = useRef<HTMLDivElement>(null)
  const swiped = useRef(false)
  const [armed, setArmed] = useState(false)

  return (
    <div className={cn('relative min-w-0 overflow-hidden', className)}>
      <div
        aria-hidden
        className={cn(
          'absolute inset-0 flex items-center justify-end gap-2 bg-sunk px-4 text-label transition-colors duration-fast',
          armed ? 'text-danger' : 'text-ink-3',
        )}
      >
        <TrashIcon size={20} weight={armed ? 'fill' : 'regular'} />
        <span>{label}</span>
      </div>
      <m.div
        ref={ref}
        drag="x"
        dragDirectionLock
        dragConstraints={{ left: 0, right: 0 }}
        dragElastic={rtl ? { left: 0, right: 1 } : { left: 1, right: 0 }}
        dragMomentum={false}
        style={{ x }}
        onPointerDownCapture={() => {
          swiped.current = false
        }}
        onClickCapture={(e) => {
          if (swiped.current) {
            e.preventDefault()
            e.stopPropagation()
          }
        }}
        onDragStart={() => {
          swiped.current = true
        }}
        onDrag={(_, info) => {
          const next = info.offset.x * dir > THRESHOLD
          if (next !== armed) {
            select()
            setArmed(next)
          }
        }}
        onDragEnd={(_, info) => {
          const dist = info.offset.x * dir
          const fling = dist > 40 && info.velocity.x * dir > 700
          if (dist > THRESHOLD || fling) {
            const width = ref.current?.offsetWidth ?? 400
            void animate(x, dir * width, exit.moderate).then(onRemove)
          } else {
            setArmed(false)
          }
        }}
        className="relative bg-bg in-data-lifted:bg-raised"
      >
        {children}
      </m.div>
    </div>
  )
}
