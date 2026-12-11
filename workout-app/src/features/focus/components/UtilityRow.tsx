/**
 * The bottom row (V3-WORKOUT-UX §3.1, §3.8): `↶ ביטול` on the start side, `פרטים ⌃` in the middle,
 * `⋯ עוד` on the end side; every target at least 56 × 88 px. For 4 s after any step the WHOLE row is
 * one undo button with the caption ("↶ ביטול · סט 3 נרשם מההתראה"); then it shows "↶ ביטול" again.
 */
import { useEffect, useState } from 'react'
import { useStrings } from '@/i18n'
import { tap as tapHaptic } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { ArrowCounterClockwiseIcon, CaretUpIcon, DirIcon, DotsThreeIcon } from '@/ui/icons'
import { focusStrings } from '../strings'

/** How long the whole row stays one undo button after a step. */
export const UNDO_CAPTION_MS = 4000

export function UtilityRow({
  canUndo,
  caption,
  stepAt,
  onUndo,
  onDetails,
  onMore,
  haptics = true,
}: {
  canUndo: boolean
  /** What the newest step was ("סט 3 נרשם מההתראה"); empty = the plain "ביטול". */
  caption: string
  /** When that step happened (epoch ms); null = before this screen opened. */
  stepAt: number | null
  onUndo: () => void
  onDetails: () => void
  onMore: () => void
  haptics?: boolean
}) {
  const t = useStrings(focusStrings)
  const fresh = useFresh(stepAt, UNDO_CAPTION_MS)
  const undo = () => {
    if (!canUndo) return
    if (haptics) tapHaptic()
    onUndo()
  }
  const cell = 'press flex h-14 min-w-[88px] flex-1 items-center justify-center gap-2 rounded-lg text-[16px] font-medium active:bg-press'
  if (canUndo && fresh && caption)
    return (
      <div data-utility-row="undo" className="flex h-14 shrink-0 px-4">
        <button type="button" onClick={undo} data-utility="undo" className={cn(cell, 'border border-line bg-raised text-ink light:bg-surface')}>
          <DirIcon icon={ArrowCounterClockwiseIcon} aria-hidden size={24} weight="bold" className="shrink-0" />
          <span className="min-w-0 truncate">{t.undoCaption.replace('{what}', caption)}</span>
        </button>
      </div>
    )
  return (
    <nav data-utility-row="" aria-label={t.menuTitle} className="flex h-14 shrink-0 items-stretch gap-2 px-4">
      <button type="button" onClick={undo} aria-disabled={!canUndo} data-utility="undo" className={cn(cell, canUndo ? 'text-ink' : 'text-ink-3')}>
        <DirIcon icon={ArrowCounterClockwiseIcon} aria-hidden size={24} weight="bold" />
        {t.undo}
      </button>
      <button type="button" onClick={onDetails} data-utility="details" className={cn(cell, 'text-ink')}>
        {t.details}
        <CaretUpIcon aria-hidden size={24} weight="bold" />
      </button>
      <button type="button" onClick={onMore} data-utility="more" className={cn(cell, 'text-ink')}>
        <DotsThreeIcon aria-hidden size={24} weight="bold" />
        {t.moreLabel}
      </button>
    </nav>
  )
}

/** True from `at` until `ms` later (re-renders once when it runs out). */
function useFresh(at: number | null, ms: number): boolean {
  const [, wake] = useState(0)
  const left = at == null ? 0 : at + ms - Date.now()
  useEffect(() => {
    if (left <= 0) return
    const h = setTimeout(() => wake((n) => n + 1), left + 10)
    return () => clearTimeout(h)
  }, [at, left > 0]) // eslint-disable-line react-hooks/exhaustive-deps
  return left > 0
}
