/**
 * One exercise in a list (library, picker): name, "muscles · equipment"
 * caption, and the best set of the last session when the exercise was trained.
 * A row is a link (href) or a button (onClick); 56 px minimum, hairline below.
 */
import type { ReactNode } from 'react'
import { Link } from 'wouter'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef } from '@/core/types'
import { SetValue } from '@/features/progress/components/SetValue'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { ForwardIcon } from '@/ui/icons'
import type { BestSet } from '../data'
import { BidiText } from './BidiText'
import { exStrings } from '../strings'
import { exerciseCaptionParts } from '../text'
import { MetaLine } from '@/features/progress/components/MetaLine'

export interface ExerciseRowProps {
  exercise: ExerciseDef
  best?: BestSet
  href?: string
  onClick?: () => void
  /** Extra trailing content (e.g. "3 days ago" in the picker). */
  trailing?: ReactNode
  chevron?: boolean
  /** Before the text (a stretch item's thumbnail). */
  leading?: ReactNode
  /** Replaces the "muscles · equipment" caption (a stretch item's dose). */
  caption?: ReactNode
}

export function ExerciseRow({ exercise, best, href, onClick, trailing, chevron, leading, caption: captionNode }: ExerciseRowProps) {
  const L = useL()
  const c = useStrings(common)
  const t = useStrings(exStrings)
  const caption = exerciseCaptionParts(exercise, c)

  // Name and best set share a line while the name keeps ~10rem; at large text the
  // best set wraps under the name (end-aligned) instead of squeezing it to one word a line.
  const body = (
    <>
      {leading}
      <span className="flex min-w-0 flex-1 flex-wrap items-center gap-x-3 py-2">
        <span className="flex min-w-0 flex-1 basis-[10rem] flex-col">
          <span dir="auto" className="text-body text-ink break-words [overflow-wrap:anywhere] [text-align:match-parent]">
            <BidiText text={L.text(exercise.name)} />
          </span>
          {captionNode ? (
            <span className="block text-caption text-ink-2">{captionNode}</span>
          ) : (
            <MetaLine className="text-caption text-ink-2">{exercise.custom ? [t.custom, ...caption] : caption}</MetaLine>
          )}
        </span>
        {best && <BestSetBadge best={best} exercise={exercise} label={t.lastBest} />}
        {trailing}
      </span>
      {chevron && <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />}
    </>
  )

  const rowClass =
    'relative flex min-h-14 w-full items-center gap-3 px-4 text-start outline-offset-[-2px] select-none transition-colors duration-fast active:bg-press'

  return (
    <li
      className={cn(
        'relative',
        "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-['']",
        'last:after:hidden',
      )}
    >
      {href ? (
        <Link href={href} className={rowClass}>
          {body}
        </Link>
      ) : (
        <button type="button" onClick={onClick} className={rowClass}>
          {body}
        </button>
      )}
    </li>
  )
}

/**
 * "82.5 kg × 8" · "+10 kg × 8" · "12 reps" · "1:00", written exactly like the
 * Progress and History screens (SetValue), plus "per hand" for dumbbell work.
 */
export function BestSetBadge({ best, exercise, label }: { best: BestSet; exercise: ExerciseDef; label: string }) {
  const c = useStrings(common)
  const traits = traitsOf(exercise)
  const timed = exercise.logType === 'duration' && !!best.durationSec
  return (
    <span className="ms-auto flex shrink-0 flex-col items-end text-end text-caption text-ink-2">
      <span className="sr-only">{label}: </span>
      {timed ? (
        <Duration seconds={best.durationSec!} />
      ) : (
        <SetValue kg={best.weightKg} reps={best.reps} bodyweight={traits.bodyweight} />
      )}
      {traits.perHand && !timed && <span className="text-ink-3">{c.perHand}</span>}
    </span>
  )
}
