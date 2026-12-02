/**
 * One exercise in a list (library, picker): name, "muscles · equipment"
 * caption, and the best set of the last session when the exercise was trained.
 * A row is a link (href) or a button (onClick); 56 px minimum, hairline below.
 */
import type { ReactNode } from 'react'
import { Link } from 'wouter'
import type { ExerciseDef } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { ForwardIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Weight } from '@/ui/Weight'
import type { BestSet } from '../data'
import { BidiText } from './BidiText'
import { exStrings } from '../strings'
import { exerciseCaption } from '../text'

export interface ExerciseRowProps {
  exercise: ExerciseDef
  best?: BestSet
  href?: string
  onClick?: () => void
  /** Extra trailing content (e.g. "3 days ago" in the picker). */
  trailing?: ReactNode
  chevron?: boolean
}

export function ExerciseRow({ exercise, best, href, onClick, trailing, chevron }: ExerciseRowProps) {
  const L = useL()
  const c = useStrings(common)
  const t = useStrings(exStrings)
  const caption = exerciseCaption(exercise, c)

  const body = (
    <>
      <span className="flex min-w-0 flex-1 flex-col py-2">
        <span className="text-body text-ink">
          <BidiText text={L.text(exercise.name)} />
        </span>
        <span className="text-caption text-ink-2">
          {exercise.custom ? `${t.custom} · ${caption}` : caption}
        </span>
      </span>
      {best && <BestSetBadge best={best} exercise={exercise} label={t.lastBest} />}
      {trailing}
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

/** "82.5 kg × 8" · "+10 kg × 8" · "12 reps" · "1:00". */
export function BestSetBadge({ best, exercise, label }: { best: BestSet; exercise: ExerciseDef; label: string }) {
  const c = useStrings(common)
  let value: ReactNode
  if (exercise.logType === 'duration' && best.durationSec) {
    value = <Duration seconds={best.durationSec} />
  } else if (exercise.logType === 'bodyweight_reps' && !best.weightKg) {
    value = <Num value={best.reps} unit={c.reps} />
  } else {
    value = (
      <bdi dir="ltr" className="num whitespace-nowrap">
        <Weight kg={best.weightKg} sign={exercise.logType === 'bodyweight_reps'} />
        <span className="text-ink-3"> × </span>
        <Num value={best.reps} />
      </bdi>
    )
  }
  return (
    <span className="shrink-0 text-caption text-ink-2 [&_bdi]:text-ink-2">
      <span className="sr-only">{label}: </span>
      {value}
    </span>
  )
}
