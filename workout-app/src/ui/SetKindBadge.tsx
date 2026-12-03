/**
 * SetKindBadge — the "set" column cell: the set number for working sets, the localised
 * letter for warm-up / drop / failure (he: ח / ד / כ, en: W / D / F). Neutral colours:
 * the letter is the code; red stays reserved for PRs. Full name goes to screen readers.
 *
 *   <SetKindBadge kind="normal" number={2} />   // "2"
 *   <SetKindBadge kind="warmup" />              // "ח" / "W"
 *   <button onClick={openKindSheet}><SetKindBadge kind={set.kind} number={n} /></button>
 */
import type { SetKind } from '@/core/types'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { cn } from './cn'

export interface SetKindBadgeProps {
  kind: SetKind
  /** 1-based number shown for working sets. */
  number?: number
  /** Completed sets show full-contrast ink. */
  done?: boolean
  className?: string
}

export function SetKindBadge({ kind, number, done, className }: SetKindBadgeProps) {
  const t = useStrings(common)
  const letter = t.setKindShort[kind]
  const isNormal = kind === 'normal'
  return (
    <span
      aria-label={isNormal ? `${t.set} ${number ?? ''}`.trim() : t.setKinds[kind]}
      className={cn(
        'inline-grid size-8 shrink-0 place-items-center rounded-sm text-label font-bold num-condensed',
        isNormal ? 'text-ink-2' : 'bg-tonal text-ink',
        done && isNormal && 'text-ink',
        className,
      )}
    >
      <span aria-hidden>{isNormal ? (number ?? '') : letter}</span>
    </span>
  )
}
