/**
 * Tennis on the watch (design §5.7): every score on a phone screen goes through here, one LTR
 * isolate with one span per set ("6–4 3–6 10–8"). Without the isolate a Hebrew line shows "6–4"
 * as "4–6" (an en dash between two numbers is neutral, and in an RTL paragraph those runs read
 * right to left) and the sets in reverse order.
 */
import { Fragment } from 'react'
import { formatScoreDisplay, formatSet, scoreTokens } from '@/core/tennisScore'
import type { TennisSetRow } from '@/core/types'
import { cn } from '@/ui/cn'

/** The score as text, for an accessible name or a share line: en dashes, owner first. */
export const scoreText = (score: string) => formatScoreDisplay(score)

/** One set as the per-set rows show it: "6–4", "7–6 (5)", a match tiebreak "10–8". */
export const setText = (row: TennisSetRow) => formatScoreDisplay(formatSet(row)).replace(/\((\d+)\)$/, ' ($1)')

export function ScoreText({ score, className }: { score: string; className?: string }) {
  const tokens = scoreTokens(score)
  return (
    <bdi dir="ltr" data-score="" className={cn('tabular-nums', className)}>
      {tokens.map((token, i) => (
        <Fragment key={i}>
          {i > 0 && ' '}
          {/* A set never breaks at its dash; a long typed score still wraps between sets. */}
          <span data-score-token="" className="whitespace-nowrap">
            {token}
          </span>
        </Fragment>
      ))}
    </bdi>
  )
}
