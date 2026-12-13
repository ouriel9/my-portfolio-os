/**
 * Technique cues as numbered rows; each row is one 44 px+ button ("?" at its end, aria-label
 * "הסבר: <cue>") that opens <CueSheet> with the explanation and diagram, where previous / next
 * step through the list. Falls back to the flat v1 cue list (content.cues, no "?") for an
 * exercise without rich cues. No heading of its own: the caller titles the section.
 *
 *   <RichCues exerciseId="cable-reverse-fly" />                // reads the library content
 *   <RichCues exerciseId={id} cues={cues} limit={3} />         // explicit list / first n + "show all"
 *   <RichCues exerciseId={id} compact />                       // tighter rows (focus details)
 *   {hasCues(id) && <Section title="טכניקה"><RichCues exerciseId={id} /></Section>}
 *
 * It renders nothing for an exercise without cues (every custom exercise): a caller that titles
 * the list asks `hasCues` first, so no heading stands over an empty section.
 */
import { useEffect, useRef, useState } from 'react'
import type { RichCue } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { CaretDownIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { exStrings } from '../strings'
import { BidiText } from './BidiText'
import { CueSheet } from './CueSheet'

export interface RichCuesProps {
  exerciseId: string
  /** Overrides the library's cues (e.g. a filtered list). */
  cues?: RichCue[]
  /** Show only the first n cues (compact contexts), with a "show all" button. */
  limit?: number
  /** Compact rows (focus mode details). */
  compact?: boolean
  /** No hairlines above and below the list (inside a Collapsible panel). */
  bare?: boolean
  className?: string
}

/** Whether <RichCues> shows anything for the exercise (rich cues, or the flat v1 list). */
export function hasCues(exerciseId: string): boolean {
  const content = getBuiltinExercise(exerciseId)?.content
  return !!(content?.richCues?.length || content?.cues?.en?.length || content?.cues?.he?.length)
}

/** Hairline under each row, inset to the text column (after the number). */
const HAIRLINE = cn(
  "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:h-px after:bg-line after:content-['']",
  'last:after:hidden',
)

export function RichCues({ exerciseId, cues, limit, compact, bare, className }: RichCuesProps) {
  const t = useStrings(exStrings)
  const L = useL()
  const content = getBuiltinExercise(exerciseId)?.content
  const rich = cues ?? content?.richCues
  const [all, setAll] = useState(false)
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState<RichCue | null>(null)
  // "Show all" removes itself; focus moves to the first cue it revealed.
  const rows = useRef<Array<HTMLElement | null>>([])
  const revealFrom = useRef<number | null>(null)
  useEffect(() => {
    if (!all || revealFrom.current === null) return
    rows.current[revealFrom.current]?.focus()
    revealFrom.current = null
  }, [all])

  const flat = rich?.length ? [] : L.list(content?.cues)
  const total = rich?.length ? rich.length : flat.length
  if (!total) return null
  const cut = limit && limit > 0 && limit < total && !all ? limit : total

  const number = (i: number) => (
    <span aria-hidden className={cn('shrink-0 text-center text-label text-ink-3', compact ? 'w-5' : 'w-6', 'pt-px')}>
      <Num value={i + 1} />
    </span>
  )
  const rowPad = compact ? 'gap-2.5 py-2.5' : 'gap-3 py-3'
  const textClass = cn('min-w-0 flex-1 text-body text-ink [text-wrap:pretty]', !compact && 'font-medium')

  return (
    <div className={className}>
      <ol role="list" className={cn(!bare && 'border-y border-line')}>
        {rich?.length
          ? rich.slice(0, cut).map((c, i) => {
              const text = L.text(c.text)
              return (
                <li key={c.id} className={cn('relative', HAIRLINE, compact ? 'after:start-11' : 'after:start-13')}>
                  <button
                    ref={(el) => {
                      rows.current[i] = el
                    }}
                    type="button"
                    aria-label={t.cueExplain(text)}
                    aria-haspopup="dialog"
                    onClick={() => {
                      setActive(c)
                      setOpen(true)
                    }}
                    className={cn(
                      'flex min-h-11 w-full items-start px-4 text-start outline-offset-[-2px]',
                      'transition-colors duration-fast active:bg-press',
                      rowPad,
                    )}
                  >
                    {number(i)}
                    <span className={textClass}>
                      <BidiText text={text} />
                    </span>
                    {/* The "?" affordance; the whole row is the target. */}
                    <span
                      aria-hidden
                      className="-my-0.5 grid size-7 shrink-0 place-items-center rounded-full border border-control text-label leading-none text-ink-2"
                    >
                      ?
                    </span>
                  </button>
                </li>
              )
            })
          : flat.slice(0, cut).map((text, i) => (
              <li
                key={i}
                ref={(el) => {
                  rows.current[i] = el
                }}
                tabIndex={-1}
                className={cn('relative flex px-4 outline-offset-[-2px]', rowPad, HAIRLINE, compact ? 'after:start-11' : 'after:start-13')}
              >
                {number(i)}
                <span className={textClass}>
                  <BidiText text={text} />
                </span>
              </li>
            ))}
      </ol>
      {cut < total && (
        <Button
          variant="ghost"
          className="mt-1 ms-1"
          aria-expanded={false}
          iconEnd={<CaretDownIcon size={20} />}
          onClick={() => {
            revealFrom.current = cut
            setAll(true)
          }}
        >
          {t.showAllCues(total)}
        </Button>
      )}
      {rich?.length ? <CueSheet exerciseId={exerciseId} cue={active} cues={rich} open={open} onOpenChange={setOpen} /> : null}
    </div>
  )
}

export default RichCues
