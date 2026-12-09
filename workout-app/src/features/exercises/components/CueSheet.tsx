/**
 * Bottom sheet for a cue's "?" — the cue as its title, "cue 3 of 7" under it, the diagram
 * (ui/diagrams/DiagramView), the explanation in reading paragraphs ("Self-check:" leads get their
 * own paragraph), and previous / next cue buttons pinned at the bottom. Controlled: open /
 * onOpenChange. Escape, the close button, a swipe down, tapping outside and Android back close it
 * (the app's Sheet); focus stays inside while it is open.
 *
 * Large text (the screen is under 21 rem wide, features/timer useLargeText): the fixed header
 * keeps only the close button and the cue becomes the first line of the scrolling body, and the
 * footer is two icon buttons around "cue 3 of 7". The pinned parts then never squeeze the
 * explanation into a strip.
 *
 *   <CueSheet exerciseId={id} cue={cue} open={open} onOpenChange={setOpen} />
 *   <CueSheet exerciseId={id} cue={cue} cues={filtered} open={open} onOpenChange={setOpen} />  // step through a given list
 */
import { useEffect, useRef, useState } from 'react'
import type { RichCue } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { useLargeText } from '@/features/timer/api'
import { useL, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { DiagramView } from '@/ui/diagrams/DiagramView'
import { IconButton } from '@/ui/IconButton'
import { CaretLeftIcon, CaretRightIcon, DirIcon } from '@/ui/icons'
import { Sheet } from '@/ui/Sheet'
import { exStrings } from '../strings'
import { detailParagraphs } from '../text'
import { BidiText } from './BidiText'

export interface CueSheetProps {
  exerciseId: string
  /** The cue to explain (null keeps the sheet's last content while it animates out). */
  cue: RichCue | null
  open: boolean
  onOpenChange: (open: boolean) => void
  /** The list previous / next steps through. Default: the exercise's rich cues. */
  cues?: RichCue[]
}

export function CueSheet({ exerciseId, cue, open, onOpenChange, cues }: CueSheetProps) {
  const t = useStrings(exStrings)
  const L = useL()
  const large = useLargeText()
  const list = cues ?? getBuiltinExercise(exerciseId)?.content?.richCues ?? []

  // The cue on screen: follows the prop (a row was tapped), then prev / next move it.
  // It survives `cue` turning null so the content stays put while the sheet slides away.
  const [shown, setShown] = useState<RichCue | null>(cue)
  const [seen, setSeen] = useState({ cue, open })
  if (seen.cue !== cue || seen.open !== open) {
    setSeen({ cue, open })
    if (cue && (cue !== seen.cue || (open && !seen.open))) setShown(cue)
  }

  const index = shown ? list.findIndex((c) => c.id === shown.id) : -1
  const count = list.length
  const prev = index > 0 ? list[index - 1] : null
  const next = index >= 0 && index < count - 1 ? list[index + 1] : null
  const nav = index >= 0 && count > 1

  // Back to the top of the text when stepping to another cue.
  const top = useRef<HTMLDivElement>(null)
  useEffect(() => {
    top.current?.scrollIntoView({ block: 'nearest' })
  }, [shown?.id])

  // Stepping onto the first / last cue disables the button that was pressed; focus moves to the
  // other one instead of falling out of the sheet.
  const prevButton = useRef<HTMLButtonElement>(null)
  const nextButton = useRef<HTMLButtonElement>(null)
  const go = (c: RichCue | null, from: 'prev' | 'next') => {
    if (!c) return
    select()
    setShown(c)
    const at = list.findIndex((x) => x.id === c.id)
    const edge = from === 'next' ? at >= count - 1 : at <= 0
    if (!edge) return
    const pressed = from === 'next' ? nextButton : prevButton
    const other = from === 'next' ? prevButton : nextButton
    requestAnimationFrame(() => {
      const active = document.activeElement
      if (!active || active === document.body || active === pressed.current) other.current?.focus()
    })
  }

  const text = shown ? L.text(shown.text) : ''
  const paragraphs = shown ? detailParagraphs(L.text(shown.detail)) : []

  const prevIcon = <DirIcon icon={CaretLeftIcon} size={20} weight="bold" />
  const nextIcon = <DirIcon icon={CaretRightIcon} size={20} weight="bold" />

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      // The dialog is always named by the cue; at large text it is read from here but shown in the body.
      title={<BidiText text={text} />}
      hideTitle={large}
      description={nav ? t.cueOf(index + 1, count) : undefined}
      footer={
        !nav ? undefined : large ? (
          <nav aria-label={t.cueNav} className="flex items-center gap-2">
            <IconButton
              ref={prevButton}
              variant="secondary"
              label={t.prevCue}
              icon={prevIcon}
              disabled={!prev}
              onClick={() => go(prev, 'prev')}
            />
            {/* Caption size: two lines of it still fit beside the buttons at 200 % text. */}
            <p className="min-w-0 flex-1 text-center text-caption text-ink-2 [text-wrap:balance]">{t.cueOf(index + 1, count)}</p>
            <IconButton
              ref={nextButton}
              variant="secondary"
              label={t.nextCue}
              icon={nextIcon}
              disabled={!next}
              onClick={() => go(next, 'next')}
            />
          </nav>
        ) : (
          <nav aria-label={t.cueNav} className="flex gap-3">
            {/* Short visible words ("הקודם"); the counter above says which cue. Named in full. */}
            <Button
              ref={prevButton}
              variant="secondary"
              aria-label={t.prevCue}
              className="min-w-0 flex-1 whitespace-nowrap"
              disabled={!prev}
              icon={prevIcon}
              onClick={() => go(prev, 'prev')}
            >
              {t.prevShort}
            </Button>
            <Button
              ref={nextButton}
              variant="secondary"
              aria-label={t.nextCue}
              className="min-w-0 flex-1 whitespace-nowrap"
              disabled={!next}
              iconEnd={nextIcon}
              onClick={() => go(next, 'next')}
            >
              {t.nextShort}
            </Button>
          </nav>
        )
      }
    >
      <div ref={top} className="scroll-mt-4" />
      {/* Announces the new cue when previous / next replaces the content under the buttons. */}
      <p className="sr-only" aria-live="polite">
        {nav && seen.cue !== shown ? `${t.cueOf(index + 1, count)}: ${text}` : ''}
      </p>
      {shown && (
        <div key={shown.id} className="flex flex-col gap-5 pb-2">
          {large && (
            // The dialog's (screen-reader) title says the same; this is its visible copy.
            <p aria-hidden className="text-title text-ink">
              <BidiText text={text} />
            </p>
          )}
          {shown.diagram && (
            <DiagramView spec={shown.diagram} exerciseId={exerciseId} label={text} size={340} className="pt-1" />
          )}
          <div className="flex flex-col gap-3">
            {paragraphs.map((p, i) => (
              <p key={i} className="text-body text-ink">
                {p.lead && <span className="font-semibold">{p.lead} </span>}
                <BidiText text={p.body} />
              </p>
            ))}
          </div>
        </div>
      )}
    </Sheet>
  )
}

export default CueSheet
