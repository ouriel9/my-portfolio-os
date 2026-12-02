/**
 * CONTRACT (owned by the exercises module): technique panel for one exercise —
 * the 3D demo viewer (lazy) + setup / execution / cues / mistakes / notes.
 * `compact` is used inside the workout screen's sheet (shorter viewer, cues first).
 *
 *   <ExerciseTechnique exerciseId="barbell-bench-press" />            // exercise page
 *   <ExerciseTechnique exerciseId={id} compact />                      // inside a <Sheet> (bleeds to its edges)
 *
 * Text is rendered immediately; the 3D viewer loads lazily in a reserved box and
 * never blocks reading. Full mode adds defaults, alternatives and references.
 */
import { useId, useState, type ReactNode } from 'react'
import type { ExerciseDef } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { routes } from '@/app/routes'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { CaretDownIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { Weight } from '@/ui/Weight'
import { useExerciseById } from '../hooks'
import { exStrings } from '../strings'
import { exerciseCaption, noteParagraphs, parseTempo, splitLead, sourceLabel } from '../text'
import { BidiText } from './BidiText'
import { PersonalSection } from './ExercisePrefs'
import { TechniqueViewer } from './TechniqueViewer'

export function ExerciseTechnique({ exerciseId, compact }: { exerciseId: string; compact?: boolean }) {
  const exercise = useExerciseById(exerciseId)
  if (exercise === null) return null
  if (!exercise) {
    return (
      <SkeletonGroup className="px-4">
        <SkeletonText lines={4} />
      </SkeletonGroup>
    )
  }
  return <TechniqueBody exercise={exercise} compact={compact} />
}

function TechniqueBody({ exercise, compact }: { exercise: ExerciseDef; compact?: boolean }) {
  const t = useStrings(exStrings)
  const L = useL()
  const content = exercise.content
  const cues = L.list(content?.cues)
  const setup = L.list(content?.setup)
  const execution = L.list(content?.execution)
  const mistakes = L.list(content?.mistakes)
  const breathing = L.text(content?.breathing)
  const notes = L.text(content?.notes)
  const hasText = cues.length + setup.length + execution.length + mistakes.length > 0 || !!breathing || !!notes

  const cuesBlock = cues.length > 0 && (
    <TextBlock title={t.cues}>
      <ul role="list">
        {cues.map((c, i) => (
          <Item key={i}>
            <span className="text-title text-ink">
              <BidiText text={c} />
            </span>
          </Item>
        ))}
      </ul>
    </TextBlock>
  )

  return (
    <div className={cn('flex flex-col', compact && '-mx-4')}>
      {compact && cuesBlock}
      <TechniqueViewer key={`${exercise.id}:${exercise.animation ?? ''}`} exercise={exercise} compact={compact} className={cn('px-4', compact && 'mt-6')} />
      <PersonalSection exercise={exercise} className="mt-6" />
      {!compact && cuesBlock}
      {setup.length > 0 && <Steps title={t.setup} items={setup} />}
      {execution.length > 0 && <Steps title={t.execution} items={execution} />}
      {mistakes.length > 0 && (
        <TextBlock title={t.mistakes}>
          <ul role="list">
            {mistakes.map((text, i) => {
              const [lead, rest] = splitLead(text)
              return (
                <Item key={i}>
                  <p className="text-body text-ink-2">
                    {lead && (
                      <span className="font-semibold text-ink">
                        <BidiText text={lead} />{' '}
                      </span>
                    )}
                    <BidiText text={rest} />
                  </p>
                </Item>
              )
            })}
          </ul>
        </TextBlock>
      )}
      {breathing && (
        <TextBlock title={t.breathing}>
          <p className="border-y border-line px-4 py-3 text-body text-ink">
            <BidiText text={breathing} />
          </p>
        </TextBlock>
      )}
      <Tempo tempo={content?.tempo} />
      {notes && <Notes text={notes} compact={compact} />}
      {!hasText && <p className="mt-6 px-4 text-body text-ink-2">{t.noContent}</p>}
      {!compact && <Defaults exercise={exercise} />}
      {!compact && <Alternatives exercise={exercise} />}
      {!compact && content?.sources && content.sources.length > 0 && <References sources={content.sources} />}
    </div>
  )
}

/** Coaching notes: paragraphs with their bold lead; long notes collapse after the first paragraphs. */
function Notes({ text, compact }: { text: string; compact?: boolean }) {
  const t = useStrings(exStrings)
  const paragraphs = noteParagraphs(text)
  const [open, setOpen] = useState(false)
  const id = useId()
  // Show whole paragraphs up to ~360 characters, at least one.
  let shown = 0
  let chars = 0
  for (const p of paragraphs) {
    if (shown > 0 && chars + p.body.length > 360) break
    chars += p.body.length + (p.lead?.length ?? 0)
    shown++
  }
  const collapsible = shown < paragraphs.length
  const visible = open || !collapsible ? paragraphs : paragraphs.slice(0, shown)
  return (
    <TextBlock title={t.notes}>
      <div className="flex flex-col gap-3 border-y border-line px-4 py-3">
        <div id={id} className={cn('flex flex-col gap-3', compact && 'gap-2')}>
          {visible.map((p, i) => (
            <p key={i} className="text-body text-ink">
              {p.lead && (
                <span className="font-semibold">
                  <BidiText text={p.lead} />{' '}
                </span>
              )}
              <BidiText text={p.body} />
            </p>
          ))}
        </div>
        {collapsible && (
          <Button
            variant="ghost"
            aria-expanded={open}
            aria-controls={id}
            className="-mx-4 self-start"
            iconEnd={<CaretDownIcon className={cn('transition-transform duration-moderate', open && 'rotate-180')} />}
            onClick={() => setOpen((o) => !o)}
          >
            {open ? t.showLess : t.showMore}
          </Button>
        )}
      </div>
    </TextBlock>
  )
}

/* ───────────────────────── building blocks ───────────────────────── */

function TextBlock({ title, children, className }: { title: ReactNode; children: ReactNode; className?: string }) {
  const id = useId()
  return (
    <section aria-labelledby={id} className={cn('mt-6', className)}>
      <h2 id={id} className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
        {title}
      </h2>
      <div className="[&>ul]:border-y [&>ul]:border-line">{children}</div>
    </section>
  )
}

/** One row of a text list: padded, hairline below (inset to the text column). */
function Item({ children, marker }: { children: ReactNode; marker?: ReactNode }) {
  return (
    <li
      className={cn(
        'relative flex gap-3 px-4 py-3',
        "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:h-px after:bg-line after:content-['']",
        marker ? 'after:start-13' : 'after:start-4',
        'last:after:hidden',
      )}
    >
      {marker}
      <div className="min-w-0 flex-1">{children}</div>
    </li>
  )
}

function Steps({ title, items }: { title: string; items: string[] }) {
  return (
    <TextBlock title={title}>
      <ol role="list">
        {items.map((text, i) => (
          <Item
            key={i}
            marker={
              <span aria-hidden className="w-6 shrink-0 pt-px text-center text-label text-ink-3">
                <Num value={i + 1} />
              </span>
            }
          >
            <p className="text-body text-ink">
              <BidiText text={text} />
            </p>
          </Item>
        ))}
      </ol>
    </TextBlock>
  )
}

function Tempo({ tempo }: { tempo?: string }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const locale = useLocale()
  if (!tempo) return null
  const parsed = parseTempo(tempo)
  // The explanation is authored in English only; Hebrew shows the structured part.
  if (!parsed) {
    if (locale !== 'en') return null
    return (
      <TextBlock title={t.tempo}>
        <p className="border-y border-line px-4 py-3 text-body text-ink">{tempo}</p>
      </TextBlock>
    )
  }
  return (
    <TextBlock title={t.tempo}>
      <div className="flex flex-col gap-2 border-y border-line px-4 py-3">
        <Num value={parsed.code} condensed className="text-title font-bold text-ink" />
        <p className="flex flex-wrap gap-x-3 gap-y-1 text-caption text-ink-2">
          {parsed.parts.map((sec, i) => (
            <span key={i} className="inline-flex items-baseline gap-1">
              <Num value={sec} unit={c.sec} className="text-ink" />
              <span>{t.tempoParts[i]}</span>
            </span>
          ))}
        </p>
        {locale === 'en' && parsed.explanation && <p className="text-body text-ink">{parsed.explanation}</p>}
      </div>
    </TextBlock>
  )
}

function Defaults({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  return (
    <ListGroup title={t.defaults} className="mt-6">
      <ListRow
        label={t.repRange}
        detail={<Num value={`${exercise.repRange[0]}–${exercise.repRange[1]}`} />}
      />
      <ListRow label={t.rest} detail={<Duration seconds={exercise.restSec} />} />
      {exercise.logType !== 'duration' && exercise.equipment !== 'bodyweight' && (
        <ListRow label={t.increment} detail={<Weight kg={exercise.incrementKg} />} />
      )}
      {exercise.perHand && <ListRow label={t.perHand} />}
    </ListGroup>
  )
}

function Alternatives({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const L = useL()
  const alts = (exercise.alternatives ?? []).map(getBuiltinExercise).filter((a): a is ExerciseDef => !!a)
  if (!alts.length) return null
  return (
    <ListGroup title={t.alternatives} className="mt-6">
      {alts.map((a) => (
        <ListRow
          key={a.id}
          label={<BidiText text={L.text(a.name)} />}
          description={exerciseCaption(a, c)}
          href={routes.exercise(a.id)}
        />
      ))}
    </ListGroup>
  )
}

function References({ sources }: { sources: string[] }) {
  const t = useStrings(exStrings)
  const [open, setOpen] = useState(false)
  const id = useId()
  return (
    <section className="mt-6">
      <ul role="list" className="border-y border-line">
        <li>
          <button
            type="button"
            aria-expanded={open}
            aria-controls={id}
            onClick={() => setOpen((o) => !o)}
            className="flex min-h-14 w-full items-center gap-3 px-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
          >
            <span className="flex-1 text-body text-ink">{t.references}</span>
            <span className="sr-only">{t.referencesCount(sources.length)}</span>
            <Num value={sources.length} className="text-body text-ink-2" />
            <CaretDownIcon
              aria-hidden
              size={20}
              className={cn('shrink-0 text-ink-3 transition-transform duration-moderate', open && 'rotate-180')}
            />
          </button>
        </li>
      </ul>
      <div
        id={id}
        className={cn('grid transition-[grid-template-rows] duration-moderate', open ? 'grid-rows-[1fr]' : 'grid-rows-[0fr]')}
      >
        <div className="min-h-0 overflow-hidden" inert={!open}>
          <ol role="list" className="flex flex-col py-2">
            {sources.map((url) => (
              <li key={url}>
                <a
                  href={url}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="flex min-h-11 items-center px-4 text-caption text-ink-2 underline decoration-line underline-offset-4 active:text-ink"
                >
                  <bdi dir="ltr" className="truncate">
                    {sourceLabel(url)}
                  </bdi>
                </a>
              </li>
            ))}
          </ol>
        </div>
      </div>
    </section>
  )
}
