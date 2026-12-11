/**
 * CONTRACT (owned by the exercises module): technique panel for one exercise —
 * a one-line setup summary (pulley in words + the lifter's numbers), the 3D demo viewer (lazy),
 * the setup card + "my numbers" (pulley hole, seat…), the personal
 * note, the rich cues ("?" → explanation sheet with a diagram), then setup / execution /
 * mistakes / notes.
 * `compact` is used inside the workout screen's sheet (setup card and cues first, shorter viewer).
 *
 *   <ExerciseTechnique exerciseId="barbell-bench-press" />            // exercise page
 *   <ExerciseTechnique exerciseId={id} compact />                      // inside a <Sheet> (bleeds to its edges)
 *
 * Text is rendered immediately; the 3D viewer loads lazily in a reserved box and
 * never blocks reading. Full mode adds defaults, alternatives and references.
 */
import { useId, useState, type ReactNode } from 'react'
import type { ExerciseDef } from '@/core/types'
import { stepFor } from '@/core/units'
import { getBuiltinExercise } from '@/data/library'
import { routes } from '@/app/routes'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { CaretDownIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { SkeletonGroup, SkeletonText } from '@/ui/Skeleton'
import { useUnitLabel, useUnits } from '@/ui/units'
import { useExerciseById } from '../hooks'
import { exStrings } from '../strings'
import { exerciseCaption, noteParagraphs, notePreview, parseTempo, splitLead, sourceLabel } from '../text'
import { BidiText } from './BidiText'
import { PersonalSection } from './ExercisePrefs'
import { RichCues } from './RichCues'
import { SetupCardView, SetupSummary } from './SetupCardView'
import { TechniqueViewer } from './TechniqueViewer'

export function ExerciseTechnique({ exerciseId, compact }: { exerciseId: string; compact?: boolean }) {
  const exercise = useExerciseById(exerciseId)
  if (exercise === null) return null
  if (!exercise) {
    return (
      <SkeletonGroup className={compact ? undefined : 'px-4'}>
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
  const richCount = content?.richCues?.length ?? 0
  const setup = L.list(content?.setup)
  const execution = L.list(content?.execution)
  const mistakes = L.list(content?.mistakes)
  const breathing = L.text(content?.breathing)
  const notes = L.text(content?.notes)
  const hasText = richCount + cues.length + setup.length + execution.length + mistakes.length > 0 || !!breathing || !!notes

  // Cues are short imperatives: numbered rows, each opening its "?" explanation sheet
  // (flat v1 cues without "?" for an exercise that has no cue file yet).
  const cuesBlock = richCount + cues.length > 0 && (
    <TextBlock title={t.cues}>
      <RichCues exerciseId={exercise.id} cues={content?.richCues} />
    </TextBlock>
  )
  // Where someone standing at the machine looks first: pulley height, seat, their own numbers.
  const setupBlock = <SetupCardView exerciseId={exercise.id} className={compact ? undefined : 'mt-6'} />

  return (
    <div className={cn('flex flex-col', compact && '-mx-4')}>
      {compact && setupBlock}
      {compact && cuesBlock}
      {/* The pulley and the lifter's own numbers before the viewer, so they show without scrolling. */}
      {!compact && <SetupSummary exerciseId={exercise.id} className="mx-4 mb-3" />}
      <TechniqueViewer key={`${exercise.id}:${exercise.animation ?? ''}`} exercise={exercise} compact={compact} className={cn('px-4', compact && 'mt-6')} />
      {!compact && setupBlock}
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
      <Tempo tempo={L.text(content?.tempo)} />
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
  const preview = notePreview(paragraphs, 280)
  const collapsible = preview !== paragraphs
  const visible = open ? paragraphs : preview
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

function TextBlock({
  title,
  children,
  className,
  tight,
}: {
  title: ReactNode
  children: ReactNode
  className?: string
  /** First block of a sheet: no top gap and no 44 px heading row above the label. */
  tight?: boolean
}) {
  const id = useId()
  return (
    <section aria-labelledby={id} className={cn(tight ? 'mt-2' : 'mt-6', className)}>
      <h2 id={id} className={cn('flex items-end px-4 pb-1 text-label text-ink-2', !tight && 'min-h-11')}>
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
  if (!tempo) return null
  const parsed = parseTempo(tempo)
  if (!parsed) {
    return (
      <TextBlock title={t.tempo}>
        <p className="border-y border-line px-4 py-3 text-body text-ink">
          <BidiText text={tempo} />
        </p>
      </TextBlock>
    )
  }
  return (
    <TextBlock title={t.tempoSeconds}>
      <div className="@container flex flex-col gap-3 border-y border-line px-4 py-3">
        {/* Four phases in a row; when the row is narrow for the text size (large text) they
            take two rows of two, so a label is never broken mid-word. */}
        <ol role="list" aria-label={parsed.code} className="grid grid-cols-2 gap-x-2 gap-y-3 @[18rem]:grid-cols-4">
          {parsed.parts.map((sec, i) => (
            // items-start: digit and label share the column's reading-start edge. Without it the
            // digit's LTR isolate stretches and sits at the left while a Hebrew label sits at the right.
            <li key={i} className="flex min-w-0 flex-col items-start">
              <Num value={sec} condensed className="text-title font-bold text-ink" />
              <span className="max-w-full break-words text-caption text-ink-2">{t.tempoParts[i]}</span>
            </li>
          ))}
        </ol>
        {parsed.explanation && (
          <p className="text-body text-ink">
            <BidiText text={parsed.explanation} />
          </p>
        )}
      </div>
    </TextBlock>
  )
}

function Defaults({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const hold = exercise.logType === 'duration'
  return (
    <ListGroup title={t.defaults} className="mt-6">
      <ListRow
        label={hold ? t.holdRange : t.repRange}
        detail={<Num value={`${exercise.repRange[0]}–${exercise.repRange[1]}`} unit={hold ? c.sec : undefined} />}
      />
      <ListRow label={t.rest} detail={<Duration seconds={exercise.restSec} />} />
      {exercise.logType !== 'duration' && exercise.equipment !== 'bodyweight' && (
        // The step ± and suggestions use in the display unit (a stored 2.5 kg steps by 5 lb, not 5.5).
        <ListRow label={t.increment} detail={<Num value={stepFor(units, exercise.incrementKg)} unit={unit} />} />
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
