/**
 * CONTRACT (owned by the exercises module): an exercise's technique, in two shapes.
 *
 *   <ExerciseTechnique exerciseId={id} />    // the workout screen's sheet (bleeds to its edges)
 *
 * The sheet: the setup card and the cues first, a shorter 3D viewer, the personal note, then
 * setup / execution / mistakes / breathing / tempo / notes, each under its label. Text renders at
 * once; the 3D viewer loads lazily in a reserved box and never blocks reading.
 *
 * The bodies below carry no heading of their own, for the exercise page's collapsible sections
 * (and the sheet's labelled blocks): StepList, MistakeList, BreathingText, TempoBody, CoachNotes,
 * DefaultsList, AlternativesList, SourceList.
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
import { SetupCardView } from './SetupCardView'
import { TechniqueViewer } from './TechniqueViewer'

export function ExerciseTechnique({ exerciseId }: { exerciseId: string }) {
  const exercise = useExerciseById(exerciseId)
  if (exercise === null) return null
  if (!exercise) {
    return (
      <SkeletonGroup>
        <SkeletonText lines={4} />
      </SkeletonGroup>
    )
  }
  return <TechniqueSheetBody exercise={exercise} />
}

function TechniqueSheetBody({ exercise }: { exercise: ExerciseDef }) {
  const t = useStrings(exStrings)
  const L = useL()
  const content = exercise.content
  const cues = L.list(content?.cues)
  const richCount = content?.richCues?.length ?? 0
  const setup = L.list(content?.setup)
  const execution = L.list(content?.execution)
  const mistakes = L.list(content?.mistakes)
  const breathing = L.text(content?.breathing)
  const tempo = L.text(content?.tempo)
  const notes = L.text(content?.notes)
  const hasText = richCount + cues.length + setup.length + execution.length + mistakes.length > 0 || !!breathing || !!notes
  const framed = 'border-y border-line'

  return (
    <div className="-mx-4 flex flex-col">
      {/* Where someone standing at the machine looks first: pulley height, seat, their own numbers. */}
      <SetupCardView exerciseId={exercise.id} />
      {richCount + cues.length > 0 && (
        <TextBlock title={t.cues}>
          <RichCues exerciseId={exercise.id} cues={content?.richCues} />
        </TextBlock>
      )}
      <TechniqueViewer key={`${exercise.id}:${exercise.animation ?? ''}`} exercise={exercise} compact className="mt-6 px-4" />
      <PersonalSection exercise={exercise} className="mt-6" />
      {setup.length > 0 && (
        <TextBlock title={t.setup}>
          <StepList items={setup} />
        </TextBlock>
      )}
      {execution.length > 0 && (
        <TextBlock title={t.execution}>
          <StepList items={execution} />
        </TextBlock>
      )}
      {mistakes.length > 0 && (
        <TextBlock title={t.mistakes}>
          <MistakeList items={mistakes} className={framed} />
        </TextBlock>
      )}
      {breathing && (
        <TextBlock title={t.breathing}>
          <BreathingText text={breathing} className={framed} />
        </TextBlock>
      )}
      {tempo && (
        <TextBlock title={parseTempo(tempo) ? t.tempoSeconds : t.tempo}>
          <TempoBody tempo={tempo} className={framed} />
        </TextBlock>
      )}
      {notes && (
        <TextBlock title={t.notes}>
          <CoachNotes text={notes} compact className={framed} />
        </TextBlock>
      )}
      {!hasText && <p className="mt-6 px-4 text-body text-ink-2">{t.noContent}</p>}
    </div>
  )
}

/* ───────────────────────── bodies (no heading) ───────────────────────── */

/** Numbered steps (setup, execution), hairlines inset to the text column. */
export function StepList({ items, className }: { items: string[]; className?: string }) {
  return (
    <ol role="list" className={className}>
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
  )
}

/** Common mistakes: each with its bold lead ("Arching the back."). */
export function MistakeList({ items, className }: { items: string[]; className?: string }) {
  return (
    <ul role="list" className={className}>
      {items.map((text, i) => {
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
  )
}

export function BreathingText({ text, className }: { text: string; className?: string }) {
  return (
    <p className={cn('px-4 py-3 text-body text-ink', className)}>
      <BidiText text={text} />
    </p>
  )
}

/** "3-1-1-0" as four phases with their seconds, then the explanation; free text as it is. */
export function TempoBody({ tempo, className }: { tempo: string; className?: string }) {
  const t = useStrings(exStrings)
  const parsed = parseTempo(tempo)
  if (!parsed) {
    return (
      <p className={cn('px-4 py-3 text-body text-ink', className)}>
        <BidiText text={tempo} />
      </p>
    )
  }
  return (
    <div className={cn('@container flex flex-col gap-3 px-4 py-3', className)}>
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
  )
}

/** Coaching notes: paragraphs with their bold lead; long notes collapse after the first paragraphs. */
export function CoachNotes({ text, compact, className }: { text: string; compact?: boolean; className?: string }) {
  const t = useStrings(exStrings)
  const paragraphs = noteParagraphs(text)
  const [open, setOpen] = useState(false)
  const id = useId()
  const preview = notePreview(paragraphs, 280)
  const collapsible = preview !== paragraphs
  const visible = open ? paragraphs : preview
  return (
    <div className={cn('flex flex-col gap-3 px-4 py-3', className)}>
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
  )
}

/** Rep range, rest, the weight step and per-hand logging. */
export function DefaultsList({ exercise, title, bare }: { exercise: ExerciseDef; title?: ReactNode; bare?: boolean }) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const units = useUnits()
  const unit = useUnitLabel()
  const hold = exercise.logType === 'duration'
  return (
    <ListGroup title={title} bare={bare}>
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

/** The built-in alternatives of an exercise (links to their pages). */
export function alternativesOf(exercise: ExerciseDef): ExerciseDef[] {
  return (exercise.alternatives ?? []).map(getBuiltinExercise).filter((a): a is ExerciseDef => !!a)
}

export function AlternativesList({ exercise, title, bare }: { exercise: ExerciseDef; title?: ReactNode; bare?: boolean }) {
  const c = useStrings(common)
  const L = useL()
  const alts = alternativesOf(exercise)
  if (!alts.length) return null
  return (
    <ListGroup title={title} bare={bare}>
      {alts.map((a) => (
        <ListRow key={a.id} label={<BidiText text={L.text(a.name)} />} description={exerciseCaption(a, c)} href={routes.exercise(a.id)} />
      ))}
    </ListGroup>
  )
}

/** The research behind the technique text: one link per source (opens outside the app). */
export function SourceList({ sources }: { sources: string[] }) {
  return (
    <ol role="list" className="flex flex-col">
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
  )
}

/* ───────────────────────── building blocks ───────────────────────── */

function TextBlock({ title, children }: { title: ReactNode; children: ReactNode }) {
  const id = useId()
  return (
    <section aria-labelledby={id} className="mt-6">
      <h2 id={id} className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
        {title}
      </h2>
      {children}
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
