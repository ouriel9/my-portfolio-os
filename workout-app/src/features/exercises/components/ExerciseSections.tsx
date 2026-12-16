/**
 * The exercise page's sections: one accordion, every row closed on every visit (nothing is
 * remembered), each with a one-line summary of what it holds. Order: demo, cues, setup + my numbers,
 * setup and execution, mistakes, breathing and tempo, coach notes, muscles, progress, history,
 * records, my note, defaults and alternatives, sources. A section with nothing to show for this
 * exercise is left out (no empty rows); progress, history and records need a logged set.
 *
 *   <ExerciseSections exercise={ex} snapshot={snapshot} initial="history" />
 *
 * `initial` (the old tab URLs /exercises/:id/progress|history|records) opens that one section and
 * scrolls it into view once it is there.
 */
import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import type { ExerciseDef } from '@/core/types'
import { useExercisePrefs } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { hasClip } from '@/demo3d/clip-ids'
import { ExerciseLoop } from '@/demo3d/still/ExerciseLoop'
import { exerciseLoop } from '@/demo3d/still/exerciseLoops'
import { colonOf, useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Collapsible, CollapsibleGroup } from '@/ui/Collapsible'
import { Duration } from '@/ui/Duration'
import { diagramStrings } from '@/ui/diagrams/strings'
import { Num } from '@/ui/Num'
import { Weight } from '@/ui/Weight'
import { Interp } from '@/features/programs/components/Interp'
import { ExerciseHistory } from '@/features/progress/components/ExerciseHistory'
import { ExerciseProgress, useProgressHeadline } from '@/features/progress/components/ExerciseProgress'
import { ExerciseRecords } from '@/features/progress/components/ExerciseRecords'
import { useProgressFormat } from '@/features/progress/format'
import { anatomyStrings } from '../anatomyStrings'
import { exerciseAnatomy, type RegionTarget } from '../anatomyModel'
import { useMuscleColors } from '../hooks'
import { compactSummary } from '../memoKeys'
import { exStrings } from '../strings'
import { setText, type ExerciseSnapshot } from '../summary'
import { noteParagraphs, parseTempo, splitLead } from '../text'
import { useExerciseMemos } from '../useExerciseMemos'
import { ExerciseMuscleList, RegionSheet, rampFor } from './AnatomyPanels'
import { PersonalNote } from './ExercisePrefs'
import {
  AlternativesList,
  alternativesOf,
  BreathingText,
  CoachNotes,
  DefaultsList,
  MistakeList,
  SourceList,
  StepList,
  TempoBody,
} from './ExerciseTechnique'
import { shortDate, SetsRun } from './ExerciseSummaryCard'
import { hasCues, RichCues } from './RichCues'
import { SetupCardView } from './SetupCardView'
import { TechniqueViewer } from './TechniqueViewer'

export type ExerciseSectionId =
  | 'demo'
  | 'cues'
  | 'setup'
  | 'steps'
  | 'mistakes'
  | 'breathing'
  | 'notes'
  | 'muscles'
  | 'progress'
  | 'history'
  | 'records'
  | 'note'
  | 'defaults'
  | 'sources'

/** DOM id of a section (deep links scroll to it). */
export const sectionDomId = (id: ExerciseSectionId) => `exercise-section-${id}`

/** Panel padding: lists end on their own row padding; free content gets 16 px. */
const LIST_PANEL = 'pb-2'

export function ExerciseSections({
  exercise,
  snapshot,
  initial,
  className,
}: {
  exercise: ExerciseDef
  snapshot: ExerciseSnapshot | undefined
  initial?: ExerciseSectionId
  className?: string
}) {
  const t = useStrings(exStrings)
  const ta = useStrings(anatomyStrings)
  const c = useStrings(common)
  const d = useStrings(diagramStrings)
  const L = useL()
  const locale = useLocale()
  const fmt = useProgressFormat()
  const memos = useExerciseMemos(exercise.id)
  const prefs = useExercisePrefs(exercise.id)
  const headline = useProgressHeadline(exercise.id)
  const [open, setOpen] = useState<ReadonlySet<ExerciseSectionId>>(() => new Set(initial ? [initial] : []))
  const trained = !!snapshot?.last
  const name = L.text(exercise.name)

  // The old tab URLs: bring the opened section into view once it exists (it needs the sets), and
  // again while the rows above it settle (the setup line, summaries), until the lifter touches the page.
  const scrolled = useRef(false)
  const target = initial && (['progress', 'history', 'records'].includes(initial) ? trained : true) ? initial : undefined
  useEffect(() => {
    if (!target || scrolled.current) return
    scrolled.current = true
    const go = () => document.getElementById(sectionDomId(target))?.scrollIntoView({ block: 'start' })
    const raf = requestAnimationFrame(go)
    // Re-pinned whenever the page's height changes for 1.5 s (the opened panel loads its rows).
    const ro = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(() => go())
    ro?.observe(document.body)
    const end = window.setTimeout(() => stop(), 1500)
    const stop = () => {
      window.clearTimeout(end)
      cancelAnimationFrame(raf)
      ro?.disconnect()
    }
    const events = ['wheel', 'touchstart', 'pointerdown', 'keydown'] as const
    events.forEach((e) => window.addEventListener(e, stop, { once: true, passive: true }))
    return () => {
      stop()
      events.forEach((e) => window.removeEventListener(e, stop))
    }
  }, [target])

  const content = exercise.content
  const rich = content?.richCues ?? []
  const flatCues = rich.length ? [] : L.list(content?.cues)
  const cueCount = rich.length || flatCues.length
  const setupSteps = L.list(content?.setup)
  const execution = L.list(content?.execution)
  const mistakes = L.list(content?.mistakes)
  const breathing = L.text(content?.breathing)
  const tempo = L.text(content?.tempo)
  const notes = L.text(content?.notes)
  const sources = content?.sources ?? []
  const card = content?.setupCard
  const alternatives = alternativesOf(exercise)
  const bw = exercise.logType === 'bodyweight_reps'
  const timed = exercise.logType === 'duration'

  const rows: Array<{ id: ExerciseSectionId; title: ReactNode; summary?: ReactNode; meta?: ReactNode; leading?: ReactNode; panel?: string; body: ReactNode }> = []

  /* 1 · demo */
  const clip = hasClip(exercise.animation)
  rows.push({
    id: 'demo',
    title: t.sections.demo,
    summary: clip ? t.demoSummary : exercise.custom ? t.noCustomDemo : t.demoStillSummary,
    leading: !open.has('demo') && exerciseLoop(exercise.animation) && (
      <span aria-hidden className="-my-1 shrink-0">
        <ExerciseLoop clipId={exercise.animation} name={name} size={44} />
      </span>
    ),
    body: (
      <div className="px-4 pt-1">
        <TechniqueViewer key={`${exercise.id}:${exercise.animation ?? ''}`} exercise={exercise} muscleList={false} />
      </div>
    ),
  })

  /* 2 · cues */
  if (cueCount > 0 && hasCues(exercise.id))
    rows.push({
      id: 'cues',
      title: t.sections.cues,
      summary: rich.length ? L.text(rich[0].text) : flatCues[0],
      meta: <Num value={cueCount} />,
      panel: LIST_PANEL,
      body: <RichCues exerciseId={exercise.id} cues={content?.richCues} bare />,
    })

  /* 3 · setup and my numbers */
  const pulley = card?.pulley
  const setupParts = compactSummary(pulley ? d.pulleyShort[pulley.height] : null, memos.items, t, colonOf(locale))
  rows.push({
    id: 'setup',
    title: card ? t.sections.setupCard : t.sections.myNumbers,
    summary: setupParts.length ? setupParts.join(' · ') : card?.stance ? L.text(card.stance) : card?.position ? L.text(card.position) : t.myNumbersEmpty,
    panel: LIST_PANEL,
    body: <SetupCardView exerciseId={exercise.id} heading={false} framed={false} />,
  })

  /* 4 · setup and execution steps */
  if (setupSteps.length || execution.length) {
    const both = setupSteps.length > 0 && execution.length > 0
    rows.push({
      id: 'steps',
      title: both ? t.sections.steps : setupSteps.length ? t.setup : t.execution,
      summary: (
        <>
          {setupSteps.length > 0 && <Interp text={t.setupSteps(setupSteps.length)} values={{ n: <Num value={setupSteps.length} /> }} />}
          {both && ' · '}
          {execution.length > 0 && <Interp text={t.executionSteps(execution.length)} values={{ n: <Num value={execution.length} /> }} />}
        </>
      ),
      panel: LIST_PANEL,
      body: (
        <>
          {setupSteps.length > 0 && (
            <>
              {both && <SubHeading>{t.setup}</SubHeading>}
              <StepList items={setupSteps} />
            </>
          )}
          {execution.length > 0 && (
            <>
              {both && <SubHeading>{t.execution}</SubHeading>}
              <StepList items={execution} />
            </>
          )}
        </>
      ),
    })
  }

  /* 5 · mistakes */
  if (mistakes.length)
    rows.push({
      id: 'mistakes',
      title: t.sections.mistakes,
      summary: leadOf(mistakes[0]),
      meta: <Num value={mistakes.length} />,
      panel: LIST_PANEL,
      body: <MistakeList items={mistakes} />,
    })

  /* 6 · breathing and tempo */
  if (breathing || tempo) {
    const parsed = tempo ? parseTempo(tempo) : null
    rows.push({
      id: 'breathing',
      title: breathing && tempo ? t.sections.breathingTempo : breathing ? t.sections.breathing : t.sections.tempo,
      summary: (
        <>
          {parsed && <Interp text={t.tempoSummary} values={{ n: <Num value={parsed.code} /> }} />}
          {parsed && breathing && ' · '}
          {breathing || (!parsed ? tempo : '')}
        </>
      ),
      body: (
        <>
          {breathing && tempo && <SubHeading>{t.breathing}</SubHeading>}
          {breathing && <BreathingText text={breathing} />}
          {tempo && breathing && <SubHeading>{parsed ? t.tempoSeconds : t.tempo}</SubHeading>}
          {tempo && <TempoBody tempo={tempo} />}
        </>
      ),
    })
  }

  /* 7 · coach notes */
  if (notes) {
    const first = noteParagraphs(notes)[0]
    rows.push({
      id: 'notes',
      title: t.sections.coachNotes,
      summary: first ? [first.lead && trimLead(first.lead), first.body].filter(Boolean).join(' ') : notes,
      body: <CoachNotes text={notes} />,
    })
  }

  /* 8 · muscles */
  const muscles = exercise.primary.map((m) => c.muscles[m as keyof typeof c.muscles] ?? m)
  if (exercise.primary.length || exercise.secondary.length)
    rows.push({
      id: 'muscles',
      title: ta.listTitle,
      summary: muscles.join(' · ') || exercise.secondary.map((m) => c.muscles[m as keyof typeof c.muscles] ?? m).join(' · '),
      panel: LIST_PANEL,
      body: <MusclesBody exercise={exercise} />,
    })

  /* 9–11 · the lifter's own record (only once logged) */
  if (trained && snapshot?.last) {
    const last = snapshot.last
    rows.push({
      id: 'progress',
      title: t.sections.progress,
      summary: headline ? (
        <>
          {headline.estimate && '≈ '}
          <Num value={headline.text} unit={headline.unit} />
          {headline.delta != null && headline.delta !== 0 && (
            <>
              {' · '}
              <Num value={headline.delta} sign />
            </>
          )}
        </>
      ) : (
        ' '
      ),
      body: (
        <div className="pt-1">
          <ExerciseProgress exerciseId={exercise.id} />
        </div>
      ),
    })
    rows.push({
      id: 'history',
      title: t.sections.history,
      summary: (
        <>
          {shortDate(last.at, locale)}
          {' · '}
          {timed ? (
            last.sets.slice(0, 4).map((s, i) => (
              <span key={s.id}>
                {i > 0 && ' · '}
                <Duration seconds={s.durationSec ?? null} format="seconds" />
              </span>
            ))
          ) : (
            <SetsRun sets={last.sets} text={(s) => setText(s, fmt.weight, bw)} />
          )}
        </>
      ),
      meta: <Num value={snapshot.sessions} />,
      body: <ExerciseHistory exerciseId={exercise.id} embedded />,
    })
    rows.push({
      id: 'records',
      title: t.sections.records,
      summary: snapshot.longest ? (
        <>
          {t.longestHold} <Duration seconds={snapshot.longest.durationSec ?? 0} format="seconds" />
        </>
      ) : snapshot.volume != null ? (
        <Interp text={t.bestVolume} values={{ n: <Weight kg={snapshot.volume} /> }} />
      ) : snapshot.heaviest ? (
        <>
          {t.best} <Num value={setText(snapshot.heaviest, fmt.weight, bw)} />
        </>
      ) : snapshot.mostReps?.reps ? (
        <>
          {t.mostReps} <Num value={snapshot.mostReps.reps} />
        </>
      ) : (
        ' '
      ),
      body: <ExerciseRecords exerciseId={exercise.id} />,
    })
  }

  /* 12 · my note */
  const note = prefs?.note?.trim()
  rows.push({
    id: 'note',
    title: t.sections.note,
    summary: prefs === undefined ? ' ' : note ? note.split('\n')[0] : t.noteEmpty,
    body: <PersonalNote exercise={exercise} />,
  })

  /* 13 · defaults and alternatives */
  const range = `${exercise.repRange[0]}–${exercise.repRange[1]}`
  rows.push({
    id: 'defaults',
    title: alternatives.length ? t.sections.defaultsAlternatives : t.sections.defaults,
    summary: (
      <>
        <Interp text={timed ? t.holdSummary : t.repsSummary} values={{ n: <Num value={range} unit={timed ? c.sec : undefined} /> }} />
        {' · '}
        <Interp text={t.restSummary} values={{ n: <Duration seconds={exercise.restSec} /> }} />
        {alternatives.length > 0 && (
          <>
            {' · '}
            <Interp text={t.alternativesCount(alternatives.length)} values={{ n: <Num value={alternatives.length} /> }} />
          </>
        )}
      </>
    ),
    panel: LIST_PANEL,
    body: (
      <>
        <DefaultsList exercise={exercise} title={alternatives.length ? t.defaults : undefined} bare />
        <AlternativesList exercise={exercise} title={t.alternatives} bare />
      </>
    ),
  })

  /* 14 · sources */
  if (sources.length)
    rows.push({
      id: 'sources',
      title: t.sections.sources,
      summary: <Interp text={t.sourcesCount(sources.length)} values={{ n: <Num value={sources.length} /> }} />,
      panel: LIST_PANEL,
      body: <SourceList sources={sources} />,
    })

  const toggle = (id: ExerciseSectionId) => (o: boolean) =>
    setOpen((prev) => {
      const next = new Set(prev)
      if (o) next.add(id)
      else next.delete(id)
      return next
    })

  return (
    <CollapsibleGroup className={className}>
      {rows.map((r) => (
        <Collapsible
          key={r.id}
          id={sectionDomId(r.id)}
          title={r.title}
          summary={r.summary}
          meta={r.meta}
          leading={r.leading}
          open={open.has(r.id)}
          onOpenChange={toggle(r.id)}
          panelClassName={r.panel}
        >
          {r.body}
        </Collapsible>
      ))}
    </CollapsibleGroup>
  )
}

/** A lead without its closing punctuation ("Arching the back:" → "Arching the back"); the text when it has none. */
function trimLead(lead: string) {
  return lead.replace(/[\s:.;,]+$/u, '')
}
const leadOf = (text: string) => {
  const [lead] = splitLead(text)
  return lead ? trimLead(lead) : text
}

function SubHeading({ children }: { children: ReactNode }) {
  return <h3 className="px-4 pt-2 text-label text-ink-2">{children}</h3>
}

/** "Muscles in this exercise": the work-map rows (a row opens its region sheet), any view. */
function MusclesBody({ exercise }: { exercise: ExerciseDef }) {
  const settings = useSettings()
  const colors = useMuscleColors()
  const [region, setRegion] = useState<RegionTarget | null>(null)
  const showSplits = settings.showReasoningSplits
  const anatomy = useMemo(
    () => exerciseAnatomy(exercise, { showReasoningSplits: showSplits }),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [exercise.id, exercise.custom, exercise.primary, exercise.secondary, showSplits],
  )
  const ramp = useMemo(() => rampFor(colors.primary), [colors.primary])
  return (
    <>
      <ExerciseMuscleList rows={anatomy.rows} cited={!!anatomy.map} ramp={ramp} onOpen={(row) => setRegion({ kind: 'row', row })} embedded />
      <RegionSheet target={region} ramp={ramp} onClose={() => setRegion(null)} />
    </>
  )
}
