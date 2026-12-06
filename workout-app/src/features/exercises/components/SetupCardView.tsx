/**
 * The exercise's setup card (pulley height relative to the body + a mini diagram, towers,
 * attachment, stance, position, machine settings) and the lifter's own numbers ("המספרים שלי":
 * "גובה פולי · 14", "מושב · 3"), one tap to edit in place.
 *
 *   <SetupCardView exerciseId="cable-reverse-fly" />                     // exercise page
 *   <SetupCardView exerciseId={id} compact />                            // focus intro: pulley line + memo chips
 *   <SetupCardView exerciseId={id} compact editableMemo={false} />       // one line: "פולי: מעט מעל הכתף · שלי: 14"
 *   <SetupCardView exerciseId={id} editableMemo={false} />               // read-only memos
 *
 * Without a setup card and without memos it collapses to the "My numbers" add chips (or to
 * nothing when editableMemo is false). Memos: features/exercises/useExerciseMemos.
 */
import { useId, type ReactNode } from 'react'
import type { SetupCard } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { PulleyFigure } from '@/ui/diagrams/PulleyDiagram'
import { diagramStrings } from '@/ui/diagrams/strings'
import { useExerciseById } from '../hooks'
import { compactSummary, suggestedMemoKeys } from '../memoKeys'
import { exStrings } from '../strings'
import { useExerciseMemos } from '../useExerciseMemos'
import { BidiText } from './BidiText'
import { MemoChips } from './MemoChips'

export interface SetupCardViewProps {
  exerciseId: string
  /** One-line summary + memo chips (focus mode intro / rest preview). */
  compact?: boolean
  /** Memo rows can be edited here. Default true. */
  editableMemo?: boolean
  className?: string
}

export function SetupCardView({ exerciseId, compact, editableMemo = true, className }: SetupCardViewProps) {
  const exercise = useExerciseById(exerciseId)
  const memos = useExerciseMemos(exerciseId)
  if (exercise === undefined || memos.loading) return null
  const card = exercise?.content?.setupCard
  const suggestions = suggestedMemoKeys(exercise)
  if (compact) return <CompactSetup exerciseId={exerciseId} card={card} editable={editableMemo} suggestions={suggestions} className={className} />
  if (!card && !memos.items.length && !editableMemo) return null
  return <FullSetup exerciseId={exerciseId} card={card} editable={editableMemo} suggestions={suggestions} hasMemos={memos.items.length > 0} className={className} />
}

/* ───────────────────────── full (exercise page, details) ───────────────────────── */

/** A row of the card: padded, hairline below inset to the text column (the app's list geometry). */
const ROW = cn(
  'relative px-4 py-3',
  "after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-['']",
  'last:after:hidden',
)

function FullSetup({
  exerciseId,
  card,
  editable,
  suggestions,
  hasMemos,
  className,
}: {
  exerciseId: string
  card: SetupCard | undefined
  editable: boolean
  suggestions: ReturnType<typeof suggestedMemoKeys>
  hasMemos: boolean
  className?: string
}) {
  const t = useStrings(exStrings)
  const d = useStrings(diagramStrings)
  const L = useL()
  const id = useId()
  const rows: Array<{ label: string; value: string }> = []
  if (card?.pulley) rows.push({ label: t.attachment, value: L.text(card.pulley.attachment) })
  if (card?.stance) rows.push({ label: t.stance, value: L.text(card.stance) })
  if (card?.position) rows.push({ label: t.position, value: L.text(card.position) })
  for (const m of card?.machine ?? []) rows.push({ label: L.text(m.label), value: L.text(m.value) })

  const memoBlock = (
    <div className={cn(ROW, 'flex flex-col gap-2')}>
      {card && <h3 className="text-caption text-ink-2">{t.myNumbers}</h3>}
      <MemoChips exerciseId={exerciseId} suggestions={suggestions} editable={editable} />
      {!hasMemos && editable && <p className="text-caption text-ink-3">{t.myNumbersHint}</p>}
    </div>
  )

  return (
    <section aria-labelledby={id} className={className}>
      <h2 id={id} className="flex min-h-11 items-end px-4 pb-1 text-label text-ink-2">
        {card ? t.setupCard : t.myNumbers}
      </h2>
      <div className="border-y border-line">
        {card?.pulley && (
          <div className={cn(ROW, 'flex items-center gap-4')}>
            <PulleyFigure height={card.pulley.height} towers={card.pulley.towers} className="w-24 shrink-0" />
            <div className="flex min-w-0 flex-1 flex-col">
              <span className="text-caption text-ink-2">{t.pulleyHeight}</span>
              <span className="text-title text-ink">{d.pulley[card.pulley.height]}</span>
              <span className="text-body text-ink-2">{d.towers(card.pulley.towers)}</span>
              {card.pulley.note && (
                <span className="mt-1 text-caption text-ink-2">
                  <BidiText text={L.text(card.pulley.note)} />
                </span>
              )}
            </div>
          </div>
        )}
        {(editable || hasMemos) && memoBlock}
        {rows.length > 0 && (
          <dl className="contents">
            {rows.map((r, i) => (
              <div key={i} className={cn(ROW, 'flex flex-col gap-0.5')}>
                <dt className="text-caption text-ink-2">{r.label}</dt>
                <dd className="text-body text-ink">
                  <BidiText text={r.value} />
                </dd>
              </div>
            ))}
          </dl>
        )}
      </div>
    </section>
  )
}

/* ───────────────────────── compact (focus mode) ───────────────────────── */

function CompactSetup({
  exerciseId,
  card,
  editable,
  suggestions,
  className,
}: {
  exerciseId: string
  card: SetupCard | undefined
  editable: boolean
  suggestions: ReturnType<typeof suggestedMemoKeys>
  className?: string
}) {
  const t = useStrings(exStrings)
  const d = useStrings(diagramStrings)
  const { items } = useExerciseMemos(exerciseId)
  const pulleyWords = card?.pulley ? d.pulleyShort[card.pulley.height] : null

  if (!editable) {
    const parts = compactSummary(pulleyWords, items, t)
    if (!parts.length) return null
    return (
      <p className={cn('text-body text-ink-2', className)}>
        {parts.map((p, i) => (
          <Part key={i} first={i === 0}>
            {p}
          </Part>
        ))}
      </p>
    )
  }
  return (
    <div className={cn('flex flex-col gap-2', className)}>
      {pulleyWords && (
        <p className="flex items-center gap-2 text-body text-ink-2">
          <PulleyFigure height={card!.pulley!.height} towers={card!.pulley!.towers} className="w-6 shrink-0" />
          <span>{t.pulleySummary(pulleyWords)}</span>
        </p>
      )}
      <MemoChips exerciseId={exerciseId} suggestions={suggestions} compact />
    </div>
  )
}

function Part({ first, children }: { first: boolean; children: ReactNode }) {
  return (
    <>
      {!first && <span aria-hidden> · </span>}
      <bdi>{children}</bdi>
    </>
  )
}

export default SetupCardView
