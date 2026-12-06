// V2-STUB owner: CUE-UI
/**
 * The exercise's setup card (pulley height relative to the body + diagram, towers, attachment,
 * stance, position, machine settings) and the lifter's own memos ("גובה פולי: 14"), one tap to edit.
 *
 *   <SetupCardView exerciseId="cable-reverse-fly" />                     // exercise page
 *   <SetupCardView exerciseId={id} compact />                            // focus intro: one line + memo chips
 *   <SetupCardView exerciseId={id} editableMemo={false} />               // read-only memos
 *
 * Memos: features/exercises/useExerciseMemos. Renders nothing when there is neither a setup card
 * nor a memo (unless editableMemo, which offers "add a note").
 */
import { getBuiltinExercise } from '@/data/library'
import { useL } from '@/i18n'
import { useExerciseMemos } from '../useExerciseMemos'

export interface SetupCardViewProps {
  exerciseId: string
  /** One-line summary + memo chips (focus mode intro / rest preview). */
  compact?: boolean
  /** Memo rows can be edited here. Default true. */
  editableMemo?: boolean
  className?: string
}

export function SetupCardView({ exerciseId, className }: SetupCardViewProps) {
  const L = useL()
  const card = getBuiltinExercise(exerciseId)?.content?.setupCard
  const { items } = useExerciseMemos(exerciseId)
  if (!card && !items.length) return null
  return (
    <div data-v2-stub="SetupCardView" className={['px-4 text-body text-ink-2', className].filter(Boolean).join(' ')}>
      {card?.pulley && <p>{card.pulley.height}</p>}
      {card?.stance && <p>{L.text(card.stance)}</p>}
      {items.map((i) => (
        <p key={i.key}>
          {i.key}: {i.value}
        </p>
      ))}
    </div>
  )
}

export default SetupCardView
