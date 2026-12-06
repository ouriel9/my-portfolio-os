// V2-STUB owner: CUE-UI
/**
 * Technique cues with a "?" per cue (44 px target, aria-label) that opens <CueSheet>.
 * Falls back to the flat v1 cue list (content.cues) for an exercise without rich cues.
 *
 *   <RichCues exerciseId="cable-reverse-fly" />                // reads the library content
 *   <RichCues exerciseId={id} cues={cues} limit={3} />         // explicit list / first n (focus mode)
 */
import { getBuiltinExercise } from '@/data/library'
import type { RichCue } from '@/core/types'
import { useL } from '@/i18n'

export interface RichCuesProps {
  exerciseId: string
  /** Overrides the library's cues (e.g. a filtered list). */
  cues?: RichCue[]
  /** Show only the first n cues (compact contexts). */
  limit?: number
  /** Compact rows (focus mode details). */
  compact?: boolean
  className?: string
}

export function RichCues({ exerciseId, cues, limit, className }: RichCuesProps) {
  const L = useL()
  const content = getBuiltinExercise(exerciseId)?.content
  const list = cues ?? content?.richCues
  const items = list ? list.map((c) => L.text(c.text)) : L.list(content?.cues)
  return (
    <ul data-v2-stub="RichCues" className={['flex flex-col gap-2 px-4 text-body text-ink', className].filter(Boolean).join(' ')}>
      {items.slice(0, limit ?? items.length).map((t, i) => (
        <li key={i}>{t}</li>
      ))}
    </ul>
  )
}

export default RichCues
