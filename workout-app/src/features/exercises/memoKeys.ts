/**
 * The lifter's own numbers for an exercise ("גובה פולי · 14", "מושב · 3"): which keys to suggest,
 * which values are numbers (numeric keyboard), and the one-line summary for focus mode.
 * Pure (tested in memoKeys.test.ts).
 */
import type { ExerciseDef, ExerciseMemoItem, LocalizedText } from '@/core/types'

export const MEMO_KEY_IDS = ['pulley', 'seat', 'backrest', 'pad', 'hooks'] as const
export type MemoKeyId = (typeof MEMO_KEY_IDS)[number]

/** Every spelling a suggested key may have been saved under (both languages + v1 presets). */
const KEY_PATTERNS: Record<MemoKeyId, RegExp> = {
  pulley: /פולי|pulley|cable height/i,
  seat: /מושב|seat/i,
  backrest: /משענת|כרית גב|backrest|back pad/i,
  pad: /רפיד|כרית|רולר|pad|roller/i,
  hooks: /ווים|מתלים|j-?hooks?|hooks?|rack/i,
}

/** Which suggested key a saved key is (null for a custom one). */
export function memoKeyId(key: string): MemoKeyId | null {
  for (const id of MEMO_KEY_IDS) if (KEY_PATTERNS[id].test(key)) return id
  return null
}

export const isPulleyKey = (key: string) => memoKeyId(key) === 'pulley'

/** Keys worth suggesting for this exercise, most useful first (at most 3). */
export function suggestedMemoKeys(exercise: Pick<ExerciseDef, 'equipment' | 'content'> | null | undefined): MemoKeyId[] {
  if (!exercise) return []
  const card = exercise.content?.setupCard
  const labels = (card?.machine ?? []).map((m: { label: LocalizedText }) => `${m.label.he} ${m.label.en}`)
  const has = (re: RegExp) => labels.some((l) => re.test(l))
  const out = new Set<MemoKeyId>()
  if (card?.pulley || has(KEY_PATTERNS.pulley) || (exercise.equipment === 'cable' && !card?.machine?.length)) out.add('pulley')
  if (exercise.equipment === 'machine') {
    out.add('seat')
    out.add('backrest')
    out.add('pad')
  }
  if (has(KEY_PATTERNS.seat)) out.add('seat')
  if (has(KEY_PATTERNS.backrest)) out.add('backrest')
  if (has(/רפיד|כרית|רולר|thigh pad|shin pad|pad height|roller/i)) out.add('pad')
  if (has(KEY_PATTERNS.hooks)) out.add('hooks')
  return [...out].slice(0, 3)
}

/** "14", "3.5", "12,5" — a value typed on the numeric keyboard. */
export const isNumericValue = (v: string) => /^\s*\d+(?:[.,]\d+)?\s*$/.test(v)

/** Numeric keyboard for a known numeric key (holes, seat notches) or a value that is a number. */
export function wantsNumericKeyboard(key: string, value: string): boolean {
  if (value.trim()) return isNumericValue(value)
  return memoKeyId(key) !== null
}

/** Memo rows with the pulley row first (it is what someone at a cable tower looks for). */
export function orderMemos(items: readonly ExerciseMemoItem[]): ExerciseMemoItem[] {
  const pulley = items.filter((i) => isPulleyKey(i.key))
  return [...pulley, ...items.filter((i) => !isPulleyKey(i.key))]
}

/**
 * The one-line focus-mode summary parts:
 *   pulley + a pulley memo → ["Pulley: slightly above the shoulder", "mine: 14", "Seat: 3"]
 */
export function compactSummary(
  pulleyWords: string | null,
  items: readonly ExerciseMemoItem[],
  t: { pulleySummary: (h: string) => string; mineSummary: (v: string) => string },
): string[] {
  const parts: string[] = []
  const pulleyMemo = items.find((i) => isPulleyKey(i.key))
  if (pulleyWords) {
    parts.push(t.pulleySummary(pulleyWords))
    if (pulleyMemo) parts.push(t.mineSummary(pulleyMemo.value))
  }
  for (const i of items) {
    if (pulleyWords && i === pulleyMemo) continue
    parts.push(i.key ? `${i.key}: ${i.value}` : i.value)
  }
  return parts
}
