/**
 * The lifter's own numbers for an exercise ("גובה פולי · 14", "מושב · 3"): which keys to suggest,
 * which values are numbers (numeric keyboard), and the one-line summary for focus mode.
 * Pure (tested in memoKeys.test.ts).
 */
import type { ExerciseDef, ExerciseMemoItem, LocalizedText } from '@/core/types'

export const MEMO_KEY_IDS = ['pulley', 'seat', 'backrest', 'pad', 'start', 'hooks'] as const
export type MemoKeyId = (typeof MEMO_KEY_IDS)[number]

/** Every spelling a suggested key may have been saved under (every language + v1 presets). */
const KEY_PATTERNS: Record<MemoKeyId, RegExp> = {
  pulley: /פולי|pulley|cable height|poulie/i,
  seat: /מושב|seat|si[eè]ge/i,
  backrest: /משענת|כרית גב|backrest|back pad|dossier/i,
  pad: /רפיד|כרית|רולר|pad|roller|boudin|coussin|rouleau/i,
  // The range pin of a pec deck, leg extension or leg curl.
  start: /נקודת (?:התחלה|פתיחה)|עמדת התחלה|בורר טווח|start position|range selector|position de d[ée]part|but[ée]e d.amplitude/i,
  hooks: /ווים|מתלים|j-?hooks?|hooks?|rack|supports?|crochets?/i,
}

/** A setup-card row about a pad or roller (not the back pad, which is the backrest). */
const PAD_ROW = /רפיד|כרית|רולר|גליל|thigh.?pad|shin pad|pad height|roller|boudin|rouleau/i

/** Which suggested key a saved key is (null for a custom one). */
export function memoKeyId(key: string): MemoKeyId | null {
  for (const id of MEMO_KEY_IDS) if (KEY_PATTERNS[id].test(key)) return id
  return null
}

export const isPulleyKey = (key: string) => memoKeyId(key) === 'pulley'

/**
 * Keys worth suggesting for this exercise, most useful first (at most 3), read from the setting
 * rows of its setup card: a lying leg curl has a roller and a start pin, no seat. A machine whose
 * card names none of these gets the usual seat / backrest / pad.
 */
export function suggestedMemoKeys(exercise: Pick<ExerciseDef, 'equipment' | 'content'> | null | undefined): MemoKeyId[] {
  if (!exercise) return []
  const card = exercise.content?.setupCard
  const labels = (card?.machine ?? []).map((m: { label: LocalizedText }) => `${m.label.he} ${m.label.en}`)
  const has = (re: RegExp) => labels.some((l) => re.test(l))
  const out = new Set<MemoKeyId>()
  if (card?.pulley || has(KEY_PATTERNS.pulley) || (exercise.equipment === 'cable' && !card?.machine?.length)) out.add('pulley')
  if (has(KEY_PATTERNS.seat)) out.add('seat')
  if (has(KEY_PATTERNS.backrest)) out.add('backrest')
  if (has(PAD_ROW)) out.add('pad')
  if (has(KEY_PATTERNS.start)) out.add('start')
  if (has(KEY_PATTERNS.hooks)) out.add('hooks')
  if (exercise.equipment === 'machine' && !out.size) {
    out.add('seat')
    out.add('backrest')
    out.add('pad')
  }
  return [...out].slice(0, 3)
}

/** "14", "3.5", "12,5" — a value typed on the numeric keyboard. */
export const isNumericValue = (v: string) => /^\s*\d+(?:[.,]\d+)?\s*$/.test(v)

/** Numeric keyboard for a known numeric key (holes, seat notches) or a value that is a number. */
export function wantsNumericKeyboard(key: string, value: string): boolean {
  if (value.trim()) return isNumericValue(value)
  return memoKeyId(key) !== null
}

/** Whether a name for a new setting is already used (trimmed, ignoring case). */
export function memoKeyTaken(items: readonly ExerciseMemoItem[], key: string): boolean {
  const k = key.trim().toLocaleLowerCase()
  return !!k && items.some((i) => i.key.trim().toLocaleLowerCase() === k)
}

/** Writes on their way to the database: key → new value, or null for a removed row. */
export type PendingMemos = ReadonlyMap<string, string | null>

/**
 * The saved rows with the writes still in flight laid over them, so a saved value shows at once
 * (the live query catches up a moment later). New keys keep the order they were added in.
 */
export function withPending(items: readonly ExerciseMemoItem[], pending: PendingMemos): ExerciseMemoItem[] {
  if (!pending.size) return items as ExerciseMemoItem[]
  const out: ExerciseMemoItem[] = []
  for (const i of items) {
    if (!pending.has(i.key)) out.push(i)
    else if (pending.get(i.key) !== null) out.push({ key: i.key, value: pending.get(i.key)! })
  }
  for (const [key, value] of pending) if (value !== null && !items.some((i) => i.key === key)) out.push({ key, value })
  return out
}

/** The pending writes the saved rows do not show yet (the same map when none has landed). */
export function prunePending(pending: PendingMemos, items: readonly ExerciseMemoItem[]): PendingMemos {
  let next: Map<string, string | null> | null = null
  for (const [key, value] of pending) {
    const saved = items.find((i) => i.key === key)
    const landed = value === null ? !saved : saved?.value === value
    if (!landed) continue
    next ??= new Map(pending)
    next.delete(key)
  }
  return next ?? pending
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
  colon = ': ',
): string[] {
  const parts: string[] = []
  const pulleyMemo = items.find((i) => isPulleyKey(i.key))
  if (pulleyWords) {
    parts.push(t.pulleySummary(pulleyWords))
    if (pulleyMemo) parts.push(t.mineSummary(pulleyMemo.value))
  }
  for (const i of items) {
    if (pulleyWords && i === pulleyMemo) continue
    parts.push(i.key ? `${i.key}${colon}${i.value}` : i.value)
  }
  return parts
}
