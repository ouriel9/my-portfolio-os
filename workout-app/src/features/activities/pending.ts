/**
 * v3: what a tap hands to the log form without a URL parameter (hash routes and query strings do
 * not mix well here):
 *  - the "other" label of a type-picker chip (§10.1 row 2);
 *  - the end time of the stale prompt's "End at <time>" (§6.5);
 *  - the "+" sheet's "Repeat last" entry (type, choices and duration, V3-WORKOUT-UX §3.16).
 * In memory only. Reading does not consume (a StrictMode double render reads the same value); each
 * expires after a minute and the form clears both when it closes, so a later visit starts empty.
 */
import type { RepeatLast } from './lib/recent'

const TTL_MS = 60_000

let label: { value: string; at: number } | null = null
let end: { id: string; endAt: number; at: number } | null = null
let repeat: { value: RepeatLast; at: number } | null = null

export function setPendingRepeat(value: RepeatLast | null) {
  repeat = value ? { value, at: Date.now() } : null
}

/** The pending "Repeat last" entry for a form of `type`. */
export const peekPendingRepeat = (type: string, now = Date.now()): RepeatLast | null =>
  repeat && repeat.value.type === type && now - repeat.at < TTL_MS ? repeat.value : null

export function setPendingLabel(value: string | null) {
  label = value ? { value, at: Date.now() } : null
}

export const peekPendingLabel = (now = Date.now()): string | null => (label && now - label.at < TTL_MS ? label.value : null)

export function setPendingEnd(id: string, endAt: number) {
  end = { id, endAt, at: Date.now() }
}

export const peekPendingEnd = (id: string, now = Date.now()): number | null => (end && end.id === id && now - end.at < TTL_MS ? end.endAt : null)

export function clearPending() {
  label = null
  end = null
  repeat = null
}
