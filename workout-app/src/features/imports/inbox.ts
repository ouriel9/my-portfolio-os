/**
 * v3 (b, phase 2a): what the imports leave for the lifter (V3-SPEC §7.5, §10.2 rows 24 and 46), one
 * meta row `import.inbox` (device state, like `import.hc`; not in backups):
 *  - `review`: records waiting for "Add" / "Dismiss" (a type outside the auto list, a generic workout
 *    whose type the lifter picks, a walk), "Merge with the manual log?" offers, and records that wait
 *    for the live phone-timer activity to end;
 *  - `removed`: imported activities whose Health Connect record was deleted in Garmin Connect
 *    ("Remove here too?" with Remove / Keep);
 *  - `skipped`: imported activities whose one-tap effort chip was skipped.
 * The effort chip itself is derived from the activities (imported, no effort, started in the last
 * 7 days), so nothing has to expire it.
 */
import { db, type FormaDB } from '@/core/db'
import { isImported } from '@/core/importDedupe'
import type { ImportCandidate } from '@/core/importMap'
import type { Activity, ID } from '@/core/types'

export const IMPORT_INBOX_KEY = 'import.inbox'

/** How long the effort chip is offered after an imported activity's start (§7.5). */
export const EFFORT_PROMPT_MS = 7 * 24 * 60 * 60_000

export type ReviewKind = 'new' | 'merge' | 'wait'

export interface ReviewItem {
  /** The candidate's dedupe key (`hc:<id>`, `fit:<hash>:<start>`). */
  key: string
  kind: ReviewKind
  candidate: ImportCandidate
  /** 'merge': the hand-logged activity offered for the merge; 'wait': the live activity. */
  targetId?: ID
  queuedAt: number
}

export interface ImportInbox {
  review: ReviewItem[]
  removed: ID[]
  skipped: ID[]
}

export const EMPTY_INBOX: ImportInbox = Object.freeze({ review: [], removed: [], skipped: [] }) as ImportInbox

const isObj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === 'object' && !Array.isArray(v)
const ids = (v: unknown): string[] => (Array.isArray(v) ? [...new Set(v.filter((x): x is string => typeof x === 'string' && x !== ''))] : [])

function isCandidate(v: unknown): v is ImportCandidate {
  return isObj(v) && typeof v.key === 'string' && typeof v.startedAt === 'number' && typeof v.endedAt === 'number' && typeof v.durationSec === 'number' && isObj(v.metrics)
}

/** A stored row with every item checked (a broken item is dropped, never shown). */
export function readInbox(raw: unknown): ImportInbox {
  if (!isObj(raw)) return { review: [], removed: [], skipped: [] }
  const seen = new Set<string>()
  const review: ReviewItem[] = []
  for (const r of Array.isArray(raw.review) ? raw.review : []) {
    if (!isObj(r) || typeof r.key !== 'string' || seen.has(r.key) || !isCandidate(r.candidate)) continue
    if (r.kind !== 'new' && r.kind !== 'merge' && r.kind !== 'wait') continue
    seen.add(r.key)
    review.push({
      key: r.key,
      kind: r.kind,
      candidate: r.candidate,
      ...(typeof r.targetId === 'string' ? { targetId: r.targetId } : {}),
      queuedAt: typeof r.queuedAt === 'number' ? r.queuedAt : 0,
    })
  }
  return { review, removed: ids(raw.removed), skipped: ids(raw.skipped) }
}

export async function getInbox(d: FormaDB = db): Promise<ImportInbox> {
  const row = await d.meta.get(IMPORT_INBOX_KEY)
  return readInbox(row?.value)
}

/** Read-modify-write of the inbox in one transaction. Returns the new inbox. */
export async function updateInbox(fn: (inbox: ImportInbox) => ImportInbox, d: FormaDB = db): Promise<ImportInbox> {
  return d.transaction('rw', d.meta, async () => {
    const row = await d.meta.get(IMPORT_INBOX_KEY)
    const next = fn(readInbox(row?.value))
    await d.meta.put({ key: IMPORT_INBOX_KEY, value: next, updatedAt: Date.now() })
    return next
  })
}

/** The inbox with `item` queued (an item with the same key is replaced, keeping its place). */
export function withReview(inbox: ImportInbox, item: ReviewItem): ImportInbox {
  const at = inbox.review.findIndex((r) => r.key === item.key)
  const review = [...inbox.review]
  if (at >= 0) review[at] = item
  else review.push(item)
  return { ...inbox, review }
}

export const withoutReview = (inbox: ImportInbox, keys: readonly string[]): ImportInbox => ({
  ...inbox,
  review: inbox.review.filter((r) => !keys.includes(r.key)),
})

/**
 * The imported activities whose effort chip shows now: imported (Health Connect or FIT), ended, no
 * effort yet, started within the last 7 days, not skipped. Newest first.
 */
export function effortPrompts(activities: readonly Activity[], inbox: Pick<ImportInbox, 'skipped'>, now = Date.now()): Activity[] {
  const skipped = new Set(inbox.skipped)
  return activities
    .filter((a) => isImported(a) && a.endedAt != null && a.effort == null && !skipped.has(a.id) && a.startedAt <= now && now - a.startedAt <= EFFORT_PROMPT_MS)
    .sort((a, b) => b.startedAt - a.startedAt)
}

/** Skipped ids that still matter (their activity is still inside the 7 days). */
export function pruneSkipped(skipped: readonly ID[], activities: readonly Pick<Activity, 'id' | 'startedAt'>[], now = Date.now()): ID[] {
  const live = new Set(activities.filter((a) => now - a.startedAt <= EFFORT_PROMPT_MS).map((a) => a.id))
  return skipped.filter((id) => live.has(id))
}
