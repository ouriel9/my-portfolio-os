/**
 * v3 (b, phase 2a): History's "From Garmin" list (V3-SPEC §7.5, §10.2 rows 24 and 46), above the
 * calendar while anything is open:
 *  - records waiting for Add / Dismiss: a type outside the auto list, a generic workout ("which
 *    type?"), tennis before the first singles / doubles answer;
 *  - "Merge with the manual log?" offers (Merge / Add separately / Dismiss);
 *  - records waiting for the running phone stopwatch;
 *  - activities removed in Garmin Connect ("Remove here too?" Remove / Keep);
 *  - the one-tap effort question of each recent import.
 * Rows on the page background with hairlines, like every list (no cards).
 */
import { useEffect, useId, useMemo, useState, type ReactNode } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { restoreActivity } from '@/core/activities'
import { db } from '@/core/db'
import type { ImportCandidate } from '@/core/importMap'
import type { Activity, ActivityTypeId } from '@/core/types'
import { ACTIVITY_CATALOG } from '@/data/activities'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { useSettings } from '@/app/settings'
import { Button } from '@/ui/Button'
import { Chip, ChipGroup } from '@/ui/Chip'
import { Duration } from '@/ui/Duration'
import { toast, toastError, toastUndo } from '@/ui/Toaster'
import { ActivityGlyph, useActivityName } from '@/features/activities/components/ActivityRow'
import { ActivityDuration, Distance } from '@/features/activities/format'
import { lastTennisChoice } from '@/features/activities/lib/recent'
import { activityDistanceM } from '@/features/activities/lib/stats'
import { activityStrings } from '@/features/activities/strings'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { Interp } from '@/features/programs/components/Interp'
import { answerReview, keepImported, reconsiderQueue, removeImported, type ReviewAnswer } from '../apply'
import { useEffortPrompts, useInbox, useRemovedActivities } from '../hooks'
import type { ReviewItem } from '../inbox'
import { importStrings } from '../strings'
import { EffortQuestion } from './EffortPrompt'

const ROW = "relative flex flex-col gap-3 px-4 py-3 after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden"

export function ImportInbox() {
  const t = useStrings(importStrings)
  const inbox = useInbox()
  const removed = useRemovedActivities()
  const prompts = useEffortPrompts()
  const live = useLiveQuery(async () => (await db.activities.filter((a) => a.endedAt == null).first()) ?? null, [])
  const tennis = useLiveQuery(() => db.activities.where('type').equals('tennis').toArray(), [])
  const targetIds = (inbox?.review ?? []).filter((r) => r.kind === 'merge' && r.targetId).map((r) => r.targetId!)
  const targets = useLiveQuery(async () => {
    const rows = await db.activities.bulkGet(targetIds)
    return new Map(rows.filter((a): a is Activity => !!a).map((a) => [a.id, a]))
  }, [targetIds.join(',')])

  // A record waiting for the stopwatch, or a merge offer whose log went, is decided again.
  useEffect(() => {
    if (!inbox || live === undefined || !targets) return
    const stale = inbox.review.some(
      (r) => (r.kind === 'wait' && (!live || live.id !== r.targetId)) || (r.kind === 'merge' && (!r.targetId || !targets.get(r.targetId) || targets.get(r.targetId)?.externalKey)),
    )
    if (stale) void reconsiderQueue()
  }, [inbox, live, targets])

  const tennisDefault = useMemo(() => lastTennisChoice(tennis ?? []).variant, [tennis])

  if (!inbox || !removed || !prompts) return null
  const empty = !inbox.review.length && !removed.length && !prompts.length
  if (empty) return null

  return (
    <section aria-labelledby="import-inbox-title" className="mb-4 flex flex-col">
      <div className="flex min-h-11 items-end px-4 pb-1">
        <h2 id="import-inbox-title" className="text-label text-ink-2">
          {t.inboxTitle}
        </h2>
      </div>
      <ul role="list" className="flex flex-col border-y border-line">
        {inbox.review.map((r) => (
          <li key={r.key} className={ROW}>
            <ReviewRow item={r} target={r.targetId ? targets?.get(r.targetId) : undefined} tennisDefault={tennisDefault} />
          </li>
        ))}
        {removed.map((a) => (
          <li key={`removed-${a.id}`} className={ROW}>
            <RemovedRow activity={a} />
          </li>
        ))}
        {prompts.map((a) => (
          <li key={`effort-${a.id}`} className={ROW}>
            <EffortQuestion activity={a} />
          </li>
        ))}
      </ul>
    </section>
  )
}

/* ───────────────────────── A record's summary ───────────────────────── */

function Summary({ type, name, startedAt, durationSec, distanceM, children }: { type: string; name: string; startedAt: number; durationSec: number; distanceM?: number | null; children?: ReactNode }) {
  const locale = useLocale()
  const { distanceUnit } = useSettings()
  const date = fmtDate(startedAt, locale, { weekday: 'short', day: 'numeric', month: 'short' })
  const time = fmtDate(startedAt, locale, { hour: '2-digit', minute: '2-digit', hour12: false })
  return (
    <div className="flex items-start gap-3">
      <ActivityGlyph activity={{ type }} />
      <div className="flex min-w-0 flex-1 flex-col gap-0.5">
        <p className="text-body text-ink">
          <bdi dir="auto" className="break-words">
            {name}
          </bdi>
        </p>
        <MetaLine className="text-caption text-ink-2">
          <span>{date}</span>
          <bdi dir="ltr">{time}</bdi>
          <ActivityDuration seconds={durationSec} />
          {distanceM != null && distanceM > 0 && <Distance m={distanceM} unit={distanceUnit} />}
        </MetaLine>
        {children}
      </div>
    </div>
  )
}

function useCandidateName() {
  const locale = useLocale()
  const t = useStrings(importStrings)
  const nameOf = useActivityName()
  return (c: ImportCandidate) => t.fromGarmin(nameOf({ type: c.type ?? 'other', label: c.label?.[locale] }))
}

/* ───────────────────────── Review ───────────────────────── */

const PICKABLE: readonly ActivityTypeId[] = ['run', 'treadmill', 'tennis', 'jump-rope', 'other']

function ReviewRow({ item, target, tennisDefault }: { item: ReviewItem; target: Activity | undefined; tennisDefault: string | null }) {
  const t = useStrings(importStrings)
  const locale = useLocale()
  const nameOf = useActivityName()
  const candidateName = useCandidateName()
  const c = item.candidate
  const [type, setType] = useState<ActivityTypeId | null>(c.type)
  const [variant, setVariant] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const typeId = useId()
  const variantId = useId()
  const needsVariant = type === 'tennis' && !tennisDefault
  const ready = type != null && (!needsVariant || !!variant)

  const answer = async (a: ReviewAnswer, done?: string) => {
    setBusy(true)
    try {
      await answerReview(item.key, a)
      if (done) toast(done)
    } catch {
      toastError(t.errors.FAILED)
    } finally {
      setBusy(false)
    }
  }
  const add = () => void answer({ action: 'add', ...(type ? { type } : {}), ...(variant ? { variant } : {}) }, t.added)
  const dismiss = () => void answer({ action: 'dismiss' }, t.dismissed)

  return (
    <>
      <Summary type={c.type ?? 'other'} name={candidateName(c)} startedAt={c.startedAt} durationSec={c.durationSec} distanceM={c.distanceM}>
        {item.kind === 'wait' && <p className="text-caption text-ink-2">{t.waiting}</p>}
      </Summary>

      {item.kind === 'merge' && target && (
        <div className="flex flex-col gap-1">
          <p className="text-body text-ink">{t.mergeQuestion}</p>
          <p className="text-caption text-ink-2">{t.mergeHelp(nameOf(target))}</p>
        </div>
      )}

      {item.kind === 'new' && c.type == null && (
        <div className="flex flex-col gap-2">
          <p id={typeId} className="text-body text-ink">
            <Interp text={t.whichType} values={{ time: <Duration seconds={c.durationSec} format="minutes" /> }} />
          </p>
          <ChipGroup label={t.typeLabel} single>
            {PICKABLE.map((id) => (
              <Chip key={id} role="radio" selected={type === id} onToggle={() => setType(id)}>
                {ACTIVITY_CATALOG[id].name[locale]}
              </Chip>
            ))}
          </ChipGroup>
        </div>
      )}

      {item.kind !== 'merge' && needsVariant && (
        <div className="flex flex-col gap-2">
          <p id={variantId} className="text-body text-ink">
            {t.singlesOrDoubles}
          </p>
          <ChipGroup label={t.singlesOrDoubles} single>
            {ACTIVITY_CATALOG.tennis.variants.map((v) => (
              <Chip key={v.id} role="radio" selected={variant === v.id} onToggle={() => setVariant(v.id)}>
                {v.name[locale]}
              </Chip>
            ))}
          </ChipGroup>
        </div>
      )}

      <div className="flex flex-wrap items-center gap-2">
        {item.kind === 'merge' ? (
          <>
            <Button variant="secondary" disabled={busy} onClick={() => void answer({ action: 'merge' }, t.mergedToast)}>
              {t.merge}
            </Button>
            <Button variant="ghost" disabled={busy} onClick={add}>
              {t.addSeparately}
            </Button>
          </>
        ) : item.kind === 'new' ? (
          <Button variant="secondary" disabled={busy || !ready} onClick={add}>
            {t.add}
          </Button>
        ) : null}
        <Button variant="ghost" disabled={busy} onClick={dismiss}>
          {t.dismiss}
        </Button>
      </div>
    </>
  )
}

/* ───────────────────────── Removed in Garmin Connect ───────────────────────── */

function RemovedRow({ activity: a }: { activity: Activity }) {
  const t = useStrings(importStrings)
  const at = useStrings(activityStrings)
  const nameOf = useActivityName()
  const [busy, setBusy] = useState(false)
  const remove = async () => {
    setBusy(true)
    try {
      const snap = await removeImported(a.id)
      if (snap)
        toastUndo(t.removedToast, () => {
          void restoreActivity(snap).then((ok) => {
            if (!ok) toastError(at.restoreFailed)
          })
        })
    } finally {
      setBusy(false)
    }
  }
  const keep = async () => {
    setBusy(true)
    try {
      await keepImported(a.id)
      toast(t.keptToast)
    } finally {
      setBusy(false)
    }
  }
  return (
    <>
      <Summary type={a.type} name={nameOf(a)} startedAt={a.startedAt} durationSec={a.durationSec} distanceM={activityDistanceM(a)} />
      <p className="text-body text-ink">{t.removedQuestion}</p>
      <div className="flex flex-wrap items-center gap-2">
        <Button variant="destructive" disabled={busy} onClick={() => void remove()}>
          {t.remove}
        </Button>
        <Button variant="ghost" disabled={busy} onClick={() => void keep()}>
          {t.keep}
        </Button>
      </div>
    </>
  )
}
