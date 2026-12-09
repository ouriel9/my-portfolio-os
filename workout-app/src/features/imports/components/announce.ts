/**
 * v3 (b, phase 2a): the toast after an import (a run on open, "Import now", a file). Kept apart from
 * the screens so the app shell's AutoImport pulls in nothing else.
 */
import { useCallback } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useStrings } from '@/i18n'
import { toast, toastAction } from '@/ui/Toaster'
import type { ApplyResult } from '../apply'
import { importStrings } from '../strings'

/**
 * Every number in the toast as its own LTR isolate. Bare counts sit next to "Garmin" here
 * ("…מ-Garmin, 3 מחכות…"), and without the isolate the bidi algorithm joins "Garmin, 3" into one
 * LTR run, so the 3 lands beside "מ-" and reads "from 3". (isolateNumberRuns covers ranges and units only.)
 */
export function isolateCounts(text: string): string {
  return text.replace(/\d+/g, (n) => `\u2066${n}\u2069`)
}

const announced = new WeakSet<ApplyResult>()

/**
 * True the first time a run's result is announced. "Import now" (or the run after connecting) that
 * starts while the run on open is still going gets that same run's result, and both callers announce
 * it: without this, two identical toasts.
 */
export function claimAnnouncement(r: ApplyResult): boolean {
  if (announced.has(r)) return false
  announced.add(r)
  return true
}

/** Toasts what an import added: "2 activities added from Garmin" with View, or what else it did. */
export function useAnnounce() {
  const t = useStrings(importStrings)
  const [, navigate] = useLocation()
  return useCallback(
    (r: ApplyResult, quiet = false) => {
      if (!claimAnnouncement(r)) return
      const added = r.added.length
      if (added + r.queued > 0) {
        toastAction(isolateCounts(t.doneToast(added, r.queued)), { label: t.viewHistory, onClick: () => navigate(routes.history) })
      } else if (r.merged.length) toast(isolateCounts(t.mergedLine(r.merged.length).replace('{n}', String(r.merged.length))))
      else if (r.backfilled.length) toast(isolateCounts(t.backfilledLine(r.backfilled.length).replace('{n}', String(r.backfilled.length))))
      else if (!quiet) toast(t.doneToast(0, 0))
    },
    [t, navigate],
  )
}
