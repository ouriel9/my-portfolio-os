/**
 * v3 (b, phase 2a): the toast after an import (a run on open, "Import now", a file). Kept apart from
 * the screens so the app shell's AutoImport pulls in nothing else.
 */
import { useCallback } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useStrings } from '@/i18n'
import { isolateNumberRuns } from '@/features/programs/bidi'
import { toast, toastAction } from '@/ui/Toaster'
import type { ApplyResult } from '../apply'
import { importStrings } from '../strings'

/**
 * True the first time a run's result is announced. "Import now" (or the run after connecting) that
 * starts while the run on open is still going gets that same run's result, and both callers announce
 * it: without this, two identical toasts.
 */
const announced = new WeakSet<ApplyResult>()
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
        toastAction(isolateNumberRuns(t.doneToast(added, r.queued)), { label: t.viewHistory, onClick: () => navigate(routes.history) })
      } else if (r.merged.length) toast(isolateNumberRuns(t.mergedLine(r.merged.length).replace('{n}', String(r.merged.length))))
      else if (r.backfilled.length) toast(isolateNumberRuns(t.backfilledLine(r.backfilled.length).replace('{n}', String(r.backfilled.length))))
      else if (!quiet) toast(t.doneToast(0, 0))
    },
    [t, navigate],
  )
}
