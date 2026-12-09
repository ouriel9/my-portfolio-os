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

/** Toasts what an import added: "2 activities added from Garmin" with View, or what else it did. */
export function useAnnounce() {
  const t = useStrings(importStrings)
  const [, navigate] = useLocation()
  return useCallback(
    (r: ApplyResult, quiet = false) => {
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
