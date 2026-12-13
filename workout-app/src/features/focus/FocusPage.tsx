/**
 * Focus mode — the default live-workout screen (spec §5, docs/V2-CONTRACTS.md §5).
 * Routes: #/focus (main) and #/focus/details (details screen: rich cues, setup card + memos,
 * sets table, last sessions, notes, swap). Both views share one controller instance, so the
 * state, the timers and the undo chip survive switching between them. No active session → Train.
 *
 * The state machine is ./machine.ts (pure); the controller ./useFocusController.ts; the native
 * mirror contract src/native/workoutSession.ts (+ ./sessionPlan.ts converters).
 */
import { useEffect, useReducer } from 'react'
import { Redirect, useParams } from 'wouter'
import { useActiveSession } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import type { Session } from '@/core/types'
import { useStrings } from '@/i18n'
import { acquireKeepAwake } from '@/native/keepAwake'
import { Skeleton } from '@/ui/Skeleton'
import { FocusDetails } from './FocusDetails'
import { FocusMain } from './FocusMain'
import { clearLeaving, isLeaving, leavingUntil } from './leaving'
import { focusStrings } from './strings'
import { useFocusController } from './useFocusController'
import { StretchMain } from './stretch/StretchMain'

export default function FocusPage() {
  const params = useParams<{ view?: string }>()
  const session = useActiveSession()
  useEffect(() => clearLeaving, [])
  if (session === undefined) return <FocusSkeleton />
  if (session === null) return <NoSession />
  return <FocusSession key={session.id} session={session} view={params.view === 'details' ? 'details' : 'main'} />
}

/** No active workout: back to Train — unless this screen just finished / discarded it and is leaving. */
function NoSession() {
  const [, wake] = useReducer((n: number) => n + 1, 0)
  const leaving = isLeaving()
  useEffect(() => {
    if (!leaving) return
    const h = setTimeout(wake, Math.max(0, leavingUntil() - Date.now()) + 20)
    return () => clearTimeout(h)
  }, [leaving])
  return leaving ? null : <Redirect to={routes.train} replace />
}

function FocusSession({ session, view }: { session: Session; view: 'main' | 'details' }) {
  const c = useFocusController(session)
  // v3 (§3.9): the screen stays on per settings.screenAwake (FocusMain: smart / always / off); the
  // details screen is a reading screen and keeps it on while open. Records show on the logged card.
  const stretch = session.kind === 'stretch'
  useDetailsAwake(view === 'details' && !stretch)
  if (!c.ready) return <FocusSkeleton />
  // v3 (d): a guided stretch session has its own screen (V3-SPEC §9.4–9.6) and no details view.
  if (stretch) return <StretchMain session={session} c={c} />
  return view === 'details' ? <FocusDetails session={session} c={c} /> : <FocusMain session={session} c={c} />
}

function useDetailsAwake(on: boolean) {
  const mode = useSettings().screenAwake ?? 'smart'
  const active = on && mode !== 'off'
  useEffect(() => {
    if (!active) return
    return acquireKeepAwake()
  }, [active])
}

function FocusSkeleton() {
  const t = useStrings(focusStrings)
  return (
    <div className="fixed inset-0 flex flex-col gap-4 bg-bg px-4 pt-[calc(var(--safe-top)+4.5rem)] pb-safe" aria-busy="true" data-focus-loading="">
      <span className="sr-only">{t.loading}</span>
      <Skeleton className="h-8 w-3/4" />
      <Skeleton className="h-5 w-1/3" />
      <div className="flex-1" />
      <Skeleton className="mb-14 h-[50dvh] w-full rounded-lg" />
    </div>
  )
}
