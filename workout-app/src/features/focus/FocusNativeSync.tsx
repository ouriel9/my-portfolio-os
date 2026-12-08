/**
 * Keeps the native workout session (the ongoing notification, the media buttons, the watch) in
 * step while the workout is open OUTSIDE focus mode — the full log, Train, History. It runs the
 * focus controller headless, the same code focus mode runs:
 *  - on mount it restores the focus state and calls `start(plan, snapshot)` (so a workout that never
 *    opened focus mode still gets the notification and the watch session), and `start` again
 *    whenever the plan changes, `update` after every other change;
 *  - sets ticked in the full log become the rest focus mode shows (followOutsideLogs), so the
 *    notification follows the classic view;
 *  - commands pressed on the notification / watch are drained (on mount, on 'event', on resume)
 *    and applied, with their DB writes and rest timer effects.
 * When the workout ends while it is mounted (finish / discard anywhere), it stops the session.
 *
 * AppShell mounts it on Android while the route is not `#/focus*` (focus mode runs its own
 * controller; two would fight over the same state):
 *
 *   {native && !onFocusRoute && <FocusNativeSync />}
 */
import { useEffect, useRef } from 'react'
import { useActiveSession } from '@/app/hooks'
import type { Session } from '@/core/types'
import { getWorkoutSession } from '@/native/workoutSession'
import { useFocusController } from './useFocusController'

export function FocusNativeSync() {
  const bridge = getWorkoutSession()
  const session = useActiveSession()
  const open = useRef<string | null>(null)
  useEffect(() => {
    if (!bridge.available) return
    if (session) open.current = session.id
    else if (session === null && open.current) {
      // The workout ended while this was mounted: whatever pushed last, the session is over.
      open.current = null
      void bridge.stop().catch(() => undefined)
    }
  }, [bridge, session])
  if (!bridge.available || !session) return null
  return <HeadlessFocus key={session.id} session={session} />
}

function HeadlessFocus({ session }: { session: Session }) {
  useFocusController(session)
  return null
}
