/**
 * "Start" of a routine, from its page or the Train card: asks the dominant hand and backhand once
 * (V3-SPEC §10.4 row 34), starts the session (`startStretchSession`) and opens it in focus mode.
 * Render `sheet` once next to the button.
 */
import { useRef, useState, type ReactNode } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { toast, toastError } from '@/ui'
import { HandSheet } from './components/HandSheet'
import { startStretchSession } from './startStretch'
import { stretchStrings } from './strings'

export function useStartStretch(): { start: (routineId: string) => void; starting: boolean; sheet: ReactNode } {
  const t = useStrings(stretchStrings)
  const settings = useSettings()
  const [, go] = useLocation()
  const [handOpen, setHandOpen] = useState(false)
  const [starting, setStarting] = useState(false)
  const pending = useRef<string | null>(null)

  const run = async (routineId: string) => {
    setStarting(true)
    try {
      const res = await startStretchSession(routineId)
      if (!res.ok) return toastError(res.reason === 'empty' ? t.emptyRoutine : t.startFailed)
      if (res.resumed) toast(t.startedElsewhere)
      // A guided session always runs in focus mode (V3-SPEC §9.4), whatever the default start mode.
      go(routes.focus)
    } catch {
      toastError(t.startFailed)
    } finally {
      setStarting(false)
    }
  }
  const start = (routineId: string) => {
    if (starting) return
    tap()
    pending.current = routineId
    if (settings.dominantHand === undefined) return setHandOpen(true)
    void run(routineId)
  }
  const sheet = (
    <HandSheet
      open={handOpen}
      onOpenChange={setHandOpen}
      onDone={() => {
        if (pending.current) void run(pending.current)
      }}
    />
  )
  return { start, starting, sheet }
}
